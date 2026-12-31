package auth

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestOIDC(t *testing.T) {
	private, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	var issuer, token string
	sign := func(claims map[string]any) string {
		h, _ := json.Marshal(header{Alg: "RS256", Kid: "k"})
		c, _ := json.Marshal(claims)
		input := b64.EncodeToString(h) + "." + b64.EncodeToString(c)
		sum := sha256.Sum256([]byte(input))
		sig, _ := rsa.SignPKCS1v15(rand.Reader, private, crypto.SHA256, sum[:])
		return input + "." + b64.EncodeToString(sig)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			json.NewEncoder(w).Encode(oidcMeta{Issuer: issuer, Auth: issuer + "/auth", Token: issuer + "/token", JWKS: issuer + "/keys"})
		case "/keys":
			json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{{"kty": "RSA", "kid": "k", "use": "sig",
				"n": b64.EncodeToString(private.N.Bytes()), "e": "AQAB"}}})
		case "/token":
			json.NewEncoder(w).Encode(map[string]string{"id_token": token})
		}
	}))
	defer srv.Close()
	issuer = srv.URL
	o := &OIDC{Issuer: issuer, ClientID: "app", ClientSecret: "s", RedirectURL: "https://app/cb"}
	good := map[string]any{"iss": issuer, "sub": "u1", "aud": "app", "nonce": "n", "exp": time.Now().Add(time.Hour).Unix(), "email": "a@b.io"}
	token = sign(good)
	u, err := o.Exchange(context.Background(), "code", "n")
	if err != nil || u.Subject != "u1" {
		t.Fatal(u, err)
	}
	for field, value := range map[string]any{"iss": "evil", "aud": "other", "nonce": "x", "exp": int64(1)} {
		bad := map[string]any{}
		for k, v := range good {
			bad[k] = v
		}
		bad[field] = value
		if _, err := o.VerifyIDToken(context.Background(), sign(bad), "n"); !errors.Is(err, ErrToken) {
			t.Error(field, "accepted", err)
		}
	}
	if _, err := o.VerifyIDToken(context.Background(), token[:len(token)-4]+"AAAA", "n"); err == nil {
		t.Error("bad signature accepted")
	}
	if err := secureURL("http://idp.example.com/x"); err == nil {
		t.Error("plain http accepted")
	}
}

// fakeLDAP answers one bind with success only for the expected request.
func fakeLDAP(t *testing.T, dn, password string) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			buf := make([]byte, 4096)
			n, _ := c.Read(buf)
			_, msg, _, _ := readBER(buf[:n])
			_, _, rest, _ := readBER(msg)
			_, bind, _, _ := readBER(rest)
			_, _, rest, _ = readBER(bind)
			_, gotDN, rest, _ := readBER(rest)
			_, gotPass, _, _ := readBER(rest)
			code := byte(49)
			if string(gotDN) == dn && string(gotPass) == password {
				code = 0
			}
			result := ber(0x61, append(ber(0x0a, []byte{code}), append(ber(0x04, nil), ber(0x04, nil)...)...))
			c.Write(ber(0x30, append(ber(0x02, []byte{1}), result...)))
			c.Close()
		}
	}()
	return l.Addr().String()
}

func TestLDAPBind(t *testing.T) {
	ctx := context.Background()
	l := &LDAP{Addr: fakeLDAP(t, `uid=a\,dc\=x,ou=people`, "pw"), UserDN: "uid=%s,ou=people"}
	if err := l.Bind(ctx, "a,dc=x", "pw"); err != nil {
		t.Fatal(err)
	}
	for _, password := range []string{"wrong", ""} {
		if err := l.Bind(ctx, "a,dc=x", password); !errors.Is(err, ErrUnauthenticated) {
			t.Fatal(err)
		}
	}
	remote := &LDAP{Addr: "ldap.example.com:389", UserDN: "uid=%s"}
	if err := remote.Bind(ctx, "a", "pw"); err == nil || errors.Is(err, ErrUnauthenticated) {
		t.Fatal("sent a password in the clear", err)
	}
}

func TestTemporaryCredentialsAndReview(t *testing.T) {
	s, db := newStore(t, t.TempDir())
	defer db.Close()
	ctx := context.Background()
	s.Create("ann", "password-ann", "dev", "approver")
	ann, _ := s.Lookup("ann")
	s.PutPolicy(Policy{Name: "ops", Statements: []Statement{{Effect: Allow, Actions: []string{"kv:*"}, Resources: []string{"*"}}}})
	s.Attach(RoleSubject("ops"), "ops")
	if _, err := s.AssumeRole(ann, "ops", time.Hour, nil); !errors.Is(err, ErrDenied) {
		t.Fatal("assumed an untrusting role", err)
	}
	if err := s.AllowAssume("ops", RoleSubject("dev")); err != nil {
		t.Fatal(err)
	}
	token, err := s.AssumeRole(ann, "ops", time.Hour, &Policy{Statements: []Statement{{Effect: Allow, Actions: []string{"kv:read"}, Resources: []string{"*"}}}})
	if err != nil {
		t.Fatal(err)
	}
	se, err := s.Session(token)
	if err != nil {
		t.Fatal(err)
	}
	if s.AuthorizeSession(ctx, se, "kv:read", "kv/x") != nil || s.AuthorizeSession(ctx, se, "kv:write", "kv/x") == nil {
		t.Fatal("scope not applied")
	}
	reviews, err := s.AccessReview(Conflict{"dev", "approver"})
	if err != nil || len(reviews) != 1 || len(reviews[0].Conflicts) != 1 {
		t.Fatal(reviews, err)
	}
	s.SetDisabled("ann", true)
	if _, err := s.Session(token); !errors.Is(err, ErrUnauthenticated) {
		t.Fatal("session of a disabled user", err)
	}
	s.SetDisabled("ann", false)
	s.Revoke(token)
	if _, err := s.Session(token); !errors.Is(err, ErrUnauthenticated) {
		t.Fatal("revoked token works", err)
	}
}
