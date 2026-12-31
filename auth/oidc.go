package auth

import (
	"context"
	"crypto"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

// OIDC signs users in through an OpenID Connect provider with the
// authorization code flow.
type OIDC struct {
	Issuer, ClientID, ClientSecret, RedirectURL string
	Client                                      *http.Client

	mu     sync.Mutex
	meta   *oidcMeta
	keys   map[string]crypto.PublicKey
	loaded time.Time
}

type oidcMeta struct {
	Issuer string `json:"issuer"`
	Auth   string `json:"authorization_endpoint"`
	Token  string `json:"token_endpoint"`
	JWKS   string `json:"jwks_uri"`
}

// OIDCUser is what a verified ID token says.
type OIDCUser struct {
	Subject, Email string
	EmailVerified  bool
}

func (o *OIDC) client() *http.Client {
	if o.Client != nil {
		return o.Client
	}
	return &http.Client{Timeout: 10 * time.Second}
}

// secureURL refuses plain HTTP except to this machine.
func secureURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return err
	}
	host := u.Hostname()
	if u.Scheme == "https" || u.Scheme == "http" && (host == "127.0.0.1" || host == "::1" || host == "localhost") {
		return nil
	}
	return fmt.Errorf("auth: oidc: %q must use https", raw)
}

func (o *OIDC) do(req *http.Request, into any) error {
	res, err := o.client().Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("auth: oidc: %s answered %s", req.URL.Path, res.Status)
	}
	return json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(into)
}

func (o *OIDC) getJSON(ctx context.Context, u string, into any) error {
	if err := secureURL(u); err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	return o.do(req, into)
}

func (o *OIDC) discover(ctx context.Context) (*oidcMeta, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.meta != nil {
		return o.meta, nil
	}
	m := &oidcMeta{}
	if err := o.getJSON(ctx, strings.TrimSuffix(o.Issuer, "/")+"/.well-known/openid-configuration", m); err != nil {
		return nil, err
	}
	if m.Issuer != o.Issuer {
		return nil, fmt.Errorf("auth: oidc: provider names itself %q, not %q", m.Issuer, o.Issuer)
	}
	o.meta = m
	return m, nil
}

// AuthURL is where to send the browser. state and nonce are random values the
// caller keeps in the user's session and checks on return.
func (o *OIDC) AuthURL(ctx context.Context, state, nonce string) (string, error) {
	m, err := o.discover(ctx)
	if err != nil {
		return "", err
	}
	q := url.Values{"response_type": {"code"}, "client_id": {o.ClientID}, "redirect_uri": {o.RedirectURL},
		"scope": {"openid email"}, "state": {state}, "nonce": {nonce}}
	sep := "?"
	if strings.Contains(m.Auth, "?") {
		sep = "&"
	}
	return m.Auth + sep + q.Encode(), nil
}

// Exchange trades the code for an ID token and verifies it.
func (o *OIDC) Exchange(ctx context.Context, code, nonce string) (OIDCUser, error) {
	m, err := o.discover(ctx)
	if err != nil {
		return OIDCUser{}, err
	}
	if err := secureURL(m.Token); err != nil {
		return OIDCUser{}, err
	}
	form := url.Values{"grant_type": {"authorization_code"}, "code": {code}, "redirect_uri": {o.RedirectURL}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, m.Token, strings.NewReader(form.Encode()))
	if err != nil {
		return OIDCUser{}, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetBasicAuth(url.QueryEscape(o.ClientID), url.QueryEscape(o.ClientSecret))
	var out struct {
		IDToken string `json:"id_token"`
	}
	if err := o.do(req, &out); err != nil {
		return OIDCUser{}, err
	}
	return o.VerifyIDToken(ctx, out.IDToken, nonce)
}

type jwk struct {
	Kty, Kid, Use, N, E, Crv, X, Y string
}

func bigInt(s string) (*big.Int, error) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || len(b) == 0 {
		return nil, errors.New("auth: oidc: bad key")
	}
	return new(big.Int).SetBytes(b), nil
}

func (o *OIDC) key(ctx context.Context, kid string) (crypto.PublicKey, error) {
	m, err := o.discover(ctx)
	if err != nil {
		return nil, err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if k, ok := o.keys[kid]; ok {
		return k, nil
	}
	// Refetch for a new key, but not on every unknown id a caller invents.
	if time.Since(o.loaded) < time.Minute {
		return nil, ErrToken
	}
	var set struct{ Keys []jwk }
	if err := o.getJSON(ctx, m.JWKS, &set); err != nil {
		return nil, err
	}
	o.keys, o.loaded = map[string]crypto.PublicKey{}, time.Now()
	for _, k := range set.Keys {
		if k.Use != "" && k.Use != "sig" {
			continue
		}
		switch {
		case k.Kty == "RSA":
			n, err1 := bigInt(k.N)
			e, err2 := bigInt(k.E)
			if err1 == nil && err2 == nil && n.BitLen() >= 2048 && e.IsInt64() {
				o.keys[k.Kid] = &rsa.PublicKey{N: n, E: int(e.Int64())}
			}
		case k.Kty == "EC" && k.Crv == "P-256":
			x, err1 := base64.RawURLEncoding.DecodeString(k.X)
			y, err2 := base64.RawURLEncoding.DecodeString(k.Y)
			if err1 == nil && err2 == nil && len(x) == 32 && len(y) == 32 {
				point := append(append([]byte{4}, x...), y...)
				// NewPublicKey rejects points that are not on the curve.
				if _, err := ecdh.P256().NewPublicKey(point); err == nil {
					o.keys[k.Kid] = &ecdsa.PublicKey{Curve: elliptic.P256(), X: new(big.Int).SetBytes(x), Y: new(big.Int).SetBytes(y)}
				}
			}
		}
	}
	if k, ok := o.keys[kid]; ok {
		return k, nil
	}
	return nil, ErrToken
}

// VerifyIDToken checks an RS256 or ES256 ID token: signature, issuer,
// audience, expiry and nonce.
func (o *OIDC) VerifyIDToken(ctx context.Context, token, nonce string) (OIDCUser, error) {
	fail := func(why string) (OIDCUser, error) { return OIDCUser{}, fmt.Errorf("%w: %s", ErrToken, why) }
	parts := strings.Split(token, ".")
	if len(parts) != 3 || len(token) > 32<<10 {
		return fail("malformed")
	}
	var h header
	var c struct {
		Iss, Sub, Nonce, Email string
		Aud                    json.RawMessage
		Azp                    string
		Exp                    int64
		EmailVerified          bool `json:"email_verified"`
	}
	for i, into := range []any{&h, &c} {
		raw, err := b64.DecodeString(parts[i])
		if err != nil || json.Unmarshal(raw, into) != nil {
			return fail("malformed")
		}
	}
	sig, err := b64.DecodeString(parts[2])
	if err != nil {
		return fail("malformed")
	}
	key, err := o.key(ctx, h.Kid)
	if err != nil {
		return OIDCUser{}, err
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	ok := false
	switch k := key.(type) {
	case *rsa.PublicKey:
		ok = h.Alg == "RS256" && rsa.VerifyPKCS1v15(k, crypto.SHA256, digest[:], sig) == nil
	case *ecdsa.PublicKey:
		ok = h.Alg == "ES256" && len(sig) == 64 &&
			ecdsa.Verify(k, digest[:], new(big.Int).SetBytes(sig[:32]), new(big.Int).SetBytes(sig[32:]))
	}
	var aud []string
	var one string
	if json.Unmarshal(c.Aud, &one) == nil {
		aud = []string{one}
	} else {
		_ = json.Unmarshal(c.Aud, &aud)
	}
	switch {
	case !ok:
		return fail("bad signature")
	case c.Iss != o.Issuer:
		return fail("wrong issuer")
	case !slices.Contains(aud, o.ClientID) || len(aud) > 1 && c.Azp != o.ClientID:
		return fail("wrong audience")
	case time.Now().Unix() >= c.Exp:
		return fail("expired")
	case nonce == "" || c.Nonce != nonce:
		return fail("wrong nonce")
	case c.Sub == "":
		return fail("no subject")
	}
	return OIDCUser{Subject: c.Sub, Email: c.Email, EmailVerified: c.EmailVerified}, nil
}
