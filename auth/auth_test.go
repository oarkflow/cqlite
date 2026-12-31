package auth

import (
	"context"
	"crypto/ed25519"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/oarkflow/cqlite/kv"
)

func newStore(t *testing.T, dir string) (*Store, *kv.DB) {
	t.Helper()
	db, err := kv.Open(dir, kv.Options{})
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewStore(db, UserOptions{Iterations: 10, MaxFailures: 3, LockFor: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	return s, db
}

// Published test values of RFC 4226 and RFC 6238.
func TestOTPVectors(t *testing.T) {
	key := []byte("12345678901234567890")
	for i, want := range []string{"755224", "287082", "359152", "969429", "338314"} {
		if got := HOTP(key, uint64(i), 6); got != want {
			t.Errorf("HOTP %d = %s, want %s", i, got, want)
		}
	}
	for at, want := range map[int64]string{59: "94287082", 1111111109: "07081804", 20000000000: "65353130"} {
		if got := HOTP(key, uint64(at)/30, 8); got != want {
			t.Errorf("TOTP at %d = %s, want %s", at, got, want)
		}
	}
}

func TestLoginLockoutAndSecondFactor(t *testing.T) {
	s, db := newStore(t, t.TempDir())
	defer db.Close()
	now := time.Unix(1_700_000_000, 0)
	s.now = func() time.Time { return now }
	if err := s.Create("ann", "short"); err == nil {
		t.Fatal("accepted a short password")
	}
	if err := s.Create("ann", "correct horse", "editor"); err != nil {
		t.Fatal(err)
	}
	if err := s.Create("ann", "other password"); !errors.Is(err, ErrExists) {
		t.Fatal(err)
	}
	p, err := s.Authenticate("ann", "correct horse", "")
	if err != nil || p.ID != "ann" || p.Roles[0] != "editor" {
		t.Fatal(p, err)
	}
	if _, err := s.Authenticate("nobody", "correct horse", ""); !errors.Is(err, ErrUnauthenticated) {
		t.Fatal(err)
	}
	for range 3 {
		if _, err := s.Authenticate("ann", "wrong", ""); !errors.Is(err, ErrUnauthenticated) {
			t.Fatal(err)
		}
	}
	if _, err := s.Authenticate("ann", "correct horse", ""); !errors.Is(err, ErrUnauthenticated) {
		t.Fatal("not locked out", err)
	}
	now = now.Add(2 * time.Hour)
	if _, err := s.Authenticate("ann", "correct horse", ""); err != nil {
		t.Fatal(err)
	}

	secret, uri, err := s.EnrollTOTP("ann", "cqlite")
	if err != nil || !strings.HasPrefix(uri, "otpauth://totp/cqlite:ann?") {
		t.Fatal(uri, err)
	}
	key, _ := base32Raw.DecodeString(secret)
	if _, err := s.Authenticate("ann", "correct horse", ""); !errors.Is(err, ErrCodeRequired) {
		t.Fatal(err)
	}
	code := TOTP(key, now)
	if _, err := s.Authenticate("ann", "correct horse", code); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Authenticate("ann", "correct horse", code); !errors.Is(err, ErrUnauthenticated) {
		t.Fatal("a code was accepted twice", err)
	}
	if err := s.SetDisabled("ann", true); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	if _, err := s.Authenticate("ann", "correct horse", TOTP(key, now)); !errors.Is(err, ErrUnauthenticated) {
		t.Fatal("disabled user logged in", err)
	}
}

func TestTokens(t *testing.T) {
	k := NewKeyring()
	k.Issuer = "cqlite"
	if _, err := k.Issue(Principal{ID: "ann"}, time.Hour); err == nil {
		t.Fatal("issued without a key")
	}
	if err := k.AddHMAC("a", []byte("short")); err == nil {
		t.Fatal("accepted a short secret")
	}
	if err := k.AddHMAC("a", []byte(strings.Repeat("s", 32))); err != nil {
		t.Fatal(err)
	}
	old, err := k.Issue(Principal{ID: "ann", Roles: []string{"r"}}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	_, private, _ := ed25519.GenerateKey(nil)
	if err := k.AddEd25519("b", private); err != nil {
		t.Fatal(err)
	}
	fresh, _ := k.Issue(Principal{ID: "ann"}, time.Hour)
	for _, token := range []string{old, fresh} {
		if c, err := k.Verify(token); err != nil || c.Subject != "ann" {
			t.Fatal(c, err)
		}
	}
	parts := strings.Split(old, ".")
	none := b64.EncodeToString([]byte(`{"alg":"none","kid":"a"}`)) + "." + parts[1] + "."
	swapped := b64.EncodeToString([]byte(`{"alg":"HS256","kid":"b"}`)) + "." + parts[1] + "." + parts[2]
	forged := parts[0] + "." + b64.EncodeToString([]byte(`{"sub":"root","iss":"cqlite","exp":9999999999}`)) + "." + parts[2]
	for _, bad := range []string{none, swapped, forged, "a.b", ""} {
		if _, err := k.Verify(bad); !errors.Is(err, ErrToken) {
			t.Fatalf("accepted %q", bad)
		}
	}
	k.Remove("a")
	if _, err := k.Verify(old); err == nil {
		t.Fatal("removed key still verifies")
	}
	k.now = func() time.Time { return time.Now().Add(2 * time.Hour) }
	if _, err := k.Verify(fresh); err == nil {
		t.Fatal("expired token accepted")
	}
}

func TestPolicies(t *testing.T) {
	dir := t.TempDir()
	s, db := newStore(t, dir)
	ctx := context.Background()
	ann := Principal{ID: "ann", Roles: []string{"editor"}}
	can := func(action, resource string) bool {
		return s.Authorize(ctx, ann, action, resource) == nil
	}
	if can("kv:get", "kv/app/x") {
		t.Fatal("allowed with no policy")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(s.PutPolicy(Policy{Name: "app", Statements: []Statement{
		{Effect: Allow, Actions: []string{"kv:*"}, Resources: []string{"kv/app/*"}}}}))
	must(s.PutPolicy(Policy{Name: "locked", Statements: []Statement{
		{Effect: Deny, Actions: []string{"kv:set", "kv:del"}, Resources: []string{"kv/app/frozen*"}}}}))
	must(s.Attach(RoleSubject("editor"), "app"))
	must(s.Attach(UserSubject("ann"), "locked"))
	db.Close()
	s, db = newStore(t, dir)
	defer db.Close()
	for _, c := range []struct {
		action, resource string
		want             bool
	}{
		{"kv:set", "kv/app/x", true},
		{"kv:set", "kv/other/x", false},
		{"kv:set", "kv/app/frozen/1", false},
		{"kv:get", "kv/app/frozen/1", true},
		{"s3:get", "kv/app/x", false},
	} {
		if can(c.action, c.resource) != c.want {
			t.Errorf("%s %s = %v", c.action, c.resource, !c.want)
		}
	}
	must(s.Detach(RoleSubject("editor"), "app"))
	if can("kv:get", "kv/app/x") {
		t.Fatal("still allowed after detach")
	}
	if !match("a*b*c", "axxbyyc") || match("a*b", "axxc") || !match("*", "") || match("?", "") {
		t.Fatal("match")
	}
}
