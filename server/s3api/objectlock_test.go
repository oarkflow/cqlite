package s3api

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/oarkflow/cqlite/objectstore"
)

func TestObjectLockOverHTTP(t *testing.T) {
	store, err := objectstore.Open(t.TempDir(), objectstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.CreateBucket(context.Background(), "vault"); err != nil {
		t.Fatal(err)
	}
	h := New(Config{Store: store}) // anonymous development mode
	do := func(method, target, body string, headers ...string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, target, strings.NewReader(body))
		for i := 0; i+1 < len(headers); i += 2 {
			r.Header.Set(headers[i], headers[i+1])
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	want := func(code int, w *httptest.ResponseRecorder) *httptest.ResponseRecorder {
		t.Helper()
		if w.Code != code {
			t.Fatalf("status %d, want %d: %s", w.Code, code, w.Body)
		}
		return w
	}
	until := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	want(400, do("PUT", "/vault/bad", "x", "x-amz-object-lock-mode", "FOREVER", "x-amz-object-lock-retain-until-date", until))
	want(404, do("GET", "/vault/bad", ""))
	want(200, do("PUT", "/vault/a", "x", "x-amz-object-lock-mode", "GOVERNANCE", "x-amz-object-lock-retain-until-date", until))
	if b := want(200, do("GET", "/vault/a?retention", "")).Body.String(); !strings.Contains(b, "GOVERNANCE") {
		t.Fatal(b)
	}
	want(403, do("DELETE", "/vault/a", ""))
	want(403, do("PUT", "/vault/a", "overwrite"))
	want(200, do("PUT", "/vault/a?legal-hold", "<LegalHold><Status>ON</Status></LegalHold>"))
	want(403, do("DELETE", "/vault/a", "", "x-amz-bypass-governance-retention", "true"))
	want(200, do("PUT", "/vault/a?legal-hold", "<LegalHold><Status>OFF</Status></LegalHold>"))
	want(204, do("DELETE", "/vault/a", "", "x-amz-bypass-governance-retention", "true"))

	want(200, do("PUT", "/vault?object-lock", "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Days>2</Days></DefaultRetention></Rule></ObjectLockConfiguration>"))
	if b := want(200, do("GET", "/vault?object-lock", "")).Body.String(); !strings.Contains(b, "<Days>2</Days>") {
		t.Fatal(b)
	}
	want(200, do("PUT", "/vault/b", "x"))
	want(403, do("DELETE", "/vault/b", "", "x-amz-bypass-governance-retention", "true"))
	want(403, do("PUT", "/vault/b?retention", "<Retention/>", "x-amz-bypass-governance-retention", "true"))
}

// Locking is its own permission: being allowed to write an object is not
// enough to lock it, or to lift a lock.
func TestObjectLockPermissions(t *testing.T) {
	for _, c := range []struct{ method, target, action string }{
		{"PUT", "/b/k?retention", "s3:PutObjectRetention"},
		{"GET", "/b/k?retention", "s3:GetObjectRetention"},
		{"PUT", "/b/k?legal-hold", "s3:PutObjectLegalHold"},
		{"PUT", "/b?object-lock", "s3:PutBucketObjectLockConfiguration"},
		{"GET", "/b?object-lock", "s3:GetBucketObjectLockConfiguration"},
	} {
		r := httptest.NewRequest(c.method, c.target, nil)
		bucket, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
		if action, _ := actionResource(r, bucket, key); action != c.action {
			t.Errorf("%s %s needs %s, want %s", c.method, c.target, action, c.action)
		}
	}
	r := httptest.NewRequest("DELETE", "/b/k", nil)
	r.Header.Set("x-amz-bypass-governance-retention", "true")
	if need := extraPermissions(r, "b", "k"); len(need) != 1 || need[0][0] != "s3:BypassGovernanceRetention" {
		t.Fatal(need)
	}
}
