package s3api

import (
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestTenants(t *testing.T) {
	ts := newAdminTestServer(t, nil)
	defer ts.admin.Close()

	create := func(body string, want int) []byte {
		t.Helper()
		resp, data := ts.do(http.MethodPost, "/admin/tenants", []byte(body))
		if resp.StatusCode != want {
			t.Fatalf("create tenant: %d %s (want %d)", resp.StatusCode, data, want)
		}
		return data
	}
	body := create(`{"name":"acme","access_key":"ACMEKEY","secret_key":"acme-secret","quota_bytes":1000,"quota_objects":10,"buckets":["acme-data","acme-backup"]}`, 201)
	if strings.Contains(string(body), "acme-secret") {
		t.Fatalf("tenant response leaks secret: %s", body)
	}
	var view tenantView
	if err := json.Unmarshal(body, &view); err != nil {
		t.Fatal(err)
	}
	// Quota split evenly across 2 buckets.
	if view.PerBucketBytes != 500 || view.PerBucketObjs != 5 {
		t.Fatalf("quota split: %+v", view)
	}
	create(`{"name":"globex","access_key":"GLOBEXKEY","secret_key":"globex-secret","buckets":["globex-data"]}`, 201)
	// Conflicts: same name, same access key, bucket of another tenant.
	create(`{"name":"acme","access_key":"OTHER","secret_key":"s","buckets":["x-bucket"]}`, 409)
	create(`{"name":"other","access_key":"ACMEKEY","secret_key":"s","buckets":["x-bucket"]}`, 409)
	create(`{"name":"other","access_key":"OTHER","secret_key":"s","buckets":["acme-data"]}`, 409)

	// Tenant can use own buckets (created for it), denied other's.
	resp, _ := ts.doAs(http.MethodPut, "/acme-data/hello.txt", []byte("hi"), "ACMEKEY", "acme-secret", nil)
	if resp.StatusCode != 200 {
		t.Fatalf("tenant PUT own bucket: %d", resp.StatusCode)
	}
	resp, got := ts.doAs(http.MethodGet, "/acme-data/hello.txt", nil, "ACMEKEY", "acme-secret", nil)
	if resp.StatusCode != 200 || string(got) != "hi" {
		t.Fatalf("tenant GET own: %d %s", resp.StatusCode, got)
	}
	resp, _ = ts.doAs(http.MethodGet, "/globex-data/hello.txt", nil, "ACMEKEY", "acme-secret", nil)
	if resp.StatusCode != 403 {
		t.Fatalf("tenant GET other's bucket: %d", resp.StatusCode)
	}
	resp, _ = ts.doAs(http.MethodPut, "/globex-data/evil.txt", []byte("x"), "ACMEKEY", "acme-secret", nil)
	if resp.StatusCode != 403 {
		t.Fatalf("tenant PUT other's bucket: %d", resp.StatusCode)
	}
	// Bucket listing does not leak other tenants' buckets.
	resp, got = ts.doAs(http.MethodGet, "/", nil, "ACMEKEY", "acme-secret", nil)
	if resp.StatusCode != 200 || !strings.Contains(string(got), "acme-data") ||
		strings.Contains(string(got), "globex-data") {
		t.Fatalf("tenant list buckets leaks: %d %s", resp.StatusCode, got)
	}
	// Tenant cannot admin.
	resp, _ = ts.doAs(http.MethodGet, "/admin/tenants", nil, "ACMEKEY", "acme-secret", nil)
	if resp.StatusCode != 403 {
		t.Fatalf("tenant admin: %d", resp.StatusCode)
	}
	// Quota enforced per bucket (500 bytes / 5 objects on acme-data).
	if mb, mo, err := ts.store.BucketQuota(t.Context(), "acme-data"); err != nil || mb != 500 || mo != 5 {
		t.Fatalf("bucket quota: %d %d %v", mb, mo, err)
	}
	// List + get tenant (no secrets).
	body = ts.mustStatus(http.MethodGet, "/admin/tenants", nil, 200)
	if !strings.Contains(string(body), `"acme"`) || strings.Contains(string(body), "acme-secret") {
		t.Fatalf("list tenants: %s", body)
	}
	ts.mustStatus(http.MethodGet, "/admin/tenants/acme", nil, 200)
	resp, _ = ts.do(http.MethodGet, "/admin/tenants/nope", nil)
	if resp.StatusCode != 404 {
		t.Fatalf("get missing tenant: %d", resp.StatusCode)
	}

	// Survives handler restart (tenant record + user persisted).
	ts2 := startAdminServer(t, ts.store, nil)
	defer ts2.admin.Close()
	resp, _ = ts2.doAs(http.MethodGet, "/acme-data/hello.txt", nil, "ACMEKEY", "acme-secret", nil)
	if resp.StatusCode != 200 {
		t.Fatalf("tenant after restart: %d", resp.StatusCode)
	}
	ts2.mustStatus(http.MethodGet, "/admin/tenants/acme", nil, 200)

	// Delete: user revoked, quotas cleared, data retained.
	ts2.mustStatus(http.MethodDelete, "/admin/tenants/acme", nil, 204)
	resp, _ = ts2.doAs(http.MethodGet, "/acme-data/hello.txt", nil, "ACMEKEY", "acme-secret", nil)
	if resp.StatusCode != 403 {
		t.Fatalf("deleted tenant GET: %d", resp.StatusCode)
	}
	if mb, mo, _ := ts.store.BucketQuota(t.Context(), "acme-data"); mb != 0 || mo != 0 {
		t.Fatalf("quota after tenant delete: %d %d", mb, mo)
	}
	ts2.mustStatus(http.MethodGet, "/acme-data/hello.txt", nil, 200) // admin still sees data
}

func TestConsole(t *testing.T) {
	ts := newAdminTestServer(t, nil)
	defer ts.admin.Close()
	// Public page, no auth.
	resp, body := ts.doAs(http.MethodGet, "/console", nil, "", "", nil)
	if resp.StatusCode != 200 {
		t.Fatalf("console: %d", resp.StatusCode)
	}
	for _, marker := range []string{
		"cqlite-console", "cQlite Storage Console", `id="access"`, `id="secret"`,
		"List buckets", "Upload", "/admin/usage", "crypto.subtle",
	} {
		if !strings.Contains(string(body), marker) {
			t.Fatalf("console missing marker %q", marker)
		}
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/html") {
		t.Fatalf("console content-type: %s", ct)
	}
	// No external assets.
	for _, bad := range []string{"http://", "https://", "src=\"//"} {
		if strings.Contains(string(body), bad) {
			t.Fatalf("console references external asset via %q", bad)
		}
	}
	// JS syntax check with node when present.
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not present")
	}
	start := strings.Index(string(body), "<script>")
	end := strings.Index(string(body), "</script>")
	if start < 0 || end < 0 {
		t.Fatal("console script not found")
	}
	script := string(body)[start+len("<script>") : end]
	f := filepath.Join(t.TempDir(), "console.js")
	if err := os.WriteFile(f, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(node, "--check", f).CombinedOutput(); err != nil {
		t.Fatalf("console JS syntax: %v\n%s", err, out)
	}
}

func TestLifecyclePrefixScoped(t *testing.T) {
	ts := newAdminTestServer(t, nil)
	defer ts.admin.Close()
	ts.mustStatus(http.MethodPut, "/lc2", nil, 200)
	ts.mustStatus(http.MethodPut, "/lc2/tmp/old.txt", []byte("old"), 200)
	ts.mustStatus(http.MethodPut, "/lc2/keep/old.txt", []byte("keep"), 200)
	lc := []byte(`<LifecycleConfiguration><Rule><ID>tmp</ID><Status>Enabled</Status><Filter><Prefix>tmp/</Prefix></Filter><Expiration><Days>0</Days></Expiration></Rule></LifecycleConfiguration>`)
	ts.mustStatus(http.MethodPut, "/lc2?lifecycle", lc, 200)
	expired, _, err := ts.admin.RunLifecycleNow(t.Context())
	if err != nil || expired != 1 {
		t.Fatalf("RunLifecycleNow prefix: expired=%d err=%v", expired, err)
	}
	resp, _ := ts.do(http.MethodGet, "/lc2/tmp/old.txt", nil)
	if resp.StatusCode != 404 {
		t.Fatalf("tmp object should expire: %d", resp.StatusCode)
	}
	ts.mustStatus(http.MethodGet, "/lc2/keep/old.txt", nil, 200)
}

func TestUsageFlushAndClose(t *testing.T) {
	ts := newAdminTestServer(t, nil)
	ts.mustStatus(http.MethodPut, "/u", nil, 200)
	ts.admin.FlushUsage()
	// Counters persisted without calling Usage().
	raw, err := ts.store.GetConfig(t.Context(), nsUsage, testAccess)
	if err != nil || !strings.Contains(string(raw), `"requests"`) {
		t.Fatalf("flushed usage config: %s %v", raw, err)
	}
	ts.admin.Close()
	ts.admin.Close() // idempotent
	// New handler sees flushed counters.
	ts2 := startAdminServer(t, ts.store, nil)
	defer ts2.admin.Close()
	if got := ts2.admin.Usage()[testAccess].Requests; got < 1 {
		t.Fatalf("usage after flush+restart: %d", got)
	}
}
