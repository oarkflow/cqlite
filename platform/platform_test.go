package platform

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/oarkflow/cqlite/objectstore"
)

func openTest(t *testing.T) (*Platform, string) {
	t.Helper()
	dir := t.TempDir()
	p, err := Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	return p, dir
}

func TestKV(t *testing.T) {
	p, _ := openTest(t)
	ctx := context.Background()
	if _, err := p.KVGet(ctx, "ns", "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
	if err := p.KVSet(ctx, "ns", "k", []byte("v1"), 0); err != nil {
		t.Fatal(err)
	}
	v, err := p.KVGet(ctx, "ns", "k")
	if err != nil || string(v) != "v1" {
		t.Fatalf("get %q %v", v, err)
	}
	// Namespace isolation + overwrite.
	if err := p.KVSet(ctx, "other", "k", []byte("v2"), 0); err != nil {
		t.Fatal(err)
	}
	if v, _ = p.KVGet(ctx, "ns", "k"); string(v) != "v1" {
		t.Fatalf("ns leak: %q", v)
	}
	if err := p.KVDelete(ctx, "ns", "k"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.KVGet(ctx, "ns", "k"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("after delete: %v", err)
	}
}

func TestKVTTLExpiry(t *testing.T) {
	p, _ := openTest(t)
	ctx := context.Background()
	if err := p.KVSet(ctx, "ns", "short", []byte("x"), 40*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if _, err := p.KVGet(ctx, "ns", "short"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(80 * time.Millisecond)
	if _, err := p.KVGet(ctx, "ns", "short"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expired should be not found: %v", err)
	}
}

func TestKVIncr(t *testing.T) {
	p, _ := openTest(t)
	ctx := context.Background()
	for _, tc := range []struct{ delta, want int64 }{{5, 5}, {3, 8}, {-2, 6}} {
		got, err := p.KVIncr(ctx, "counters", "hits", tc.delta)
		if err != nil || got != tc.want {
			t.Fatalf("incr %+d = %d, %v; want %d", tc.delta, got, err, tc.want)
		}
	}
	if err := p.KVSet(ctx, "counters", "bad", []byte("not-a-number"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := p.KVIncr(ctx, "counters", "bad", 1); err == nil {
		t.Fatal("incr on non-integer should error")
	}
}

func TestQueueVisibilityAndAck(t *testing.T) {
	p, _ := openTest(t)
	ctx := context.Background()
	if _, _, err := p.Dequeue(ctx, "jobs", time.Second); !errors.Is(err, ErrEmpty) {
		t.Fatalf("empty dequeue: %v", err)
	}
	id, err := p.Enqueue(ctx, "jobs", []byte("hello"))
	if err != nil || id == "" {
		t.Fatalf("enqueue %q %v", id, err)
	}
	gotID, body, err := p.Dequeue(ctx, "jobs", 60*time.Millisecond)
	if err != nil || gotID != id || string(body) != "hello" {
		t.Fatalf("dequeue %q %q %v", gotID, body, err)
	}
	// Still invisible: second dequeue sees nothing.
	if _, _, err := p.Dequeue(ctx, "jobs", time.Second); !errors.Is(err, ErrEmpty) {
		t.Fatalf("invisible message redelivered early: %v", err)
	}
	// After visibility timeout it is redelivered (same ID).
	time.Sleep(100 * time.Millisecond)
	gotID, body, err = p.Dequeue(ctx, "jobs", time.Second)
	if err != nil || gotID != id || string(body) != "hello" {
		t.Fatalf("redelivery %q %q %v", gotID, body, err)
	}
	if err := p.Ack(ctx, "jobs", id); err != nil {
		t.Fatal(err)
	}
	if _, _, err := p.Dequeue(ctx, "jobs", time.Second); !errors.Is(err, ErrEmpty) {
		t.Fatalf("acked message returned: %v", err)
	}
	if err := p.Ack(ctx, "jobs", id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("double ack: %v", err)
	}
}

func TestQueueNackAndDLQ(t *testing.T) {
	p, _ := openTest(t)
	ctx := context.Background()
	id, err := p.Enqueue(ctx, "jobs", []byte("poison"))
	if err != nil {
		t.Fatal(err)
	}
	// Deliver + nack maxQueueAttempts times; the next dequeue must
	// dead-letter it rather than deliver a 6th time.
	for i := 1; i <= maxQueueAttempts; i++ {
		gotID, _, err := p.Dequeue(ctx, "jobs", time.Minute)
		if err != nil || gotID != id {
			t.Fatalf("delivery %d: %q %v", i, gotID, err)
		}
		if err := p.Nack(ctx, "jobs", id); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := p.Dequeue(ctx, "jobs", time.Second); !errors.Is(err, ErrEmpty) {
		t.Fatalf("poison message delivered past max attempts: %v", err)
	}
	dlq, err := p.DeadLetters(ctx, "jobs")
	if err != nil || len(dlq) != 1 || string(dlq[0]) != "poison" {
		t.Fatalf("dlq %q %v", dlq, err)
	}
	// DLQ via visibility expiry (no nack): 5 deliveries, then dead-letter.
	id2, _ := p.Enqueue(ctx, "jobs2", []byte("slow-poison"))
	for i := 1; i <= maxQueueAttempts; i++ {
		gotID, _, err := p.Dequeue(ctx, "jobs2", time.Millisecond)
		if err != nil || gotID != id2 {
			t.Fatalf("expiry delivery %d: %q %v", i, gotID, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if _, _, err := p.Dequeue(ctx, "jobs2", time.Second); !errors.Is(err, ErrEmpty) {
		t.Fatalf("expiry poison delivered past max attempts: %v", err)
	}
	if dlq, _ := p.DeadLetters(ctx, "jobs2"); len(dlq) != 1 {
		t.Fatalf("jobs2 dlq len %d", len(dlq))
	}
}

func TestQueueDurableAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	p, err := Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Enqueue(ctx, "jobs", []byte("persisted")); err != nil {
		t.Fatal(err)
	}
	if err := p.KVSet(ctx, "ns", "k", []byte("v"), 0); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p2, err := Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p2.Close()
	_, body, err := p2.Dequeue(ctx, "jobs", time.Second)
	if err != nil || string(body) != "persisted" {
		t.Fatalf("after reopen: %q %v", body, err)
	}
	if v, err := p2.KVGet(ctx, "ns", "k"); err != nil || string(v) != "v" {
		t.Fatalf("kv after reopen: %q %v", v, err)
	}
}

func TestCacheTTLAndLRU(t *testing.T) {
	p, _ := openTest(t)
	p.CacheSet("a", []byte("1"), 40*time.Millisecond)
	if v, ok := p.CacheGet("a"); !ok || string(v) != "1" {
		t.Fatalf("cache get %q %v", v, ok)
	}
	time.Sleep(80 * time.Millisecond)
	if _, ok := p.CacheGet("a"); ok {
		t.Fatal("expired cache entry returned")
	}
	// LRU eviction by bytes: tiny cache, oldest evicted, touched survives.
	c := newTTLCache(30)
	c.set("k1", []byte("12345678"), 0) // 10 bytes each
	c.set("k2", []byte("12345678"), 0)
	c.set("k3", []byte("12345678"), 0)
	if _, ok := c.get("k1"); !ok { // touch k1 -> k2 is now LRU
		t.Fatal("k1 missing")
	}
	c.set("k4", []byte("12345678"), 0) // evicts k2
	if _, ok := c.get("k2"); ok {
		t.Fatal("k2 should have been evicted")
	}
	for _, k := range []string{"k1", "k3", "k4"} {
		if _, ok := c.get(k); !ok {
			t.Fatalf("%s should survive", k)
		}
	}
	// Copy isolation.
	p.CacheSet("iso", []byte("orig"), 0)
	v, _ := p.CacheGet("iso")
	v[0] = 'X'
	if v2, _ := p.CacheGet("iso"); string(v2) != "orig" {
		t.Fatalf("cache mutated via returned slice: %q", v2)
	}
}

func TestSecretsVersions(t *testing.T) {
	p, dir := openTest(t)
	ctx := context.Background()
	if _, err := p.SecretGet(ctx, "api-key", 0); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing secret: %v", err)
	}
	v1, err := p.SecretSet(ctx, "api-key", []byte("first"))
	if err != nil || v1 != 1 {
		t.Fatalf("set v1: %d %v", v1, err)
	}
	v2, err := p.SecretSet(ctx, "api-key", []byte("second"))
	if err != nil || v2 != 2 {
		t.Fatalf("set v2: %d %v", v2, err)
	}
	if got, err := p.SecretGet(ctx, "api-key", 0); err != nil || string(got) != "second" {
		t.Fatalf("latest %q %v", got, err)
	}
	if got, err := p.SecretGet(ctx, "api-key", 1); err != nil || string(got) != "first" {
		t.Fatalf("v1 %q %v", got, err)
	}
	if _, err := p.SecretGet(ctx, "api-key", 99); !errors.Is(err, ErrNotFound) {
		t.Fatalf("v99: %v", err)
	}
	// Key file exists with 0600.
	st, err := os.Stat(filepath.Join(dir, ".platform-key"))
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("key file perm %o, want 600", st.Mode().Perm())
	}
	// Plaintext must not be in the DB rows.
	row, err := p.queryOne(ctx, `SELECT cipher FROM platform_secrets WHERE name='api-key' AND version=2`)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(asBytes(row[0]), []byte("second")) {
		t.Fatal("plaintext found in stored ciphertext")
	}
}

func TestSecretWrongKeyAndTamper(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	p, err := Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.SecretSet(ctx, "s", []byte("topsecret")); err != nil {
		t.Fatal(err)
	}
	// Tamper with the stored ciphertext.
	row, err := p.queryOne(ctx, `SELECT cipher FROM platform_secrets WHERE name='s'`)
	if err != nil {
		t.Fatal(err)
	}
	cipher := asBytes(row[0])
	cipher[len(cipher)-1] ^= 0xff
	if _, err := p.db.Exec(ctx, `UPDATE platform_secrets SET cipher=? WHERE name='s'`, cipher); err != nil {
		t.Fatal(err)
	}
	if _, err := p.SecretGet(ctx, "s", 0); err == nil {
		t.Fatal("tampered ciphertext decrypted without error")
	}
	p.Close()

	// Wrong key: fresh dir copy semantics — replace key file, reopen.
	dir2 := t.TempDir()
	p2, err := Open(dir2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p2.SecretSet(ctx, "s", []byte("topsecret")); err != nil {
		t.Fatal(err)
	}
	p2.Close()
	other := bytes.Repeat([]byte{0x42}, 32)
	if err := os.WriteFile(filepath.Join(dir2, ".platform-key"), other, 0o600); err != nil {
		t.Fatal(err)
	}
	p3, err := Open(dir2, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p3.Close()
	if _, err := p3.SecretGet(ctx, "s", 0); err == nil {
		t.Fatal("wrong key decrypted without error")
	}
}

// --- HTTP ------------------------------------------------------------------

func doReq(t *testing.T, h http.Handler, method, path, body string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var m map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &m)
	return rec, m
}

func b64(t *testing.T, m map[string]any, field string) string {
	t.Helper()
	s, _ := m[field].(string)
	raw, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		t.Fatalf("decode %s=%q: %v", field, s, err)
	}
	return string(raw)
}

func TestHTTPAPI(t *testing.T) {
	p, _ := openTest(t)
	h := p.Handler()

	rec, _ := doReq(t, h, "PUT", "/kv/app/config", "hello")
	if rec.Code != 200 {
		t.Fatalf("kv put %d %s", rec.Code, rec.Body)
	}
	rec, m := doReq(t, h, "GET", "/kv/app/config", "")
	if rec.Code != 200 || b64(t, m, "value_base64") != "hello" {
		t.Fatalf("kv get %d %v", rec.Code, m)
	}
	rec, m = doReq(t, h, "POST", "/kv/app/hits/incr", `{"delta":7}`)
	if rec.Code != 200 || m["value"] != float64(7) {
		t.Fatalf("incr %d %v", rec.Code, m)
	}
	rec, _ = doReq(t, h, "GET", "/kv/app/missing", "")
	if rec.Code != 404 {
		t.Fatalf("kv missing %d", rec.Code)
	}

	rec, m = doReq(t, h, "POST", "/queue/jobs", "job-body")
	if rec.Code != 201 || m["id"] == "" {
		t.Fatalf("enqueue %d %v", rec.Code, m)
	}
	id := m["id"].(string)
	rec, m = doReq(t, h, "GET", "/queue/jobs?visibility=30", "")
	if rec.Code != 200 || m["id"] != id || b64(t, m, "body_base64") != "job-body" {
		t.Fatalf("dequeue %d %v", rec.Code, m)
	}
	rec, _ = doReq(t, h, "POST", "/queue/jobs/"+id+"/ack", "")
	if rec.Code != 200 {
		t.Fatalf("ack %d", rec.Code)
	}
	rec, _ = doReq(t, h, "GET", "/queue/jobs", "")
	if rec.Code != 404 {
		t.Fatalf("empty queue %d", rec.Code)
	}

	rec, _ = doReq(t, h, "PUT", "/cache/greeting", "hi")
	if rec.Code != 200 {
		t.Fatalf("cache put %d", rec.Code)
	}
	rec, m = doReq(t, h, "GET", "/cache/greeting", "")
	if rec.Code != 200 || b64(t, m, "value_base64") != "hi" {
		t.Fatalf("cache get %d %v", rec.Code, m)
	}

	rec, m = doReq(t, h, "PUT", "/secrets/token", "s3cr3t")
	if rec.Code != 200 || m["version"] != float64(1) {
		t.Fatalf("secret put %d %v", rec.Code, m)
	}
	rec, m = doReq(t, h, "GET", "/secrets/token", "")
	if rec.Code != 200 || b64(t, m, "value_base64") != "s3cr3t" {
		t.Fatalf("secret get %d %v", rec.Code, m)
	}
}

func TestHTTPTokenWrapper(t *testing.T) {
	p, _ := openTest(t)
	h := p.WithToken("tok123")
	rec, _ := doReq(t, h, "GET", "/kv/a/b", "")
	if rec.Code != 401 {
		t.Fatalf("unauthenticated %d", rec.Code)
	}
	req := httptest.NewRequest("PUT", "/kv/a/b", strings.NewReader("v"))
	req.Header.Set("Authorization", "Bearer tok123")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req)
	if rec2.Code != 200 {
		t.Fatalf("authenticated %d %s", rec2.Code, rec2.Body)
	}
	rec, _ = doReq(t, h, "GET", "/healthz", "")
	if rec.Code != 200 {
		t.Fatalf("healthz %d", rec.Code)
	}
}

func TestWebsiteHosting(t *testing.T) {
	store, err := objectstore.Open(t.TempDir(), objectstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ctx := context.Background()
	if err := store.CreateBucket(ctx, "site"); err != nil {
		t.Fatal(err)
	}
	put := func(key, body, ct string) {
		t.Helper()
		_, err := store.PutObject(ctx, "site", key, strings.NewReader(body),
			int64(len(body)), objectstore.PutOptions{ContentType: ct})
		if err != nil {
			t.Fatal(err)
		}
	}
	put("index.html", "<h1>home</h1>", "text/html")
	put("docs/index.html", "<h1>docs</h1>", "text/html")
	put("error.html", "<h1>oops</h1>", "text/html")
	put("style.css", "body{}", "text/css")

	p, err := Open(t.TempDir(), store)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	h := p.Handler()

	get := func(path string) (*httptest.ResponseRecorder, string) {
		req := httptest.NewRequest("GET", path, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		body, _ := io.ReadAll(rec.Result().Body)
		return rec, string(body)
	}

	rec, body := get("/site/site/")
	if rec.Code != 200 || body != "<h1>home</h1>" {
		t.Fatalf("index: %d %q", rec.Code, body)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/html") {
		t.Fatalf("index content-type %q", ct)
	}
	rec, body = get("/site/site/docs")
	if rec.Code != 200 || body != "<h1>docs</h1>" {
		t.Fatalf("dir index: %d %q", rec.Code, body)
	}
	rec, body = get("/site/site/style.css")
	if rec.Code != 200 || body != "body{}" {
		t.Fatalf("css: %d %q", rec.Code, body)
	}
	rec, body = get("/site/site/nope.html")
	if rec.Code != 404 || body != "<h1>oops</h1>" {
		t.Fatalf("error page: %d %q", rec.Code, body)
	}
	// Range request.
	req := httptest.NewRequest("GET", "/site/site/style.css", nil)
	req.Header.Set("Range", "bytes=0-3")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req)
	if rec2.Code != 206 || rec2.Body.String() != "body" {
		t.Fatalf("range: %d %q", rec2.Code, rec2.Body.String())
	}
}

func BenchmarkKVSetGet(b *testing.B) {
	p, err := Open(b.TempDir(), nil)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	ctx := context.Background()
	val := bytes.Repeat([]byte("x"), 256)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := p.KVSet(ctx, "bench", "k", val, 0); err != nil {
			b.Fatal(err)
		}
		if _, err := p.KVGet(ctx, "bench", "k"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCacheGet(b *testing.B) {
	p, err := Open(b.TempDir(), nil)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	p.CacheSet("k", bytes.Repeat([]byte("x"), 256), 0)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := p.CacheGet("k"); !ok {
			b.Fatal("miss")
		}
	}
}

func BenchmarkQueueEnqueueDequeueAck(b *testing.B) {
	p, err := Open(b.TempDir(), nil)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	ctx := context.Background()
	body := bytes.Repeat([]byte("x"), 256)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := p.Enqueue(ctx, "bench", body); err != nil {
			b.Fatal(err)
		}
		id, _, err := p.Dequeue(ctx, "bench", time.Minute)
		if err != nil {
			b.Fatal(err)
		}
		if err := p.Ack(ctx, "bench", id); err != nil {
			b.Fatal(err)
		}
	}
}
