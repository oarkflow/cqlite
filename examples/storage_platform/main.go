// Command storage_platform shows the platform services that sit on the same
// store as the objects: a key-value store with TTL, a durable queue, a cache,
// versioned encrypted secrets, and website hosting. They are used both through
// the Go API and through the HTTP JSON API, and anonymous access to the
// services is refused.
//
// Expect: a cache hit, both versions of a secret readable, a key-value read and
// a queue push over HTTP, an index page served with a missing key mapped to
// error.html (404), a 401 for anonymous callers, and "OK" at the end.
//
// Run: go run ./examples/storage_platform
package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/objectstore"
	"github.com/oarkflow/cqlite/platform"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func check(cond bool, msg string, args ...any) {
	if !cond {
		panic(fmt.Sprintf(msg, args...))
	}
}

func main() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "storage-platform-example-*")
	must(err)
	defer os.RemoveAll(dir)
	store, err := objectstore.Open(dir, objectstore.Options{})
	must(err)
	defer store.Close()
	plat, err := platform.Open(dir, store)
	must(err)
	defer plat.Close()

	// KV with TTL + atomic counter.
	must(plat.KVSet(ctx, "app", "feature:beta", []byte("on"), time.Hour))
	v, err := plat.KVGet(ctx, "app", "feature:beta")
	must(err)
	check(string(v) == "on", "kv get: %q", v)
	n, err := plat.KVIncr(ctx, "app", "signups", 1)
	must(err)
	n, err = plat.KVIncr(ctx, "app", "signups", 41)
	must(err)
	check(n == 42, "counter: %d", n)
	fmt.Println("kv: feature:beta=on signups=42")

	// Durable queue: enqueue -> dequeue (visibility timeout) -> ack.
	id, err := plat.Enqueue(ctx, "jobs", []byte(`{"resize":"intro.mp4"}`))
	must(err)
	gotID, body, err := plat.Dequeue(ctx, "jobs", 30*time.Second)
	must(err)
	check(gotID == id && strings.Contains(string(body), "resize"), "queue: %s %s", gotID, body)
	must(plat.Ack(ctx, "jobs", id))
	fmt.Println("queue: job delivered and acked:", string(body))

	// In-RAM TTL cache.
	plat.CacheSet("homepage", []byte("<html>cached</html>"), time.Minute)
	cached, ok := plat.CacheGet("homepage")
	check(ok && strings.Contains(string(cached), "cached"), "cache miss")
	fmt.Println("cache: hit")

	// Versioned encrypted secrets.
	ver, err := plat.SecretSet(ctx, "api-key", []byte("s3cr3t-v1"))
	must(err)
	ver2, err := plat.SecretSet(ctx, "api-key", []byte("s3cr3t-v2"))
	must(err)
	latest, err := plat.SecretGet(ctx, "api-key", 0)
	must(err)
	old, err := plat.SecretGet(ctx, "api-key", ver)
	must(err)
	check(string(latest) == "s3cr3t-v2" && string(old) == "s3cr3t-v1",
		"secrets: latest=%q old=%q", latest, old)
	fmt.Printf("secrets: api-key v%d and v%d both readable, latest=v%d\n", ver, ver2, ver2)

	// Website hosting from a bucket.
	must(store.CreateBucket(ctx, "site"))
	indexHTML := "<h1>hello from a bucket</h1>"
	_, err = store.PutObject(ctx, "site", "index.html",
		strings.NewReader(indexHTML), int64(len(indexHTML)),
		objectstore.PutOptions{ContentType: "text/html"})
	must(err)
	errorHTML := "<h1>not found</h1>"
	_, err = store.PutObject(ctx, "site", "error.html",
		strings.NewReader(errorHTML), int64(len(errorHTML)),
		objectstore.PutOptions{ContentType: "text/html"})
	must(err)

	// HTTP API (token-wrapped; /site/ stays public).
	srv := httptest.NewServer(plat.WithToken("example-token"))
	defer srv.Close()
	fmt.Println("platform endpoint:", srv.URL)

	// KV over HTTP: raw body PUT, JSON GET.
	req, err := http.NewRequest(http.MethodPut, srv.URL+"/kv/app/theme?ttl=3600",
		strings.NewReader("dark"))
	must(err)
	req.Header.Set("Authorization", "Bearer example-token")
	resp, err := http.DefaultClient.Do(req)
	must(err)
	resp.Body.Close()
	check(resp.StatusCode == 200, "kv http put: %d", resp.StatusCode)

	req, err = http.NewRequest(http.MethodGet, srv.URL+"/kv/app/theme", nil)
	must(err)
	req.Header.Set("Authorization", "Bearer example-token")
	resp, err = http.DefaultClient.Do(req)
	must(err)
	var kvOut struct {
		ValueBase64 string `json:"value_base64"`
	}
	must(json.NewDecoder(resp.Body).Decode(&kvOut))
	resp.Body.Close()
	decoded, err := base64.StdEncoding.DecodeString(kvOut.ValueBase64)
	must(err)
	check(string(decoded) == "dark", "kv http get: %q", decoded)
	fmt.Println("http kv: theme=dark")

	// Queue over HTTP.
	req, err = http.NewRequest(http.MethodPost, srv.URL+"/queue/emails",
		strings.NewReader(`{"to":"ada@example.com"}`))
	must(err)
	req.Header.Set("Authorization", "Bearer example-token")
	resp, err = http.DefaultClient.Do(req)
	must(err)
	resp.Body.Close()
	check(resp.StatusCode == 200 || resp.StatusCode == 201, "queue http enqueue: %d", resp.StatusCode)
	fmt.Println("http queue: enqueued")

	// Website: public, index.html at root, error.html with 404.
	resp, err = http.Get(srv.URL + "/site/site/")
	must(err)
	siteBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	check(resp.StatusCode == 200 && strings.Contains(string(siteBody), "hello from a bucket"),
		"site index: %d %q", resp.StatusCode, siteBody)
	resp, err = http.Get(srv.URL + "/site/site/missing.html")
	must(err)
	siteBody, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	check(resp.StatusCode == 404 && strings.Contains(string(siteBody), "not found"),
		"site error: %d %q", resp.StatusCode, siteBody)
	fmt.Println("website: index served, missing key -> error.html 404")

	// Service APIs refuse anonymous callers.
	resp, err = http.Get(srv.URL + "/kv/app/theme")
	must(err)
	resp.Body.Close()
	check(resp.StatusCode == 401, "anonymous kv: want 401 got %d", resp.StatusCode)
	fmt.Println("anonymous service access refused with 401")
	fmt.Println("OK")
}
