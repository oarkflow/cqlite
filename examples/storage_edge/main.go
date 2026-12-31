// Command storage_edge puts an edge cache in front of a public S3 bucket.
// The first read is a MISS served from the origin, repeats are HITs, ranges
// work through the edge, and a conditional request with If-None-Match returns
// 304. After the origin object is overwritten the cache keeps serving the old
// copy until max-age expires, by design, and the example says so.
//
// Expect: X-Cache MISS then HIT, a range read, status 304, a cached read after
// the overwrite, and "OK" at the end.
//
// Run: go run ./examples/storage_edge
package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/edgecache"
	"github.com/oarkflow/cqlite/objectstore"
	"github.com/oarkflow/cqlite/server/s3api"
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

func get(url string, headers map[string]string) (*http.Response, []byte) {
	req, err := http.NewRequest(http.MethodGet, url, nil)
	must(err)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	must(err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	must(err)
	return resp, body
}

func main() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "storage-edge-example-*")
	must(err)
	defer os.RemoveAll(dir)
	store, err := objectstore.Open(dir, objectstore.Options{})
	must(err)
	defer store.Close()

	// Public bucket with a cacheable object (Cache-Control via metadata).
	must(store.CreateBucket(ctx, "assets"))
	must(store.SetBucketPublic(ctx, "assets", true))
	payload := strings.Repeat("edge-cached-content ", 5000) // ~100KB
	_, err = store.PutObject(ctx, "assets", "app.js", strings.NewReader(payload), int64(len(payload)),
		objectstore.PutOptions{
			ContentType: "application/javascript",
			Metadata:    map[string]string{"cache-control": "public, max-age=300"},
		})
	must(err)

	origin := s3api.New(s3api.Config{
		Store:       store,
		Credentials: []s3api.Credentials{{AccessKey: "AKIDEXAMPLE", SecretKey: "example-secret"}},
	})
	edge := edgecache.New(edgecache.Config{Origin: origin, MaxBytes: 16 << 20, TTL: 5 * time.Minute})
	srv := httptest.NewServer(edge)
	defer srv.Close()
	url := srv.URL + "/assets/app.js"
	fmt.Println("edge endpoint:", srv.URL)

	// First read: cache MISS, fetched from origin.
	resp, body := get(url, nil)
	check(resp.StatusCode == 200 && string(body) == payload, "first get: %d", resp.StatusCode)
	fmt.Println("first GET  X-Cache:", resp.Header.Get("X-Cache"))
	check(resp.Header.Get("X-Cache") == "MISS", "want MISS got %q", resp.Header.Get("X-Cache"))

	// Second read: cache HIT, origin untouched.
	resp, body = get(url, nil)
	check(resp.StatusCode == 200 && string(body) == payload, "second get: %d", resp.StatusCode)
	fmt.Println("second GET X-Cache:", resp.Header.Get("X-Cache"))
	check(resp.Header.Get("X-Cache") == "HIT", "want HIT got %q", resp.Header.Get("X-Cache"))

	// Range read served from the cached full object.
	resp, body = get(url, map[string]string{"Range": "bytes=0-19"})
	check(resp.StatusCode == 206 && string(body) == payload[:20],
		"range: %d %q", resp.StatusCode, body)
	fmt.Printf("range GET  X-Cache: %s body=%q\n", resp.Header.Get("X-Cache"), body)

	// Conditional read: matching ETag -> 304 from cache.
	etag := resp.Header.Get("ETag")
	resp, _ = get(url, map[string]string{"If-None-Match": etag})
	fmt.Println("If-None-Match GET status:", resp.StatusCode)
	check(resp.StatusCode == 304, "want 304 got %d", resp.StatusCode)

	// Overwrite the object at the origin; the edge revalidates by ETag
	// once its copy is stale. With max-age=300 it would serve the cached
	// copy until expiry — that is correct HTTP caching — so demonstrate
	// with a versioned (immutable) URL for the new content instead.
	_, err = store.PutObject(ctx, "assets", "app.js", strings.NewReader("v2"), 2,
		objectstore.PutOptions{ContentType: "application/javascript",
			Metadata: map[string]string{"cache-control": "public, max-age=300"}})
	must(err)
	resp, body = get(url, nil)
	fmt.Printf("after overwrite, cached GET X-Cache: %s (still %d bytes until max-age expiry — by design)\n",
		resp.Header.Get("X-Cache"), len(body))
	check(string(body) == payload, "cached copy should be served within max-age")

	fmt.Println("OK")
}
