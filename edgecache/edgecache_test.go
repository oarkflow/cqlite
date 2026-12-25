package edgecache

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// originServer counts hits and serves per-path behaviour.
type originServer struct {
	hits   atomic.Int64
	mu     sync.Mutex
	bodies map[string]string
	etags  map[string]string
	cc     map[string]string
	delay  time.Duration
}

func newOrigin() *originServer {
	return &originServer{
		bodies: map[string]string{},
		etags:  map[string]string{},
		cc:     map[string]string{},
	}
}

func (o *originServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	o.hits.Add(1)
	if o.delay > 0 {
		time.Sleep(o.delay)
	}
	o.mu.Lock()
	body, ok := o.bodies[r.URL.Path]
	etag := o.etags[r.URL.Path]
	cc := o.cc[r.URL.Path]
	o.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	if etag != "" {
		w.Header().Set("ETag", etag)
		if r.Header.Get("If-None-Match") == etag {
			w.WriteHeader(http.StatusNotModified)
			return
		}
	}
	if cc != "" {
		w.Header().Set("Cache-Control", cc)
	}
	w.Header().Set("Content-Type", "text/plain")
	w.Header().Set("Content-Length", fmt.Sprint(len(body)))
	_, _ = io.WriteString(w, body)
}

func get(t *testing.T, h http.Handler, url string, headers map[string]string) (*httptest.ResponseRecorder, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, url, nil)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec, rec.Body.String()
}

func TestHitMiss(t *testing.T) {
	origin := newOrigin()
	origin.bodies["/a.txt"] = "hello cache"
	origin.etags["/a.txt"] = `"v1"`
	origin.cc["/a.txt"] = "public, max-age=3600"
	h := New(Config{Origin: origin})

	rec, body := get(t, h, "http://cdn.example/a.txt", nil)
	if rec.Code != 200 || body != "hello cache" || rec.Header().Get("X-Cache") != "MISS" {
		t.Fatalf("first: code=%d body=%q xcache=%q", rec.Code, body, rec.Header().Get("X-Cache"))
	}
	rec, body = get(t, h, "http://cdn.example/a.txt", nil)
	if rec.Code != 200 || body != "hello cache" || rec.Header().Get("X-Cache") != "HIT" {
		t.Fatalf("second: code=%d body=%q xcache=%q", rec.Code, body, rec.Header().Get("X-Cache"))
	}
	if origin.hits.Load() != 1 {
		t.Fatalf("origin hits = %d, want 1", origin.hits.Load())
	}
	// Client conditional against cached ETag.
	rec, _ = get(t, h, "http://cdn.example/a.txt", map[string]string{"If-None-Match": `"v1"`})
	if rec.Code != http.StatusNotModified || rec.Header().Get("X-Cache") != "HIT" {
		t.Fatalf("conditional: code=%d xcache=%q", rec.Code, rec.Header().Get("X-Cache"))
	}
	if origin.hits.Load() != 1 {
		t.Fatalf("origin hits after conditional = %d, want 1", origin.hits.Load())
	}
}

func TestCacheabilityRules(t *testing.T) {
	origin := newOrigin()
	origin.bodies["/plain"] = "plain"
	origin.bodies["/private"] = "secret"
	origin.cc["/private"] = "private, max-age=3600"
	origin.bodies["/nostore"] = "nope"
	origin.cc["/nostore"] = "public, no-store"
	origin.bodies["/versioned"] = "immutable"
	// /versioned has no Cache-Control; ?versionId= makes it cacheable.
	h := New(Config{Origin: origin})

	for _, path := range []string{"/plain", "/private", "/nostore"} {
		for i := 0; i < 2; i++ {
			rec, _ := get(t, h, "http://cdn.example"+path, nil)
			if rec.Header().Get("X-Cache") != "MISS" {
				t.Fatalf("%s request %d: X-Cache=%q, want MISS", path, i, rec.Header().Get("X-Cache"))
			}
		}
	}
	if origin.hits.Load() != 6 {
		t.Fatalf("origin hits = %d, want 6", origin.hits.Load())
	}
	rec, _ := get(t, h, "http://cdn.example/versioned?versionId=abc123", nil)
	if rec.Header().Get("X-Cache") != "MISS" {
		t.Fatal("versioned first must MISS")
	}
	rec, body := get(t, h, "http://cdn.example/versioned?versionId=abc123", nil)
	if rec.Header().Get("X-Cache") != "HIT" || body != "immutable" {
		t.Fatalf("versioned second: X-Cache=%q body=%q", rec.Header().Get("X-Cache"), body)
	}
	// Non-GET is never cached.
	req := httptest.NewRequest(http.MethodPost, "http://cdn.example/versioned?versionId=abc123", strings.NewReader("x"))
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req)
	if rec2.Header().Get("X-Cache") != "MISS" {
		t.Fatal("POST must be MISS")
	}
}

func TestRevalidation(t *testing.T) {
	origin := newOrigin()
	origin.bodies["/doc"] = "version one"
	origin.etags["/doc"] = `"e1"`
	origin.cc["/doc"] = "public, max-age=3600"
	// Short TTL caps freshness, forcing revalidation quickly.
	h := New(Config{Origin: origin, TTL: 30 * time.Millisecond})

	_, body := get(t, h, "http://cdn.example/doc", nil)
	if body != "version one" {
		t.Fatalf("body %q", body)
	}
	time.Sleep(60 * time.Millisecond)
	// Stale -> revalidate -> origin 304 -> HIT, body unchanged.
	rec, body := get(t, h, "http://cdn.example/doc", nil)
	if rec.Header().Get("X-Cache") != "HIT" || body != "version one" {
		t.Fatalf("revalidate 304: X-Cache=%q body=%q", rec.Header().Get("X-Cache"), body)
	}
	if origin.hits.Load() != 2 {
		t.Fatalf("origin hits = %d, want 2", origin.hits.Load())
	}
	// Change origin content + ETag; next revalidation fetches new body.
	origin.mu.Lock()
	origin.bodies["/doc"] = "version two"
	origin.etags["/doc"] = `"e2"`
	origin.mu.Unlock()
	time.Sleep(60 * time.Millisecond)
	rec, body = get(t, h, "http://cdn.example/doc", nil)
	if rec.Header().Get("X-Cache") != "MISS" || body != "version two" {
		t.Fatalf("revalidate changed: X-Cache=%q body=%q", rec.Header().Get("X-Cache"), body)
	}
	if origin.hits.Load() != 3 {
		t.Fatalf("origin hits = %d, want 3", origin.hits.Load())
	}
}

func TestRangeFromCache(t *testing.T) {
	origin := newOrigin()
	origin.bodies["/file"] = "0123456789abcdef"
	origin.etags["/file"] = `"f1"`
	origin.cc["/file"] = "public, max-age=3600"
	h := New(Config{Origin: origin})

	// Range on a cold cache fetches the full object once.
	rec, body := get(t, h, "http://cdn.example/file", map[string]string{"Range": "bytes=4-7"})
	if rec.Code != http.StatusPartialContent || body != "4567" ||
		rec.Header().Get("Content-Range") != "bytes 4-7/16" || rec.Header().Get("X-Cache") != "MISS" {
		t.Fatalf("cold range: code=%d body=%q cr=%q xcache=%q", rec.Code, body,
			rec.Header().Get("Content-Range"), rec.Header().Get("X-Cache"))
	}
	// Ranges from cache: open-ended, suffix, multi-range, unsatisfiable.
	rec, body = get(t, h, "http://cdn.example/file", map[string]string{"Range": "bytes=10-"})
	if rec.Code != 206 || body != "abcdef" || rec.Header().Get("X-Cache") != "HIT" {
		t.Fatalf("open range: code=%d body=%q xcache=%q", rec.Code, body, rec.Header().Get("X-Cache"))
	}
	rec, body = get(t, h, "http://cdn.example/file", map[string]string{"Range": "bytes=-4"})
	if rec.Code != 206 || body != "cdef" || rec.Header().Get("Content-Range") != "bytes 12-15/16" {
		t.Fatalf("suffix range: code=%d body=%q cr=%q", rec.Code, body, rec.Header().Get("Content-Range"))
	}
	rec, body = get(t, h, "http://cdn.example/file", map[string]string{"Range": "bytes=0-1,14-15"})
	if rec.Code != 206 || !strings.Contains(rec.Header().Get("Content-Type"), "multipart/byteranges") ||
		!strings.Contains(body, "01") || !strings.Contains(body, "ef") {
		t.Fatalf("multi range: code=%d ct=%q body=%q", rec.Code, rec.Header().Get("Content-Type"), body)
	}
	rec, _ = get(t, h, "http://cdn.example/file", map[string]string{"Range": "bytes=100-200"})
	if rec.Code != http.StatusRequestedRangeNotSatisfiable || rec.Header().Get("Content-Range") != "bytes */16" {
		t.Fatalf("unsatisfiable: code=%d cr=%q", rec.Code, rec.Header().Get("Content-Range"))
	}
	if origin.hits.Load() != 1 {
		t.Fatalf("origin hits = %d, want 1 (all ranges from cache)", origin.hits.Load())
	}
}

func TestLRUEvictionByBytes(t *testing.T) {
	origin := newOrigin()
	for _, p := range []string{"/a", "/b", "/c"} {
		origin.bodies[p] = strings.Repeat(p[1:], 600) // 600 bytes each
		origin.cc[p] = "public, max-age=3600"
	}
	// Budget fits two 600-byte objects, not three.
	h := New(Config{Origin: origin, MaxBytes: 1200})

	get(t, h, "http://cdn.example/a", nil) // cache: a
	get(t, h, "http://cdn.example/b", nil) // cache: b,a
	rec, _ := get(t, h, "http://cdn.example/a", nil)
	if rec.Header().Get("X-Cache") != "HIT" {
		t.Fatal("a must HIT")
	} // cache order now: a,b (b is LRU)
	get(t, h, "http://cdn.example/c", nil) // evicts b
	if origin.hits.Load() != 3 {
		t.Fatalf("origin hits = %d, want 3", origin.hits.Load())
	}
	rec, _ = get(t, h, "http://cdn.example/a", nil)
	if rec.Header().Get("X-Cache") != "HIT" {
		t.Fatal("a must still HIT after eviction of b")
	}
	rec, _ = get(t, h, "http://cdn.example/c", nil)
	if rec.Header().Get("X-Cache") != "HIT" {
		t.Fatal("c must HIT")
	}
	rec, _ = get(t, h, "http://cdn.example/b", nil)
	if rec.Header().Get("X-Cache") != "MISS" {
		t.Fatal("b was evicted, must MISS")
	}
}

func TestOversizedObjectNotCached(t *testing.T) {
	origin := newOrigin()
	origin.bodies["/big"] = strings.Repeat("x", 5000)
	origin.cc["/big"] = "public, max-age=3600"
	h := New(Config{Origin: origin, MaxBytes: 1000})

	for i := 0; i < 2; i++ {
		rec, body := get(t, h, "http://cdn.example/big", nil)
		if rec.Code != 200 || len(body) != 5000 || rec.Header().Get("X-Cache") != "MISS" {
			t.Fatalf("big %d: code=%d len=%d xcache=%q", i, rec.Code, len(body), rec.Header().Get("X-Cache"))
		}
	}
	if origin.hits.Load() != 2 {
		t.Fatalf("origin hits = %d, want 2", origin.hits.Load())
	}
	// Range of an oversized object is still served correctly.
	rec, body := get(t, h, "http://cdn.example/big", map[string]string{"Range": "bytes=100-199"})
	if rec.Code != 206 || len(body) != 100 || rec.Header().Get("Content-Range") != "bytes 100-199/5000" {
		t.Fatalf("big range: code=%d len=%d cr=%q", rec.Code, len(body), rec.Header().Get("Content-Range"))
	}
}

func TestRequestCoalescing(t *testing.T) {
	origin := newOrigin()
	origin.bodies["/hot"] = strings.Repeat("hot!", 1024)
	origin.cc["/hot"] = "public, max-age=3600"
	origin.delay = 80 * time.Millisecond
	h := New(Config{Origin: origin})

	const n = 32
	var wg sync.WaitGroup
	errs := make(chan string, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodGet, "http://cdn.example/hot", nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != 200 || rec.Body.Len() != 4096 {
				errs <- fmt.Sprintf("code=%d len=%d", rec.Code, rec.Body.Len())
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
	if origin.hits.Load() != 1 {
		t.Fatalf("origin hits = %d, want 1 (coalesced)", origin.hits.Load())
	}
}

func TestHeadFromCache(t *testing.T) {
	origin := newOrigin()
	origin.bodies["/h"] = "head-body"
	origin.cc["/h"] = "public, max-age=3600"
	h := New(Config{Origin: origin})
	get(t, h, "http://cdn.example/h", nil)

	req := httptest.NewRequest(http.MethodHead, "http://cdn.example/h", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || rec.Body.Len() != 0 || rec.Header().Get("X-Cache") != "HIT" ||
		rec.Header().Get("Content-Length") != "9" {
		t.Fatalf("HEAD: code=%d len=%d xcache=%q cl=%q", rec.Code, rec.Body.Len(),
			rec.Header().Get("X-Cache"), rec.Header().Get("Content-Length"))
	}
	if origin.hits.Load() != 1 {
		t.Fatalf("origin hits = %d, want 1", origin.hits.Load())
	}
}

func BenchmarkCacheHit64KB(b *testing.B) {
	origin := newOrigin()
	origin.bodies["/obj"] = strings.Repeat("x", 64<<10)
	origin.cc["/obj"] = "public, max-age=3600"
	h := New(Config{Origin: origin})
	req := httptest.NewRequest(http.MethodGet, "http://cdn.example/obj", nil)
	h.ServeHTTP(httptest.NewRecorder(), req) // warm

	b.SetBytes(64 << 10)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != 200 {
			b.Fatalf("code %d", rec.Code)
		}
	}
}

func BenchmarkCacheHit1KB(b *testing.B) {
	origin := newOrigin()
	origin.bodies["/obj"] = strings.Repeat("x", 1<<10)
	origin.cc["/obj"] = "public, max-age=3600"
	h := New(Config{Origin: origin})
	req := httptest.NewRequest(http.MethodGet, "http://cdn.example/obj", nil)
	h.ServeHTTP(httptest.NewRecorder(), req)

	b.SetBytes(1 << 10)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != 200 {
			b.Fatalf("code %d", rec.Code)
		}
	}
}

func BenchmarkCacheMiss1KB(b *testing.B) {
	origin := newOrigin()
	origin.bodies["/obj"] = strings.Repeat("x", 1<<10)
	origin.cc["/obj"] = "public, max-age=3600"
	h := New(Config{Origin: origin})

	b.SetBytes(1 << 10)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Unique URL each time: always a miss + store.
		req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("http://cdn.example/obj?i=%d", i), nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != 200 {
			b.Fatalf("code %d", rec.Code)
		}
	}
}
