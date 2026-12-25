// Package edgecache is an HTTP reverse-cache handler that sits in front
// of an origin handler (typically the S3 API) and serves repeat GETs
// from a byte-bounded in-RAM LRU cache.
//
// Behaviour:
//   - Only GET (and HEAD, served from a cached GET) responses are cached.
//     Everything else is proxied straight to the origin.
//   - A response is stored only if it is a 200 with Cache-Control
//     containing public, max-age or s-maxage, or the URL is an immutable
//     versioned URL (?versionId=...). no-store, private and Set-Cookie
//     responses are never stored; authorized/cookied requests are stored
//     only for public/s-maxage responses.
//   - The full object is cached; Range requests are served as 206 slices
//     (including multi-range) from the cached body.
//   - Stale entries are revalidated with If-None-Match (ETag) or
//     If-Modified-Since; a 304 refreshes the entry and counts as a HIT.
//   - Concurrent misses for the same URL are coalesced: one origin fetch
//     serves all waiters (singleflight, implemented by hand).
//   - Objects larger than MaxBytes are streamed through uncached.
//   - Every response carries X-Cache: HIT or X-Cache: MISS.
//
// The cache key is host + URL (path and query) + Accept-Encoding, so
// virtual-hosted buckets and presigned URLs never collide.
package edgecache

import (
	"bytes"
	"container/list"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Config configures the cache handler.
type Config struct {
	// Origin is the handler cache misses are fetched from. Required.
	Origin http.Handler
	// MaxBytes bounds total cached body bytes (LRU eviction beyond it).
	// Zero means 64 MiB. Objects larger than MaxBytes are never cached.
	MaxBytes int64
	// TTL caps/defaults freshness: if the origin sends max-age, the
	// smaller of the two wins; if it sends none, TTL applies. Zero
	// means use origin headers, defaulting to 60s (24h for immutable
	// versioned URLs).
	TTL time.Duration
}

const defaultMaxBytes = 64 << 20

type entry struct {
	key       string
	header    http.Header
	body      []byte
	etag      string
	public    bool // Cache-Control public/s-maxage: shareable across auth
	storedAt  time.Time
	expiresAt time.Time
}

type fetchResult struct {
	status       int
	header       http.Header
	body         []byte
	xcache       string
	storedAt     time.Time
	tooLarge     bool // streamed to leader; waiters must proxy themselves
	retry        bool // leader failed/cancelled; waiters should retry
	servedLeader bool
}

type call struct {
	done chan struct{}
	res  *fetchResult
}

type cache struct {
	origin   http.Handler
	maxBytes int64
	ttl      time.Duration

	mu       sync.Mutex
	items    map[string]*list.Element
	lru      *list.List // front = most recently used, Value = *entry
	bytes    int64
	inflight map[string]*call
}

// New returns a caching handler wrapping cfg.Origin.
func New(cfg Config) http.Handler {
	maxBytes := cfg.MaxBytes
	if maxBytes <= 0 {
		maxBytes = defaultMaxBytes
	}
	return &cache{
		origin:   cfg.Origin,
		maxBytes: maxBytes,
		ttl:      cfg.TTL,
		items:    make(map[string]*list.Element),
		lru:      list.New(),
		inflight: make(map[string]*call),
	}
}

func (c *cache) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if c.origin == nil {
		http.Error(w, "edgecache: no origin configured", http.StatusBadGateway)
		return
	}
	if (r.Method != http.MethodGet && r.Method != http.MethodHead) ||
		r.Header.Get("Upgrade") != "" ||
		strings.Contains(r.Header.Get("Accept"), "text/event-stream") ||
		hasDirective(r.Header.Get("Cache-Control"), "no-store") ||
		hasDirective(r.Header.Get("Cache-Control"), "no-cache") {
		c.proxy(w, r)
		return
	}

	key := r.Host + "\x00" + r.URL.RequestURI() + "\x00" + r.Header.Get("Accept-Encoding")
	credentialed := r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != ""

	for attempt := 0; attempt < 4; attempt++ {
		now := time.Now()
		c.mu.Lock()
		var stale *entry
		if el, ok := c.items[key]; ok {
			e := el.Value.(*entry)
			if !credentialed || e.public {
				if now.Before(e.expiresAt) {
					c.lru.MoveToFront(el)
					c.mu.Unlock()
					serveBody(w, r, http.StatusOK, e.header, e.body, "HIT", e.storedAt)
					return
				}
				stale = e
			}
		}
		// Coalesce concurrent misses/revalidations. The call key also
		// separates credentials so one user's fetch never serves another.
		callKey := key + "\x00" + credentialHash(r)
		if cl, ok := c.inflight[callKey]; ok {
			c.mu.Unlock()
			select {
			case <-cl.done:
			case <-r.Context().Done():
				return
			}
			res := cl.res
			if res.retry {
				continue
			}
			if res.tooLarge {
				c.proxy(w, r)
				return
			}
			serveBody(w, r, res.status, res.header, res.body, res.xcache, res.storedAt)
			return
		}
		cl := &call{done: make(chan struct{})}
		c.inflight[callKey] = cl
		c.mu.Unlock()

		res := c.fetch(w, r, key, stale, credentialed)

		c.mu.Lock()
		delete(c.inflight, callKey)
		cl.res = res
		close(cl.done)
		c.mu.Unlock()

		if !res.servedLeader {
			serveBody(w, r, res.status, res.header, res.body, res.xcache, res.storedAt)
		}
		return
	}
	c.proxy(w, r)
}

// fetch performs the origin request for the coalescing leader. It may
// stream directly to w for oversized objects (servedLeader=true).
func (c *cache) fetch(w http.ResponseWriter, r *http.Request, key string, stale *entry, credentialed bool) *fetchResult {
	originReq := r.Clone(r.Context())
	originReq.Method = http.MethodGet
	originReq.Header = r.Header.Clone()
	// We cache the full object and slice ranges ourselves; client
	// conditionals are answered from the cached ETag at serve time.
	for _, h := range []string{"Range", "If-Range", "If-None-Match", "If-Modified-Since", "If-Match", "If-Unmodified-Since"} {
		originReq.Header.Del(h)
	}
	if stale != nil {
		if stale.etag != "" {
			originReq.Header.Set("If-None-Match", stale.etag)
		} else if lm := stale.header.Get("Last-Modified"); lm != "" {
			originReq.Header.Set("If-Modified-Since", lm)
		}
	}

	capture := &captureWriter{
		header:  make(http.Header),
		limit:   c.maxBytes,
		clientW: w,
		clientR: r,
	}
	c.origin.ServeHTTP(capture, originReq)
	if capture.served {
		return &fetchResult{tooLarge: true, servedLeader: true, xcache: "MISS"}
	}
	if r.Context().Err() != nil && capture.status == 0 {
		return &fetchResult{retry: true, xcache: "MISS"}
	}
	status := capture.status
	if status == 0 {
		status = http.StatusOK
	}
	body := capture.buf.Bytes()

	if status == http.StatusNotModified && stale != nil {
		// Revalidated: merge fresh headers, recompute expiry, serve HIT.
		merged := stale.header.Clone()
		for k, vs := range capture.header {
			merged[textproto.CanonicalMIMEHeaderKey(k)] = append([]string(nil), vs...)
		}
		expires, _ := c.expiry(merged, parseCacheControl(merged.Get("Cache-Control")), r)
		c.mu.Lock()
		if el, ok := c.items[key]; ok && el.Value.(*entry) == stale {
			stale.header = merged
			stale.etag = merged.Get("ETag")
			stale.storedAt = time.Now()
			stale.expiresAt = expires
			c.lru.MoveToFront(el)
		}
		c.mu.Unlock()
		return &fetchResult{status: http.StatusOK, header: merged, body: stale.body, xcache: "HIT", storedAt: time.Now()}
	}

	if status != http.StatusOK {
		if (status == http.StatusNotFound || status == http.StatusGone) && stale != nil {
			c.evict(key)
		}
		return &fetchResult{status: status, header: capture.header, body: body, xcache: "MISS", storedAt: time.Now()}
	}

	cc := parseCacheControl(capture.header.Get("Cache-Control"))
	if c.cacheable(capture.header, cc, r, credentialed) && int64(len(body)) <= c.maxBytes {
		expires, public := c.expiry(capture.header, cc, r)
		storedHeader := capture.header.Clone()
		stripStoredHeaders(storedHeader)
		e := &entry{
			key: key, header: storedHeader, body: body,
			etag: storedHeader.Get("ETag"), public: public,
			storedAt: time.Now(), expiresAt: expires,
		}
		c.store(e)
		return &fetchResult{status: status, header: e.header, body: e.body, xcache: "MISS", storedAt: e.storedAt}
	}
	return &fetchResult{status: status, header: capture.header, body: body, xcache: "MISS", storedAt: time.Now()}
}

func (c *cache) cacheable(h http.Header, cc map[string]string, r *http.Request, credentialed bool) bool {
	if h.Get("Set-Cookie") != "" {
		return false
	}
	if _, bad := cc["no-store"]; bad {
		return false
	}
	if _, bad := cc["private"]; bad {
		return false
	}
	// Vary on anything we don't key on makes the entry unsafe to share.
	for _, v := range h.Values("Vary") {
		for _, field := range strings.Split(v, ",") {
			f := strings.TrimSpace(field)
			if f == "*" {
				return false
			}
			if !strings.EqualFold(f, "Accept-Encoding") && f != "" {
				return false
			}
		}
	}
	_, hasPublic := cc["public"]
	_, hasSMaxAge := cc["s-maxage"]
	_, hasMaxAge := cc["max-age"]
	versioned := isVersioned(r)
	if !hasPublic && !hasSMaxAge && !hasMaxAge && !versioned {
		return false
	}
	if credentialed && !hasPublic && !hasSMaxAge {
		return false
	}
	return true
}

// expiry computes the freshness deadline and public-ness from headers.
func (c *cache) expiry(h http.Header, cc map[string]string, r *http.Request) (time.Time, bool) {
	_, hasPublic := cc["public"]
	_, hasSMaxAge := cc["s-maxage"]
	public := hasPublic || hasSMaxAge

	var lifetime time.Duration
	haveLifetime := false
	for _, name := range []string{"s-maxage", "max-age"} {
		if v, ok := cc[name]; ok {
			if secs, err := strconv.Atoi(v); err == nil && secs >= 0 {
				lifetime = time.Duration(secs) * time.Second
				haveLifetime = true
				break
			}
		}
	}
	if !haveLifetime {
		if exp := h.Get("Expires"); exp != "" {
			if t, err := http.ParseTime(exp); err == nil {
				lifetime = time.Until(t)
				if lifetime < 0 {
					lifetime = 0
				}
				haveLifetime = true
			}
		}
	}
	if _, noCache := cc["no-cache"]; noCache {
		// Stored but revalidated on every request.
		return time.Now(), public
	}
	versioned := isVersioned(r)
	_, immutable := cc["immutable"]
	switch {
	case haveLifetime && c.ttl > 0 && c.ttl < lifetime:
		lifetime = c.ttl
	case !haveLifetime && c.ttl > 0:
		lifetime = c.ttl
	case !haveLifetime && (versioned || immutable):
		lifetime = 24 * time.Hour
	case !haveLifetime:
		lifetime = 60 * time.Second
	}
	return time.Now().Add(lifetime), public
}

func (c *cache) store(e *entry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[e.key]; ok {
		old := el.Value.(*entry)
		c.bytes -= int64(len(old.body))
		el.Value = e
		c.lru.MoveToFront(el)
	} else {
		c.items[e.key] = c.lru.PushFront(e)
	}
	c.bytes += int64(len(e.body))
	for c.bytes > c.maxBytes && c.lru.Len() > 1 {
		back := c.lru.Back()
		victim := back.Value.(*entry)
		c.lru.Remove(back)
		delete(c.items, victim.key)
		c.bytes -= int64(len(victim.body))
	}
}

func (c *cache) evict(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		c.bytes -= int64(len(el.Value.(*entry).body))
		c.lru.Remove(el)
		delete(c.items, key)
	}
}

// proxy streams the request to the origin uncached, tagging X-Cache: MISS.
func (c *cache) proxy(w http.ResponseWriter, r *http.Request) {
	c.origin.ServeHTTP(&missWriter{ResponseWriter: w}, r)
}

type missWriter struct {
	http.ResponseWriter
	wrote bool
}

func (m *missWriter) WriteHeader(status int) {
	if !m.wrote {
		m.Header().Set("X-Cache", "MISS")
		m.wrote = true
	}
	m.ResponseWriter.WriteHeader(status)
}

func (m *missWriter) Write(p []byte) (int, error) {
	if !m.wrote {
		m.WriteHeader(http.StatusOK)
	}
	return m.ResponseWriter.Write(p)
}

func (m *missWriter) Flush() {
	if !m.wrote {
		m.WriteHeader(http.StatusOK)
	}
	if f, ok := m.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (m *missWriter) Unwrap() http.ResponseWriter { return m.ResponseWriter }

// captureWriter buffers an origin response up to limit bytes; beyond
// that it switches to streaming directly to the client (slicing the
// requested range if the total size is known).
type captureWriter struct {
	header  http.Header
	status  int
	buf     bytes.Buffer
	limit   int64
	clientW http.ResponseWriter
	clientR *http.Request

	served    bool // streaming passthrough has begun
	skip      int64
	remaining int64 // -1 = unlimited
}

func (cw *captureWriter) Header() http.Header { return cw.header }

func (cw *captureWriter) WriteHeader(status int) {
	if cw.status != 0 {
		return
	}
	cw.status = status
	if cl := cw.header.Get("Content-Length"); cl != "" {
		if n, err := strconv.ParseInt(cl, 10, 64); err == nil && n > cw.limit {
			cw.startPassthrough(n)
		}
	}
}

func (cw *captureWriter) Write(p []byte) (int, error) {
	if cw.status == 0 {
		cw.WriteHeader(http.StatusOK)
	}
	if cw.served {
		cw.writeFiltered(p)
		return len(p), nil
	}
	if int64(cw.buf.Len())+int64(len(p)) > cw.limit {
		cw.startPassthrough(-1)
		buffered := cw.buf.Bytes()
		cw.buf.Reset()
		cw.writeFiltered(buffered)
		cw.writeFiltered(p)
		return len(p), nil
	}
	return cw.buf.Write(p)
}

func (cw *captureWriter) Flush() {
	if cw.served {
		if f, ok := cw.clientW.(http.Flusher); ok {
			f.Flush()
		}
	}
}

func (cw *captureWriter) startPassthrough(total int64) {
	cw.served = true
	cw.skip = 0
	cw.remaining = -1
	dst := cw.clientW.Header()
	for k, vs := range cw.header {
		if isHopByHop(k) || strings.EqualFold(k, "Content-Length") || strings.EqualFold(k, "Content-Range") {
			continue
		}
		dst[textproto.CanonicalMIMEHeaderKey(k)] = append([]string(nil), vs...)
	}
	dst.Set("X-Cache", "MISS")
	status := cw.status
	// Slice the client's range out of the stream when we know the total.
	if status == http.StatusOK && cw.clientR.Method == http.MethodGet && total >= 0 {
		if ranges, ok := parseRanges(cw.clientR.Header.Get("Range"), total); ok && len(ranges) == 1 &&
			ifRangeOK(cw.clientR, cw.header) {
			rg := ranges[0]
			cw.skip = rg.start
			cw.remaining = rg.end - rg.start + 1
			dst.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", rg.start, rg.end, total))
			dst.Set("Content-Length", strconv.FormatInt(cw.remaining, 10))
			dst.Set("Accept-Ranges", "bytes")
			status = http.StatusPartialContent
		} else if total >= 0 {
			dst.Set("Content-Length", strconv.FormatInt(total, 10))
		}
	} else if total >= 0 && cw.clientR.Method != http.MethodHead {
		dst.Set("Content-Length", strconv.FormatInt(total, 10))
	}
	cw.clientW.WriteHeader(status)
}

func (cw *captureWriter) writeFiltered(p []byte) {
	if cw.skip > 0 {
		if int64(len(p)) <= cw.skip {
			cw.skip -= int64(len(p))
			return
		}
		p = p[cw.skip:]
		cw.skip = 0
	}
	if cw.remaining >= 0 {
		if cw.remaining == 0 {
			return
		}
		if int64(len(p)) > cw.remaining {
			p = p[:cw.remaining]
		}
		cw.remaining -= int64(len(p))
	}
	_, _ = cw.clientW.Write(p)
}

// --- Serving a buffered body (hit, coalesced, or uncached miss) ---

func serveBody(w http.ResponseWriter, r *http.Request, status int, header http.Header, body []byte, xcache string, storedAt time.Time) {
	dst := w.Header()
	for k, vs := range header {
		if isHopByHop(k) || strings.EqualFold(k, "Content-Length") || strings.EqualFold(k, "Content-Range") {
			continue
		}
		dst[textproto.CanonicalMIMEHeaderKey(k)] = append([]string(nil), vs...)
	}
	dst.Set("X-Cache", xcache)
	if !storedAt.IsZero() {
		if age := int(time.Since(storedAt).Seconds()); age > 0 {
			dst.Set("Age", strconv.Itoa(age))
		}
	}

	// Client conditional: ETag match on a 200 -> 304.
	if status == http.StatusOK {
		if inm := r.Header.Get("If-None-Match"); inm != "" && etagMatches(inm, header.Get("ETag")) {
			dst.Set("Content-Length", "0")
			w.WriteHeader(http.StatusNotModified)
			return
		}
	}

	if status == http.StatusOK && r.Header.Get("Range") != "" && ifRangeOK(r, header) {
		total := int64(len(body))
		if ranges, ok := parseRanges(r.Header.Get("Range"), total); ok {
			if len(ranges) == 0 {
				dst.Set("Content-Range", fmt.Sprintf("bytes */%d", total))
				dst.Set("Content-Length", "0")
				w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return
			}
			dst.Set("Accept-Ranges", "bytes")
			if len(ranges) == 1 {
				rg := ranges[0]
				slice := body[rg.start : rg.end+1]
				dst.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", rg.start, rg.end, total))
				dst.Set("Content-Length", strconv.Itoa(len(slice)))
				w.WriteHeader(http.StatusPartialContent)
				if r.Method != http.MethodHead {
					_, _ = w.Write(slice)
				}
				return
			}
			// Multi-range: multipart/byteranges.
			var buf bytes.Buffer
			mw := multipart.NewWriter(&buf)
			ct := header.Get("Content-Type")
			for _, rg := range ranges {
				partHeader := make(textproto.MIMEHeader)
				if ct != "" {
					partHeader.Set("Content-Type", ct)
				}
				partHeader.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", rg.start, rg.end, total))
				pw, err := mw.CreatePart(partHeader)
				if err != nil {
					break
				}
				_, _ = pw.Write(body[rg.start : rg.end+1])
			}
			_ = mw.Close()
			dst.Set("Content-Type", "multipart/byteranges; boundary="+mw.Boundary())
			dst.Set("Content-Length", strconv.Itoa(buf.Len()))
			w.WriteHeader(http.StatusPartialContent)
			if r.Method != http.MethodHead {
				_, _ = w.Write(buf.Bytes())
			}
			return
		}
		// Invalid Range syntax: ignore it and serve the full body (RFC 9110).
	}

	if status == http.StatusOK {
		dst.Set("Accept-Ranges", "bytes")
	}
	dst.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	if r.Method != http.MethodHead && len(body) > 0 {
		_, _ = w.Write(body)
	}
}

type byteRange struct{ start, end int64 } // inclusive

// parseRanges parses a Range header against total. ok=false means the
// header is syntactically invalid and must be ignored; ok=true with no
// ranges means unsatisfiable (416).
func parseRanges(header string, total int64) ([]byteRange, bool) {
	if header == "" {
		return nil, false
	}
	unit, rest, found := strings.Cut(header, "=")
	if !found || !strings.EqualFold(strings.TrimSpace(unit), "bytes") {
		return nil, false
	}
	var ranges []byteRange
	for _, part := range strings.Split(rest, ",") {
		part = strings.TrimSpace(part)
		startStr, endStr, found := strings.Cut(part, "-")
		if !found {
			return nil, false
		}
		startStr, endStr = strings.TrimSpace(startStr), strings.TrimSpace(endStr)
		if startStr == "" && endStr == "" {
			return nil, false
		}
		if startStr == "" {
			// Suffix range: last N bytes.
			n, err := strconv.ParseInt(endStr, 10, 64)
			if err != nil || n < 0 {
				return nil, false
			}
			if n == 0 || total == 0 {
				continue
			}
			if n > total {
				n = total
			}
			ranges = append(ranges, byteRange{total - n, total - 1})
			continue
		}
		start, err := strconv.ParseInt(startStr, 10, 64)
		if err != nil || start < 0 {
			return nil, false
		}
		end := total - 1
		if endStr != "" {
			end, err = strconv.ParseInt(endStr, 10, 64)
			if err != nil || end < 0 {
				return nil, false
			}
			if end < start {
				return nil, false
			}
		}
		if start >= total {
			continue // unsatisfiable element
		}
		if end >= total {
			end = total - 1
		}
		ranges = append(ranges, byteRange{start, end})
	}
	return ranges, true
}

func ifRangeOK(r *http.Request, header http.Header) bool {
	ifRange := r.Header.Get("If-Range")
	if ifRange == "" {
		return true
	}
	if strings.HasPrefix(ifRange, "\"") || strings.HasPrefix(ifRange, "W/") {
		// Strong comparison required for If-Range.
		return ifRange == header.Get("ETag")
	}
	// Date form.
	return ifRange == header.Get("Last-Modified")
}

func etagMatches(ifNoneMatch, etag string) bool {
	if etag == "" {
		return false
	}
	for _, candidate := range strings.Split(ifNoneMatch, ",") {
		candidate = strings.TrimSpace(candidate)
		if candidate == "*" {
			return true
		}
		// Weak comparison for If-None-Match.
		if strings.TrimPrefix(candidate, "W/") == strings.TrimPrefix(etag, "W/") {
			return true
		}
	}
	return false
}

func parseCacheControl(v string) map[string]string {
	out := make(map[string]string)
	for _, part := range strings.Split(v, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if name, value, found := strings.Cut(part, "="); found {
			out[strings.ToLower(strings.TrimSpace(name))] = strings.Trim(strings.TrimSpace(value), "\"")
		} else {
			out[strings.ToLower(part)] = ""
		}
	}
	return out
}

func hasDirective(cacheControl, directive string) bool {
	for _, part := range strings.Split(cacheControl, ",") {
		name, _, _ := strings.Cut(strings.TrimSpace(part), "=")
		if strings.EqualFold(strings.TrimSpace(name), directive) {
			return true
		}
	}
	return false
}

// isVersioned reports whether the URL carries a versionId query
// parameter, without fully parsing the query.
func isVersioned(r *http.Request) bool {
	q := r.URL.RawQuery
	for {
		i := strings.Index(q, "versionId=")
		if i < 0 {
			return false
		}
		if (i == 0 || q[i-1] == '&') && i+len("versionId=") < len(q) && q[i+len("versionId=")] != '&' {
			return true
		}
		q = q[i+len("versionId="):]
	}
}

func credentialHash(r *http.Request) string {
	auth := r.Header.Get("Authorization")
	cookie := r.Header.Get("Cookie")
	if auth == "" && cookie == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(auth + "\x00" + cookie))
	return hex.EncodeToString(sum[:8])
}

var hopByHop = map[string]bool{
	"Connection": true, "Keep-Alive": true, "Proxy-Connection": true,
	"Te": true, "Trailer": true, "Transfer-Encoding": true,
	"Upgrade": true, "Proxy-Authenticate": true, "Proxy-Authorization": true,
}

func isHopByHop(k string) bool {
	return hopByHop[textproto.CanonicalMIMEHeaderKey(k)]
}

func stripStoredHeaders(h http.Header) {
	for k := range h {
		if isHopByHop(k) || strings.EqualFold(k, "Set-Cookie") ||
			strings.EqualFold(k, "Content-Length") || strings.EqualFold(k, "Content-Range") {
			delete(h, k)
		}
	}
}
