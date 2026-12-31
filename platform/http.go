package platform

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/objectstore"
)

// Handler returns the HTTP JSON API plus website hosting:
//
//	PUT    /kv/<ns>/<key>?ttl=<seconds>     raw body -> {"ok":true}
//	GET    /kv/<ns>/<key>                   -> {"ns","key","value_base64"}
//	DELETE /kv/<ns>/<key>
//	POST   /kv/<ns>/<key>/incr              {"delta":n} -> {"value":n}
//	POST   /queue/<queue>                   raw body -> {"id"}
//	GET    /queue/<queue>?visibility=<s>    -> {"id","body_base64"} (404 if empty)
//	POST   /queue/<queue>/<id>/ack|nack
//	GET    /queue/<queue>/dlq               -> {"messages":[base64,...]}
//	PUT    /cache/<key>?ttl=<seconds>       raw body
//	GET    /cache/<key>                     -> {"key","value_base64"} (404 miss)
//	DELETE /cache/<key>
//	PUT    /secrets/<name>                  raw body -> {"name","version"}
//	GET    /secrets/<name>?version=<n>      -> {"name","version","value_base64"}
//	GET    /site/<bucket>/<key...>          object bytes; "/" or a directory
//	                                        key serves index.html, missing
//	                                        keys serve error.html with 404
//	GET    /healthz
//
// Handler has NO authentication. Do not expose it directly to the internet:
// put it behind a gateway, or wrap it with WithToken.
func (p *Platform) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})
	mux.HandleFunc("/kv/", p.handleKV)
	mux.HandleFunc("/queue/", p.handleQueue)
	mux.HandleFunc("/cache/", p.handleCache)
	mux.HandleFunc("/secrets/", p.handleSecrets)
	mux.HandleFunc("/site/", p.handleSite)
	return mux
}

// WithToken wraps Handler requiring "Authorization: Bearer <token>" for the
// service APIs. /site/ and /healthz stay public (website hosting).
func (p *Platform) WithToken(token string) http.Handler {
	inner := p.Handler()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/site/") || r.URL.Path == "/healthz" {
			inner.ServeHTTP(w, r)
			return
		}
		if token == "" || r.Header.Get("Authorization") != "Bearer "+token {
			writeErr(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		inner.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{"error": msg})
}

// fail maps platform errors to HTTP statuses.
func fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrNotFound), errors.Is(err, ErrEmpty):
		writeErr(w, http.StatusNotFound, err.Error())
	case errors.Is(err, ErrTooLarge):
		writeErr(w, http.StatusRequestEntityTooLarge, err.Error())
	default:
		writeErr(w, http.StatusInternalServerError, err.Error())
	}
}

func readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxValueBytes+1))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return nil, false
	}
	if len(body) > maxValueBytes {
		writeErr(w, http.StatusRequestEntityTooLarge, ErrTooLarge.Error())
		return nil, false
	}
	// Accept both raw bodies and the JSON shape GET returns
	// ({"value_base64": "..."} / {"body_base64": "..."}), so a GET response
	// can be PUT back without double-encoding.
	if strings.Contains(r.Header.Get("Content-Type"), "application/json") {
		var req struct {
			ValueBase64 string `json:"value_base64"`
			BodyBase64  string `json:"body_base64"`
		}
		if err := json.Unmarshal(body, &req); err == nil && (req.ValueBase64 != "" || req.BodyBase64 != "") {
			enc := req.ValueBase64
			if enc == "" {
				enc = req.BodyBase64
			}
			decoded, err := base64.StdEncoding.DecodeString(enc)
			if err != nil {
				writeErr(w, http.StatusBadRequest, "invalid base64 value")
				return nil, false
			}
			return decoded, true
		}
	}
	return body, true
}

func ttlParam(r *http.Request) time.Duration {
	if s := r.URL.Query().Get("ttl"); s != "" {
		if n, err := strconv.ParseFloat(s, 64); err == nil && n > 0 {
			return time.Duration(n * float64(time.Second))
		}
	}
	return 0
}

// split2 splits "a/b/c" into "a" and "b/c".
func split2(s string) (string, string, bool) {
	i := strings.IndexByte(s, '/')
	if i <= 0 || i == len(s)-1 {
		return "", "", false
	}
	return s[:i], s[i+1:], true
}

func (p *Platform) handleKV(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/kv/")
	ns, key, ok := split2(rest)
	if !ok {
		if q := r.URL.Query(); r.Method == http.MethodGet && q.Has("watch") && rest != "" && !strings.Contains(rest, "/") {
			p.watchKV(w, r, rest, q.Get("watch"))
			return
		}
		writeErr(w, http.StatusBadRequest, "want /kv/<ns>/<key>")
		return
	}
	ctx := r.Context()
	switch {
	case r.Method == http.MethodPut:
		body, ok := readBody(w, r)
		if !ok {
			return
		}
		if err := p.KVSet(ctx, ns, key, body, ttlParam(r)); err != nil {
			fail(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	case r.Method == http.MethodGet:
		val, err := p.KVGet(ctx, ns, key)
		if err != nil {
			fail(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ns": ns, "key": key,
			"value_base64": base64.StdEncoding.EncodeToString(val),
		})
	case r.Method == http.MethodDelete:
		if err := p.KVDelete(ctx, ns, key); err != nil {
			fail(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	case r.Method == http.MethodPost && strings.HasSuffix(key, "/incr"):
		var req struct {
			Delta int64 `json:"delta"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		v, err := p.KVIncr(ctx, ns, strings.TrimSuffix(key, "/incr"), req.Delta)
		if err != nil {
			fail(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"value": v})
	default:
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

// watchKV streams changes to the namespace's keys that match the glob pattern
// as server-sent events: GET /kv/<ns>?watch=<pattern>.
func (p *Platform) watchKV(w http.ResponseWriter, r *http.Request, ns, pattern string) {
	if pattern == "" {
		pattern = "*"
	}
	sub := p.kv.Watch(globQuote(ns) + "\x00" + pattern)
	defer sub.Close()
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{}) // the stream outlives the server's timeout
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	if err := rc.Flush(); err != nil {
		return
	}
	for {
		select {
		case <-r.Context().Done():
			return
		case e, ok := <-sub.C:
			if !ok {
				return
			}
			data, err := json.Marshal(map[string]string{"op": e.Op, "key": strings.TrimPrefix(e.Key, ns+"\x00")})
			if err != nil {
				return
			}
			if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil || rc.Flush() != nil {
				return
			}
		}
	}
}

// globQuote makes s match itself literally in a key pattern.
func globQuote(s string) string {
	var b strings.Builder
	for _, c := range []byte(s) {
		if strings.IndexByte(`*?[]\`, c) >= 0 {
			b.WriteByte('\\')
		}
		b.WriteByte(c)
	}
	return b.String()
}

func (p *Platform) handleQueue(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/queue/")
	ctx := r.Context()
	// /queue/<q> and /queue/<q>/dlq and /queue/<q>/<id>/ack|nack
	parts := strings.Split(rest, "/")
	if len(parts) == 0 || parts[0] == "" {
		writeErr(w, http.StatusBadRequest, "want /queue/<queue>")
		return
	}
	queue := parts[0]
	switch {
	case len(parts) == 1 && r.Method == http.MethodPost:
		body, ok := readBody(w, r)
		if !ok {
			return
		}
		id, err := p.Enqueue(ctx, queue, body)
		if err != nil {
			fail(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, map[string]any{"id": id})
	case len(parts) == 1 && r.Method == http.MethodGet:
		vis := 30 * time.Second
		if s := r.URL.Query().Get("visibility"); s != "" {
			if n, err := strconv.ParseFloat(s, 64); err == nil && n > 0 {
				vis = time.Duration(n * float64(time.Second))
			}
		}
		id, body, err := p.Dequeue(ctx, queue, vis)
		if err != nil {
			fail(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"id": id, "body_base64": base64.StdEncoding.EncodeToString(body),
		})
	case len(parts) == 2 && parts[1] == "dlq" && r.Method == http.MethodGet:
		msgs, err := p.DeadLetters(ctx, queue)
		if err != nil {
			fail(w, err)
			return
		}
		enc := make([]string, len(msgs))
		for i, m := range msgs {
			enc[i] = base64.StdEncoding.EncodeToString(m)
		}
		writeJSON(w, http.StatusOK, map[string]any{"messages": enc})
	case len(parts) == 3 && r.Method == http.MethodPost && (parts[2] == "ack" || parts[2] == "nack"):
		var err error
		if parts[2] == "ack" {
			err = p.Ack(ctx, queue, parts[1])
		} else {
			err = p.Nack(ctx, queue, parts[1])
		}
		if err != nil {
			fail(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	default:
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (p *Platform) handleCache(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/cache/")
	if key == "" {
		writeErr(w, http.StatusBadRequest, "want /cache/<key>")
		return
	}
	switch r.Method {
	case http.MethodPut:
		body, ok := readBody(w, r)
		if !ok {
			return
		}
		p.CacheSet(key, body, ttlParam(r))
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	case http.MethodGet:
		val, ok := p.CacheGet(key)
		if !ok {
			writeErr(w, http.StatusNotFound, ErrNotFound.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"key": key, "value_base64": base64.StdEncoding.EncodeToString(val),
		})
	case http.MethodDelete:
		p.CacheDelete(key)
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	default:
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (p *Platform) handleSecrets(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/secrets/")
	if name == "" {
		writeErr(w, http.StatusBadRequest, "want /secrets/<name>")
		return
	}
	ctx := r.Context()
	switch r.Method {
	case http.MethodPut:
		body, ok := readBody(w, r)
		if !ok {
			return
		}
		version, err := p.SecretSet(ctx, name, body)
		if err != nil {
			fail(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"name": name, "version": version})
	case http.MethodGet:
		version, _ := strconv.Atoi(r.URL.Query().Get("version"))
		val, err := p.SecretGet(ctx, name, version)
		if err != nil {
			fail(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"name": name, "version": version,
			"value_base64": base64.StdEncoding.EncodeToString(val),
		})
	default:
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

// handleSite serves website objects: /site/<bucket>/<key...>. A trailing
// slash (or empty key) serves index.html under that prefix; a missing key
// falls back to <key>/index.html, then error.html with status 404.
func (p *Platform) handleSite(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if p.store == nil {
		writeErr(w, http.StatusServiceUnavailable, "no object store configured")
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, "/site/")
	bucket, key, _ := strings.Cut(rest, "/")
	if bucket == "" {
		writeErr(w, http.StatusBadRequest, "want /site/<bucket>/<key>")
		return
	}
	if key == "" || strings.HasSuffix(key, "/") {
		key += "index.html"
	}
	if p.serveObject(w, r, bucket, key, http.StatusOK) {
		return
	}
	// Directory without trailing slash: try <key>/index.html.
	if !strings.HasSuffix(key, ".html") && p.serveObject(w, r, bucket, key+"/index.html", http.StatusOK) {
		return
	}
	if p.serveObject(w, r, bucket, "error.html", http.StatusNotFound) {
		return
	}
	writeErr(w, http.StatusNotFound, "not found")
}

// serveObject streams one object with ETag, content type and Range support.
// Returns false only if the object does not exist.
func (p *Platform) serveObject(w http.ResponseWriter, r *http.Request, bucket, key string, status int) bool {
	offset, length := int64(0), int64(-1)
	ranged := false
	if h := r.Header.Get("Range"); h != "" && status == http.StatusOK {
		if o, l, ok := parseRange(h); ok {
			offset, length, ranged = o, l, true
		}
	}
	obj, rc, err := p.store.GetObject(r.Context(), bucket, key, "", offset, length)
	if err != nil {
		if errors.Is(err, objectstore.ErrNoSuchKey) || errors.Is(err, objectstore.ErrNoSuchBucket) {
			return false
		}
		fail(w, err)
		return true
	}
	defer rc.Close()

	ct := obj.ContentType
	if ct == "" {
		ct = mime.TypeByExtension(path.Ext(key))
	}
	if ct == "" {
		ct = "application/octet-stream"
	}
	h := w.Header()
	h.Set("Content-Type", ct)
	if obj.ETag != "" {
		etag := `"` + obj.ETag + `"`
		h.Set("ETag", etag)
		if r.Header.Get("If-None-Match") == etag && status == http.StatusOK {
			w.WriteHeader(http.StatusNotModified)
			return true
		}
	}
	h.Set("Accept-Ranges", "bytes")
	h.Set("Cache-Control", "public, max-age=60")
	if ranged {
		end := offset + length - 1
		if length < 0 || end >= obj.Size {
			end = obj.Size - 1
		}
		h.Set("Content-Range", "bytes "+strconv.FormatInt(offset, 10)+"-"+
			strconv.FormatInt(end, 10)+"/"+strconv.FormatInt(obj.Size, 10))
		h.Set("Content-Length", strconv.FormatInt(end-offset+1, 10))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		h.Set("Content-Length", strconv.FormatInt(obj.Size, 10))
		w.WriteHeader(status)
	}
	if r.Method != http.MethodHead {
		_, _ = io.Copy(w, rc)
	}
	return true
}

// parseRange parses a single "bytes=start-end" / "bytes=start-" range.
// Suffix ranges are not supported (full object is served instead).
func parseRange(h string) (offset, length int64, ok bool) {
	s, found := strings.CutPrefix(h, "bytes=")
	if !found || strings.Contains(s, ",") {
		return 0, -1, false
	}
	start, end, found := strings.Cut(s, "-")
	if !found || start == "" {
		return 0, -1, false
	}
	offset, err := strconv.ParseInt(start, 10, 64)
	if err != nil || offset < 0 {
		return 0, -1, false
	}
	if end == "" {
		return offset, -1, true
	}
	e, err := strconv.ParseInt(end, 10, 64)
	if err != nil || e < offset {
		return 0, -1, false
	}
	return offset, e - offset + 1, true
}
