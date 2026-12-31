// Package httpapi exposes cQlite over HTTP/JSON.
//
//	POST /query  {"sql":"SELECT ...","args":[1,"x"]}  -> {"columns":[...],"rows":[[...]]}
//	POST /exec   {"sql":"INSERT ...","args":[...]}    -> {"rows_affected":1,"last_insert_id":1}
//	POST /sambandha {"statement":"SELECT ...","params":{"n":1},"args":[...],"atomic":false}
//	                                                   -> {"rows":[{...}],"columns":[...],"plan":"","affected":0}
//	                 (needs a Sambandha database; {"command":"verify|stats|kinds|adopted"} too)
//	POST /subscribe {"sql":"SELECT ...","args":[...],"key":["id"]}
//	                                                   -> text/event-stream of live-query events
//	Modern layer (see modern.go): /events/*, /log, /sync/*, /asof, /history,
//	/workflows/*, /jobs, /advisor and, with an admin token, /admin/*.
//	GET  /health                                       -> {"status":"ok"}
//	GET  /stats                                        -> {"tables":N,"transactions":N,...}
//
// Errors use {"error":{"code":"...","message":"..."}}. When Token is set,
// all endpoints except /health require "Authorization: Bearer <token>".
// A named parameter is an argument {"$named":"name","value":...} (it binds :name).
// Blob arguments can be passed as {"$blob":"<base64>"}; blob results are
// returned as base64 strings (encoding/json's []byte encoding).
package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/sambandha"
)

const DefaultMaxBodyBytes = 1 << 20

type Server struct {
	DB    *cqlite.DB
	Addr  string
	Token string
	// SessionTokens are bearer tokens accepted alongside Token. They are
	// authenticated here and mapped to policy sessions by SessionResolver.
	SessionTokens []string
	// VerifyToken, when set, accepts further bearer tokens (signed login
	// tokens, say). Like SessionTokens they need a SessionResolver, and are
	// refused without one.
	VerifyToken  func(token string) bool
	TLSConfig    *tls.Config
	MaxBodyBytes int64         // 0 = DefaultMaxBodyBytes
	QueryTimeout time.Duration // 0 = no timeout
	// MaxConcurrentRequests bounds requests executing through this handler.
	// Zero leaves concurrency unbounded. Streaming subscriptions occupy one slot.
	MaxConcurrentRequests int
	// AdminToken guards the /admin/ endpoints (policies, masks, branches, jobs,
	// change logs, history, views). Empty disables them. A request that
	// carries it is trusted: it bypasses sessions.
	AdminToken string
	// SessionResolver, when set, maps each /query and /exec request to the
	// session whose policies apply (return nil for an unrestricted request).
	// It must derive the session from authenticated facts, never from fields
	// the client controls.
	SessionResolver func(r *http.Request) (*cqlite.SessionConfig, error)
	// Sambandha, when set, serves POST /sambandha (see sambandha.go). It should be
	// opened with AttachSource(DB). Sambandha has no row policies, so when
	// SessionResolver restricts requests, only a request carrying AdminToken may use it.
	Sambandha *sambandha.DB
}

func (s *Server) maxBody() int64 {
	if s.MaxBodyBytes > 0 {
		return s.MaxBodyBytes
	}
	return DefaultMaxBodyBytes
}

// Handler returns the API as an http.Handler (usable with httptest or
// mounted into an existing server).
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", s.handleHealth)
	mux.HandleFunc("/stats", s.authAny(s.handleStats))
	mux.HandleFunc("/query", s.authAny(s.handleQuery))
	mux.HandleFunc("/exec", s.authAny(s.handleExec))
	mux.HandleFunc("/subscribe", s.authAny(s.handleSubscribe))
	mux.HandleFunc("/sambandha", s.authAny(s.handleSambandha))
	s.registerModern(mux)
	if s.MaxConcurrentRequests <= 0 {
		return mux
	}
	return limitConcurrent(s.MaxConcurrentRequests, mux)
}

func limitConcurrent(limit int, next http.Handler) http.Handler {
	slots := make(chan struct{}, limit)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			next.ServeHTTP(w, r)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
			next.ServeHTTP(w, r)
		default:
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusServiceUnavailable, "busy", "server is at its concurrent request limit")
		}
	})
}

// ListenAndServe serves until ctx is cancelled, then shuts down gracefully.
func (s *Server) ListenAndServe(ctx context.Context) error {
	if s.DB == nil {
		return errors.New("httpapi: DB is required")
	}
	addr := s.Addr
	if addr == "" {
		addr = "127.0.0.1:7433"
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.Serve(ctx, ln)
}

func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	if s.TLSConfig != nil {
		ln = tls.NewListener(ln, s.TLSConfig)
	}
	srv := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()
	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			return err
		}
		<-errCh
		return nil
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func tokenEqual(want, got string) bool {
	wh := sha256.Sum256([]byte(want))
	gh := sha256.Sum256([]byte(got))
	return subtle.ConstantTimeCompare(wh[:], gh[:]) == 1
}

func (s *Server) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.Token != "" {
			got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !ok || !tokenEqual(s.Token, got) {
				writeError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid bearer token")
				return
			}
		}
		next(w, r)
	}
}

var jsonBufPool = sync.Pool{New: func() any { return new(bytes.Buffer) }}

// writeJSON encodes into a pooled buffer and writes once with a
// Content-Length, instead of a fresh encoder writing chunked pieces.
func writeJSON(w http.ResponseWriter, status int, v any) {
	buf := jsonBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	_ = json.NewEncoder(buf).Encode(v)
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(buf.Len()))
	w.WriteHeader(status)
	_, _ = w.Write(buf.Bytes())
	if buf.Cap() <= 1<<20 {
		jsonBufPool.Put(buf)
	}
}

type errorResponse struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

type queryResponse struct {
	Columns []string `json:"columns"`
	Rows    [][]any  `json:"rows"`
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	var resp errorResponse
	resp.Error.Code, resp.Error.Message = code, msg
	writeJSON(w, status, resp)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "GET required")
		return
	}
	writeJSON(w, http.StatusOK, struct {
		Status string `json:"status"`
	}{"ok"})
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "GET required")
		return
	}
	st := s.DB.Stats()
	writeJSON(w, http.StatusOK, map[string]any{
		"tables":         st.Tables,
		"transactions":   st.Transactions,
		"opened_at":      st.OpenedAt.Format(time.RFC3339),
		"uptime_seconds": int64(time.Since(st.OpenedAt).Seconds()),
	})
}

type sqlRequest struct {
	SQL  string   `json:"sql"`
	Args []any    `json:"args"`
	Key  []string `json:"key,omitempty"` // /subscribe: columns identifying a row
}

func (s *Server) decodeRequest(w http.ResponseWriter, r *http.Request) (string, []any, bool) {
	req, ok := s.decodeSQLRequest(w, r)
	return req.SQL, req.Args, ok
}

func (s *Server) decodeSQLRequest(w http.ResponseWriter, r *http.Request) (sqlRequest, bool) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required")
		return sqlRequest{}, false
	}
	r.Body = http.MaxBytesReader(w, r.Body, s.maxBody())
	dec := json.NewDecoder(r.Body)
	dec.UseNumber()
	dec.DisallowUnknownFields()
	var req sqlRequest
	if err := dec.Decode(&req); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "body_too_large",
				fmt.Sprintf("request body exceeds %d bytes", s.maxBody()))
			return sqlRequest{}, false
		}
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error())
		return sqlRequest{}, false
	}
	if strings.TrimSpace(req.SQL) == "" {
		writeError(w, http.StatusBadRequest, "bad_request", "sql is required")
		return sqlRequest{}, false
	}
	for i, a := range req.Args {
		v, err := convertArg(a)
		if err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", err.Error())
			return sqlRequest{}, false
		}
		req.Args[i] = v
	}
	return req, true
}

// convertArg maps JSON values to SQL values: integral numbers become int64,
// {"$blob":"base64"} becomes []byte.
func convertArg(a any) (any, error) {
	switch x := a.(type) {
	case nil, bool, string:
		return x, nil
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i, nil
		}
		f, err := x.Float64()
		if err != nil {
			return nil, fmt.Errorf("invalid number %q", x.String())
		}
		return f, nil
	case float64:
		if x == math.Trunc(x) && !math.IsInf(x, 0) {
			return int64(x), nil
		}
		return x, nil
	case map[string]any:
		if raw, ok := x["$blob"]; ok && len(x) == 1 {
			s, ok := raw.(string)
			if !ok {
				return nil, errors.New("$blob must be a base64 string")
			}
			return base64.StdEncoding.DecodeString(s)
		}
		if name, ok := x["$named"].(string); ok && len(x) == 2 {
			// {"$named":"age","value":36} binds :age
			v, err := convertArg(x["value"])
			if err != nil {
				return nil, err
			}
			return cqlite.Named(name, v), nil
		}
		return nil, errors.New("object arguments are not supported (use {\"$blob\":\"...\"} for blobs, {\"$named\":\"name\",\"value\":...} for a named parameter)")
	default:
		return nil, fmt.Errorf("unsupported argument type %T", a)
	}
}

func (s *Server) ctx(r *http.Request) (context.Context, context.CancelFunc) {
	if s.QueryTimeout > 0 {
		return context.WithTimeout(r.Context(), s.QueryTimeout)
	}
	return r.Context(), noopCancel
}

func noopCancel() {}

func (s *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
	sql, args, ok := s.decodeRequest(w, r)
	if !ok {
		return
	}
	ctx, cancel := s.ctx(r)
	defer cancel()
	rows, err := s.runQuery(ctx, r, sql, args)
	if err != nil {
		fail(w, err)
		return
	}
	out := rowsSlice(rows)
	cols := rows.Columns
	if cols == nil {
		cols = []string{}
	}
	writeJSON(w, http.StatusOK, queryResponse{Columns: cols, Rows: out})
}

// rowsSlice returns result rows as [][]any without copying values: flat
// rows are disjoint segments of Rows.Flat, so only the slice headers are
// built (one allocation), not a copy per row.
func rowsSlice(rows *cqlite.Rows) [][]any {
	if rows.Width > 0 {
		n := len(rows.Flat) / rows.Width
		out := make([][]any, n)
		for i := range out {
			out[i] = rows.Flat[i*rows.Width : (i+1)*rows.Width : (i+1)*rows.Width]
		}
		return out
	}
	if rows.Values == nil {
		return [][]any{}
	}
	return rows.Values
}

func (s *Server) handleExec(w http.ResponseWriter, r *http.Request) {
	sql, args, ok := s.decodeRequest(w, r)
	if !ok {
		return
	}
	ctx, cancel := s.ctx(r)
	defer cancel()
	res, err := s.runExec(ctx, r, sql, args)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		RowsAffected int64 `json:"rows_affected"`
		LastInsertID int64 `json:"last_insert_id"`
	}{res.RowsAffected, res.LastInsertID})
}

// handleSubscribe streams a live query as server-sent events: one "snapshot"
// event with the current result, then "added", "updated" and "removed" events
// as committed changes alter it. The stream ends when the client disconnects.
func (s *Server) handleSubscribe(w http.ResponseWriter, r *http.Request) {
	if s.SessionResolver != nil && !s.isAdmin(r) {
		writeError(w, http.StatusForbidden, "forbidden", "subscriptions are unavailable to restricted sessions")
		return
	}
	req, ok := s.decodeSQLRequest(w, r)
	if !ok {
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "unsupported", "streaming is not supported by this connection")
		return
	}
	lq, err := s.DB.Live(r.Context(), req.SQL, cqlite.LiveOptions{Key: req.Key}, req.Args...)
	if err != nil {
		writeError(w, http.StatusBadRequest, "sql_error", err.Error())
		return
	}
	defer lq.Close()
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()
	keepalive := time.NewTicker(25 * time.Second)
	defer keepalive.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-keepalive.C:
			fmt.Fprint(w, ": keepalive\n\n")
			flusher.Flush()
		case ev, ok := <-lq.Events():
			if !ok {
				return
			}
			data, err := json.Marshal(ev)
			if err != nil {
				return
			}
			fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", ev.Cursor, ev.Type, data)
			flusher.Flush()
		}
	}
}
