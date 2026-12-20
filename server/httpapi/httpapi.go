// Package httpapi exposes cQlite over HTTP/JSON.
//
//	POST /query  {"sql":"SELECT ...","args":[1,"x"]}  -> {"columns":[...],"rows":[[...]]}
//	POST /exec   {"sql":"INSERT ...","args":[...]}    -> {"rows_affected":1,"last_insert_id":1}
//	GET  /health                                       -> {"status":"ok"}
//	GET  /stats                                        -> {"tables":N,"transactions":N,...}
//
// Errors use {"error":{"code":"...","message":"..."}}. When Token is set,
// all endpoints except /health require "Authorization: Bearer <token>".
// Blob arguments can be passed as {"$blob":"<base64>"}; blob results are
// returned as base64 strings (encoding/json's []byte encoding).
package httpapi

import (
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
	"strings"
	"time"

	cqlite "github.com/oarkflow/cqlite"
)

const DefaultMaxBodyBytes = 1 << 20

type Server struct {
	DB           *cqlite.DB
	Addr         string
	Token        string
	TLSConfig    *tls.Config
	MaxBodyBytes int64         // 0 = DefaultMaxBodyBytes
	QueryTimeout time.Duration // 0 = no timeout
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
	mux.HandleFunc("/stats", s.auth(s.handleStats))
	mux.HandleFunc("/query", s.auth(s.handleQuery))
	mux.HandleFunc("/exec", s.auth(s.handleExec))
	return mux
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

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]any{"code": code, "message": msg},
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "GET required")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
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
	SQL  string `json:"sql"`
	Args []any  `json:"args"`
}

func (s *Server) decodeRequest(w http.ResponseWriter, r *http.Request) (string, []any, bool) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required")
		return "", nil, false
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
			return "", nil, false
		}
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error())
		return "", nil, false
	}
	if strings.TrimSpace(req.SQL) == "" {
		writeError(w, http.StatusBadRequest, "bad_request", "sql is required")
		return "", nil, false
	}
	args := make([]any, 0, len(req.Args))
	for _, a := range req.Args {
		v, err := convertArg(a)
		if err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", err.Error())
			return "", nil, false
		}
		args = append(args, v)
	}
	return req.SQL, args, true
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
		return nil, errors.New("object arguments are not supported (use {\"$blob\":\"...\"} for blobs)")
	default:
		return nil, fmt.Errorf("unsupported argument type %T", a)
	}
}

func (s *Server) ctx(r *http.Request) (context.Context, context.CancelFunc) {
	if s.QueryTimeout > 0 {
		return context.WithTimeout(r.Context(), s.QueryTimeout)
	}
	return r.Context(), func() {}
}

func (s *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
	sql, args, ok := s.decodeRequest(w, r)
	if !ok {
		return
	}
	ctx, cancel := s.ctx(r)
	defer cancel()
	rows, err := s.DB.Query(ctx, sql, args...)
	if err != nil {
		writeError(w, http.StatusBadRequest, "sql_error", err.Error())
		return
	}
	out := [][]any{}
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		out = append(out, append([]any(nil), row...))
	}
	cols := rows.Columns
	if cols == nil {
		cols = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"columns": cols, "rows": out})
}

func (s *Server) handleExec(w http.ResponseWriter, r *http.Request) {
	sql, args, ok := s.decodeRequest(w, r)
	if !ok {
		return
	}
	ctx, cancel := s.ctx(r)
	defer cancel()
	res, err := s.DB.Exec(ctx, sql, args...)
	if err != nil {
		writeError(w, http.StatusBadRequest, "sql_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"rows_affected":  res.RowsAffected,
		"last_insert_id": res.LastInsertID,
	})
}
