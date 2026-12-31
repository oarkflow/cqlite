package httpapi

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	cqlite "github.com/oarkflow/cqlite"
)

// HTTP surface of the modern layer.
//
//	Events        POST /events/emit | /events/poll | /events/ack | /events/nack, GET /events/dead
//	Change log    GET /log?after=&limit=&tables=&exclude_origin=, GET|POST /log/cursor
//	Sync          POST /sync/push {self,peer,up_to,entries}, GET /sync/cursor?peer=
//	Temporal      POST /asof {sql,args,at}, GET /history?table=&key=[...]
//	Workflows     POST /workflows/start, GET /workflows/{id}
//	Jobs, advice  GET /jobs, GET /advisor
//	Admin         /admin/... (needs AdminToken): changelog, history, policies, masks,
//	              jobs, views, branches (create, list, query, exec, diff, merge, drop)

func (s *Server) isAdmin(r *http.Request) bool {
	if s.AdminToken == "" {
		return false
	}
	got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return false
	}
	a, b := sha256.Sum256([]byte(s.AdminToken)), sha256.Sum256([]byte(got))
	return subtle.ConstantTimeCompare(a[:], b[:]) == 1
}

// authAny accepts the ordinary token or the admin token.
func (s *Server) authAny(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sessionToken := s.SessionResolver != nil && s.isSessionToken(r) && (r.URL.Path == "/query" || r.URL.Path == "/exec")
		if (s.Token != "" || s.AdminToken != "" || len(s.SessionTokens) > 0 || s.VerifyToken != nil) && !s.isAdmin(r) && !sessionToken {
			got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !ok || s.Token == "" || !tokenEqual(s.Token, got) {
				writeError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid bearer token")
				return
			}
		}
		next(w, r)
	}
}

func (s *Server) isSessionToken(r *http.Request) bool {
	got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || got == "" {
		return false
	}
	valid := 0
	for _, token := range s.SessionTokens {
		valid |= subtle.ConstantTimeCompare([]byte(token), []byte(got))
	}
	return valid == 1 || s.VerifyToken != nil && s.VerifyToken(got)
}

func (s *Server) admin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.AdminToken == "" {
			writeError(w, http.StatusForbidden, "admin_disabled", "admin endpoints are disabled (no AdminToken)")
			return
		}
		if !s.isAdmin(r) {
			writeError(w, http.StatusUnauthorized, "unauthorized", "admin token required")
			return
		}
		next(w, r)
	}
}

// session returns the policy session for a request, or nil when it is unrestricted.
func (s *Server) session(r *http.Request) (*cqlite.Session, error) {
	if s.SessionResolver == nil || s.isAdmin(r) {
		return nil, nil
	}
	cfg, err := s.SessionResolver(r)
	if err != nil {
		return nil, err
	}
	if cfg == nil {
		return nil, nil
	}
	return s.DB.Session(*cfg), nil
}

func (s *Server) runQuery(ctx context.Context, r *http.Request, sql string, args []any) (*cqlite.Rows, error) {
	sess, err := s.session(r)
	if err != nil {
		return nil, err
	}
	if sess != nil {
		return sess.Query(ctx, sql, args...)
	}
	return s.DB.Query(s.trusted(ctx, r), sql, args...)
}

func (s *Server) runExec(ctx context.Context, r *http.Request, sql string, args []any) (cqlite.Result, error) {
	sess, err := s.session(r)
	if err != nil {
		return cqlite.Result{}, err
	}
	if sess != nil {
		return sess.Exec(ctx, sql, args...)
	}
	return s.DB.Exec(s.trusted(ctx, r), sql, args...)
}

func (s *Server) trusted(ctx context.Context, r *http.Request) context.Context {
	if s.SessionResolver == nil || s.isAdmin(r) {
		return cqlite.Trusted(ctx)
	}
	return ctx
}

func readJSON(s *Server, w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, s.maxBody())
	dec := json.NewDecoder(r.Body)
	dec.UseNumber()
	if err := dec.Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error())
		return false
	}
	return true
}

func fail(w http.ResponseWriter, err error) {
	code, status := "sql_error", http.StatusBadRequest
	switch {
	case errors.Is(err, cqlite.ErrPolicyViolation):
		code, status = "policy_violation", http.StatusForbidden
	case errors.Is(err, cqlite.ErrProtectedTable):
		code, status = "protected_table", http.StatusForbidden
	}
	writeError(w, status, code, err.Error())
}

func ok(w http.ResponseWriter, v any) { writeJSON(w, http.StatusOK, v) }

func qint(r *http.Request, name string, def int64) int64 {
	if v := r.URL.Query().Get(name); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return n
		}
	}
	return def
}

func (s *Server) registerModern(mux *http.ServeMux) {
	// Events.
	mux.HandleFunc("POST /events/emit", s.authAny(s.hEmit))
	mux.HandleFunc("POST /events/poll", s.authAny(s.hPoll))
	mux.HandleFunc("POST /events/ack", s.authAny(s.hAck))
	mux.HandleFunc("POST /events/nack", s.authAny(s.hNack))
	mux.HandleFunc("GET /events/dead", s.authAny(s.hDead))
	// Change log and sync.
	mux.HandleFunc("GET /log", s.authAny(s.hLog))
	mux.HandleFunc("GET /log/cursor", s.authAny(s.hCursorGet))
	mux.HandleFunc("POST /log/cursor", s.authAny(s.hCursorSet))
	mux.HandleFunc("POST /sync/push", s.authAny(s.hSyncPush))
	mux.HandleFunc("GET /sync/cursor", s.authAny(s.hSyncCursor))
	// Temporal.
	mux.HandleFunc("POST /asof", s.authAny(s.hAsOf))
	mux.HandleFunc("GET /history", s.authAny(s.hHistory))
	// Workflows, jobs, advisor.
	mux.HandleFunc("POST /workflows/start", s.authAny(s.hWFStart))
	mux.HandleFunc("GET /workflows/{id}", s.authAny(s.hWFStatus))
	mux.HandleFunc("GET /jobs", s.authAny(s.hJobs))
	mux.HandleFunc("GET /advisor", s.authAny(s.hAdvisor))
	// Admin.
	mux.HandleFunc("POST /admin/changelog", s.admin(s.hAdminChangelog))
	mux.HandleFunc("POST /admin/history", s.admin(s.hAdminHistory))
	mux.HandleFunc("POST /admin/policies", s.admin(s.hAdminPolicy))
	mux.HandleFunc("DELETE /admin/policies/{name}", s.admin(s.hAdminPolicyDrop))
	mux.HandleFunc("POST /admin/masks", s.admin(s.hAdminMask))
	mux.HandleFunc("DELETE /admin/masks/{table}/{column}", s.admin(s.hAdminMaskDrop))
	mux.HandleFunc("POST /admin/jobs", s.admin(s.hAdminJob))
	mux.HandleFunc("DELETE /admin/jobs/{name}", s.admin(s.hAdminJobDrop))
	mux.HandleFunc("POST /admin/views/refresh", s.admin(s.hAdminRefresh))
	mux.HandleFunc("POST /admin/views/apply", s.admin(s.hAdminApplyAgg))
	mux.HandleFunc("GET /admin/branches", s.admin(s.hBranchList))
	mux.HandleFunc("POST /admin/branches", s.admin(s.hBranchCreate))
	mux.HandleFunc("POST /admin/branches/{name}/query", s.admin(s.hBranchQuery))
	mux.HandleFunc("POST /admin/branches/{name}/exec", s.admin(s.hBranchExec))
	mux.HandleFunc("GET /admin/branches/{name}/diff", s.admin(s.hBranchDiff))
	mux.HandleFunc("POST /admin/branches/{name}/merge", s.admin(s.hBranchMerge))
	mux.HandleFunc("DELETE /admin/branches/{name}", s.admin(s.hBranchDrop))
}

// ---- events ----

func (s *Server) hEmit(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Topic   string `json:"topic"`
		Key     string `json:"key"`
		Payload any    `json:"payload"`
		At      string `json:"at"`
	}
	if !readJSON(s, w, r, &req) {
		return
	}
	if req.Topic == "" {
		writeError(w, http.StatusBadRequest, "bad_request", "topic is required")
		return
	}
	opts := cqlite.EmitOptions{Key: req.Key}
	if req.At != "" {
		t, err := time.Parse(time.RFC3339, req.At)
		if err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", "at must be RFC 3339")
			return
		}
		opts.At = t
	}
	id, err := s.DB.Emit(cqlite.Trusted(r.Context()), req.Topic, req.Payload, opts)
	if err != nil {
		fail(w, err)
		return
	}
	ok(w, map[string]any{"id": id})
}

func (s *Server) hPoll(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Topic        string `json:"topic"`
		Group        string `json:"group"`
		VisibilityMS int64  `json:"visibility_ms"`
		MaxAttempts  int    `json:"max_attempts"`
	}
	if !readJSON(s, w, r, &req) {
		return
	}
	if req.Topic == "" || req.Group == "" {
		writeError(w, http.StatusBadRequest, "bad_request", "topic and group are required")
		return
	}
	m, err := s.DB.Poll(cqlite.Trusted(r.Context()), req.Topic, req.Group, cqlite.ConsumeOptions{Visibility: time.Duration(req.VisibilityMS) * time.Millisecond, MaxAttempts: req.MaxAttempts})
	if err != nil {
		fail(w, err)
		return
	}
	if m == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	ok(w, m)
}

func (s *Server) hAck(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Group string `json:"group"`
		ID    int64  `json:"id"`
	}
	if !readJSON(s, w, r, &req) {
		return
	}
	if err := s.DB.Ack(cqlite.Trusted(r.Context()), req.Group, req.ID); err != nil {
		fail(w, err)
		return
	}
	ok(w, map[string]any{"acked": req.ID})
}

func (s *Server) hNack(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Group   string `json:"group"`
		ID      int64  `json:"id"`
		Reason  string `json:"reason"`
		DelayMS int64  `json:"delay_ms"`
	}
	if !readJSON(s, w, r, &req) {
		return
	}
	if err := s.DB.Nack(cqlite.Trusted(r.Context()), req.Group, req.ID, req.Reason, time.Duration(req.DelayMS)*time.Millisecond); err != nil {
		fail(w, err)
		return
	}
	ok(w, map[string]any{"nacked": req.ID})
}

func (s *Server) hDead(w http.ResponseWriter, r *http.Request) {
	dl, err := s.DB.DeadLetters(cqlite.Trusted(r.Context()), r.URL.Query().Get("topic"), r.URL.Query().Get("group"))
	if err != nil {
		fail(w, err)
		return
	}
	out := make([]map[string]any, 0, len(dl))
	for _, d := range dl {
		out = append(out, map[string]any{"message": d.Message, "last_error": d.LastError})
	}
	ok(w, map[string]any{"dead_letters": out})
}

// ---- change log & sync ----

func (s *Server) hLog(w http.ResponseWriter, r *http.Request) {
	var tables []string
	if t := r.URL.Query().Get("tables"); t != "" {
		tables = strings.Split(t, ",")
	}
	es, err := s.DB.ReadLog(cqlite.Trusted(r.Context()), qint(r, "after", 0), int(qint(r, "limit", 500)), tables...)
	if err != nil {
		fail(w, err)
		return
	}
	if ex := r.URL.Query().Get("exclude_origin"); ex != "" {
		kept := es[:0]
		for _, e := range es {
			if e.Origin != ex {
				kept = append(kept, e)
			}
		}
		es = kept
	}
	if es == nil {
		es = []cqlite.LogEntry{}
	}
	ok(w, map[string]any{"entries": es})
}

func (s *Server) hCursorGet(w http.ResponseWriter, r *http.Request) {
	pos, err := s.DB.LogCursor(cqlite.Trusted(r.Context()), r.URL.Query().Get("name"))
	if err != nil {
		fail(w, err)
		return
	}
	ok(w, map[string]any{"position": pos})
}

func (s *Server) hCursorSet(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name     string `json:"name"`
		Position int64  `json:"position"`
	}
	if !readJSON(s, w, r, &req) {
		return
	}
	if err := s.DB.SetLogCursor(cqlite.Trusted(r.Context()), req.Name, req.Position); err != nil {
		fail(w, err)
		return
	}
	ok(w, map[string]any{"position": req.Position})
}

func (s *Server) hSyncPush(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Self    string            `json:"self"` // this server's peer name
		Peer    string            `json:"peer"` // the client's name
		UpTo    int64             `json:"up_to"`
		Entries []cqlite.LogEntry `json:"entries"`
	}
	if !readJSON(s, w, r, &req) {
		return
	}
	if req.Self == "" || req.Peer == "" || req.Self == req.Peer {
		writeError(w, http.StatusBadRequest, "bad_request", "self and peer must be distinct, non-empty names")
		return
	}
	res, err := s.DB.ApplyRemote(cqlite.Trusted(r.Context()), req.Self, req.Peer, req.UpTo, req.Entries)
	if err != nil {
		fail(w, err)
		return
	}
	ok(w, map[string]any{"applied": res.Applied, "skipped": res.Skipped})
}

func (s *Server) hSyncCursor(w http.ResponseWriter, r *http.Request) {
	pos, err := s.DB.PeerCursor(cqlite.Trusted(r.Context()), r.URL.Query().Get("peer"))
	if err != nil {
		fail(w, err)
		return
	}
	ok(w, map[string]any{"position": pos})
}

// ---- temporal ----

func (s *Server) hAsOf(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SQL  string `json:"sql"`
		Args []any  `json:"args"`
		At   string `json:"at"`
	}
	if !readJSON(s, w, r, &req) {
		return
	}
	at, err := time.Parse(time.RFC3339Nano, req.At)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "at must be RFC 3339")
		return
	}
	args := req.Args
	for i, a := range args {
		v, err := convertArg(a)
		if err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", err.Error())
			return
		}
		args[i] = v
	}
	if sess, err := s.session(r); err != nil {
		fail(w, err)
		return
	} else if sess != nil {
		writeError(w, http.StatusForbidden, "forbidden", "as-of queries are not available to restricted sessions")
		return
	}
	rows, err := s.DB.QueryAsOf(s.trusted(r.Context(), r), at, req.SQL, args...)
	if err != nil {
		fail(w, err)
		return
	}
	out := rowsSlice(rows)
	cols := rows.Columns
	if cols == nil {
		cols = []string{}
	}
	ok(w, queryResponse{Columns: cols, Rows: out})
}

func (s *Server) hHistory(w http.ResponseWriter, r *http.Request) {
	var key []any
	if err := json.Unmarshal([]byte(r.URL.Query().Get("key")), &key); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "key must be a JSON array")
		return
	}
	for i, k := range key {
		v, err := convertArg(k)
		if err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", err.Error())
			return
		}
		key[i] = v
	}
	if sess, err := s.session(r); err != nil {
		fail(w, err)
		return
	} else if sess != nil {
		writeError(w, http.StatusForbidden, "forbidden", "history is not available to restricted sessions")
		return
	}
	vs, err := s.DB.History(s.trusted(r.Context(), r), r.URL.Query().Get("table"), key...)
	if err != nil {
		fail(w, err)
		return
	}
	out := make([]map[string]any, len(vs))
	for i, v := range vs {
		m := map[string]any{"op": v.Op, "valid_from": v.ValidFrom.Format(time.RFC3339Nano), "row": v.Row}
		if !v.ValidTo.IsZero() {
			m["valid_to"] = v.ValidTo.Format(time.RFC3339Nano)
		}
		out[i] = m
	}
	ok(w, map[string]any{"versions": out})
}

// ---- workflows, jobs, advisor ----

func (s *Server) hWFStart(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name  string `json:"name"`
		Input any    `json:"input"`
	}
	if !readJSON(s, w, r, &req) {
		return
	}
	id, err := s.DB.StartWorkflow(cqlite.Trusted(r.Context()), req.Name, req.Input)
	if err != nil {
		fail(w, err)
		return
	}
	ok(w, map[string]any{"id": id})
}

func (s *Server) hWFStatus(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid id")
		return
	}
	info, err := s.DB.WorkflowStatus(cqlite.Trusted(r.Context()), id)
	if err != nil {
		writeError(w, http.StatusNotFound, "not_found", err.Error())
		return
	}
	ok(w, map[string]any{"id": info.ID, "name": info.Name, "status": info.Status, "next_step": info.NextStep, "state": info.State, "error": info.Error})
}

func (s *Server) hJobs(w http.ResponseWriter, r *http.Request) {
	js, err := s.DB.Jobs(cqlite.Trusted(r.Context()))
	if err != nil {
		fail(w, err)
		return
	}
	out := make([]map[string]any, len(js))
	for i, j := range js {
		out[i] = map[string]any{"name": j.Name, "every_seconds": j.Every.Seconds(), "sql": j.SQL, "next_run": j.NextRun.Format(time.RFC3339), "runs": j.Runs, "last_error": j.LastError}
	}
	ok(w, map[string]any{"jobs": out})
}

func (s *Server) hAdvisor(w http.ResponseWriter, r *http.Request) {
	recs, err := s.DB.RecommendIndexes(cqlite.Trusted(r.Context()), qint(r, "min_count", 5))
	if err != nil {
		fail(w, err)
		return
	}
	out := make([]map[string]any, len(recs))
	for i, rec := range recs {
		out[i] = map[string]any{"table": rec.Table, "columns": rec.Columns, "queries": rec.Queries, "reason": rec.Reason, "sql": rec.SQL}
	}
	ok(w, map[string]any{"recommendations": out})
}

// ---- admin ----

func (s *Server) hAdminChangelog(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Tables   []string `json:"tables"`
		Backfill bool     `json:"backfill"`
	}
	if !readJSON(s, w, r, &req) {
		return
	}
	ctx := cqlite.Trusted(r.Context())
	for _, t := range req.Tables {
		var err error
		if req.Backfill {
			err = s.DB.BackfillChangeLog(ctx, t)
		} else {
			err = s.DB.EnableChangeLog(ctx, t)
		}
		if err != nil {
			fail(w, err)
			return
		}
	}
	ok(w, map[string]any{"enabled": req.Tables})
}

func (s *Server) hAdminHistory(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Table string `json:"table"`
	}
	if !readJSON(s, w, r, &req) {
		return
	}
	if err := s.DB.EnableHistory(cqlite.Trusted(r.Context()), req.Table); err != nil {
		fail(w, err)
		return
	}
	ok(w, map[string]any{"history": req.Table})
}

func (s *Server) hAdminPolicy(w http.ResponseWriter, r *http.Request) {
	var p cqlite.Policy
	if !readJSON(s, w, r, &p) {
		return
	}
	if err := s.DB.CreatePolicy(cqlite.Trusted(r.Context()), p); err != nil {
		fail(w, err)
		return
	}
	ok(w, map[string]any{"policy": p.Name})
}

func (s *Server) hAdminPolicyDrop(w http.ResponseWriter, r *http.Request) {
	if err := s.DB.DropPolicy(cqlite.Trusted(r.Context()), r.PathValue("name")); err != nil {
		fail(w, err)
		return
	}
	ok(w, map[string]any{"dropped": r.PathValue("name")})
}

func (s *Server) hAdminMask(w http.ResponseWriter, r *http.Request) {
	var m cqlite.Mask
	if !readJSON(s, w, r, &m) {
		return
	}
	if err := s.DB.CreateMask(cqlite.Trusted(r.Context()), m); err != nil {
		fail(w, err)
		return
	}
	ok(w, map[string]any{"mask": m.Table + "." + m.Column})
}

func (s *Server) hAdminMaskDrop(w http.ResponseWriter, r *http.Request) {
	if err := s.DB.DropMask(cqlite.Trusted(r.Context()), r.PathValue("table"), r.PathValue("column")); err != nil {
		fail(w, err)
		return
	}
	ok(w, map[string]any{"dropped": true})
}

func (s *Server) hAdminJob(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name         string  `json:"name"`
		EverySeconds float64 `json:"every_seconds"`
		SQL          string  `json:"sql"`
	}
	if !readJSON(s, w, r, &req) {
		return
	}
	if err := s.DB.ScheduleJob(cqlite.Trusted(r.Context()), req.Name, time.Duration(req.EverySeconds*float64(time.Second)), req.SQL); err != nil {
		fail(w, err)
		return
	}
	ok(w, map[string]any{"job": req.Name})
}

func (s *Server) hAdminJobDrop(w http.ResponseWriter, r *http.Request) {
	if err := s.DB.UnscheduleJob(cqlite.Trusted(r.Context()), r.PathValue("name")); err != nil {
		fail(w, err)
		return
	}
	ok(w, map[string]any{"dropped": r.PathValue("name")})
}

func (s *Server) hAdminRefresh(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name string `json:"name"`
	}
	if !readJSON(s, w, r, &req) {
		return
	}
	n, err := s.DB.RefreshMaterializedView(cqlite.Trusted(r.Context()), req.Name)
	if err != nil {
		fail(w, err)
		return
	}
	ok(w, map[string]any{"changed_rows": n})
}

func (s *Server) hAdminApplyAgg(w http.ResponseWriter, r *http.Request) {
	n, err := s.DB.ApplyAggregateViews(cqlite.Trusted(r.Context()))
	if err != nil {
		fail(w, err)
		return
	}
	ok(w, map[string]any{"log_entries": n})
}

// ---- branches ----

func (s *Server) hBranchList(w http.ResponseWriter, r *http.Request) {
	names, err := s.DB.Branches(cqlite.Trusted(r.Context()))
	if err != nil {
		fail(w, err)
		return
	}
	if names == nil {
		names = []string{}
	}
	ok(w, map[string]any{"branches": names})
}

func (s *Server) hBranchCreate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name string `json:"name"`
	}
	if !readJSON(s, w, r, &req) {
		return
	}
	b, err := s.DB.CreateBranch(cqlite.Trusted(r.Context()), req.Name)
	if err != nil {
		fail(w, err)
		return
	}
	b.DB.Close()
	ok(w, map[string]any{"branch": req.Name})
}

// withBranch opens a branch for one request.
func (s *Server) withBranch(w http.ResponseWriter, r *http.Request, fn func(ctx context.Context, b *cqlite.Branch) error) {
	ctx := cqlite.Trusted(r.Context())
	b, err := s.DB.OpenBranch(ctx, r.PathValue("name"))
	if err != nil {
		writeError(w, http.StatusNotFound, "not_found", err.Error())
		return
	}
	defer b.DB.Close()
	if err := fn(ctx, b); err != nil {
		fail(w, err)
	}
}

func (s *Server) hBranchQuery(w http.ResponseWriter, r *http.Request) {
	sql, args, good := s.decodeRequest(w, r)
	if !good {
		return
	}
	s.withBranch(w, r, func(ctx context.Context, b *cqlite.Branch) error {
		rows, err := b.DB.Query(ctx, sql, args...)
		if err != nil {
			return err
		}
		out := rowsSlice(rows)
		ok(w, map[string]any{"columns": rows.Columns, "rows": out})
		return nil
	})
}

func (s *Server) hBranchExec(w http.ResponseWriter, r *http.Request) {
	sql, args, good := s.decodeRequest(w, r)
	if !good {
		return
	}
	s.withBranch(w, r, func(ctx context.Context, b *cqlite.Branch) error {
		res, err := b.DB.Exec(ctx, sql, args...)
		if err != nil {
			return err
		}
		ok(w, map[string]any{"rows_affected": res.RowsAffected, "last_insert_id": res.LastInsertID})
		return nil
	})
}

func (s *Server) hBranchDiff(w http.ResponseWriter, r *http.Request) {
	s.withBranch(w, r, func(ctx context.Context, b *cqlite.Branch) error {
		d, err := b.Diff(ctx, nil)
		if err != nil {
			return err
		}
		ins, upd, del := d.Counts()
		changes := make([]map[string]any, len(d.Changes))
		for i, c := range d.Changes {
			changes[i] = map[string]any{"table": c.Table, "op": c.Op, "key": c.Key, "before": c.Before, "after": c.After}
		}
		ok(w, map[string]any{"inserted": ins, "updated": upd, "deleted": del, "schema_changes": d.SchemaChanges, "changes": changes})
		return nil
	})
}

func (s *Server) hBranchMerge(w http.ResponseWriter, r *http.Request) {
	var req struct {
		OnConflict string `json:"on_conflict"` // manual (default), theirs, ours
	}
	if r.ContentLength != 0 && !readJSON(s, w, r, &req) {
		return
	}
	policy := cqlite.ConflictManual
	switch req.OnConflict {
	case "", "manual":
	case "theirs":
		policy = cqlite.ConflictTheirs
	case "ours":
		policy = cqlite.ConflictOurs
	default:
		writeError(w, http.StatusBadRequest, "bad_request", fmt.Sprintf("unknown on_conflict %q", req.OnConflict))
		return
	}
	s.withBranch(w, r, func(ctx context.Context, b *cqlite.Branch) error {
		res, err := b.Merge(ctx, s.DB, policy)
		if err != nil {
			return err
		}
		conflicts := make([]map[string]any, len(res.Conflicts))
		for i, c := range res.Conflicts {
			conflicts[i] = map[string]any{"table": c.Table, "key": c.Key, "base": c.Base, "ours": c.Ours, "theirs": c.Theirs}
		}
		ok(w, map[string]any{"applied": res.Applied, "conflicts": conflicts, "schema": res.Schema})
		return nil
	})
}

func (s *Server) hBranchDrop(w http.ResponseWriter, r *http.Request) {
	ctx := cqlite.Trusted(r.Context())
	b, err := s.DB.OpenBranch(ctx, r.PathValue("name"))
	if err != nil {
		writeError(w, http.StatusNotFound, "not_found", err.Error())
		return
	}
	if err := s.DB.DropBranch(ctx, b); err != nil {
		fail(w, err)
		return
	}
	ok(w, map[string]any{"dropped": r.PathValue("name")})
}
