package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	cqlite "github.com/oarkflow/cqlite"
)

type apiT struct {
	t  *testing.T
	ts *httptest.Server
	db *cqlite.DB
}

func startModern(t *testing.T, resolver func(*http.Request) (*cqlite.SessionConfig, error)) *apiT {
	t.Helper()
	db, err := cqlite.Open(t.TempDir(), cqlite.Options{EnforcePolicies: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	srv := &Server{DB: db, Token: "tok", AdminToken: "adm", SessionResolver: resolver}
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return &apiT{t: t, ts: ts, db: db}
}

func (a *apiT) call(method, path, token string, body any) (int, map[string]any) {
	a.t.Helper()
	var rd *bytes.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	} else {
		rd = bytes.NewReader(nil)
	}
	req, _ := http.NewRequest(method, a.ts.URL+path, rd)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		a.t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func (a *apiT) must(method, path, token string, body any) map[string]any {
	a.t.Helper()
	code, out := a.call(method, path, token, body)
	if code != 200 {
		a.t.Fatalf("%s %s = %d %v", method, path, code, out)
	}
	return out
}

func TestModernEventsLogAndSyncOverHTTP(t *testing.T) {
	a := startModern(t, nil)
	a.must("POST", "/exec", "tok", map[string]any{"sql": "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)"})
	if code, _ := a.call("POST", "/admin/changelog", "tok", map[string]any{"tables": []string{"notes"}}); code != 401 {
		t.Fatalf("ordinary token on admin route = %d", code)
	}
	a.must("POST", "/admin/changelog", "adm", map[string]any{"tables": []string{"notes"}})
	a.must("POST", "/exec", "tok", map[string]any{"sql": "INSERT INTO notes VALUES (1, 'a')"})

	// Pull-based consumer: poll, nack (retry), poll again, ack.
	id := a.must("POST", "/events/emit", "tok", map[string]any{"topic": "t", "payload": map[string]any{"n": 1}})["id"]
	m := a.must("POST", "/events/poll", "tok", map[string]any{"topic": "t", "group": "g"})
	if m["id"] != id {
		t.Fatalf("polled %v", m)
	}
	if code, _ := a.call("POST", "/events/poll", "tok", map[string]any{"topic": "t", "group": "g"}); code != 204 {
		t.Fatalf("claimed message must be invisible, got %d", code)
	}
	a.must("POST", "/events/nack", "tok", map[string]any{"group": "g", "id": id, "reason": "later"})
	m = a.must("POST", "/events/poll", "tok", map[string]any{"topic": "t", "group": "g"})
	if m["attempts"] != float64(2) {
		t.Fatalf("attempts %v", m)
	}
	a.must("POST", "/events/ack", "tok", map[string]any{"group": "g", "id": id})
	if code, _ := a.call("POST", "/events/poll", "tok", map[string]any{"topic": "t", "group": "g"}); code != 204 {
		t.Fatalf("acked message redelivered: %d", code)
	}

	// Log and cursors.
	out := a.must("GET", "/log?after=0", "tok", nil)
	if es := out["entries"].([]any); len(es) != 1 || es[0].(map[string]any)["op"] != "insert" {
		t.Fatalf("log %v", out)
	}
	a.must("POST", "/log/cursor", "tok", map[string]any{"name": "me", "position": 1})
	if got := a.must("GET", "/log/cursor?name=me", "tok", nil)["position"]; got != float64(1) {
		t.Fatalf("cursor %v", got)
	}

	// A client pushes its own change log; the server applies it last-writer-wins.
	push := map[string]any{"self": "srv", "peer": "phone", "up_to": 7, "entries": []map[string]any{
		{"cursor": 7, "ts_us": time.Now().UnixMicro(), "table": "notes", "op": "insert", "after": map[string]any{"id": 2, "body": "from phone"}},
	}}
	if res := a.must("POST", "/sync/push", "tok", push); res["applied"] != float64(1) {
		t.Fatalf("push %v", res)
	}
	if got := a.must("GET", "/sync/cursor?peer=phone", "tok", nil)["position"]; got != float64(7) {
		t.Fatalf("peer cursor %v", got)
	}
	rows := a.must("POST", "/query", "tok", map[string]any{"sql": "SELECT body FROM notes WHERE id = 2"})
	if fmt.Sprint(rows["rows"]) != "[[from phone]]" {
		t.Fatalf("pushed row %v", rows)
	}
	// Entries the phone gets back never include its own changes.
	back := a.must("GET", "/log?after=0&exclude_origin=phone", "tok", nil)["entries"].([]any)
	for _, e := range back {
		if e.(map[string]any)["origin"] == "phone" {
			t.Fatalf("echoed own entry: %v", e)
		}
	}
}

func TestModernSecurityTemporalAndBranchesOverHTTP(t *testing.T) {
	resolver := func(r *http.Request) (*cqlite.SessionConfig, error) {
		tenant := r.Header.Get("X-Tenant") // stands in for a verified claim
		if tenant == "" {
			return nil, nil
		}
		n := 0
		fmt.Sscan(tenant, &n)
		return &cqlite.SessionConfig{Values: map[string]any{"tenant_id": n}}, nil
	}
	a := startModern(t, resolver)
	for _, sql := range []string{
		"CREATE TABLE orders (id INTEGER PRIMARY KEY, tenant_id INTEGER, total INTEGER)",
		"INSERT INTO orders VALUES (1, 7, 10), (2, 8, 20)",
	} {
		a.must("POST", "/exec", "adm", map[string]any{"sql": sql})
	}
	a.must("POST", "/admin/policies", "adm", map[string]any{"Name": "t", "Table": "orders", "Using": "tenant_id = session.tenant_id"})

	query := func(tenant string) (int, map[string]any) {
		b, _ := json.Marshal(map[string]any{"sql": "SELECT id FROM orders ORDER BY id"})
		req, _ := http.NewRequest("POST", a.ts.URL+"/query", bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer tok")
		if tenant != "" {
			req.Header.Set("X-Tenant", tenant)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out map[string]any
		json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out
	}
	if _, out := query("7"); fmt.Sprint(out["rows"]) != "[[1]]" {
		t.Fatalf("tenant 7: %v", out)
	}
	if _, out := query("8"); fmt.Sprint(out["rows"]) != "[[2]]" {
		t.Fatalf("tenant 8: %v", out)
	}
	// No session means no trust on an enforcing database.
	if code, out := query(""); code != 400 && code != 403 {
		t.Fatalf("unrestricted request on a protected table: %d %v", code, out)
	}
	// The admin token is trusted.
	if out := a.must("POST", "/query", "adm", map[string]any{"sql": "SELECT count(*) FROM orders"}); fmt.Sprint(out["rows"]) != "[[2]]" {
		t.Fatalf("admin: %v", out)
	}
	// A session cannot write across tenants.
	b, _ := json.Marshal(map[string]any{"sql": "INSERT INTO orders VALUES (3, 8, 1)"})
	req, _ := http.NewRequest("POST", a.ts.URL+"/exec", bytes.NewReader(b))
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("X-Tenant", "7")
	resp, _ := http.DefaultClient.Do(req)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-tenant insert = %d", resp.StatusCode)
	}
	resp.Body.Close()

	// Temporal.
	a.must("POST", "/exec", "adm", map[string]any{"sql": "CREATE TABLE prices (id INTEGER PRIMARY KEY, v INTEGER)"})
	a.must("POST", "/admin/history", "adm", map[string]any{"table": "prices"})
	a.must("POST", "/exec", "adm", map[string]any{"sql": "INSERT INTO prices VALUES (1, 100)"})
	time.Sleep(5 * time.Millisecond)
	mid := time.Now().UTC().Format(time.RFC3339Nano)
	time.Sleep(5 * time.Millisecond)
	a.must("POST", "/exec", "adm", map[string]any{"sql": "UPDATE prices SET v = 200 WHERE id = 1"})
	if out := a.must("POST", "/asof", "adm", map[string]any{"sql": "SELECT v FROM prices WHERE id = 1", "at": mid}); fmt.Sprint(out["rows"]) != "[[100]]" {
		t.Fatalf("asof: %v", out)
	}
	h := a.must("GET", "/history?table=prices&key=[1]", "adm", nil)["versions"].([]any)
	if len(h) != 2 {
		t.Fatalf("history %v", h)
	}

	// Branches.
	a.must("POST", "/admin/branches", "adm", map[string]any{"name": "dev"})
	a.must("POST", "/admin/branches/dev/exec", "adm", map[string]any{"sql": "UPDATE prices SET v = 999 WHERE id = 1"})
	if out := a.must("POST", "/admin/branches/dev/query", "adm", map[string]any{"sql": "SELECT v FROM prices"}); fmt.Sprint(out["rows"]) != "[[999]]" {
		t.Fatalf("branch query %v", out)
	}
	if out := a.must("POST", "/query", "adm", map[string]any{"sql": "SELECT v FROM prices"}); fmt.Sprint(out["rows"]) != "[[200]]" {
		t.Fatalf("main leaked: %v", out)
	}
	if d := a.must("GET", "/admin/branches/dev/diff", "adm", nil); d["updated"] != float64(1) {
		t.Fatalf("diff %v", d)
	}
	if m := a.must("POST", "/admin/branches/dev/merge", "adm", map[string]any{}); m["applied"] != float64(1) {
		t.Fatalf("merge %v", m)
	}
	if out := a.must("POST", "/query", "adm", map[string]any{"sql": "SELECT v FROM prices"}); fmt.Sprint(out["rows"]) != "[[999]]" {
		t.Fatalf("merged: %v", out)
	}
	a.must("DELETE", "/admin/branches/dev", "adm", nil)
	if out := a.must("GET", "/admin/branches", "adm", nil); len(out["branches"].([]any)) != 0 {
		t.Fatalf("branches %v", out)
	}
}

func TestModernWorkflowsJobsAdvisorOverHTTP(t *testing.T) {
	a := startModern(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a.db.RegisterWorkflow("hello", cqlite.WorkflowStep{Name: "one", Run: func(_ context.Context, w *cqlite.WorkflowContext) error { w.State["hi"] = w.Input["name"]; return nil }})
	go a.db.RunWorkflows(ctx, 5*time.Millisecond)
	id := a.must("POST", "/workflows/start", "tok", map[string]any{"name": "hello", "input": map[string]any{"name": "ada"}})["id"]
	var st map[string]any
	for i := 0; i < 200; i++ {
		st = a.must("GET", fmt.Sprintf("/workflows/%v", id), "tok", nil)
		if st["status"] == "completed" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if st["status"] != "completed" || st["state"].(map[string]any)["hi"] != "ada" {
		t.Fatalf("workflow %v", st)
	}
	a.must("POST", "/admin/jobs", "adm", map[string]any{"name": "j", "every_seconds": 60, "sql": "SELECT 1"})
	if out := a.must("GET", "/jobs", "tok", nil); len(out["jobs"].([]any)) != 1 {
		t.Fatalf("jobs %v", out)
	}
	a.must("DELETE", "/admin/jobs/j", "adm", nil)
	a.db.EnableQueryStats(0)
	a.must("POST", "/exec", "adm", map[string]any{"sql": "CREATE TABLE t (id INTEGER PRIMARY KEY, c INTEGER)"})
	for i := 0; i < 6; i++ {
		a.must("POST", "/query", "adm", map[string]any{"sql": "SELECT * FROM t WHERE c = 1"})
	}
	recs := a.must("GET", "/advisor?min_count=3", "tok", nil)["recommendations"].([]any)
	if len(recs) != 1 || !strings.Contains(recs[0].(map[string]any)["sql"].(string), `"c"`) {
		t.Fatalf("advisor %v", recs)
	}
	// Admin routes are off without an admin token.
	srv := httptest.NewServer((&Server{DB: a.db, Token: "tok"}).Handler())
	defer srv.Close()
	req, _ := http.NewRequest("GET", srv.URL+"/admin/branches", nil)
	req.Header.Set("Authorization", "Bearer tok")
	resp, _ := http.DefaultClient.Do(req)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("admin without AdminToken = %d", resp.StatusCode)
	}
	resp.Body.Close()
}
