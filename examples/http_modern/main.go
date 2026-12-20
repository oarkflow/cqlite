// The modern layer over HTTP: what a mobile app or a service would call.
//
// Scenario: a multi-tenant order service exposed through the HTTP JSON API.
// Each request carries a tenant, and row-level security keeps tenants apart.
// A worker pulls events from a queue over HTTP, support staff ask "what was the
// total before it was changed?" with an as-of query, an engineer previews a
// change on a branch and reads its diff, and a client pushes its offline change
// log up to the server.
//
// Shows:    sessions with row-level security, the event queue (pull / ack),
//
//	as-of queries, branches and diffs, and pushing a change log, all
//	through the HTTP API.
//
// Run:      go run ./examples/http_modern
// Expect:   tenant 7 and tenant 8 each see only their own rows, a 403 for
//
//	writing another tenant's data, a worker receiving its event, the
//	historic total, the branch diff and the pushed row.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"time"

	db "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/server/httpapi"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

var base string

func call(method, path, token, tenant string, body any) (int, map[string]any) {
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, base+path, rd)
	req.Header.Set("Authorization", "Bearer "+token)
	if tenant != "" {
		req.Header.Set("X-Tenant", tenant) // a stand-in for a verified identity claim
	}
	resp, err := http.DefaultClient.Do(req)
	must(err)
	defer resp.Body.Close()
	var out map[string]any
	json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func main() {
	database, err := db.Open(":memory:", db.Options{EnforcePolicies: true})
	must(err)
	defer database.Close()
	srv := &httpapi.Server{DB: database, Token: "user-token", AdminToken: "admin-token",
		SessionResolver: func(r *http.Request) (*db.SessionConfig, error) {
			var tenant int
			fmt.Sscan(r.Header.Get("X-Tenant"), &tenant)
			return &db.SessionConfig{Values: map[string]any{"tenant_id": tenant}}, nil
		}}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	base = ts.URL

	// Admin sets things up.
	for _, sql := range []string{
		`CREATE TABLE orders (id INTEGER PRIMARY KEY, tenant_id INTEGER, total INTEGER)`,
		`INSERT INTO orders VALUES (1, 7, 10), (2, 8, 20), (3, 7, 30)`,
	} {
		call("POST", "/exec", "admin-token", "", map[string]any{"sql": sql})
	}
	call("POST", "/admin/policies", "admin-token", "", map[string]any{"Name": "tenant", "Table": "orders", "Using": "tenant_id = session.tenant_id"})
	call("POST", "/admin/history", "admin-token", "", map[string]any{"table": "orders"})

	_, out := call("POST", "/query", "user-token", "7", map[string]any{"sql": "SELECT id, total FROM orders ORDER BY id"})
	fmt.Println("tenant 7 sees:", out["rows"])
	_, out = call("POST", "/query", "user-token", "8", map[string]any{"sql": "SELECT id, total FROM orders ORDER BY id"})
	fmt.Println("tenant 8 sees:", out["rows"])
	code, out := call("POST", "/exec", "user-token", "7", map[string]any{"sql": "INSERT INTO orders VALUES (9, 8, 1)"})
	fmt.Println("tenant 7 inserting for tenant 8:", code, out["error"].(map[string]any)["code"])

	// A worker pulls events over HTTP.
	call("POST", "/events/emit", "user-token", "", map[string]any{"topic": "order.created", "payload": map[string]any{"id": 1}})
	_, msg := call("POST", "/events/poll", "user-token", "", map[string]any{"topic": "order.created", "group": "mailer"})
	fmt.Println("worker received:", msg["payload"])
	call("POST", "/events/ack", "user-token", "", map[string]any{"group": "mailer", "id": msg["id"]})
	code, _ = call("POST", "/events/poll", "user-token", "", map[string]any{"topic": "order.created", "group": "mailer"})
	fmt.Println("queue empty afterwards (HTTP", code, ")")

	// Time travel.
	time.Sleep(5 * time.Millisecond)
	then := time.Now().UTC().Format(time.RFC3339Nano)
	time.Sleep(5 * time.Millisecond)
	call("POST", "/exec", "admin-token", "", map[string]any{"sql": "UPDATE orders SET total = 999 WHERE id = 1"})
	_, out = call("POST", "/asof", "admin-token", "", map[string]any{"sql": "SELECT total FROM orders WHERE id = 1", "at": then})
	fmt.Println("total of order 1 as of the moment before the update:", out["rows"])

	// A branch.
	call("POST", "/admin/branches", "admin-token", "", map[string]any{"name": "experiment"})
	call("POST", "/admin/branches/experiment/exec", "admin-token", "", map[string]any{"sql": "UPDATE orders SET total = 0"})
	_, out = call("GET", "/admin/branches/experiment/diff", "admin-token", "", nil)
	fmt.Println("branch diff: updated rows =", out["updated"])
	call("DELETE", "/admin/branches/experiment", "admin-token", "", nil)

	// A client pushes its change log.
	call("POST", "/admin/changelog", "admin-token", "", map[string]any{"tables": []string{"orders"}})
	call("POST", "/sync/push", "user-token", "", map[string]any{"self": "server", "peer": "phone", "up_to": 1, "entries": []map[string]any{
		{"cursor": 1, "ts_us": time.Now().UnixMicro(), "table": "orders", "op": "insert", "after": map[string]any{"id": 50, "tenant_id": 7, "total": 5}}}})
	_, out = call("POST", "/query", "admin-token", "", map[string]any{"sql": "SELECT count(*) FROM orders WHERE id = 50"})
	fmt.Println("row pushed from the phone is on the server:", out["rows"])
}
