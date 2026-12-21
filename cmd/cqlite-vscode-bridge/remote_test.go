package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/client"
	"github.com/oarkflow/cqlite/sambandha"
	"github.com/oarkflow/cqlite/server/binaryproto"
	"github.com/oarkflow/cqlite/server/httpapi"
)

const bridgeToken = "bridge-token"

// serve starts a cQlite database with a Sambandha database attached behind both
// transports and returns a connection per transport.
func serve(t *testing.T) map[string]*conn {
	t.Helper()
	db, err := cqlite.Open(t.TempDir(), cqlite.Options{SyncPolicy: cqlite.SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	samb, err := sambandha.Open(":memory:", sambandha.Options{})
	if err != nil {
		t.Fatal(err)
	}
	samb.AttachSource(db)
	t.Cleanup(func() { samb.Close() })

	h := httptest.NewServer((&httpapi.Server{DB: db, Token: bridgeToken, Sambandha: samb}).Handler())
	t.Cleanup(h.Close)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		(&binaryproto.Server{DB: db, Token: bridgeToken, Sambandha: samb}).Serve(ctx, ln)
	}()
	t.Cleanup(func() { cancel(); <-done })

	out := map[string]*conn{}
	for name, target := range map[string]string{"tcp": "tcp://" + ln.Addr().String(), "http": h.URL} {
		c, err := client.Dial(target, client.Options{Token: bridgeToken})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		out[name] = &conn{remote: c}
	}
	return out
}

func TestRemoteSQLCommands(t *testing.T) {
	ctx := context.Background()
	for name, c := range serve(t) {
		t.Run(name, func(t *testing.T) {
			table := "people_" + name
			if _, err := runSQL(ctx, c, "remote", "CREATE TABLE "+table+" (id INTEGER PRIMARY KEY, name TEXT, age INTEGER)", 100); err != nil {
				t.Fatal(err)
			}
			res, err := runBatch(ctx, c, "remote", []string{
				"INSERT INTO " + table + " (name, age) VALUES ('Ada', 36), ('Grace', 45), ('Linus', 54)",
				"SELECT name, age FROM " + table + " ORDER BY age",
				"SELECT * FROM nosuchtable",
			}, 2)
			if err != nil {
				t.Fatal(err)
			}
			if res.Results[0].RowsAffected != 3 {
				t.Fatalf("insert: %+v", res.Results[0])
			}
			sel := res.Results[1]
			if strings.Join(sel.Columns, ",") != "name,age" || len(sel.Rows) != 2 || sel.Rows[0][0] != "Ada" || sel.Rows[0][1] != int64(36) {
				t.Fatalf("the row limit and values: %+v", sel)
			}
			if res.Results[2].OK || res.Results[2].Error == "" {
				t.Fatalf("a failing statement should report its error: %+v", res.Results[2])
			}
			sch, err := schema(ctx, c, "remote")
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, o := range sch.Objects {
				if o.Name == table {
					found = len(o.Columns) == 3 && o.Columns[0].PrimaryKey
				}
			}
			if !found {
				t.Fatalf("the remote schema has no %s with its columns: %+v", table, sch.Objects)
			}
			// edits apply one statement at a time, and say how far they got when one fails
			payload, _ := json.Marshal(statementPayload{Statements: []string{
				"UPDATE " + table + " SET age = 37 WHERE name = 'Ada'",
				"UPDATE nosuchtable SET x = 1",
			}})
			_, err = applyStatements(ctx, c, "remote", string(payload))
			if err == nil || !strings.Contains(err.Error(), "statement 2 of 2") || !strings.Contains(err.Error(), "no transaction") {
				t.Fatalf("a remote edit failure should say what was applied: %v", err)
			}
			after, _ := runSQL(ctx, c, "remote", "SELECT age FROM "+table+" WHERE name = 'Ada'", 10)
			if after.Rows[0][0] != int64(37) {
				t.Fatalf("the first statement should have been applied: %+v", after.Rows)
			}
		})
	}
}

func TestRemoteSambandhaCommands(t *testing.T) {
	ctx := context.Background()
	for name, c := range serve(t) {
		t.Run(name, func(t *testing.T) {
			sb := func(req sambandha.Request) (response, error) {
				payload, _ := json.Marshal(req)
				return dispatch(ctx, c, "sambandha", "remote", "", "", string(payload), "", 100)
			}
			if _, err := sb(sambandha.Request{Statement: "thing Customer { email: text NATURAL KEY, name: text }\nrelation Purchase { customer: Customer REFERENCED RESTRICT, amount: decimal > 0 }"}); err != nil {
				t.Fatal(err)
			}
			email := name + "-ada@x.com" // both transports share one server, so each uses its own customer
			if _, err := sb(sambandha.Request{Atomic: true, Params: map[string]any{"email": email, "a": "10.50", "b": "4.50"},
				Statement: `INSERT INTO Customer { email: :email, name: 'Ada' }
				            INSERT INTO Purchase { customer: :email, amount: :a }
				            INSERT INTO Purchase { customer: :email, amount: :b }`}); err != nil {
				t.Fatal(err)
			}
			res, err := sb(sambandha.Request{Params: map[string]any{"min": 10, "email": email}, Statement: `WITH spend AS (
			    SELECT customer.email AS email, SUM(amount) AS total FROM Purchase GROUP BY customer.email)
			  SELECT email, total FROM spend WHERE total > :min AND email = :email`})
			if err != nil {
				t.Fatal(err)
			}
			if strings.Join(res.Columns, ",") != "email,total" || len(res.Rows) != 1 || res.Rows[0][0] != email || fmt.Sprint(res.Rows[0][1]) != "15" {
				t.Fatalf("a CTE over the bridge: %+v", res)
			}
			// the same grid shape as SQL: columns in select-list order, rows as arrays
			res, err = dispatch(ctx, c, "sambandhaKinds", "remote", "", "", "", "", 100)
			if err != nil {
				t.Fatal(err)
			}
			data := res.Data.(map[string]any)
			kinds := data["kinds"].([]any)
			var purchase map[string]any
			for _, k := range kinds {
				if m := k.(map[string]any); m["name"] == "Purchase" {
					purchase = m
				}
			}
			if purchase == nil || purchase["relation"] != true {
				t.Fatalf("kinds: %v", kinds)
			}
			fields := purchase["fields"].([]any)
			if f := fields[0].(map[string]any); f["name"] != "customer" || f["type"] != "Customer" || f["link"] != true || f["lifecycle"] != "REFERENCED" {
				t.Fatalf("the customer role should be a link to Customer: %v", f)
			}
			if f := fields[1].(map[string]any); f["name"] != "amount" || f["link"] == true {
				t.Fatalf("amount is a plain field: %v", f)
			}
			if v, err := dispatch(ctx, c, "sambandhaVerify", "remote", "", "", "", "", 100); err != nil || v.Message != "ok" {
				t.Fatalf("verify: %+v %v", v, err)
			}
			if st, err := dispatch(ctx, c, "sambandhaStats", "remote", "", "", "", "", 100); err != nil || len(st.Rows) == 0 {
				t.Fatalf("stats: %+v %v", st, err)
			}
			// an error is an error, and a missing statement is refused
			if _, err := sb(sambandha.Request{Statement: `INSERT INTO Purchase { customer: 'nobody@x.com', amount: 5 }`}); err == nil {
				t.Fatal("a purchase for a missing customer was accepted")
			}
			if _, err := dispatch(ctx, c, "sambandha", "remote", "", "", "{}", "", 100); err == nil {
				t.Fatal("an empty request was accepted")
			}
		})
	}
}

func TestRemoteRefusesLocalOnlyTools(t *testing.T) {
	for name, c := range serve(t) {
		t.Run(name, func(t *testing.T) {
			_, err := dispatch(context.Background(), c, "backup", "remote", "", "", `{"path":"/tmp/x"}`, "", 10)
			if err == nil || !strings.Contains(err.Error(), "not available on a remote connection") {
				t.Fatalf("got %v", err)
			}
		})
	}
}

// A local database keeps its Sambandha model in a file next to it; the model survives from one
// call to the next, and ADOPT TABLE reaches the SQL tables of the same database.
func TestLocalSambandhaModelPersistsAndAdopts(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "shop.cq")
	db, err := cqlite.Open(dbPath, cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`CREATE TABLE customers (id INTEGER PRIMARY KEY, email TEXT)`,
		`CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, total INTEGER)`,
		`INSERT INTO customers VALUES (1, 'ada@x.com'), (2, 'bob@x.com')`,
		`INSERT INTO orders VALUES (1, 1, 30), (2, 1, 20), (3, 2, 5)`,
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	db.Close()
	sambPath := defaultSambandhaPath(dbPath)
	if sambPath != dbPath+".sbd" {
		t.Fatalf("default path %q", sambPath)
	}
	// every call opens the database afresh, as the one-shot bridge does
	call := func(cmd string, req sambandha.Request) response {
		t.Helper()
		local, err := cqlite.Open(dbPath, cqlite.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer local.Close()
		payload, _ := json.Marshal(req)
		res, err := dispatch(ctx, &conn{db: local}, cmd, dbPath, "", "", string(payload), sambPath, 100)
		if err != nil {
			t.Fatalf("%s %+v: %v", cmd, req, err)
		}
		return res
	}
	call("sambandha", sambandha.Request{Statement: `ADOPT TABLE customers AS thing Customer { email: NATURAL KEY }`})
	call("sambandha", sambandha.Request{Statement: `ADOPT TABLE orders AS relation Order { customer_id -> customer: Customer REFERENCED RESTRICT }`})

	res := call("sambandha", sambandha.Request{Statement: `SELECT customer.email AS email, SUM(total) AS total FROM Order GROUP BY customer.email ORDER BY total DESC`})
	if len(res.Rows) != 2 || res.Rows[0][0] != "ada@x.com" || fmt.Sprint(res.Rows[0][1]) != "50" {
		t.Fatalf("path query over adopted tables, in a later call: %+v", res)
	}
	kinds := call("sambandhaKinds", sambandha.Request{}).Data.(map[string]any)
	if got := fmt.Sprint(kinds["adopted"]); got != "[customers orders]" {
		t.Fatalf("adopted tables: %v", got)
	}
	// a legacy SQL write goes through the contracts: a missing customer is refused
	local, _ := cqlite.Open(dbPath, cqlite.Options{})
	defer local.Close()
	payload, _ := json.Marshal(sambandha.Request{Statement: `INSERT INTO orders (id, customer_id, total) VALUES (9, 99, 1)`})
	if _, err := dispatch(ctx, &conn{db: local}, "sambandha", dbPath, "", "", string(payload), sambPath, 100); err == nil {
		t.Fatal("an order for a missing customer was accepted")
	}
}
