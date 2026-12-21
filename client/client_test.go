package client_test

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/client"
	"github.com/oarkflow/cqlite/sambandha"
	"github.com/oarkflow/cqlite/server/binaryproto"
	"github.com/oarkflow/cqlite/server/httpapi"
)

const token = "s3cret"

// server runs a cQlite database with an attached Sambandha database behind both
// transports and returns the addresses to dial.
type server struct {
	db   *cqlite.DB
	samb *sambandha.DB
	tcp  string
	http string
}

func startServer(t *testing.T, withSambandha bool) *server {
	t.Helper()
	db, err := cqlite.Open(t.TempDir(), cqlite.Options{SyncPolicy: cqlite.SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	s := &server{db: db}
	if withSambandha {
		s.samb, err = sambandha.Open(":memory:", sambandha.Options{})
		if err != nil {
			t.Fatal(err)
		}
		s.samb.AttachSource(db)
		t.Cleanup(func() { s.samb.Close() })
	}
	h := httptest.NewServer((&httpapi.Server{DB: db, Token: token, Sambandha: s.samb}).Handler())
	t.Cleanup(h.Close)
	s.http = h.URL

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		(&binaryproto.Server{DB: db, Token: token, Sambandha: s.samb}).Serve(ctx, ln)
	}()
	t.Cleanup(func() { cancel(); <-done })
	s.tcp = "tcp://" + ln.Addr().String()
	return s
}

func dial(t *testing.T, target, tok string) client.Conn {
	t.Helper()
	c, err := client.Dial(target, client.Options{Token: tok, Timeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("dial %s: %v", target, err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

// each runs a test body once per transport.
func each(t *testing.T, withSambandha bool, body func(t *testing.T, c client.Conn, s *server)) {
	s := startServer(t, withSambandha)
	if withSambandha { // the shared model, declared before any transport runs
		if _, err := s.samb.Exec(model); err != nil {
			t.Fatal(err)
		}
	}
	for name, target := range map[string]string{"tcp": s.tcp, "http": s.http} {
		t.Run(name, func(t *testing.T) {
			c := dial(t, target, token)
			if c.Transport() != name {
				t.Fatalf("transport %q, want %q", c.Transport(), name)
			}
			body(t, c, s)
		})
	}
}

func TestSQLOverBothTransports(t *testing.T) {
	ctx := context.Background()
	each(t, false, func(t *testing.T, c client.Conn, s *server) {
		// every transport starts from its own table name so the shared server is reusable
		table := "people_" + c.Transport()
		if _, err := c.Exec(ctx, "CREATE TABLE "+table+" (id INTEGER PRIMARY KEY, name TEXT, age INTEGER, score REAL, note TEXT, pic BLOB)"); err != nil {
			t.Fatal(err)
		}
		// positional ? and named :name in one connection
		r, err := c.Exec(ctx, "INSERT INTO "+table+" (name, age, score, note, pic) VALUES (?, ?, ?, ?, ?)", "Ada", 36, 9.5, nil, []byte{1, 2, 3})
		if err != nil || r.RowsAffected != 1 || r.LastInsertID != 1 {
			t.Fatalf("exec: %+v %v", r, err)
		}
		if _, err := c.Exec(ctx, "INSERT INTO "+table+" (name, age) VALUES (:name, :age)", cqlite.Named("name", "Grace"), sql.Named("age", 45)); err != nil {
			t.Fatal(err)
		}
		rows, err := c.Query(ctx, "SELECT id, name, age, score, note, pic FROM "+table+" WHERE age >= :min ORDER BY id", cqlite.Named("min", 30))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Join(rows.Columns, ",") != "id,name,age,score,note,pic" || len(rows.Data) != 2 {
			t.Fatalf("%v %v", rows.Columns, rows.Data)
		}
		first := rows.Data[0]
		if first[0] != int64(1) || first[1] != "Ada" || first[2] != int64(36) || first[3] != 9.5 || first[4] != nil {
			t.Fatalf("typed values: %#v", first)
		}
		if c.Transport() == "tcp" {
			if b, _ := first[5].([]byte); string(b) != "\x01\x02\x03" {
				t.Fatalf("blob %#v", first[5])
			}
		}
		// an error comes back as an error, and the connection stays usable
		if _, err := c.Query(ctx, "SELECT * FROM nosuchtable"); err == nil {
			t.Fatal("expected an error")
		}
		if rows, err := c.Query(ctx, "SELECT COUNT(*) FROM "+table); err != nil || rows.Data[0][0] != int64(2) {
			t.Fatalf("after an error: %v %v", rows, err)
		}
	})
}

const model = `
thing Customer { email: text NATURAL KEY, name: text }
relation Purchase { customer: Customer REFERENCED RESTRICT, amount: decimal > 0 }`

func TestSambandhaOverBothTransports(t *testing.T) {
	ctx := context.Background()
	each(t, true, func(t *testing.T, c client.Conn, s *server) {
		email := "ada-" + c.Transport() + "@x.com"
		if _, err := c.Sambandha(ctx, sambandha.Request{Statement: "thing K_" + c.Transport() + " { code: text NATURAL KEY }"}); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Sambandha(ctx, sambandha.Request{
			Statement: `INSERT INTO Customer { email: :email, name: :name }
			            INSERT INTO Purchase { customer: :email, amount: :a }
			            INSERT INTO Purchase { customer: :email, amount: :b }`,
			Params: map[string]any{"email": email, "name": "Ada", "a": "10.50", "b": 4.5},
		}); err != nil {
			t.Fatal(err)
		}
		res, err := c.Sambandha(ctx, sambandha.Request{
			Statement: `WITH spend AS (
			    SELECT customer.email AS email, SUM(amount) AS total FROM Purchase GROUP BY customer.email)
			  SELECT email, total FROM spend WHERE total > :min AND email = :email`,
			Params: map[string]any{"min": 10, "email": email},
		})
		if err != nil {
			t.Fatal(err)
		}
		if fmt.Sprint(res.Columns) != "[email total]" || len(res.Rows) != 1 || res.Rows[0]["email"] != email || fmt.Sprint(res.Rows[0]["total"]) != "15" {
			t.Fatalf("CTE over the wire: %+v", res)
		}
		// whole numbers stay int64; decimals stay exact
		res, err = c.Sambandha(ctx, sambandha.Request{Statement: `SELECT COUNT(*) AS n, SUM(amount) AS s FROM Purchase WHERE customer.email = ?`, Args: []any{email}})
		if err != nil || res.Rows[0]["n"] != int64(2) || fmt.Sprint(res.Rows[0]["s"]) != "15" {
			t.Fatalf("%+v %v", res, err)
		}
		// UNION with an ORDER BY / LIMIT over the whole result
		res, err = c.Sambandha(ctx, sambandha.Request{Statement: `SELECT email FROM Customer UNION SELECT name FROM Customer ORDER BY email DESC LIMIT 1`})
		if err != nil || len(res.Rows) != 1 {
			t.Fatalf("%+v %v", res, err)
		}
		// a failing statement is an error with the engine's message
		if _, err := c.Sambandha(ctx, sambandha.Request{Statement: `INSERT INTO Purchase { customer: :e, amount: :a }`, Params: map[string]any{"e": "nobody@x.com", "a": 5}}); err == nil {
			t.Fatal("a purchase for a missing customer was accepted")
		}
	})
}

func TestAtomicScriptsAndConnectionTransactions(t *testing.T) {
	ctx := context.Background()
	each(t, true, func(t *testing.T, c client.Conn, s *server) {
		kind := "Item_" + c.Transport()
		if _, err := c.Sambandha(ctx, sambandha.Request{Statement: "thing " + kind + " { sku: text NATURAL KEY, qty: int > 0 }"}); err != nil {
			t.Fatal(err)
		}
		// all or nothing: the second statement breaks qty > 0, so the first is undone
		_, err := c.Sambandha(ctx, sambandha.Request{
			Atomic: true,
			Statement: `INSERT INTO ` + kind + ` { sku: :a, qty: 1 }
			            INSERT INTO ` + kind + ` { sku: :b, qty: 0 }`,
			Params: map[string]any{"a": "A", "b": "B"},
		})
		if err == nil || !strings.Contains(err.Error(), "statement 2") {
			t.Fatalf("expected the second statement to fail, got %v", err)
		}
		res, err := c.Sambandha(ctx, sambandha.Request{Statement: `SELECT COUNT(*) AS n FROM ` + kind})
		if err != nil || res.Rows[0]["n"] != int64(0) {
			t.Fatalf("the atomic script was not undone: %+v %v", res, err)
		}
		if _, err := c.Sambandha(ctx, sambandha.Request{Atomic: true, Statement: `INSERT INTO ` + kind + ` { sku: :a, qty: 1 }; INSERT INTO ` + kind + ` { sku: :b, qty: 2 }`, Params: map[string]any{"a": "A", "b": "B"}}); err != nil {
			t.Fatal(err)
		}
		// a connection has no transaction of its own: BEGIN is refused with a way out
		for _, stmt := range []string{"BEGIN", "COMMIT", "ROLLBACK"} {
			if _, err := c.Sambandha(ctx, sambandha.Request{Statement: stmt}); err == nil || !strings.Contains(err.Error(), "atomic") {
				t.Fatalf("%s: %v", stmt, err)
			}
		}
	})
}

func TestAdoptedTablesOverTheWire(t *testing.T) {
	ctx := context.Background()
	each(t, true, func(t *testing.T, c client.Conn, s *server) {
		p, o := "persons_"+c.Transport(), "orders_"+c.Transport()
		for _, q := range []string{
			"CREATE TABLE " + p + " (id INTEGER PRIMARY KEY, email TEXT)",
			"CREATE TABLE " + o + " (id INTEGER PRIMARY KEY, person_id INTEGER, total INTEGER)",
			"INSERT INTO " + p + " VALUES (1, 'ada@x.com')",
		} {
			if _, err := c.Exec(ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		for _, stmt := range []string{
			"ADOPT TABLE " + p + " AS thing P_" + c.Transport() + " { email: NATURAL KEY }",
			"ADOPT TABLE " + o + " AS relation O_" + c.Transport() + " { person_id -> person: P_" + c.Transport() + " REFERENCED RESTRICT }",
		} {
			if _, err := c.Sambandha(ctx, sambandha.Request{Statement: stmt}); err != nil {
				t.Fatal(stmt, err)
			}
		}
		res, err := c.Sambandha(ctx, sambandha.Request{Command: "adopted"})
		if err != nil || !strings.Contains(fmt.Sprint(res.Rows), o) {
			t.Fatalf("adopted: %+v %v", res, err)
		}
		// plain SQL, sent as a Sambandha request, goes through the contracts and is mirrored
		if _, err := c.Sambandha(ctx, sambandha.Request{Statement: "INSERT INTO " + o + " (id, person_id, total) VALUES (:id, :pid, :total)",
			Params: map[string]any{"id": 7, "pid": 1, "total": 30}}); err != nil {
			t.Fatal(err)
		}
		rows, err := c.Query(ctx, "SELECT total FROM "+o+" WHERE id = ?", 7)
		if err != nil || len(rows.Data) != 1 || rows.Data[0][0] != int64(30) {
			t.Fatalf("mirror: %v %v", rows, err)
		}
		// a contract violation is refused before anything is written
		if _, err := c.Sambandha(ctx, sambandha.Request{Statement: "INSERT INTO " + o + " (id, person_id, total) VALUES (8, 99, 1)"}); err == nil {
			t.Fatal("an order for a missing person was accepted")
		}
		// and the same table cannot be written around the contracts over plain SQL
		if _, err := c.Exec(ctx, "INSERT INTO "+o+" VALUES (9, 1, 5)"); err == nil || !strings.Contains(err.Error(), "adopted") {
			t.Fatalf("a direct write to an adopted table: %v", err)
		}
	})
}

func TestCommands(t *testing.T) {
	ctx := context.Background()
	each(t, true, func(t *testing.T, c client.Conn, s *server) {
		if _, err := c.Sambandha(ctx, sambandha.Request{Statement: "thing Cmd_" + c.Transport() + " { code: text NATURAL KEY }"}); err != nil {
			t.Fatal(err)
		}
		if res, err := c.Sambandha(ctx, sambandha.Request{Command: "verify"}); err != nil || res.Plan != "ok" {
			t.Fatalf("verify: %+v %v", res, err)
		}
		res, err := c.Sambandha(ctx, sambandha.Request{Command: "kinds"})
		if err != nil || !strings.Contains(fmt.Sprint(res.Rows), "Cmd_"+c.Transport()) {
			t.Fatalf("kinds: %+v %v", res, err)
		}
		if res, err := c.Sambandha(ctx, sambandha.Request{Command: "stats"}); err != nil || len(res.Rows) == 0 {
			t.Fatalf("stats: %+v %v", res, err)
		}
		if _, err := c.Sambandha(ctx, sambandha.Request{Command: "nonsense"}); err == nil {
			t.Fatal("an unknown command was accepted")
		}
	})
}

func TestServerWithoutSambandhaSaysSo(t *testing.T) {
	each(t, false, func(t *testing.T, c client.Conn, s *server) {
		_, err := c.Sambandha(context.Background(), sambandha.Request{Statement: "SELECT 1"})
		if err == nil || !strings.Contains(strings.ToLower(err.Error()), "sambandha") {
			t.Fatalf("got %v", err)
		}
		// SQL on the same connection is unaffected
		if _, err := c.Query(context.Background(), "SELECT 1"); err != nil {
			t.Fatal(err)
		}
	})
}

func TestWrongTokenIsRefused(t *testing.T) {
	s := startServer(t, true)
	if _, err := client.Dial(s.tcp, client.Options{Token: "wrong"}); err == nil {
		t.Fatal("tcp accepted a wrong token")
	}
	c, err := client.Dial(s.http, client.Options{Token: "wrong"}) // /health needs no token
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Query(context.Background(), "SELECT 1"); err == nil || !strings.Contains(err.Error(), "token") {
		t.Fatalf("http query with a wrong token: %v", err)
	}
	if _, err := c.Sambandha(context.Background(), sambandha.Request{Statement: "SELECT 1"}); err == nil {
		t.Fatal("http Sambandha call with a wrong token was accepted")
	}
}

func TestSchemeAndAddressHandling(t *testing.T) {
	s := startServer(t, false)
	if _, err := client.Dial("ftp://x", client.Options{}); err != client.ErrUnsupportedScheme {
		t.Fatalf("got %v", err)
	}
	// a bare host:port means TCP
	c, err := client.Dial(strings.TrimPrefix(s.tcp, "tcp://"), client.Options{Token: token})
	if err != nil || c.Transport() != "tcp" {
		t.Fatalf("%v %v", c, err)
	}
	c.Close()
	if _, err := client.Dial("tcp://127.0.0.1:1", client.Options{}); err == nil {
		t.Fatal("dialing a closed port succeeded")
	}
}

func TestConcurrentCallsShareOneConnection(t *testing.T) {
	ctx := context.Background()
	each(t, true, func(t *testing.T, c client.Conn, s *server) {
		kind := "Cnt_" + c.Transport()
		if _, err := c.Sambandha(ctx, sambandha.Request{Statement: "thing " + kind + " { n: int NATURAL KEY }"}); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		errs := make(chan error, 40)
		for i := 0; i < 20; i++ {
			wg.Add(2)
			go func(i int) {
				defer wg.Done()
				_, err := c.Sambandha(ctx, sambandha.Request{Statement: "INSERT INTO " + kind + " { n: :n }", Params: map[string]any{"n": i}})
				errs <- err
			}(i)
			go func() {
				defer wg.Done()
				_, err := c.Query(ctx, "SELECT 1")
				errs <- err
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		res, err := c.Sambandha(ctx, sambandha.Request{Statement: "SELECT COUNT(*) AS n FROM " + kind})
		if err != nil || res.Rows[0]["n"] != int64(20) {
			t.Fatalf("%+v %v", res, err)
		}
	})
}

// Structs, pointers, maps, named arguments and scalars bind the same way over both
// transports as they do against a local database.
func TestBindingShapesOverTheWire(t *testing.T) {
	ctx := context.Background()
	type person struct {
		ID   int    `db:"id"`
		Name string `db:"name"`
		City string `json:"city"`
	}
	each(t, false, func(t *testing.T, c client.Conn, s *server) {
		table := "bound_" + c.Transport()
		if _, err := c.Exec(ctx, "CREATE TABLE "+table+" (id INTEGER, name TEXT, city TEXT)"); err != nil {
			t.Fatal(err)
		}
		ins := "INSERT INTO " + table + " VALUES (:id, :name, :city)"
		if _, err := c.Exec(ctx, ins, person{1, "Ada", "Pokhara"}); err != nil { // a struct
			t.Fatal(err)
		}
		if _, err := c.Exec(ctx, ins, &person{2, "Bob", "Dharan"}); err != nil { // a pointer to one
			t.Fatal(err)
		}
		if _, err := c.Exec(ctx, ins, map[string]any{"id": 3, "name": "Cy", "city": "Ilam"}); err != nil { // a map
			t.Fatal(err)
		}
		if _, err := c.Exec(ctx, ins, map[string]any{"id": 4, "name": "Di"}, cqlite.Named("city", "Jhapa")); err != nil { // a map and a named argument
			t.Fatal(err)
		}
		// positional ? and a named :name in one statement: each placeholder takes its own kind
		if _, err := c.Exec(ctx, "INSERT INTO "+table+" VALUES (?, :name, ?)", 5, "Lima", map[string]any{"name": "Ed"}); err != nil {
			t.Fatal(err)
		}
		rows, err := c.Query(ctx, "SELECT name FROM "+table+" WHERE id >= :lo AND city <> :skip ORDER BY id",
			map[string]any{"lo": 1, "skip": "Dharan"})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, r := range rows.Data {
			got = append(got, fmt.Sprint(r[0]))
		}
		if strings.Join(got, ",") != "Ada,Cy,Di,Ed" {
			t.Fatalf("rows %v", got)
		}
		// and a struct used as the filter
		rows, err = c.Query(ctx, "SELECT COUNT(*) FROM "+table+" WHERE name = :name", person{Name: "Bob"})
		if err != nil || rows.Data[0][0] != int64(1) {
			t.Fatalf("%v %v", rows, err)
		}
	})
}
