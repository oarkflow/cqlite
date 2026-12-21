// Remote access: the same database over TCP and HTTP, SQL and Sambandha.
//
// A warehouse service keeps its stock in one database that other services reach
// over the network. This program starts that server inside itself (what
// "cqlited -sambandha stock.sbd -protocols binary,http -token ..." does) and
// connects twice with the client package, once over TCP (the binary protocol)
// and once over HTTP, to show that both transports do the same things.
// Shows: client.Dial for tcp:// and http://; SQL with named and positional
// parameters; a Sambandha model declared and filled remotely; a WITH query and a
// UNION whose ORDER BY covers the whole result; one atomic script that either
// all happens or not at all; BEGIN refused on a connection (and why); an adopted
// SQL table written through the contracts while a direct write is refused; one
// shared token; a server without Sambandha saying so; and many goroutines
// sharing one connection.
// Interactively the same server answers the shell:
//
//	cqlite -connect tcp://127.0.0.1:7466 -token $TOKEN -lang sambandha
//
// Run: go run ./examples/sambandha_remote
// Expect: every check prints OK and the program exits 0.
package main

import (
	"context"
	"fmt"
	"net"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/client"
	"github.com/oarkflow/cqlite/sambandha"
	"github.com/oarkflow/cqlite/server/binaryproto"
	"github.com/oarkflow/cqlite/server/httpapi"
)

const token = "warehouse-secret"

// bin is one shelf slot; the struct binds by name straight into SQL, over either transport.
type bin struct {
	Shelf string `db:"shelf"`
	SKU   string `db:"sku"`
	Qty   int    `db:"qty"`
}

func main() {
	dir, err := os.MkdirTemp("", "sambandha-remote-")
	must(err)
	defer os.RemoveAll(dir)
	ctx := context.Background()

	srv := startServer(dir, true)
	defer srv.stop()
	fmt.Printf("server up: %s and %s\n\n", srv.tcp, srv.http)

	tcp, err := client.Dial(srv.tcp, client.Options{Token: token})
	must(err)
	defer tcp.Close()
	web, err := client.Dial(srv.http, client.Options{Token: token})
	must(err)
	defer web.Close()
	ok(fmt.Sprintf("connected over %s and over %s", tcp.Transport(), web.Transport()))

	// ---- 1. SQL: named and positional parameters, any transport reads what any wrote ---
	_, err = tcp.Exec(ctx, `CREATE TABLE bins (id INTEGER PRIMARY KEY, shelf TEXT, sku TEXT, qty INTEGER)`)
	must(err)
	for i, bin := range []bin{{"A1", "TEA", 40}, {"A2", "COFFEE", 15}, {"B1", "TEA", 25}} {
		r, err := tcp.Exec(ctx, `INSERT INTO bins (shelf, sku, qty) VALUES (:shelf, :sku, :qty)`, bin)
		must(err)
		expect(r.RowsAffected == 1 && r.LastInsertID == int64(i+1), "insert %d: %+v", i, r)
	}
	rows, err := web.Query(ctx, `SELECT sku, SUM(qty) AS units FROM bins WHERE qty >= ? GROUP BY sku ORDER BY sku`, 20)
	must(err)
	expect(len(rows.Data) == 1 && rows.Data[0][0] == "TEA" && rows.Data[0][1] == int64(65), "SQL over http: %v", rows.Data)
	ok("SQL written over TCP with named parameters, read over HTTP with a positional one: TEA = 65")

	// ---- 2. Sambandha: declare, fill and query remotely -------------------------------
	_, err = tcp.Sambandha(ctx, sambandha.Request{Statement: `
	  thing Supplier { code: text NATURAL KEY, name: text, city: text }
	  relation Delivery {
	    supplier: Supplier REFERENCED RESTRICT, sku: text, units: int > 0, cost: decimal > 0
	  }`})
	must(err)
	for _, s := range []map[string]any{
		{"code": "HIM", "name": "Himal Traders", "city": "Kathmandu"},
		{"code": "ILM", "name": "Ilam Estates", "city": "Ilam"},
	} {
		_, err = web.Sambandha(ctx, sambandha.Request{Statement: `INSERT INTO Supplier { code: :code, name: :name, city: :city }`, Params: s})
		must(err)
	}
	for _, d := range []map[string]any{
		{"s": "ILM", "sku": "TEA", "units": 100, "cost": "412.50"}, {"s": "ILM", "sku": "TEA", "units": 50, "cost": "210.25"},
		{"s": "HIM", "sku": "COFFEE", "units": 30, "cost": "300.00"}, {"s": "HIM", "sku": "TEA", "units": 20, "cost": "88.00"},
	} {
		_, err = tcp.Sambandha(ctx, sambandha.Request{Statement: `INSERT INTO Delivery { supplier: :s, sku: :sku, units: :units, cost: :cost }`, Params: d})
		must(err)
	}
	ok("a Sambandha model declared over TCP, suppliers added over HTTP, deliveries over TCP")

	const spend = `WITH spend AS (
	    SELECT supplier.name AS supplier, SUM(cost) AS total, SUM(units) AS units
	      FROM Delivery GROUP BY supplier.name)
	  SELECT supplier, total, units FROM spend WHERE total > :min ORDER BY total DESC`
	for _, c := range []client.Conn{tcp, web} {
		res, err := c.Sambandha(ctx, sambandha.Request{Statement: spend, Params: map[string]any{"min": 100}})
		must(err)
		expect(fmt.Sprint(res.Columns) == "[supplier total units]" && len(res.Rows) == 2, "%s: %+v", c.Transport(), res)
		expect(res.Rows[0]["supplier"] == "Ilam Estates" && fmt.Sprint(res.Rows[0]["total"]) == "622.75" && res.Rows[0]["units"] != nil,
			"%s: %v", c.Transport(), res.Rows[0])
		expect(fmt.Sprint(res.Rows[1]["total"]) == "388", "%s: %v", c.Transport(), res.Rows[1])
	}
	ok("a WITH query over both transports: Ilam Estates 622.75 (exact decimals), Himal Traders 388")

	res, err := web.Sambandha(ctx, sambandha.Request{Statement: `SELECT code FROM Supplier UNION SELECT city FROM Supplier ORDER BY code DESC LIMIT :n`,
		Params: map[string]any{"n": 3}})
	must(err)
	expect(fmt.Sprint(res.Rows) == "[map[code:Kathmandu] map[code:Ilam] map[code:ILM]]", "UNION ordered as a whole: %v", res.Rows)
	ok("UNION ... ORDER BY ... LIMIT orders and limits the whole result")

	// ---- 3. atomic scripts, and why BEGIN is refused ------------------------------------
	_, err = tcp.Sambandha(ctx, sambandha.Request{Atomic: true, Params: map[string]any{"code": "NEW", "name": "New Co", "bad": 0},
		Statement: `INSERT INTO Supplier { code: :code, name: :name, city: 'Pokhara' }
		            INSERT INTO Delivery { supplier: :code, sku: 'TEA', units: :bad, cost: 1 }`})
	expect(err != nil && strings.Contains(err.Error(), "statement 2"), "the second statement should fail: %v", err)
	res, err = web.Sambandha(ctx, sambandha.Request{Statement: `SELECT code FROM Supplier WHERE code = :c`, Params: map[string]any{"c": "NEW"}})
	must(err)
	expect(len(res.Rows) == 0, "the failed script left %v behind", res.Rows)
	ok("an atomic script that fails on its second statement leaves nothing behind")
	_, err = tcp.Sambandha(ctx, sambandha.Request{Statement: "BEGIN"})
	expect(err != nil && strings.Contains(err.Error(), "atomic"), "BEGIN on a connection: %v", err)
	ok("BEGIN is refused on a connection (other clients share it); atomic scripts are the way")

	// ---- 4. an adopted SQL table, through the wire ----------------------------------------
	_, err = web.Sambandha(ctx, sambandha.Request{Statement: `ADOPT TABLE bins AS thing Bin { shelf: NATURAL KEY }`})
	must(err)
	_, err = tcp.Sambandha(ctx, sambandha.Request{Statement: `UPDATE bins SET qty = :qty WHERE shelf = :shelf`, Params: map[string]any{"qty": 45, "shelf": "A1"}})
	must(err)
	rows, err = web.Query(ctx, `SELECT qty FROM bins WHERE shelf = :shelf`, map[string]any{"shelf": "A1"})
	must(err)
	expect(rows.Data[0][0] == int64(45), "the checked write did not reach the table: %v", rows.Data)
	_, err = tcp.Exec(ctx, `UPDATE bins SET qty = 0`)
	expect(err != nil && strings.Contains(err.Error(), "adopted"), "a direct write to an adopted table: %v", err)
	ok("plain SQL sent as a Sambandha request is checked and mirrored; the same SQL sent directly is refused")

	// ---- 5. the token, and a server with no Sambandha --------------------------------------
	_, err = client.Dial(srv.tcp, client.Options{Token: "not-the-token"})
	expect(err != nil, "tcp accepted a wrong token")
	intruder, err := client.Dial(srv.http, client.Options{Token: "not-the-token"})
	must(err) // /health is public; the first real call is what is refused
	_, err = intruder.Query(ctx, `SELECT 1`)
	expect(err != nil, "http accepted a wrong token")
	intruder.Close()
	ok("a wrong token is refused over both transports")

	plain := startServer(dir+"-plain", false)
	defer plain.stop()
	for _, target := range []string{plain.tcp, plain.http} {
		c, err := client.Dial(target, client.Options{Token: token})
		must(err)
		_, err = c.Sambandha(ctx, sambandha.Request{Statement: `SELECT 1`})
		expect(err != nil && strings.Contains(strings.ToLower(err.Error()), "sambandha"), "%s: %v", target, err)
		_, err = c.Query(ctx, `SELECT 1`)
		must(err) // SQL on that server is unaffected
		c.Close()
	}
	ok("a server started without Sambandha says so, and its SQL still works")

	// ---- 6. one connection, many goroutines --------------------------------------------------
	var wg sync.WaitGroup
	errs := make(chan error, 40)
	for i := 0; i < 20; i++ {
		wg.Add(2)
		go func(i int) {
			defer wg.Done()
			_, err := tcp.Sambandha(ctx, sambandha.Request{Statement: `INSERT INTO Supplier { code: :code, name: :name, city: 'X' }`,
				Params: map[string]any{"code": fmt.Sprintf("S%02d", i), "name": fmt.Sprintf("Supplier %d", i)}})
			errs <- err
		}(i)
		go func() {
			defer wg.Done()
			_, err := web.Query(ctx, `SELECT COUNT(*) FROM bins`)
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		must(err)
	}
	res, err = web.Sambandha(ctx, sambandha.Request{Statement: `SELECT COUNT(*) AS n FROM Supplier`})
	must(err)
	expect(res.Rows[0]["n"] == int64(22), "20 concurrent inserts plus 2: %v", res.Rows[0])
	ok("40 concurrent calls shared one connection per transport; all 20 inserts landed")

	res, err = tcp.Sambandha(ctx, sambandha.Request{Command: "verify"})
	must(err)
	expect(res.Plan == "ok", "verify: %+v", res)
	ok("verify over the wire: the server's log is intact")

	fmt.Println("\nOK: both transports, SQL and Sambandha, checked")
}

// ---------- an in-process server ----------

type server struct {
	tcp, http string
	stop      func()
}

// startServer serves a cQlite database, and (when withSambandha) a Sambandha database
// attached to it, over the binary protocol and over HTTP.
func startServer(dir string, withSambandha bool) *server {
	db, err := cqlite.Open(dir, cqlite.Options{SyncPolicy: cqlite.SyncOff})
	must(err)
	var samb *sambandha.DB
	if withSambandha {
		samb, err = sambandha.Open(":memory:", sambandha.Options{})
		must(err)
		samb.AttachSource(db)
	}
	web := httptest.NewServer((&httpapi.Server{DB: db, Token: token, Sambandha: samb}).Handler())
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	must(err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		(&binaryproto.Server{DB: db, Token: token, Sambandha: samb}).Serve(ctx, ln)
	}()
	time.Sleep(20 * time.Millisecond)
	return &server{tcp: "tcp://" + ln.Addr().String(), http: web.URL, stop: func() {
		cancel()
		<-done
		web.Close()
		if samb != nil {
			samb.Close()
		}
		db.Close()
		os.RemoveAll(dir)
	}}
}

// ---------- helpers ----------

func expect(cond bool, format string, args ...any) {
	if !cond {
		panic("unexpected result: " + fmt.Sprintf(format, args...))
	}
}

func ok(what string) { fmt.Println("OK  ", what) }

func must(err error) {
	if err != nil {
		panic(err)
	}
}
