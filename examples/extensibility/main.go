// Extensibility and rich SQL: teaching the database your own domain.
//
// Scenario: a catalogue service wants SQL to understand its own concepts: a
// slugify() function for URLs, strongly typed columns (UUID, DECIMAL, BOOLEAN,
// JSONB), columns computed from other columns, safe repeatable writes with
// upsert and RETURNING, streaming large results row by row, full-text search
// and window functions, all without leaving SQL.
//
// Shows:    RegisterFunction, prepared statements, QueryEach streaming, STRICT
//
//	tables with extended types, generated columns, upsert with
//	RETURNING, JSON, FTS5, window functions and savepoints.
//
// Run:      go run ./examples/extensibility
// Expect:   a section per feature ("== user-defined functions ==" and so on),
//
//	each printing the rows it produced.
package main

import (
	"context"
	"fmt"
	"log"
	"strings"

	db "github.com/oarkflow/cqlite"
)

func main() {
	ctx := context.Background()
	d, err := db.Open(":memory:", db.Options{})
	check(err)
	defer d.Close()

	// --- User-defined scalar functions ------------------------------------
	fmt.Println("== user-defined functions ==")
	db.RegisterFunction("slugify", func(args []any) (any, error) {
		if len(args) != 1 || args[0] == nil {
			return nil, nil
		}
		s := strings.ToLower(fmt.Sprint(args[0]))
		return strings.Join(strings.Fields(s), "-"), nil
	})
	defer db.UnregisterFunction("slugify")
	fmt.Println(scalar(ctx, d, `SELECT slugify('Hello Embedded World')`))

	// --- Extended types in a STRICT table ----------------------------------
	fmt.Println("\n== extended types (STRICT) ==")
	exec(ctx, d, `CREATE TABLE products (
		id        INTEGER PRIMARY KEY,
		sku       UUID NOT NULL,
		name      TEXT NOT NULL,
		price     DECIMAL(10,2) NOT NULL,
		in_stock  BOOLEAN NOT NULL DEFAULT 1,
		tags      TEXT,
		attrs     JSONB,
		slug      TEXT GENERATED ALWAYS AS (slugify(name)) VIRTUAL
	) STRICT`)
	exec(ctx, d, `INSERT INTO products(sku,name,price,attrs,tags) VALUES
		(uuid(), 'Blue Widget',  '19.99', '{"color":"blue","dims":{"w":3,"h":4}}', 'tools,blue'),
		(uuid(), 'Red Gadget',   '5.10',  '{"color":"red","dims":{"w":1,"h":1}}',  'toys'),
		(uuid(), 'Green Gizmo',  '0.30',  '{"color":"green"}',                     'tools')`)
	_, err = d.Exec(ctx, `INSERT INTO products(sku,name,price,attrs) VALUES ('not-a-uuid','x','1','{}')`)
	fmt.Println("invalid UUID rejected:", err != nil)
	_, err = d.Exec(ctx, `INSERT INTO products(sku,name,price,attrs) VALUES (uuid(),'y','1','{bad json')`)
	fmt.Println("invalid JSON rejected:", err != nil)

	// Exact decimal arithmetic — no 0.1+0.2 float error.
	fmt.Println("exact sum:", scalar(ctx, d, `SELECT decimal_add('19.99', decimal_add('5.10','0.30'))`))
	fmt.Println("slug (generated):", scalar(ctx, d, `SELECT slug FROM products WHERE id=1`))
	fmt.Println("json path:", scalar(ctx, d, `SELECT json_extract(attrs,'$.dims.w') FROM products WHERE id=1`))

	// --- Prepared statements ------------------------------------------------
	fmt.Println("\n== prepared statements ==")
	ins, err := d.Prepare(ctx, `INSERT INTO products(sku,name,price,attrs) VALUES (uuid(), ?, ?, '{}')`)
	check(err)
	fmt.Println("placeholders:", ins.NumInput())
	for i, n := range []string{"Alpha", "Beta", "Gamma"} {
		_, err = ins.Exec(ctx, n, fmt.Sprintf("%d.00", i+1))
		check(err)
	}
	fmt.Println("products now:", scalar(ctx, d, `SELECT count(*) FROM products`))

	// --- Upsert + RETURNING ---------------------------------------------------
	fmt.Println("\n== upsert / RETURNING ==")
	exec(ctx, d, `CREATE TABLE counters (name TEXT PRIMARY KEY, n INTEGER NOT NULL)`)
	for i := 0; i < 3; i++ {
		rows, err := d.Query(ctx, `INSERT INTO counters VALUES ('visits', 1)
			ON CONFLICT(name) DO UPDATE SET n = n + 1 RETURNING name, n`)
		check(err)
		r, _ := rows.Next()
		fmt.Printf("  %v = %v\n", r[0], r[1])
	}

	// --- Streaming rows ----------------------------------------------------------
	fmt.Println("\n== QueryEach ==")
	total := 0
	err = d.QueryEach(ctx, `SELECT name, price FROM products ORDER BY id LIMIT 4`, nil, func(row []any) error {
		total++
		fmt.Printf("  %-12v %v\n", row[0], row[1])
		return nil
	})
	check(err)
	fmt.Println("streamed:", total)

	// --- Window functions + CTE ------------------------------------------------
	fmt.Println("\n== window functions ==")
	rows, err := d.Query(ctx, `
		WITH ranked AS (
			SELECT name, CAST(price AS REAL) AS p,
			       rank() OVER (ORDER BY CAST(price AS REAL) DESC) AS rnk,
			       sum(CAST(price AS REAL)) OVER (ORDER BY id) AS running
			FROM products)
		SELECT name, p, rnk, round(running,2) FROM ranked WHERE rnk <= 3 ORDER BY rnk`)
	check(err)
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		fmt.Printf("  #%v %-12v %6v running=%v\n", r[2], r[0], r[1], r[3])
	}

	// --- Full-text search ------------------------------------------------------
	fmt.Println("\n== FTS5 ==")
	exec(ctx, d, `CREATE VIRTUAL TABLE articles USING fts5(title, body)`)
	exec(ctx, d, `INSERT INTO articles VALUES
		('Embedded databases', 'A pure Go database engine with no CGO'),
		('Cooking pasta',      'Boil water, add salt, cook the pasta'),
		('Write-ahead logs',   'Durable commits via a write-ahead log in the database')`)
	rows, err = d.Query(ctx, `SELECT title, snippet(articles, 1, '[', ']', '…', 6)
		FROM articles WHERE articles MATCH 'database' ORDER BY bm25(articles)`)
	check(err)
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		fmt.Printf("  %-20v %v\n", r[0], r[1])
	}

	// --- Savepoints -------------------------------------------------------------
	fmt.Println("\n== savepoints ==")
	tx, err := d.Begin(ctx, db.TxOptions{})
	check(err)
	_, _ = tx.Exec(ctx, `INSERT INTO counters VALUES ('a', 1)`)
	_, _ = tx.Exec(ctx, `SAVEPOINT sp1`)
	_, _ = tx.Exec(ctx, `INSERT INTO counters VALUES ('b', 2)`)
	_, _ = tx.Exec(ctx, `ROLLBACK TO sp1`)
	check(tx.Commit())
	fmt.Println("counters:", scalar(ctx, d, `SELECT group_concat(name) FROM (SELECT name FROM counters ORDER BY name)`))
}

func exec(ctx context.Context, d *db.DB, q string, args ...any) {
	if _, err := d.Exec(ctx, q, args...); err != nil {
		log.Fatalf("%s: %v", q, err)
	}
}

func scalar(ctx context.Context, d *db.DB, q string) any {
	rows, err := d.Query(ctx, q)
	check(err)
	row, _ := rows.Next()
	return row[0]
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
