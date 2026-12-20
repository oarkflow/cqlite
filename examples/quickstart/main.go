// Quickstart: a customer directory for a small SaaS product.
//
// Scenario: your app keeps its customers in one embedded database file. This
// walks the whole life of that file: create a schema with constraints, insert
// with positional and named parameters, store a JSON profile per customer,
// query and update inside the JSON, close the database, and open it again to
// show the data is still there.
//
// Shows:    Open, Exec, Query, Named parameters, JSON functions, constraints
//
//	(NOT NULL, UNIQUE), Checkpoint, reopening a file.
//
// Run:      go run ./examples/quickstart
// Expect:   two customers listed, a duplicate e-mail rejected, one customer
//
//	removed, and the remaining one still present after a reopen.
package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	cqlite "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "quickstart:", err)
		os.Exit(1)
	}
}

func expect(ok bool, what string) {
	if !ok {
		fmt.Fprintln(os.Stderr, "quickstart: unexpected result:", what)
		os.Exit(1)
	}
}

func main() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "cqlite-quickstart")
	must(err)
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "customers.cq")

	// A file-backed database. ":memory:" would give a private in-memory one.
	db, err := cqlite.Open(path, cqlite.Options{})
	must(err)

	_, err = db.Exec(ctx, `CREATE TABLE customers (
		id      INTEGER PRIMARY KEY,
		name    TEXT NOT NULL,
		email   TEXT UNIQUE,
		profile JSON
	)`)
	must(err)

	// Positional parameters (?) and named ones (:name) both work.
	_, err = db.Exec(ctx, `INSERT INTO customers(name, email, profile) VALUES (?, ?, ?)`,
		"Ada Lovelace", "ada@example.test", `{"plan":"enterprise","seats":25}`)
	must(err)
	_, err = db.Exec(ctx, `INSERT INTO customers(name, email, profile) VALUES (:name, :email, :profile)`,
		cqlite.Named("name", "Grace Hopper"), cqlite.Named("email", "grace@example.test"),
		cqlite.Named("profile", map[string]any{"plan": "team", "seats": 5})) // a Go map is stored as JSON
	must(err)

	// The constraints are enforced by the database, not by your application.
	_, err = db.Exec(ctx, `INSERT INTO customers(name, email) VALUES ('Imposter', 'ada@example.test')`)
	fmt.Println("duplicate e-mail rejected:", err != nil && strings.Contains(err.Error(), "unique"))
	expect(err != nil, "a duplicate e-mail must be rejected")

	// Query and change values inside the JSON document.
	_, err = db.Exec(ctx, `UPDATE customers SET profile = json_set(profile, '$.seats', 10) WHERE json_extract(profile, '$.plan') = 'team'`)
	must(err)

	fmt.Println("customers:")
	rows, err := db.Query(ctx, `SELECT id, name, json_extract(profile, '$.plan'), json_extract(profile, '$.seats') FROM customers ORDER BY id`)
	must(err)
	n := 0
	for row, ok := rows.Next(); ok; row, ok = rows.Next() {
		fmt.Printf("  #%v %-14v plan=%-10v seats=%v\n", row[0], row[1], row[2], row[3])
		n++
	}
	expect(n == 2, "two customers")

	// Remove one, flush the write-ahead log into the main file, and close.
	_, err = db.Exec(ctx, `DELETE FROM customers WHERE json_extract(profile, '$.plan') = 'team'`)
	must(err)
	must(db.Checkpoint(ctx))
	must(db.Close())

	// Open the same file again: nothing was lost.
	db, err = cqlite.Open(path, cqlite.Options{})
	must(err)
	defer db.Close()
	rows, err = db.Query(ctx, `SELECT name FROM customers`)
	must(err)
	row, ok := rows.Next()
	expect(ok && row[0] == "Ada Lovelace", "the remaining customer survives a reopen")
	fmt.Println("after reopening the file:", row[0])
}
