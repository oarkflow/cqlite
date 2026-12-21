// Legacy billing database: add contracts to existing SQL tables, change no code.
//
// A billing system already has three ordinary tables (customers, invoices,
// payments) and application code that writes them with SQL. Nobody wants to
// migrate the data or rewrite that code, but orphan invoices and half-deleted
// customers keep happening. ADOPT TABLE puts the tables under Sambandha's
// contracts: the tables stay where they are and stay ordinary SQL tables, the
// old SQL keeps working through ExecSQL, and it is now checked before anything
// is written. (ADOPT reads the rows once into Sambandha's own state, which is
// what lets it follow links without a JOIN; ExecSQL keeps that copy and the
// table identical, and Verify reports a table that was changed any other way.)
// Shows: ADOPT TABLE over existing rows, nothing migrated; path queries,
// GROUP BY and a CTE over those tables with no JOIN written; legacy INSERT /
// UPDATE through ExecSQL bound by name from structs and maps,
// including an INSERT that lets the table assign the id (autoincrement) and a
// later row that refers to it; a missing customer, a restricted delete, an
// unknown column and smuggled SQL all refused with nothing changed; a direct
// write around the contracts refused; the SQL table and the contracts staying
// identical; and RELEASE handing a table back.
// Run: go run ./examples/sambandha_legacy_sql
// Expect: every check prints OK and the program exits 0.
package main

import (
	"context"
	"fmt"
	"math/big"
	"os"
	"strings"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/sambandha"
)

// The rows the old system already holds. Structs and maps bind straight into SQL by name.
type customer struct {
	ID    int    `db:"id"`
	Email string `db:"email"`
	Name  string `db:"name"`
}

type invoice struct {
	ID       int    `db:"id"`
	Customer int    `db:"customer"`
	Number   string `db:"number"`
	Total    int    `db:"total"`
}

type payment struct {
	ID      int    `db:"id"`
	Invoice int    `db:"invoice"`
	Amount  int    `db:"amount"`
	On      string `db:"on"`
}

func main() {
	dir, err := os.MkdirTemp("", "sambandha-legacy-")
	must(err)
	defer os.RemoveAll(dir)
	ctx := context.Background()

	// ---- the legacy database: plain SQL tables with rows already in them ----------
	src, err := cqlite.Open(dir, cqlite.Options{SyncPolicy: cqlite.SyncOff})
	must(err)
	defer src.Close()
	for _, ddl := range []string{
		`CREATE TABLE customers (id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT, name TEXT)`,
		`CREATE TABLE invoices (id INTEGER PRIMARY KEY AUTOINCREMENT, customer_id INTEGER, number TEXT, total INTEGER)`,
		`CREATE TABLE payments (id INTEGER PRIMARY KEY AUTOINCREMENT, invoice_id INTEGER, amount INTEGER, paid_on TEXT)`,
	} {
		_, err := src.Exec(ctx, ddl)
		must(err)
	}
	for _, c := range []customer{{1, "asha@acme.example", "Asha Gurung"}, {2, "binod@acme.example", "Binod Rai"}, {3, "chitra@acme.example", "Chitra Shrestha"}} {
		_, err := src.Exec(ctx, `INSERT INTO customers VALUES (:id, :email, :name)`, c)
		must(err)
	}
	for _, inv := range []invoice{{1, 1, "INV-001", 500}, {2, 1, "INV-002", 250}, {3, 2, "INV-003", 900}, {4, 3, "INV-004", 120}} {
		_, err := src.Exec(ctx, `INSERT INTO invoices VALUES (:id, :customer, :number, :total)`, inv)
		must(err)
	}
	for _, p := range []payment{{1, 1, 500, "2026-11-02"}, {2, 2, 100, "2026-11-20"}, {3, 3, 400, "2026-12-01"}, {4, 3, 500, "2026-12-15"}} {
		_, err := src.Exec(ctx, `INSERT INTO payments VALUES (:id, :invoice, :amount, :on)`, p)
		must(err)
	}
	fmt.Println("legacy database: 3 customers, 4 invoices, 4 payments, written by old code")

	// ---- adopt: contracts over the same tables --------------------------------------
	db, err := sambandha.Open(":memory:", sambandha.Options{})
	must(err)
	defer db.Close()
	db.AttachSource(src)
	exec(db, `ADOPT TABLE customers AS thing Customer { email: NATURAL KEY }`)
	exec(db, `ADOPT TABLE invoices AS relation Invoice {
	   customer_id -> customer: Customer REFERENCED RESTRICT, number: NATURAL KEY }`)
	exec(db, `ADOPT TABLE payments AS relation Payment { invoice_id -> invoice: Invoice REFERENCED RESTRICT }`)
	ok("ADOPT TABLE: three tables under contracts (rows imported once; the tables stay where they are)")

	// ---- 1. path queries over the old tables: no JOIN written -------------------------
	rows := query(db, `SELECT customer.name AS customer, SUM(total) AS billed, COUNT(*) AS invoices
	  FROM Invoice GROUP BY customer.name ORDER BY billed DESC`)
	billed := map[string]int{"Asha Gurung": 750, "Binod Rai": 900, "Chitra Shrestha": 120}
	expect(len(rows) == 3 && rows[0]["customer"] == "Binod Rai", "billing per customer: %v", rows)
	for _, r := range rows {
		equalRat("billed "+r["customer"].(string), r["billed"], big.NewRat(int64(billed[r["customer"].(string)]), 1))
	}
	ok("revenue per customer, grouped across the invoice -> customer link")

	rows = query(db, `WITH paid AS (SELECT invoice.number AS number, SUM(amount) AS received FROM Payment GROUP BY invoice.number)
	  SELECT number, total FROM Invoice WHERE number NOT IN (SELECT number FROM paid) ORDER BY number`)
	expect(len(rows) == 1 && rows[0]["number"] == "INV-004", "unpaid invoices: %v", rows)
	rows = query(db, `WITH paid AS (SELECT invoice.number AS number, SUM(amount) AS received FROM Payment GROUP BY invoice.number)
	  SELECT number, received FROM paid WHERE received < (SELECT AVG(received) FROM paid) ORDER BY number`)
	expect(len(rows) == 1 && rows[0]["number"] == "INV-002", "below-average payments: %v", rows)
	ok("a CTE over payments: the unpaid invoice (INV-004) and the smallest payer (INV-002)")

	// ---- 2. the old SQL still works, now checked ---------------------------------------
	// bound by name from a struct, a map and a struct. The application does not
	// choose the invoice id: the table assigns it (autoincrement), as it always did.
	_, err = db.ExecSQL(`INSERT INTO invoices (customer_id, number, total) VALUES (:customer, :number, :total)`,
		invoice{Customer: 2, Number: "INV-005", Total: 75})
	must(err)
	_, err = db.ExecSQL(`UPDATE invoices SET total = :total WHERE number = :number`, map[string]any{"number": "INV-005", "total": 80})
	must(err)
	// ...and the next statement refers to the invoice by the id the table gave it
	newID := sqlValue(ctx, src, `SELECT id FROM invoices WHERE number = :n`, map[string]any{"n": "INV-005"})
	expect(newID == "5", "the table should have assigned id 5, got %s", newID)
	_, err = db.ExecSQL(`INSERT INTO payments (invoice_id, amount, paid_on) VALUES (:invoice, :amount, :on)`,
		payment{Invoice: 5, Amount: 80, On: "2026-12-20"})
	must(err)
	ok("INSERT and UPDATE through ExecSQL, bound from structs and a map; the payment found the invoice the table numbered 5")

	// ---- 3. what the contracts refuse -------------------------------------------------
	before := snapshot(ctx, src)
	refused := []struct{ what, sql string }{
		{"an invoice for a customer that does not exist", `INSERT INTO invoices (id, customer_id, number, total) VALUES (9, 99, 'INV-009', 10)`},
		{"a payment for an invoice that does not exist", `INSERT INTO payments (id, invoice_id, amount, paid_on) VALUES (9, 99, 10, '2026-12-21')`},
		{"deleting a customer who still has invoices", `DELETE FROM customers WHERE id = 1`},
		{"deleting an invoice that has payments", `DELETE FROM invoices WHERE id = 1`},
		{"a duplicate invoice number", `INSERT INTO invoices (id, customer_id, number, total) VALUES (10, 1, 'INV-001', 10)`},
		{"an unknown column", `UPDATE invoices SET discount = 5 WHERE id = 1`},
		{"a WHERE the checker cannot see all of (OR 1 = 1)", `DELETE FROM payments WHERE id = 1 OR 1 = 1`},
		{"a second statement tacked on", `DELETE FROM payments WHERE id = 4; DROP TABLE invoices`},
	}
	for _, r := range refused {
		_, err := db.ExecSQL(r.sql)
		expect(err != nil, "%s was accepted", r.what)
		fmt.Printf("OK   refused: %s\n       (%v)\n", r.what, shorten(err))
	}
	expect(snapshot(ctx, src) == before, "a refused statement changed the legacy tables")
	ok("none of them changed a single row in the legacy tables")

	// ---- 4. no way around the contracts ------------------------------------------------
	for _, sql := range []string{`DELETE FROM invoices`, `DROP TABLE payments`, `UPDATE customers SET email = 'x'`} {
		_, err := src.Exec(ctx, sql)
		expect(err != nil && strings.Contains(err.Error(), "adopted"), "direct SQL %q was not refused: %v", sql, err)
	}
	expect(snapshot(ctx, src) == before, "direct SQL changed the tables")
	ok("direct SQL against the adopted tables is refused (DELETE, DROP, UPDATE), the rows are intact")
	// reading is never restricted: ordinary SQL on the same tables keeps working
	res, err := src.Query(ctx, `SELECT COUNT(*), SUM(total) FROM invoices WHERE customer_id = :c`, map[string]any{"c": 1})
	must(err)
	row1, _ := res.Next()
	expect(fmt.Sprint(row1[0]) == "2" && fmt.Sprint(row1[1]) == "750", "plain SQL read: %v", row1)
	ok("plain SQL SELECT on the adopted tables still works")

	// ---- 5. one truth ------------------------------------------------------------------
	n := query(db, `SELECT COUNT(*) AS n, SUM(total) AS total FROM Invoice`)
	sqlRows, err := src.Query(ctx, `SELECT COUNT(*), SUM(total) FROM invoices`)
	must(err)
	got, _ := sqlRows.Next()
	expect(fmt.Sprint(n[0]["n"]) == fmt.Sprint(got[0]) && fmt.Sprint(n[0]["total"]) == fmt.Sprint(got[1]),
		"the contracts see %v, the table has %v", n[0], got)
	must(db.Verify())
	ok(fmt.Sprintf("the contracts and the SQL table agree: %v invoices totalling %v", got[0], got[1]))

	// ---- 6. hand a table back ------------------------------------------------------------
	_, err = db.Exec(`RELEASE THING Customer`)
	expect(err != nil, "customers cannot be released while invoices still point at it")
	ok("RELEASE refuses a table other adopted tables still point at")
	exec(db, `RELEASE RELATION Payment`)
	_, err = src.Exec(ctx, `UPDATE payments SET paid_on = :on WHERE id = :id`, payment{ID: 1, On: "2026-12-31"})
	expect(err == nil, "a released table should accept direct SQL again: %v", err)
	ok("RELEASE: payments is an ordinary table again and accepts direct SQL")

	fmt.Println("\nOK: legacy tables under contracts, old SQL intact")
}

// sqlValue returns the first column of the first row of a query, as text.
func sqlValue(ctx context.Context, src *cqlite.DB, q string, args ...any) string {
	rows, err := src.Query(ctx, q, args...)
	must(err)
	r, ok := rows.Next()
	if !ok {
		return ""
	}
	return fmt.Sprint(r[0])
}

// snapshot is a fingerprint of the three legacy tables.
func snapshot(ctx context.Context, src *cqlite.DB) string {
	var b strings.Builder
	for _, q := range []string{
		`SELECT id, email, name FROM customers ORDER BY id`,
		`SELECT id, customer_id, number, total FROM invoices ORDER BY id`,
		`SELECT id, invoice_id, amount, paid_on FROM payments ORDER BY id`,
	} {
		rows, err := src.Query(ctx, q)
		must(err)
		for {
			r, ok := rows.Next()
			if !ok {
				break
			}
			fmt.Fprintln(&b, r...)
		}
	}
	return b.String()
}

func shorten(err error) string {
	s := err.Error()
	if len(s) > 110 {
		s = s[:107] + "..."
	}
	return s
}

// ---------- helpers ----------

func exec(db *sambandha.DB, statement string, args ...any) *sambandha.Result {
	r, err := db.Exec(statement, args...)
	must(err)
	return r
}

func query(db *sambandha.DB, statement string, args ...any) []map[string]any {
	rows, err := db.Query(statement, args...)
	must(err)
	return rows
}

func equalRat(label string, got any, want *big.Rat) {
	r, okay := new(big.Rat).SetString(fmt.Sprint(got))
	if !okay || r.Cmp(want) != 0 {
		panic(fmt.Sprintf("unexpected result: %s = %v, want %s", label, got, want.RatString()))
	}
}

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
