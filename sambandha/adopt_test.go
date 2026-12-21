package sambandha

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
)

// Normal tables: what ADOPT TABLE and ExecSQL do with the shapes real tables have.

func legacySource(t *testing.T) *cqlite.DB {
	t.Helper()
	src, err := cqlite.Open(filepath.Join(t.TempDir(), "src.db"), cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { src.Close() })
	return src
}

func sqlExec(t *testing.T, src *cqlite.DB, q string, args ...any) {
	t.Helper()
	if _, err := src.Exec(context.Background(), q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func sqlInt(t *testing.T, src *cqlite.DB, q string, args ...any) string {
	t.Helper()
	rows, err := src.Query(context.Background(), q, args...)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	r, ok := rows.Next()
	if !ok {
		return ""
	}
	return fmt.Sprint(r[0])
}

func TestExecSQLInsertWithoutAnIDLetsLaterRowsReferToIt(t *testing.T) {
	src := legacySource(t)
	sqlExec(t, src, `CREATE TABLE customers (id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT, name TEXT)`)
	sqlExec(t, src, `CREATE TABLE invoices (id INTEGER PRIMARY KEY AUTOINCREMENT, customer_id INTEGER, number TEXT, total INTEGER)`)
	sqlExec(t, src, `INSERT INTO customers (email, name) VALUES (:e, :n)`, cqlite.Named("e", "a@x"), cqlite.Named("n", "Ann"))
	db, _ := Open(":memory:", Options{})
	db.AttachSource(src)
	mustExec(t, db, `ADOPT TABLE customers AS thing Customer { email: NATURAL KEY }`)
	mustExec(t, db, `ADOPT TABLE invoices AS relation Invoice { customer_id -> customer: Customer REFERENCED RESTRICT, number: NATURAL KEY }`)

	// the application does not give an id: the table assigns it
	if _, err := db.ExecSQL(`INSERT INTO customers (email, name) VALUES (:e, :n)`, map[string]any{"e": "b@x", "n": "Bob"}); err != nil {
		t.Fatal(err)
	}
	bobID := sqlInt(t, src, `SELECT id FROM customers WHERE email = :e`, cqlite.Named("e", "b@x"))
	if bobID != "2" {
		t.Fatalf("the table should have assigned id 2, got %q", bobID)
	}
	// ...and a following statement can refer to that new row by the id the table gave it
	if _, err := db.ExecSQL(`INSERT INTO invoices (customer_id, number, total) VALUES (:c, :n, :t)`,
		map[string]any{"c": 2, "n": "I-1", "t": 40}); err != nil {
		t.Fatalf("an invoice for the customer just added: %v", err)
	}
	// several rows in one statement get consecutive ids, each usable
	if _, err := db.ExecSQL(`INSERT INTO customers (email, name) VALUES ('c@x', 'Cy'), ('d@x', 'Di')`); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int{3, 4} {
		if _, err := db.ExecSQL(`INSERT INTO invoices (customer_id, number, total) VALUES (:c, :n, 1)`,
			map[string]any{"c": id, "n": fmt.Sprintf("I-%d", id)}); err != nil {
			t.Fatalf("customer %d: %v", id, err)
		}
	}
	// the contract state and the table agree, and the log says so
	if err := db.Verify(); err != nil {
		t.Fatal(err)
	}
	rows, _ := db.Query(`SELECT customer.name AS who, SUM(total) AS t FROM Invoice GROUP BY customer.name ORDER BY who`)
	if len(rows) != 3 || rows[0]["who"] != "Bob" {
		t.Fatalf("%v", rows)
	}
	// deleting the new customer is refused while an invoice refers to it (the contract knows the row)
	if _, err := db.ExecSQL(`DELETE FROM customers WHERE id = :id`, map[string]any{"id": 2}); err == nil {
		t.Fatal("a customer with an invoice was deleted")
	}
}

func TestTablesWithoutAnIDColumnWork(t *testing.T) {
	src := legacySource(t)
	sqlExec(t, src, `CREATE TABLE countries (code TEXT PRIMARY KEY, name TEXT)`)
	sqlExec(t, src, `CREATE TABLE stock (shelf TEXT, sku TEXT, qty INTEGER, PRIMARY KEY (shelf, sku))`)
	sqlExec(t, src, `INSERT INTO countries VALUES ('NP', 'Nepal')`)
	sqlExec(t, src, `INSERT INTO stock VALUES ('A1', 'TEA', 5)`)
	db, _ := Open(":memory:", Options{})
	db.AttachSource(src)
	mustExec(t, db, `ADOPT TABLE countries AS thing Country { code: NATURAL KEY }`)
	mustExec(t, db, `ADOPT TABLE stock AS thing Stock { sku: NATURAL KEY }`)
	// inserting without an id, into a table that has none, is simply an insert
	if _, err := db.ExecSQL(`INSERT INTO countries (code, name) VALUES (:c, :n)`, map[string]any{"c": "IN", "n": "India"}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecSQL(`UPDATE countries SET name = :n WHERE code = :c`, map[string]any{"c": "NP", "n": "Nepal!"}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecSQL(`UPDATE stock SET qty = :q WHERE sku = :s`, map[string]any{"q": 9, "s": "TEA"}); err != nil {
		t.Fatal(err)
	}
	if got := sqlInt(t, src, `SELECT qty FROM stock WHERE sku = 'TEA'`); got != "9" {
		t.Fatalf("qty %s", got)
	}
	if err := db.Verify(); err != nil {
		t.Fatal(err)
	}
	rows, _ := db.Query(`SELECT name FROM Country ORDER BY name`)
	if len(rows) != 2 {
		t.Fatalf("%v", rows)
	}
}

func TestAdoptNamesTheOrphanRows(t *testing.T) {
	src := legacySource(t)
	sqlExec(t, src, `CREATE TABLE invoices (id INTEGER PRIMARY KEY, number TEXT)`)
	sqlExec(t, src, `CREATE TABLE payments (id INTEGER PRIMARY KEY, invoice_id INTEGER, amount INTEGER)`)
	sqlExec(t, src, `INSERT INTO invoices VALUES (1, 'I1')`)
	sqlExec(t, src, `INSERT INTO payments VALUES (1, 1, 5), (2, 999, 7), (3, 998, 9)`)
	db, _ := Open(":memory:", Options{})
	db.AttachSource(src)
	// the parent is not adopted yet: say so, not "orphan"
	_, err := db.Exec(`ADOPT TABLE payments AS relation Payment { invoice_id -> invoice: Invoice REFERENCED RESTRICT }`)
	if err == nil || !strings.Contains(err.Error(), "ADOPT Invoice first") {
		t.Fatalf("parent not adopted: %v", err)
	}
	mustExec(t, db, `ADOPT TABLE invoices AS thing Invoice { number: NATURAL KEY }`)
	_, err = db.Exec(`ADOPT TABLE payments AS relation Payment { invoice_id -> invoice: Invoice REFERENCED RESTRICT }`)
	if err == nil {
		t.Fatal("a table with orphan rows was adopted")
	}
	for _, want := range []string{"2 row(s)", "payments.id=2", "invoice_id=999", "payments.id=3"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("the error should say %q: %v", want, err)
		}
	}
	// nothing half-adopted is left behind
	if len(db.AdoptedTables()) != 1 {
		t.Fatalf("adopted: %v", db.AdoptedTables())
	}
	for _, k := range db.Kinds() {
		if k.Name == "Payment" {
			t.Fatal("the failed ADOPT left a Payment kind")
		}
	}
	// once the data is fixed, it adopts
	sqlExec(t, src, `DELETE FROM payments WHERE invoice_id > 900`)
	mustExec(t, db, `ADOPT TABLE payments AS relation Payment { invoice_id -> invoice: Invoice REFERENCED RESTRICT }`)
}

func TestReleaseDropsTheMirrorAndRefusesWhileReferenced(t *testing.T) {
	src := legacySource(t)
	sqlExec(t, src, `CREATE TABLE customers (id INTEGER PRIMARY KEY, email TEXT)`)
	sqlExec(t, src, `CREATE TABLE invoices (id INTEGER PRIMARY KEY, customer_id INTEGER, number TEXT)`)
	sqlExec(t, src, `INSERT INTO customers VALUES (1, 'a@x'), (2, 'b@x')`)
	sqlExec(t, src, `INSERT INTO invoices VALUES (1, 1, 'I1'), (2, 2, 'I2')`)
	db, _ := Open(":memory:", Options{})
	db.AttachSource(src)
	adopt := func() {
		mustExec(t, db, `ADOPT TABLE customers AS thing Customer { email: NATURAL KEY }`)
		mustExec(t, db, `ADOPT TABLE invoices AS relation Invoice { customer_id -> customer: Customer REFERENCED RESTRICT, number: NATURAL KEY }`)
	}
	adopt()
	// the parent cannot go while rows of another adopted table point at it
	if _, err := db.Exec(`RELEASE THING Customer`); err == nil || !strings.Contains(err.Error(), "still point at it") {
		t.Fatalf("released a referenced table: %v", err)
	}
	if err := db.Verify(); err != nil {
		t.Fatalf("a refused RELEASE must change nothing: %v", err)
	}
	mustExec(t, db, `RELEASE RELATION Invoice`)
	mustExec(t, db, `RELEASE THING Customer`)
	if len(db.st.Nodes) != 0 {
		t.Fatalf("the mirrored rows were left behind: %d nodes", len(db.st.Nodes))
	}
	// the table itself is untouched and writable again
	sqlExec(t, src, `UPDATE customers SET email = :e WHERE id = 1`, cqlite.Named("e", "z@x"))
	if got := sqlInt(t, src, `SELECT COUNT(*) FROM customers`); got != "2" {
		t.Fatalf("rows %s", got)
	}
	// adopting again starts clean: no duplicates
	adopt()
	rows, _ := db.Query(`SELECT COUNT(*) AS n FROM Customer`)
	if rows[0]["n"] != int64(2) {
		t.Fatalf("after RELEASE and ADOPT: %v customers", rows[0]["n"])
	}
	if err := db.Verify(); err != nil {
		t.Fatal(err)
	}
}

func TestVerifyDetectsATableChangedBehindTheContracts(t *testing.T) {
	src := legacySource(t)
	sqlExec(t, src, `CREATE TABLE items (id INTEGER PRIMARY KEY, sku TEXT)`)
	sqlExec(t, src, `INSERT INTO items VALUES (1, 'A'), (2, 'B')`)
	db, _ := Open(":memory:", Options{})
	db.AttachSource(src)
	mustExec(t, db, `ADOPT TABLE items AS thing Item { sku: NATURAL KEY }`)
	if err := db.Verify(); err != nil {
		t.Fatal(err)
	}
	// another process (modelled by lifting the guard) writes the table directly
	src.SetAuthorizer(nil)
	sqlExec(t, src, `INSERT INTO items VALUES (3, 'C')`)
	err := db.Verify()
	if err == nil || !strings.Contains(err.Error(), "outside ExecSQL") || !strings.Contains(err.Error(), "3 rows") {
		t.Fatalf("drift not reported: %v", err)
	}
	// RELEASE and ADOPT again resynchronise
	mustExec(t, db, `RELEASE THING Item`)
	mustExec(t, db, `ADOPT TABLE items AS thing Item { sku: NATURAL KEY }`)
	if err := db.Verify(); err != nil {
		t.Fatalf("after resync: %v", err)
	}
	rows, _ := db.Query(`SELECT COUNT(*) AS n FROM Item`)
	if rows[0]["n"] != int64(3) {
		t.Fatalf("%v", rows)
	}
}
