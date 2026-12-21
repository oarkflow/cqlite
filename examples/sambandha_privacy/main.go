// Right to erasure: remove a person's data for good, and prove it.
//
// A small online shop keeps customers with their addresses and orders. History
// is kept for audit, so an ordinary DELETE leaves the old values readable in
// the fact log. A customer asks to be forgotten; the shop must erase their
// personal data everywhere (rows, owned addresses and orders, and every earlier
// version in the history) while keeping the anonymous sales ledger that tax law
// requires.
// Shows: why DELETE is not erasure (AS OF still sees the old value); EXPLAIN
// PURGE previewing the effect without touching anything; PURGE of several people
// with one named, bound list; erasure reaching owned addresses and orders; the
// log file read back from disk to prove no personal value survives, while the
// statement text of the records that carried it is redacted; the log still
// verifying; other customers and the ledger untouched; and a reopened database
// agreeing with the live one.
// Run: go run ./examples/sambandha_privacy
// Expect: every check prints OK and the program exits 0.
package main

import (
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"

	"github.com/oarkflow/cqlite/sambandha"
)

type address struct {
	Street string `db:"street"`
	City   string `db:"city"`
}

type customer struct {
	Email     string    `db:"email"`
	Name      string    `db:"name"`
	Phone     string    `db:"phone"`
	Addresses []address `db:"addresses"`
}

type order struct {
	Customer string            `db:"customer"`
	Number   string            `db:"number"`
	Total    sambandha.Decimal `db:"total"`
}

// ledger rows carry no personal data: month and amount only.
type ledger struct {
	Month  string            `db:"month"`
	Amount sambandha.Decimal `db:"amount"`
}

var customers = []customer{
	{"asha@mail.example", "Asha Gurung", "+977-9800000001", []address{{"12 Lakeside Road", "Pokhara"}}},
	{"binod@mail.example", "Binod Rai", "+977-9800000002", []address{{"4 Temple Lane", "Kathmandu"}, {"9 Hill Street", "Dharan"}}},
	{"chitra@mail.example", "Chitra Shrestha", "+977-9800000003", []address{{"77 Market Square", "Bhaktapur"}}},
	{"dipak@mail.example", "Dipak Karki", "+977-9800000004", []address{{"3 River Bank", "Biratnagar"}}},
	{"esha@mail.example", "Esha Thapa", "+977-9800000005", []address{{"21 Garden Close", "Lalitpur"}}},
}

var orders = []order{
	{"asha@mail.example", "ORD-1001", "49.90"}, {"asha@mail.example", "ORD-1002", "15.00"},
	{"binod@mail.example", "ORD-1003", "120.00"}, {"chitra@mail.example", "ORD-1004", "33.25"},
	{"dipak@mail.example", "ORD-1005", "8.75"}, {"dipak@mail.example", "ORD-1006", "64.10"},
	{"esha@mail.example", "ORD-1007", "27.00"},
}

func main() {
	dir, err := os.MkdirTemp("", "sambandha-privacy-")
	must(err)
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "shop.sambandha")

	db, err := sambandha.Open(path, sambandha.Options{SyncOff: true})
	must(err)
	exec(db, `
 thing Address { street: text, city: text }
 thing Customer {
  email: text NATURAL KEY, name: text, phone: text,
  addresses: Address[] OWNED
 }
 relation Order { customer: Customer OWNED-BY, number: text NATURAL KEY, total: decimal > 0 }
 thing Ledger { month: text, amount: decimal > 0 }`)

	_, err = db.ExecBatch(`INSERT INTO Customer { email: :email, name: :name, phone: :phone, addresses: :addresses }`, customers)
	must(err)
	_, err = db.ExecBatch(`INSERT INTO Order { customer: :customer, number: :number, total: :total }`, orders)
	must(err)
	// the anonymous ledger: written at sale time, with no link to any customer
	var books []ledger
	for _, o := range orders {
		books = append(books, ledger{"2026-12", o.Total})
	}
	_, err = db.ExecBatch(`INSERT INTO Ledger { month: :month, amount: :amount }`, books)
	must(err)
	var ledgerTotal big.Rat
	for _, o := range orders {
		r, _ := new(big.Rat).SetString(string(o.Total))
		ledgerTotal.Add(&ledgerTotal, r)
	}

	forgotten := []string{"binod@mail.example", "dipak@mail.example"}
	asking := forgotten[0]
	fmt.Printf("%d customers, %d orders; %d people ask to be forgotten\n\n", len(customers), len(orders), len(forgotten))

	// ---- 1. a DELETE is not erasure ---------------------------------------------
	before := db.Stats()["tx"]
	exec(db, `UPDATE Customer SET phone = :phone WHERE email = :email`, map[string]any{"email": asking, "phone": "+977-9811111111"})
	exec(db, `DELETE FROM Customer WHERE email = :email`, map[string]any{"email": "esha@mail.example"})
	rows := query(db, `SELECT name FROM Customer AS OF :tx WHERE email = :email`, map[string]any{"tx": before, "email": "esha@mail.example"})
	expect(len(rows) == 1 && rows[0]["name"] == "Esha Thapa", "history should still hold Esha after a plain DELETE: %v", rows)
	ok("after DELETE, AS OF still shows Esha's name: the history keeps what DELETE removes")
	// Esha was only an example of the point: put her, and her order, back for the rest of it
	_, err = db.ExecBatch(`INSERT INTO Customer { email: :email, name: :name, phone: :phone, addresses: :addresses }`, customers[4:])
	must(err)
	_, err = db.ExecBatch(`INSERT INTO Order { customer: :customer, number: :number, total: :total }`, orders[6:])
	must(err)

	// ---- 2. preview, then erase --------------------------------------------------
	plan := exec(db, `EXPLAIN PURGE FROM Customer WHERE email IN (:emails)`, map[string]any{"emails": forgotten})
	expect(strings.Contains(plan.Plan, "plan for") && plan.Affected >= len(forgotten), "EXPLAIN PURGE: %+v", plan)
	expect(len(query(db, `SELECT email FROM Customer WHERE email IN (:emails)`, map[string]any{"emails": forgotten})) == len(forgotten),
		"EXPLAIN PURGE must not change anything")
	ok(fmt.Sprintf("EXPLAIN PURGE reports %d rows affected and changes nothing", plan.Affected))

	erased := exec(db, `PURGE FROM Customer WHERE email IN (:emails)`, map[string]any{"emails": forgotten})
	expect(erased.Affected > len(forgotten), "PURGE should reach the owned addresses and orders too: %+v", erased)
	ok(fmt.Sprintf("PURGE erased %d rows: the two customers, their owned addresses and their orders", erased.Affected))

	// ---- 3. nothing personal is left, in the database ---------------------------
	for _, c := range customers {
		gone := c.Email == forgotten[0] || c.Email == forgotten[1]
		got := query(db, `SELECT name FROM Customer WHERE email = :email`, map[string]any{"email": c.Email})
		expect((len(got) == 0) == gone, "%s: present=%v, should be gone=%v", c.Email, len(got) > 0, gone)
	}
	expect(len(query(db, `SELECT number FROM Order WHERE customer.email IN (:emails)`, map[string]any{"emails": forgotten})) == 0, "orders of the forgotten survived")
	remaining := query(db, `SELECT COUNT(*) AS n FROM Order`)
	var keptOrders int
	for _, o := range orders {
		if o.Customer != forgotten[0] && o.Customer != forgotten[1] {
			keptOrders++
		}
	}
	expect(remaining[0]["n"] == int64(keptOrders), "other customers' orders must stay: %v", remaining)
	ok("the forgotten customers, their addresses and their orders are gone; everyone else's remain")

	// ---- 4. ...and in the history ------------------------------------------------
	for _, tx := range []any{before, db.Stats()["tx"].(int64) - 1} {
		old := query(db, `SELECT name FROM Customer AS OF :tx WHERE email IN (:emails)`, map[string]any{"tx": tx, "emails": forgotten})
		expect(len(old) == 0, "AS OF %v still shows a forgotten customer: %v", tx, old)
	}
	ok("AS OF an earlier transaction no longer shows them either")

	// ---- 5. ...and on disk -------------------------------------------------------
	raw, err := os.ReadFile(path)
	must(err)
	text := string(raw)
	for _, c := range customers {
		if c.Email != forgotten[0] && c.Email != forgotten[1] {
			continue
		}
		secrets := []string{c.Email, c.Name, c.Phone, "+977-9811111111"}
		for _, a := range c.Addresses {
			secrets = append(secrets, a.Street)
		}
		for _, secret := range secrets {
			expect(!strings.Contains(text, secret), "the log file still contains %q", secret)
		}
	}
	for _, o := range orders {
		if o.Customer == forgotten[0] || o.Customer == forgotten[1] {
			expect(!strings.Contains(text, o.Number), "the log file still contains order %s", o.Number)
		}
	}
	expect(strings.Contains(text, "Esha Thapa") && strings.Contains(text, "Chitra Shrestha"), "the other customers must still be in the log")
	expect(strings.Count(text, "[statement redacted by PURGE]") >= 2, "the statements that carried personal values should be redacted")
	ok("read back from disk, the log holds none of their emails, names, phones, streets or order numbers")
	ok("the statements that carried them are replaced by \"[statement redacted by PURGE]\"")

	// ---- 6. what the law lets you keep -------------------------------------------
	got := query(db, `SELECT SUM(amount) AS total, COUNT(*) AS entries FROM Ledger`)
	equalRat("ledger total", got[0]["total"], &ledgerTotal)
	expect(got[0]["entries"] == int64(len(orders)), "ledger entries: %v", got[0])
	ok("the anonymous ledger is untouched: same total, same number of entries")

	// ---- 7. the log still verifies, and survives a restart ------------------------
	must(db.Verify())
	ok("Verify: the hash-chained log is intact after the erasure (it was re-chained)")
	must(db.Close())
	again, err := sambandha.Open(path, sambandha.Options{SyncOff: true})
	must(err)
	defer func() { must(again.Close()) }()
	must(again.Verify())
	rows = query(again, `SELECT COUNT(*) AS n FROM Customer`)
	expect(rows[0]["n"] == int64(len(customers)-len(forgotten)), "after reopening: %v customers", rows)
	rows = query(again, `SELECT email FROM Customer WHERE email IN (:emails)`, map[string]any{"emails": forgotten})
	expect(len(rows) == 0, "a forgotten customer came back after reopening: %v", rows)
	ok("reopened from the file: the same customers, and the forgotten ones stay forgotten")

	fmt.Println("\nOK: erasure checked in the database, the history and the file")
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
		panic(fmt.Sprintf("unexpected result: %s = %v, want %s", label, got, want.FloatString(2)))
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
