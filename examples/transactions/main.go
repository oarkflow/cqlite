// Transactions: moving money between two accounts.
//
// Scenario: a transfer must either happen completely or not at all, and an
// account may never go below zero. This runs three transfers against the same
// pair of accounts: one that commits, one that the database refuses because it
// would overdraw (rolled back, nothing changes), and one abandoned half way
// through with an explicit rollback. A savepoint then shows how to undo part
// of a transaction and keep the rest.
//
// Shows:    Begin / Commit / Rollback, a CHECK constraint, savepoints,
//
//	atomicity (all-or-nothing), reading balances before and after.
//
// Run:      go run ./examples/transactions
// Expect:   balances move only for the committed transfer; the others leave
//
//	them untouched.
package main

import (
	"context"
	"fmt"
	"os"

	cqlite "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "transactions:", err)
		os.Exit(1)
	}
}

func expect(ok bool, what string) {
	if !ok {
		fmt.Fprintln(os.Stderr, "transactions: unexpected result:", what)
		os.Exit(1)
	}
}

func balances(ctx context.Context, db *cqlite.DB) (checking, savings int64) {
	rows, err := db.Query(ctx, `SELECT balance_cents FROM accounts ORDER BY id`)
	must(err)
	a, _ := rows.Next()
	b, _ := rows.Next()
	return a[0].(int64), b[0].(int64)
}

func show(ctx context.Context, db *cqlite.DB, label string) (int64, int64) {
	c, s := balances(ctx, db)
	fmt.Printf("%-34s checking $%7.2f   savings $%7.2f\n", label, float64(c)/100, float64(s)/100)
	return c, s
}

// transfer moves cents between accounts in one transaction.
func transfer(ctx context.Context, db *cqlite.DB, from, to, cents int64) error {
	tx, err := db.Begin(ctx, cqlite.TxOptions{})
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE accounts SET balance_cents = balance_cents - ? WHERE id = ?`, cents, from); err != nil {
		tx.Rollback()
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE accounts SET balance_cents = balance_cents + ? WHERE id = ?`, cents, to); err != nil {
		tx.Rollback()
		return err
	}
	return tx.Commit()
}

func main() {
	ctx := context.Background()
	db, err := cqlite.Open(":memory:", cqlite.Options{})
	must(err)
	defer db.Close()

	// The CHECK constraint is the rule "no overdrafts", enforced by the database.
	_, err = db.Exec(ctx, `CREATE TABLE accounts (
		id INTEGER PRIMARY KEY, name TEXT NOT NULL,
		balance_cents INTEGER NOT NULL CHECK (balance_cents >= 0))`)
	must(err)
	_, err = db.Exec(ctx, `INSERT INTO accounts VALUES (1, 'checking', 50000), (2, 'savings', 100000)`)
	must(err)
	c0, s0 := show(ctx, db, "opening balances:")

	// 1. A transfer that commits.
	must(transfer(ctx, db, 1, 2, 20000))
	c1, s1 := show(ctx, db, "after moving $200 to savings:")
	expect(c1 == c0-20000 && s1 == s0+20000, "the committed transfer moves exactly $200")

	// 2. A transfer that would overdraw checking. The CHECK constraint refuses
	// the debit, transfer() rolls the transaction back, and neither account moves.
	err = transfer(ctx, db, 1, 2, 999999)
	fmt.Println("overdraft attempt refused:", err != nil)
	expect(err != nil, "an overdraft must be refused")
	c2, s2 := show(ctx, db, "after the refused overdraft:")
	expect(c2 == c1 && s2 == s1, "a refused transfer changes nothing")

	// 3. A transaction abandoned half way.
	tx, err := db.Begin(ctx, cqlite.TxOptions{})
	must(err)
	_, err = tx.Exec(ctx, `UPDATE accounts SET balance_cents = balance_cents - 100 WHERE id = 1`)
	must(err)
	must(tx.Rollback())
	c3, s3 := show(ctx, db, "after an abandoned transaction:")
	expect(c3 == c1 && s3 == s1, "a rolled-back transaction changes nothing")

	// 4. Savepoints: keep the fee, undo only the optional bonus.
	tx, err = db.Begin(ctx, cqlite.TxOptions{})
	must(err)
	_, err = tx.Exec(ctx, `UPDATE accounts SET balance_cents = balance_cents - 250 WHERE id = 1`) // monthly fee
	must(err)
	_, err = tx.Exec(ctx, `SAVEPOINT bonus`)
	must(err)
	_, err = tx.Exec(ctx, `UPDATE accounts SET balance_cents = balance_cents + 5000 WHERE id = 1`) // promo credit
	must(err)
	_, err = tx.Exec(ctx, `ROLLBACK TO bonus`) // the promo was ineligible
	must(err)
	must(tx.Commit())
	c4, _ := show(ctx, db, "fee kept, promo undone:")
	expect(c4 == c1-250, "only the fee is applied")
}
