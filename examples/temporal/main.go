// Temporal tables for a subscription business: answer "what did the customer
// pay on that date?", show a plan's price history, and undo a mistake.
//
// Scenario: a finance auditor disputes an invoice from February, and a manager
// accidentally changes a plan's price. Because every version of a row is kept
// with its validity period, both are one query away, with no audit code in the
// application.
//
// Run:      go run ./examples/temporal
package main

import (
	"context"
	"fmt"
	"time"

	db "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	ctx := context.Background()
	d, err := db.Open(":memory:", db.Options{})
	must(err)
	defer d.Close()

	// A controllable clock keeps the output deterministic.
	clock := time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC)
	db.SetClock(func() time.Time { return clock })
	defer db.SetClock(nil)
	advance := func(days int) time.Time { clock = clock.Add(time.Duration(days) * 24 * time.Hour); return clock }
	date := func(t time.Time) string { return t.Format("2006-01-02") }

	d.Exec(ctx, `CREATE TABLE plans (id INTEGER PRIMARY KEY, name TEXT, monthly_cents INTEGER)`)
	must(d.EnableHistory(ctx, "plans"))

	d.Exec(ctx, `INSERT INTO plans VALUES (1, 'Pro', 2900), (2, 'Team', 9900)`)
	feb := advance(31)
	d.Exec(ctx, `UPDATE plans SET monthly_cents = 3400 WHERE id = 1`) // price rise on 1 Feb
	advance(45)
	d.Exec(ctx, `UPDATE plans SET monthly_cents = 340 WHERE id = 1`) // typo! lost a zero
	advance(1)

	// The auditor: what was Pro on 10 January and on 15 February?
	fmt.Println("What did the Pro plan cost on a given day?")
	for _, at := range []time.Time{feb.Add(-22 * 24 * time.Hour), feb.Add(14 * 24 * time.Hour), clock} {
		rows, _ := d.QueryAsOf(ctx, at, `SELECT name, monthly_cents FROM plans WHERE id = 1`)
		r, _ := rows.Next()
		fmt.Printf("  %s  %v\n", date(at), r)
	}

	// Full history, with the validity period of every version.
	fmt.Println("\nPro price history:")
	vs, _ := d.History(ctx, "plans", int64(1))
	for _, v := range vs {
		to := "now"
		if !v.ValidTo.IsZero() {
			to = date(v.ValidTo)
		}
		fmt.Printf("  %s .. %-10s %d cents/month\n", date(v.ValidFrom), to, v.Row["monthly_cents"])
	}

	// Any query can be run against the past, not just single rows.
	rows, _ := d.QueryAsOf(ctx, feb.Add(14*24*time.Hour), `SELECT name, monthly_cents FROM plans ORDER BY id`)
	fmt.Print("\nthe whole catalogue on 15 Feb: ")
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		fmt.Print(r, " ")
	}
	fmt.Println()

	// The typo is spotted: restore the row as it was on 15 Feb.
	must(d.RestoreAsOf(ctx, "plans", feb.Add(14*24*time.Hour), int64(1)))
	rows, _ = d.Query(ctx, `SELECT name, monthly_cents FROM plans WHERE id = 1`)
	r, _ := rows.Next()
	fmt.Println("after restoring the 15 Feb version:", r)
}
