// Change log for a bank's account service: a tamper-evident audit trail and a
// search indexer that survives restarts.
//
// Scenario: compliance needs to know who changed a balance, from what to what,
// and when. The search team needs to keep an index in step with the accounts
// table. Both read the same durable change log with their own cursors; neither
// can miss a change, even across a crash, and rolled-back work never appears.
//
// Run:      go run ./examples/changelog
package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	db "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

// drain runs a named consumer until it has handled want entries.
func drain(d *db.DB, name string, want int, handle func(db.LogEntry)) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	seen := 0
	go d.ConsumeLog(ctx, name, db.ConsumeOptions{Poll: 5 * time.Millisecond}, func(_ context.Context, es []db.LogEntry) error {
		for _, e := range es {
			handle(e)
			seen++
		}
		return nil
	})
	for i := 0; seen < want && i < 500; i++ {
		time.Sleep(10 * time.Millisecond)
	}
}

func main() {
	ctx := context.Background()
	dir, _ := os.MkdirTemp("", "cqlite-changelog-*")
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "bank.cq")

	d, err := db.Open(path, db.Options{})
	must(err)
	_, err = d.Exec(ctx, `CREATE TABLE accounts (id INTEGER PRIMARY KEY, holder TEXT, balance_cents INTEGER, status TEXT)`)
	must(err)
	must(d.EnableChangeLog(ctx, "accounts"))

	// ---- Day's activity ---------------------------------------------------
	d.Exec(ctx, `INSERT INTO accounts VALUES (1001, 'Ada Lovelace', 250000, 'active'), (1002, 'Bob Stone', 90000, 'active')`)

	// A transfer is one transaction: both balances move or neither does.
	tx, _ := d.Begin(ctx, db.TxOptions{})
	tx.Exec(ctx, `UPDATE accounts SET balance_cents = balance_cents - 40000 WHERE id = 1001`)
	tx.Exec(ctx, `UPDATE accounts SET balance_cents = balance_cents + 40000 WHERE id = 1002`)
	must(tx.Commit())

	// An overdraft attempt is rolled back: it leaves no trace in the log.
	tx, _ = d.Begin(ctx, db.TxOptions{})
	tx.Exec(ctx, `UPDATE accounts SET balance_cents = balance_cents - 999999 WHERE id = 1002`)
	must(tx.Rollback())

	d.Exec(ctx, `UPDATE accounts SET status = 'closed' WHERE id = 1002`)
	d.Exec(ctx, `DELETE FROM accounts WHERE id = 1002`) // the "before" image survives the delete

	// ---- Consumer 1: compliance audit trail (reads everything) -----------
	fmt.Println("audit trail:")
	drain(d, "compliance", 6, func(e db.LogEntry) {
		switch e.Op {
		case "insert":
			fmt.Printf("  #%d  opened   account %v for %v\n", e.Cursor, e.After["id"], e.After["holder"])
		case "update":
			fmt.Printf("  #%d  changed  account %v: balance %v -> %v, status %v -> %v\n",
				e.Cursor, e.After["id"], e.Before["balance_cents"], e.After["balance_cents"], e.Before["status"], e.After["status"])
		case "delete":
			fmt.Printf("  #%d  removed  account %v (last balance %v, holder %v)\n", e.Cursor, e.Before["id"], e.Before["balance_cents"], e.Before["holder"])
		}
	})

	// ---- Consumer 2: search indexer, with its own cursor -----------------
	// It works in batches of 3. It finishes the first batch, then dies half way
	// through the second one before acknowledging it.
	{
		ictx, stop := context.WithCancel(ctx)
		batches := 0
		go d.ConsumeLog(ictx, "search-indexer", db.ConsumeOptions{Batch: 3, Poll: 5 * time.Millisecond, Backoff: time.Hour},
			func(_ context.Context, es []db.LogEntry) error {
				batches++
				if batches == 1 {
					fmt.Printf("search indexer: indexed entries #%d-#%d\n", es[0].Cursor, es[len(es)-1].Cursor)
					return nil
				}
				fmt.Printf("search indexer: crashed while handling #%d-#%d (never acknowledged)\n", es[0].Cursor, es[len(es)-1].Cursor)
				return fmt.Errorf("process killed")
			})
		for i := 0; batches < 2 && i < 500; i++ {
			time.Sleep(10 * time.Millisecond)
		}
		time.Sleep(50 * time.Millisecond)
		stop()
	}
	must(d.Close())

	// ---- Restart: the cursor is stored in the database --------------------
	d, err = db.Open(path, db.Options{})
	must(err)
	defer d.Close()
	d.Exec(ctx, `INSERT INTO accounts VALUES (1003, 'Cy Young', 5000, 'active')`)
	fmt.Println("after restart the indexer resumes at the unacknowledged batch (at-least-once):")
	drain(d, "search-indexer", 4, func(e db.LogEntry) {
		fmt.Printf("  #%d %-6s account %v\n", e.Cursor, e.Op, firstNonNil(e.After["id"], e.Before["id"]))
	})

	// The compliance consumer is independent: it only sees the new entry.
	drain(d, "compliance", 1, func(e db.LogEntry) { fmt.Printf("compliance resumes at #%d (%s)\n", e.Cursor, e.Op) })

	// Retention: entries every consumer has passed can be trimmed.
	must(d.TrimLog(ctx, 6))
	left, _ := d.ReadLog(ctx, 0, 100)
	fmt.Printf("after trimming the log up to #6, %d entry remains\n", len(left))
}

func firstNonNil(vs ...any) any {
	for _, v := range vs {
		if v != nil {
			return v
		}
	}
	return nil
}
