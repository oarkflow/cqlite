// Live queries for a support desk: the "unassigned urgent tickets" board
// updates itself as tickets arrive, get assigned and get resolved.
//
// Scenario: agents keep a wallboard open. Instead of polling every few
// seconds, the board subscribes to its query once and receives exactly the
// rows that enter, change or leave the result.
//
// Run:      go run ./examples/live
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
	_, err = d.Exec(ctx, `CREATE TABLE tickets (id INTEGER PRIMARY KEY, subject TEXT, priority TEXT, assignee TEXT, status TEXT)`)
	must(err)
	d.Exec(ctx, `INSERT INTO tickets VALUES
		(101, 'Cannot log in', 'urgent', NULL, 'open'),
		(102, 'Invoice typo', 'low', NULL, 'open')`)

	// The wallboard: urgent tickets nobody owns yet.
	board, err := d.Live(ctx, `SELECT id, subject FROM tickets WHERE priority = ? AND assignee IS NULL AND status = 'open'`, db.LiveOptions{}, "urgent")
	must(err)
	defer board.Close()

	// Meanwhile the helpdesk keeps working.
	go func() {
		step := func(what, q string) {
			time.Sleep(100 * time.Millisecond)
			fmt.Println("  helpdesk:", what)
			d.Exec(ctx, q)
		}
		step("a new urgent ticket arrives", `INSERT INTO tickets VALUES (103, 'Payment page returns 500', 'urgent', NULL, 'open')`)
		step("a low-priority ticket arrives (not on the board)", `INSERT INTO tickets VALUES (104, 'Dark mode request', 'low', NULL, 'open')`)
		step("the subject of 103 is clarified", `UPDATE tickets SET subject = 'Checkout returns HTTP 500' WHERE id = 103`)
		step("Dana picks up 101", `UPDATE tickets SET assignee = 'dana' WHERE id = 101`)
		step("103 is escalated and resolved by Eli", `UPDATE tickets SET assignee = 'eli', status = 'resolved' WHERE id = 103`)
	}()

	for ev := range board.Events() {
		switch ev.Type {
		case db.LiveSnapshot:
			fmt.Println("board loaded:", ev.Rows)
		case db.LiveAdded:
			fmt.Println("board +", ev.Row)
		case db.LiveUpdated:
			fmt.Println("board ~", ev.Key, ev.Changes)
		case db.LiveRemoved:
			fmt.Println("board -", ev.Key, ev.Reason)
			if ev.Key == "103" {
				return
			}
		}
	}
}
