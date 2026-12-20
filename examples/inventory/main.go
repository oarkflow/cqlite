// Inventory: a flash sale that must never oversell.
//
// Scenario: 40 pairs of a limited sneaker go on sale and 120 shoppers click
// "buy" at the same moment, each wanting one to three pairs. Two shoppers can
// both see "5 left" and both try to take 3. The rule is simple and absolute:
// never sell more than exists, never lose a sale you confirmed. This runs the
// same rush against two designs and checks the books afterwards.
//
//	A. A conditional UPDATE: "take n if at least n are left", in one statement.
//	   The database decides atomically; the code only looks at how many rows
//	   changed.
//	B. Read, decide, write inside a transaction. Two concurrent transactions
//	   that both read the same stock conflict at commit; the loser gets
//	   ErrConflict and simply tries again with fresh data.
//
// A CHECK (qty >= 0) constraint sits underneath both as a last line of defence.
//
// Shows:    atomic conditional updates, RowsAffected, transactions across two
//
//	tables, ErrConflict and retrying, CHECK constraints, goroutines
//	sharing one database, verifying invariants after a race.
//
// Run:      go run ./examples/inventory
// Expect:   for each design, units sold + units left = 40, no negative stock,
//
//	the orders table adds up to exactly the units sold, and some
//	shoppers are told it is sold out.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"

	db "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "inventory:", err)
		os.Exit(1)
	}
}

type result struct {
	accepted, soldOut, retries atomic.Int64
}

// buyConditional takes qty units with one atomic statement.
func buyConditional(ctx context.Context, d *db.DB, sku string, buyer, qty int, r *result) {
	for {
		tx, err := d.Begin(ctx, db.TxOptions{})
		must(err)
		res, err := tx.Exec(ctx, `UPDATE stock SET qty = qty - ? WHERE sku = ? AND qty >= ?`, qty, sku, qty)
		must(err)
		if res.RowsAffected == 0 { // not enough left: nothing was changed
			tx.Rollback()
			r.soldOut.Add(1)
			return
		}
		_, err = tx.Exec(ctx, `INSERT INTO orders(sku, buyer, qty) VALUES (?, ?, ?)`, sku, buyer, qty)
		must(err)
		if err := tx.Commit(); err != nil {
			if errors.Is(err, db.ErrConflict) { // someone else's commit got in between: try again
				r.retries.Add(1)
				continue
			}
			must(err)
		}
		r.accepted.Add(1)
		return
	}
}

// buyReadModifyWrite reads the stock, decides in Go, then writes.
func buyReadModifyWrite(ctx context.Context, d *db.DB, sku string, buyer, qty int, r *result) {
	for {
		tx, err := d.Begin(ctx, db.TxOptions{})
		must(err)
		rows, err := tx.Query(ctx, `SELECT qty FROM stock WHERE sku = ?`, sku)
		must(err)
		row, _ := rows.Next()
		left := int(row[0].(int64))
		if left < qty {
			tx.Rollback()
			r.soldOut.Add(1)
			return
		}
		_, err = tx.Exec(ctx, `UPDATE stock SET qty = ? WHERE sku = ?`, left-qty, sku)
		must(err)
		_, err = tx.Exec(ctx, `INSERT INTO orders(sku, buyer, qty) VALUES (?, ?, ?)`, sku, buyer, qty)
		must(err)
		if err := tx.Commit(); err != nil {
			if errors.Is(err, db.ErrConflict) { // another transaction changed the stock we read
				r.retries.Add(1)
				continue
			}
			must(err)
		}
		r.accepted.Add(1)
		return
	}
}

func main() {
	ctx := context.Background()
	d, err := db.Open(":memory:", db.Options{})
	must(err)
	defer d.Close()
	for _, q := range []string{
		`CREATE TABLE stock (sku TEXT PRIMARY KEY, qty INTEGER NOT NULL CHECK (qty >= 0))`,
		`CREATE TABLE orders (id INTEGER PRIMARY KEY, sku TEXT NOT NULL, buyer INTEGER NOT NULL, qty INTEGER NOT NULL CHECK (qty > 0))`,
		`INSERT INTO stock VALUES ('sneaker-A', 40), ('sneaker-B', 40)`,
	} {
		_, err := d.Exec(ctx, q)
		must(err)
	}

	const buyers, workers = 120, 12
	run := func(sku string, buy func(context.Context, *db.DB, string, int, int, *result)) *result {
		var r result
		var wg sync.WaitGroup
		queue := make(chan int)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for buyer := range queue {
					buy(ctx, d, sku, buyer, 1+buyer%3, &r) // each wants 1, 2 or 3 pairs
				}
			}()
		}
		for b := 0; b < buyers; b++ {
			queue <- b
		}
		close(queue)
		wg.Wait()
		return &r
	}

	for _, design := range []struct {
		sku, name string
		buy       func(context.Context, *db.DB, string, int, int, *result)
	}{
		{"sneaker-A", "A. conditional UPDATE      ", buyConditional},
		{"sneaker-B", "B. read, decide, write + retry", buyReadModifyWrite},
	} {
		r := run(design.sku, design.buy)
		rows, err := d.Query(ctx, `SELECT s.qty, COALESCE(sum(o.qty), 0), count(o.id) FROM stock s LEFT JOIN orders o ON o.sku = s.sku WHERE s.sku = ? GROUP BY s.sku`, design.sku)
		must(err)
		row, _ := rows.Next()
		left, sold, orders := row[0].(int64), row[1].(int64), row[2].(int64)
		fmt.Printf("%s units sold=%2d left=%2d | orders=%d accepted, %d told sold out, %d commit retries\n",
			design.name, sold, left, orders, r.soldOut.Load(), r.retries.Load())
		switch {
		case left < 0:
			must(fmt.Errorf("%s: stock went negative: %d", design.sku, left))
		case sold+left != 40:
			must(fmt.Errorf("%s: sold %d + left %d != 40: a sale was lost or invented", design.sku, sold, left))
		case orders != r.accepted.Load():
			must(fmt.Errorf("%s: %d orders recorded but %d shoppers were told yes", design.sku, orders, r.accepted.Load()))
		case r.accepted.Load()+r.soldOut.Load() != buyers:
			must(fmt.Errorf("%s: %d shoppers got an answer, want %d", design.sku, r.accepted.Load()+r.soldOut.Load(), buyers))
		case r.soldOut.Load() == 0:
			must(fmt.Errorf("%s: 120 shoppers wanting ~240 pairs of 40 should leave some disappointed", design.sku))
		}
	}

	// The CHECK constraint is the backstop: even a buggy caller cannot oversell.
	_, err = d.Exec(ctx, `UPDATE stock SET qty = qty - 1000 WHERE sku = 'sneaker-A'`)
	fmt.Println("\nA direct UPDATE that would take stock below zero is refused:", err != nil)
	if err == nil {
		must(fmt.Errorf("the CHECK constraint did not stop negative stock"))
	}
}
