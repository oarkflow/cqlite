// Concurrency: a ticket-sales counter hit by many goroutines at once.
//
// Scenario: a box office sells seats from several goroutines (think HTTP
// handlers) while dashboards read the running total. One *DB handle is shared
// by all of them. Each seat can be sold only once (a UNIQUE seat number), so
// when two buyers race for the same seat exactly one wins and the other is told
// the seat is taken. Readers never block writers or see half-finished work, and
// a cancelled context stops a query that is no longer wanted.
//
// Shows:    one *DB shared across goroutines, mixed readers and writers,
//
//	uniqueness under contention, context cancellation and deadlines.
//
// Run:      go run ./examples/concurrency
// Expect:   every seat sold exactly once (200 seats, 4 buyers each trying all
//
//	of them), 800 attempts of which 600 are refused as already sold.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cqlite "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "concurrency:", err)
		os.Exit(1)
	}
}

func main() {
	ctx := context.Background()
	db, err := cqlite.Open(":memory:", cqlite.Options{})
	must(err)
	defer db.Close()
	_, err = db.Exec(ctx, `CREATE TABLE tickets (seat INTEGER NOT NULL UNIQUE, buyer TEXT NOT NULL)`)
	must(err)

	const seats, buyers, readers = 200, 4, 3
	var sold, refused atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{}) // release everyone at once
	errs := make(chan error, buyers+readers)

	for b := 0; b < buyers; b++ {
		wg.Add(1)
		go func(buyer string) {
			defer wg.Done()
			<-start
			for seat := 1; seat <= seats; seat++ { // every buyer wants every seat
				_, err := db.Exec(ctx, `INSERT INTO tickets VALUES (?, ?)`, seat, buyer)
				switch {
				case err == nil:
					sold.Add(1)
				case strings.Contains(err.Error(), "unique"):
					refused.Add(1) // someone else got there first
				default:
					errs <- err
					return
				}
			}
		}(fmt.Sprintf("buyer-%d", b))
	}
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			last := int64(0)
			for i := 0; i < 50; i++ {
				rows, err := db.Query(ctx, `SELECT count(*) FROM tickets`)
				if err != nil {
					errs <- err
					return
				}
				row, _ := rows.Next()
				n := row[0].(int64)
				if n < last { // a reader must never see the count go backwards
					errs <- fmt.Errorf("count went backwards: %d after %d", n, last)
					return
				}
				last = n
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		must(err)
	}

	rows, err := db.Query(ctx, `SELECT count(*), count(DISTINCT seat) FROM tickets`)
	must(err)
	row, _ := rows.Next()
	fmt.Printf("tickets in the table: %v (distinct seats: %v)\n", row[0], row[1])
	fmt.Printf("attempts: %d sold, %d refused as already taken\n", sold.Load(), refused.Load())
	if sold.Load() != seats || refused.Load() != seats*(buyers-1) || row[0] != int64(seats) {
		must(fmt.Errorf("a seat was sold twice or lost: sold=%d refused=%d rows=%v", sold.Load(), refused.Load(), row[0]))
	}

	// Context cancellation: a query whose caller gave up does not run.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = db.Query(cancelled, `SELECT count(*) FROM tickets`)
	fmt.Println("cancelled query:", errors.Is(err, context.Canceled))
	if !errors.Is(err, context.Canceled) {
		must(fmt.Errorf("want context.Canceled, got %v", err))
	}
	// A deadline that has already passed behaves the same way.
	late, cancel2 := context.WithTimeout(ctx, -time.Second)
	defer cancel2()
	_, err = db.Query(late, `SELECT count(*) FROM tickets`)
	fmt.Println("query past its deadline:", errors.Is(err, context.DeadlineExceeded))
	if !errors.Is(err, context.DeadlineExceeded) {
		must(fmt.Errorf("want context.DeadlineExceeded, got %v", err))
	}
}
