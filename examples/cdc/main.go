// Change data capture: stream row-level insert/update/delete events.
package main

import (
	"context"
	"fmt"
	"log"
	"sync"

	db "github.com/oarkflow/cqlite"
)

func main() {
	ctx := context.Background()
	d, err := db.Open(":memory:", db.Options{})
	check(err)
	defer d.Close()

	exec(ctx, d, `CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT, total REAL)`)

	// A subscriber with a buffer. Delivery never blocks writers: if the
	// consumer falls behind, events are dropped and counted.
	sub := d.SubscribeHandle(128)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ev := range sub.C {
			switch ev.Op {
			case db.ChangeInsert:
				fmt.Printf("tx=%d INSERT orders#%d after=%v\n", ev.TxID, ev.RowID, ev.After)
			case db.ChangeUpdate:
				fmt.Printf("tx=%d UPDATE orders#%d status %v -> %v\n", ev.TxID, ev.RowID, ev.Before["status"], ev.After["status"])
			case db.ChangeDelete:
				fmt.Printf("tx=%d DELETE orders#%d before=%v\n", ev.TxID, ev.RowID, ev.Before)
			}
		}
	}()

	exec(ctx, d, `INSERT INTO orders VALUES (1,'new',19.99),(2,'new',5.00)`)
	exec(ctx, d, `UPDATE orders SET status='paid' WHERE id=1`)
	exec(ctx, d, `DELETE FROM orders WHERE id=2`)

	// Events are published on commit: a rolled-back transaction emits none.
	tx, err := d.Begin(ctx, db.TxOptions{})
	check(err)
	_, err = tx.Exec(ctx, `INSERT INTO orders VALUES (3,'ghost',0)`)
	check(err)
	check(tx.Rollback())

	// A committed multi-statement transaction arrives under one TxID.
	tx, err = d.Begin(ctx, db.TxOptions{})
	check(err)
	_, _ = tx.Exec(ctx, `INSERT INTO orders VALUES (4,'new',1)`)
	_, _ = tx.Exec(ctx, `UPDATE orders SET status='shipped' WHERE id=1`)
	check(tx.Commit())

	sub.Close() // closes sub.C; the goroutine drains remaining events and exits
	wg.Wait()
	fmt.Println("dropped events:", sub.Dropped())

	// The simpler channel form, for fire-and-forget consumers.
	ch, cancel := d.Subscribe(8)
	exec(ctx, d, `INSERT INTO orders VALUES (5,'late',2)`)
	ev := <-ch
	fmt.Println("simple subscribe got:", ev.Op, ev.Table, ev.RowID)
	cancel()
}

func exec(ctx context.Context, d *db.DB, q string, args ...any) {
	if _, err := d.Exec(ctx, q, args...); err != nil {
		log.Fatalf("%s: %v", q, err)
	}
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
