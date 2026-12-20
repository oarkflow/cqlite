package cqlite

import (
	"context"
	"testing"
	"time"
)

func liveNext(t *testing.T, lq *LiveQuery) LiveEvent {
	t.Helper()
	select {
	case ev, ok := <-lq.Events():
		if !ok {
			t.Fatalf("live query closed early: %v", lq.Err())
		}
		return ev
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a live event")
	}
	return LiveEvent{}
}

func liveQuiet(t *testing.T, lq *LiveQuery) {
	t.Helper()
	select {
	case ev := <-lq.Events():
		t.Fatalf("unexpected event: %+v", ev)
	case <-time.After(150 * time.Millisecond):
	}
}

func TestLiveQueryFilter(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	d.Exec(ctx, `CREATE TABLE orders (id INTEGER PRIMARY KEY, total INTEGER, status TEXT)`)
	d.Exec(ctx, `CREATE TABLE other (x INTEGER)`)
	d.Exec(ctx, `INSERT INTO orders VALUES (1, 1500, 'pending'), (2, 10, 'done')`)

	lq, err := d.Live(ctx, `SELECT id, total, status FROM orders WHERE status = ? ORDER BY id`, LiveOptions{}, "pending")
	if err != nil {
		t.Fatal(err)
	}
	defer lq.Close()

	snap := liveNext(t, lq)
	if snap.Type != LiveSnapshot || len(snap.Rows) != 1 || snap.Rows[0]["id"] != int64(1) || snap.Cursor != 1 {
		t.Fatalf("snapshot: %+v", snap)
	}

	d.Exec(ctx, `INSERT INTO orders VALUES (3, 2500, 'pending')`)
	if ev := liveNext(t, lq); ev.Type != LiveAdded || ev.Key != "3" || ev.Row["total"] != int64(2500) || ev.Cursor != 2 {
		t.Fatalf("added: %+v", ev)
	}

	d.Exec(ctx, `UPDATE orders SET total = 3000 WHERE id = 3`)
	ev := liveNext(t, lq)
	if ev.Type != LiveUpdated || ev.Changes["total"].Old != int64(2500) || ev.Changes["total"].New != int64(3000) || len(ev.Changes) != 1 {
		t.Fatalf("updated: %+v", ev)
	}

	d.Exec(ctx, `UPDATE orders SET status = 'completed' WHERE id = 3`)
	if ev := liveNext(t, lq); ev.Type != LiveRemoved || ev.Key != "3" || ev.Reason != "filter_mismatch" {
		t.Fatalf("removed: %+v", ev)
	}
	// The row still exists; it just no longer matches.
	if rows, _ := d.Query(ctx, `SELECT count(*) FROM orders WHERE id = 3`); rows == nil {
		t.Fatal("row vanished")
	}

	// Unrelated tables and non-matching rows produce nothing.
	d.Exec(ctx, `INSERT INTO other VALUES (1)`)
	d.Exec(ctx, `INSERT INTO orders VALUES (4, 5, 'done')`)
	liveQuiet(t, lq)

	d.Exec(ctx, `DELETE FROM orders WHERE id = 1`)
	if ev := liveNext(t, lq); ev.Type != LiveRemoved || ev.Key != "1" {
		t.Fatalf("deleted: %+v", ev)
	}

	lq.Close()
	if _, ok := <-lq.Events(); ok {
		t.Error("events must be closed after Close")
	}
}

func TestLiveQueryAggregateAndJoin(t *testing.T) {
	ctx := context.Background()
	d, _ := Open(":memory:", Options{})
	defer d.Close()
	d.Exec(ctx, `CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT)`)
	d.Exec(ctx, `CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, total INTEGER, status TEXT)`)
	d.Exec(ctx, `INSERT INTO customers VALUES (1, 'Ada')`)
	d.Exec(ctx, `INSERT INTO orders VALUES (1, 1, 100, 'completed')`)

	agg, err := d.Live(ctx, `SELECT count(*) AS total_orders, sum(total) AS revenue FROM orders WHERE status = 'completed'`, LiveOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer agg.Close()
	if s := liveNext(t, agg); s.Rows[0]["total_orders"] != int64(1) || s.Rows[0]["revenue"] != int64(100) {
		t.Fatalf("aggregate snapshot: %+v", s)
	}
	d.Exec(ctx, `INSERT INTO orders VALUES (2, 1, 5000, 'completed')`)
	ev := liveNext(t, agg)
	if ev.Type != LiveUpdated || ev.Row["total_orders"] != int64(2) || ev.Row["revenue"] != int64(5100) {
		t.Fatalf("aggregate update: %+v", ev)
	}

	join, err := d.Live(ctx, `SELECT o.id, c.name AS customer, o.total FROM orders o JOIN customers c ON c.id = o.customer_id WHERE o.status = 'completed' ORDER BY o.id`, LiveOptions{Key: []string{"id"}})
	if err != nil {
		t.Fatal(err)
	}
	defer join.Close()
	if s := liveNext(t, join); len(s.Rows) != 2 {
		t.Fatalf("join snapshot: %+v", s)
	}
	// Only the customers table changes, yet the joined rows update.
	d.Exec(ctx, `UPDATE customers SET name = 'Ada L.' WHERE id = 1`)
	got := map[string]bool{}
	for i := 0; i < 2; i++ {
		ev := liveNext(t, join)
		if ev.Type != LiveUpdated || ev.Changes["customer"].New != "Ada L." {
			t.Fatalf("join update: %+v", ev)
		}
		got[ev.Key] = true
	}
	if !got["1"] || !got["2"] {
		t.Fatalf("both orders must update: %v", got)
	}
}

func TestLiveQueryBurstAndErrors(t *testing.T) {
	ctx := context.Background()
	d, _ := Open(":memory:", Options{})
	defer d.Close()
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`)
	if _, err := d.Live(ctx, `INSERT INTO t VALUES (1, 1)`, LiveOptions{}); err == nil {
		t.Error("only SELECT may be live")
	}
	if _, err := d.Live(ctx, `SELECT * FROM missing`, LiveOptions{}); err == nil {
		t.Error("a bad query must fail up front")
	}
	lq, _ := d.Live(ctx, `SELECT id, v FROM t`, LiveOptions{})
	defer lq.Close()
	liveNext(t, lq)
	for i := 1; i <= 50; i++ {
		d.Exec(ctx, `INSERT INTO t VALUES (?, ?)`, int64(i), int64(i))
	}
	seen := map[string]bool{}
	deadline := time.After(5 * time.Second)
	for len(seen) < 50 {
		select {
		case ev := <-lq.Events():
			if ev.Type != LiveAdded || seen[ev.Key] {
				t.Fatalf("unexpected %+v", ev)
			}
			seen[ev.Key] = true
		case <-deadline:
			t.Fatalf("only %d of 50 rows arrived", len(seen))
		}
	}
	// Cancelling the context closes the live query.
	cctx, cancel := context.WithCancel(ctx)
	lq2, _ := d.Live(cctx, `SELECT id FROM t`, LiveOptions{})
	liveNext(t, lq2)
	cancel()
	select {
	case _, ok := <-lq2.Events():
		for ok {
			_, ok = <-lq2.Events()
		}
	case <-time.After(5 * time.Second):
		t.Fatal("context cancel did not close the live query")
	}
}

func TestLiveIncrementalMaintenance(t *testing.T) {
	ctx := context.Background()
	d, _ := Open(":memory:", Options{})
	defer d.Close()
	d.Exec(ctx, `CREATE TABLE items (id INTEGER PRIMARY KEY, grp TEXT, price INTEGER)`)
	d.Exec(ctx, `CREATE TABLE other (id INTEGER PRIMARY KEY)`)
	for _, c := range []struct {
		q    string
		incr bool
	}{
		{`SELECT id, price FROM items WHERE grp = 'a'`, true},
		{`SELECT id, price * 2 AS dbl FROM items WHERE price > 5 ORDER BY id`, true},
		{`SELECT * FROM items`, true},
		{`SELECT grp, count(*) FROM items GROUP BY grp`, false},
		{`SELECT id FROM items WHERE price > (SELECT 1)`, false},
		{`SELECT i.id FROM items i JOIN other o ON o.id = i.id`, false},
		{`SELECT id FROM items LIMIT 5`, false},
	} {
		lq, err := d.Live(ctx, c.q, LiveOptions{})
		if err != nil {
			t.Fatal(c.q, err)
		}
		if lq.Incremental() != c.incr {
			t.Errorf("%s: incremental=%v, want %v", c.q, lq.Incremental(), c.incr)
		}
		lq.Close()
	}

	lq, _ := d.Live(ctx, `SELECT id, price * 2 AS dbl FROM items WHERE grp = 'a' AND price > 5`, LiveOptions{})
	defer lq.Close()
	liveNext(t, lq)
	d.Exec(ctx, `INSERT INTO items VALUES (1,'a',10),(2,'b',50),(3,'a',1)`)
	if ev := liveNext(t, lq); ev.Type != LiveAdded || ev.Key != "1" || ev.Row["dbl"] != int64(20) {
		t.Fatalf("added: %+v", ev)
	}
	liveQuiet(t, lq) // rows 2 and 3 do not match
	d.Exec(ctx, `UPDATE items SET price = 12 WHERE id = 1`)
	if ev := liveNext(t, lq); ev.Type != LiveUpdated || ev.Changes["dbl"].New != int64(24) {
		t.Fatalf("updated: %+v", ev)
	}
	d.Exec(ctx, `UPDATE items SET price = 9 WHERE id = 3`) // enters the filter
	if ev := liveNext(t, lq); ev.Type != LiveAdded || ev.Key != "3" {
		t.Fatalf("entered: %+v", ev)
	}
	d.Exec(ctx, `UPDATE items SET grp = 'b' WHERE id = 1`) // leaves it
	if ev := liveNext(t, lq); ev.Type != LiveRemoved || ev.Key != "1" {
		t.Fatalf("left: %+v", ev)
	}
	d.Exec(ctx, `UPDATE items SET id = 30 WHERE id = 3`) // key change = remove + add
	a, b := liveNext(t, lq), liveNext(t, lq)
	if a.Type != LiveRemoved || a.Key != "3" || b.Type != LiveAdded || b.Key != "30" {
		t.Fatalf("rekey: %+v %+v", a, b)
	}
	d.Exec(ctx, `DELETE FROM items WHERE id = 30`)
	if ev := liveNext(t, lq); ev.Type != LiveRemoved || ev.Key != "30" {
		t.Fatalf("deleted: %+v", ev)
	}
	d.Exec(ctx, `INSERT INTO other VALUES (1)`)
	liveQuiet(t, lq)
}

// A live query over a large table costs time proportional to the changes, not
// to the result size.
func TestLiveIncrementalScales(t *testing.T) {
	ctx := context.Background()
	d, _ := Open(":memory:", Options{})
	defer d.Close()
	d.Exec(ctx, `CREATE TABLE big (id INTEGER PRIMARY KEY, v INTEGER)`)
	tx, _ := d.Begin(ctx, TxOptions{})
	for i := 1; i <= 20000; i++ {
		tx.Exec(ctx, `INSERT INTO big VALUES (?, 0)`, int64(i))
	}
	tx.Commit()
	lq, err := d.Live(ctx, `SELECT id, v FROM big WHERE v >= 0`, LiveOptions{Buffer: 1024})
	if err != nil {
		t.Fatal(err)
	}
	defer lq.Close()
	if !lq.Incremental() {
		t.Fatal("expected incremental maintenance")
	}
	if snap := liveNext(t, lq); len(snap.Rows) != 20000 {
		t.Fatalf("snapshot rows %d", len(snap.Rows))
	}
	start := time.Now()
	for i := 1; i <= 100; i++ {
		d.Exec(ctx, `UPDATE big SET v = ? WHERE id = ?`, int64(i), int64(i))
	}
	for i := 0; i < 100; i++ {
		if ev := liveNext(t, lq); ev.Type != LiveUpdated {
			t.Fatalf("event %d: %+v", i, ev)
		}
	}
	// Re-running a 20,000-row query 100 times would take far longer than this.
	if el := time.Since(start); el > 20*time.Second {
		t.Fatalf("100 updates took %s", el)
	}
}
