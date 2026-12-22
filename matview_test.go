package cqlite

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestMaterializedViewDiffRefresh(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE orders (id INTEGER PRIMARY KEY, day TEXT, total INTEGER, status TEXT)`)
	d.Exec(ctx, `INSERT INTO orders VALUES (1,'d1',100,'completed'),(2,'d1',50,'completed'),(3,'d2',70,'completed'),(4,'d2',5,'pending')`)
	err := d.CreateMaterializedView(ctx, "daily_sales", `SELECT day, count(*) AS orders, sum(total) AS revenue FROM orders WHERE status = 'completed' GROUP BY day`, MatViewOptions{Key: []string{"day"}})
	if err != nil {
		t.Fatal(err)
	}
	show := func() string {
		return fmt.Sprint(mustRows(t, d, ctx, `SELECT day, orders, revenue FROM daily_sales ORDER BY day`))
	}
	if got := show(); got != "[[d1 2 150] [d2 1 70]]" {
		t.Fatalf("initial: %s", got)
	}
	d.Exec(ctx, `INSERT INTO orders VALUES (5,'d1',25,'completed'),(6,'d3',9,'completed')`)
	d.Exec(ctx, `DELETE FROM orders WHERE id = 3`)
	n, err := d.RefreshMaterializedView(ctx, "daily_sales")
	if err != nil || n != 3 { // d1 updated, d2 deleted, d3 inserted
		t.Fatalf("refresh: %v changed=%d", err, n)
	}
	if got := show(); got != "[[d1 3 175] [d3 1 9]]" {
		t.Fatalf("after refresh: %s", got)
	}
	if n, _ := d.RefreshMaterializedView(ctx, "daily_sales"); n != 0 {
		t.Fatalf("no-op refresh changed %d rows", n)
	}
	// Kept fresh automatically.
	cctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- d.RunMaterializedViews(cctx) }()
	time.Sleep(50 * time.Millisecond)
	d.Exec(ctx, `UPDATE orders SET total = 1000 WHERE id = 1`)
	waitFor(t, func() bool { return show() == "[[d1 3 1075] [d3 1 9]]" })
	cancel()
	<-done
	if err := d.DropMaterializedView(ctx, "daily_sales"); err != nil || d.tableExists("daily_sales") {
		t.Fatalf("drop: %v", err)
	}
}

func TestAggregateViewIsIncremental(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE orders (id INTEGER PRIMARY KEY, customer INTEGER, total INTEGER, status TEXT)`)
	d.Exec(ctx, `INSERT INTO orders VALUES (1,1,100,'completed'),(2,1,50,'completed'),(3,2,70,'pending')`)
	if err := d.EnableChangeLog(ctx, "orders"); err != nil {
		t.Fatal(err)
	}
	err := d.CreateAggregateView(ctx, AggregateView{Name: "stats", Source: "orders", GroupBy: []string{"customer"}, Where: "status = 'completed'",
		Aggregates: []AggSpec{{Func: "count", As: "n"}, {Func: "sum", Column: "total", As: "spend"}}})
	if err != nil {
		t.Fatal(err)
	}
	show := func() string {
		d.ApplyAggregateViews(ctx)
		return fmt.Sprint(mustRows(t, d, ctx, `SELECT customer, n, spend FROM stats ORDER BY customer`))
	}
	if got := show(); got != "[[1 2 150]]" {
		t.Fatalf("initial: %s", got)
	}
	d.Exec(ctx, `INSERT INTO orders VALUES (4,1,25,'completed'),(5,3,9,'completed')`)
	if got := show(); got != "[[1 3 175] [3 1 9]]" {
		t.Fatalf("insert: %s", got)
	}
	d.Exec(ctx, `UPDATE orders SET status = 'completed' WHERE id = 3`) // enters the view
	d.Exec(ctx, `UPDATE orders SET total = 200 WHERE id = 1`)
	if got := show(); got != "[[1 3 275] [2 1 70] [3 1 9]]" {
		t.Fatalf("update: %s", got)
	}
	d.Exec(ctx, `DELETE FROM orders WHERE customer = 3`) // group disappears
	d.Exec(ctx, `UPDATE orders SET status = 'cancelled' WHERE id = 3`)
	if got := show(); got != "[[1 3 275]]" {
		t.Fatalf("delete: %s", got)
	}
	// It matches a from-scratch computation.
	want := fmt.Sprint(mustRows(t, d, ctx, `SELECT customer, count(*), sum(total) FROM orders WHERE status = 'completed' GROUP BY customer ORDER BY customer`))
	if got := show(); got != want {
		t.Fatalf("drifted from the source: %s vs %s", got, want)
	}
	if err := d.CreateAggregateView(ctx, AggregateView{Name: "x", Source: "orders", Aggregates: []AggSpec{{Func: "max", Column: "total", As: "m"}}}); err == nil {
		t.Fatal("max must be refused")
	}
	// No-group aggregate.
	d.CreateAggregateView(ctx, AggregateView{Name: "totals", Source: "orders", Aggregates: []AggSpec{{Func: "count", As: "n"}, {Func: "sum", Column: "total", As: "s"}}})
	d.Exec(ctx, `INSERT INTO orders VALUES (9,9,1,'x')`)
	d.ApplyAggregateViews(ctx)
	if got := fmt.Sprint(mustRows(t, d, ctx, `SELECT n, s FROM totals`)); got != "[[5 346]]" {
		t.Fatalf("totals: %s", got)
	}
}

// The arithmetic-UPDATE fold must match a from-scratch GROUP BY through
// NULL sums, count(col), float sums, a NULL group key, and a group that
// is deleted to zero and recreated.
func TestAggregateViewFoldEquivalence(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, g TEXT, v REAL, w INTEGER)`)
	d.Exec(ctx, `INSERT INTO t VALUES (1,'a',1.5,NULL),(2,'a',NULL,3),(3,NULL,2.25,4),(4,'b',NULL,NULL)`)
	if err := d.EnableChangeLog(ctx, "t"); err != nil {
		t.Fatal(err)
	}
	err := d.CreateAggregateView(ctx, AggregateView{Name: "av", Source: "t", GroupBy: []string{"g"},
		Aggregates: []AggSpec{{Func: "count", As: "n"}, {Func: "count", Column: "v", As: "nv"}, {Func: "sum", Column: "v", As: "sv"}, {Func: "sum", Column: "w", As: "sw"}}})
	if err != nil {
		t.Fatal(err)
	}
	check := func(step string) {
		t.Helper()
		if _, err := d.ApplyAggregateViews(ctx); err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		got := fmt.Sprint(mustRows(t, d, ctx, `SELECT g, n, nv, sv, sw FROM av ORDER BY g`))
		want := fmt.Sprint(mustRows(t, d, ctx, `SELECT g, count(*), count(v), sum(v), sum(w) FROM t GROUP BY g ORDER BY g`))
		if got != want {
			t.Fatalf("%s: av=%s want=%s", step, got, want)
		}
	}
	check("initial")
	d.Exec(ctx, `UPDATE t SET v = NULL WHERE id = 1`) // sum goes NULL-ward
	d.Exec(ctx, `UPDATE t SET v = 10.5 WHERE id = 2`) // and back
	d.Exec(ctx, `DELETE FROM t WHERE g = 'b'`)        // group to zero: row deleted
	check("delete group")
	d.Exec(ctx, `INSERT INTO t VALUES (5,'b',7.5,1)`) // recreated from empty
	d.Exec(ctx, `UPDATE t SET g = 'a' WHERE id = 3`)  // NULL group empties
	d.Exec(ctx, `UPDATE t SET w = NULL WHERE id = 5`)
	check("recreate")
	d.Exec(ctx, `DELETE FROM t`)
	check("empty")
	d.Exec(ctx, `INSERT INTO t VALUES (6,NULL,NULL,NULL)`)
	check("null group null sums")
}
