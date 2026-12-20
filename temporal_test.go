package cqlite

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestTemporalAsOf(t *testing.T) {
	d, ctx := memDB(t)
	clock := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	SetClock(func() time.Time { return clock })
	defer SetClock(nil)
	tick := func(days int) time.Time { clock = clock.Add(time.Duration(days) * 24 * time.Hour); return clock }

	d.Exec(ctx, `CREATE TABLE products (id INTEGER PRIMARY KEY, name TEXT, price INTEGER)`)
	d.Exec(ctx, `CREATE TABLE sales (id INTEGER PRIMARY KEY, product_id INTEGER, qty INTEGER)`)
	if err := d.EnableHistory(ctx, "nope"); err == nil {
		t.Fatal("unknown table must fail")
	}
	if err := d.EnableHistory(ctx, "products"); err != nil {
		t.Fatal(err)
	}
	jan1 := clock
	d.Exec(ctx, `INSERT INTO products VALUES (1, 'Laptop', 1000), (2, 'Mouse', 20)`)
	feb1 := tick(31)
	d.Exec(ctx, `UPDATE products SET price = 1200 WHERE id = 1`)
	mar1 := tick(28)
	d.Exec(ctx, `UPDATE products SET price = 900 WHERE id = 1`)
	d.Exec(ctx, `DELETE FROM products WHERE id = 2`)
	d.Exec(ctx, `INSERT INTO sales VALUES (1, 1, 3)`)
	tick(1)

	q := func(ts time.Time, sql string, a ...any) string {
		rows, err := d.QueryAsOf(ctx, ts, sql, a...)
		return ids(t, rows, err)
	}
	mid := feb1.Add(14 * 24 * time.Hour) // 1200 era
	for _, c := range []struct {
		ts   time.Time
		sql  string
		want string
	}{
		{jan1.Add(time.Hour), `SELECT price FROM products WHERE id = 1`, "[[1000]]"},
		{mid, `SELECT price FROM products WHERE id = 1`, "[[1200]]"},
		{clock, `SELECT price FROM products WHERE id = 1`, "[[900]]"},
		{mid, `SELECT count(*) FROM products`, "[[2]]"},
		{clock, `SELECT count(*) FROM products`, "[[1]]"},
		{jan1.Add(-time.Hour), `SELECT count(*) FROM products`, "[[0]]"},
		{mid, `SELECT p.price * s.qty FROM sales s JOIN products p ON p.id = s.product_id`, "[[3600]]"},
		{mid, `SELECT name FROM products WHERE price = ?`, "[[Laptop]]"},
	} {
		args := []any{}
		if c.sql == `SELECT name FROM products WHERE price = ?` {
			args = append(args, int64(1200))
		}
		if got := q(c.ts, c.sql, args...); got != c.want {
			t.Errorf("%s @%s: got %s want %s", c.sql, c.ts.Format("01-02"), got, c.want)
		}
	}
	_ = mar1
	// The live table is unaffected.
	if v, _, _ := d.queryOne(ctx, `SELECT price FROM products WHERE id = 1`); v != int64(900) {
		t.Fatalf("live %v", v)
	}
	vs, err := d.History(ctx, "products", int64(1))
	if err != nil || len(vs) != 3 || vs[0].Row["price"] != int64(1000) || vs[1].Row["price"] != int64(1200) || vs[2].Row["price"] != int64(900) || !vs[2].ValidTo.IsZero() || vs[0].ValidTo.IsZero() {
		t.Fatalf("history: %v %+v", err, vs)
	}
	// Restore the deleted mouse and the old laptop price; history keeps growing.
	if err := d.RestoreAsOf(ctx, "products", mid, int64(2)); err != nil {
		t.Fatal(err)
	}
	if err := d.RestoreAsOf(ctx, "products", mid, int64(1)); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(mustRows(t, d, ctx, `SELECT id, price FROM products ORDER BY id`)); got != "[[1 1200] [2 20]]" {
		t.Fatalf("after restore: %s", got)
	}
	if vs, _ := d.History(ctx, "products", int64(1)); len(vs) != 4 {
		t.Fatalf("restore must append history, got %d versions", len(vs))
	}
	if err := d.RestoreAsOf(ctx, "products", jan1.Add(-time.Hour), int64(1)); err == nil {
		t.Fatal("restoring before the row existed must fail")
	}
	// Purge closed versions older than 30 days.
	tick(60)
	if n, _ := d.PurgeHistory(ctx, "products", 30*24*time.Hour); n == 0 {
		t.Fatal("nothing purged")
	}
	if _, err := d.QueryAsOf(ctx, clock, `DELETE FROM products`); err == nil {
		t.Fatal("QueryAsOf must refuse writes")
	}
	// Tables without a primary key are tracked by row content.
	d.Exec(ctx, `CREATE TABLE nopk (a INTEGER)`)
	if err := d.EnableHistory(ctx, "nopk"); err != nil {
		t.Fatal(err)
	}
}

func mustRows(t *testing.T, d *DB, ctx context.Context, sql string) [][]any {
	t.Helper()
	rows, err := d.Query(ctx, sql)
	if err != nil {
		t.Fatal(err)
	}
	return expandRows(rows)
}
