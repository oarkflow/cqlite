package cqlite

import (
	"context"
	"fmt"
	"testing"
)

// Changing primary keys updates the rowid index in place; lookups, ranges,
// secondary indexes and earlier snapshots must all see the right rows.
func TestMoveRowIDs(t *testing.T) {
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx := context.Background()
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := d.Exec(ctx, q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	get := func(q string, args ...any) string {
		t.Helper()
		rows, err := d.Query(ctx, q, args...)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		var out []any
		for row, ok := rows.Next(); ok; row, ok = rows.Next() {
			out = append(out, row)
		}
		return fmt.Sprint(out)
	}
	exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, grp INTEGER)`)
	exec(`CREATE INDEX t_grp ON t (grp)`)
	for i := 1; i <= 100; i++ {
		exec(`INSERT INTO t VALUES (?, ?)`, i, i*10)
	}
	check := func(q, want string) {
		t.Helper()
		if got := get(q); got != want {
			t.Fatalf("%s = %s, want %s", q, got, want)
		}
	}
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE t SET id = 500 WHERE id = 7`)
	check(`SELECT grp FROM t WHERE id = 500`, `[[70]]`)
	check(`SELECT grp FROM t WHERE id = 7`, `[]`)
	check(`SELECT id FROM t WHERE grp = 70`, `[[500]]`)
	check(`SELECT count(*) FROM t WHERE id BETWEEN 1 AND 10`, `[[9]]`)
	// The vacated key is free again, the new one is taken.
	exec(`INSERT INTO t VALUES (7, 7000)`)
	if _, err := d.Exec(ctx, `UPDATE t SET id = 500 WHERE id = 8`); err == nil {
		t.Fatal("moved a row onto a taken key")
	}
	check(`SELECT grp FROM t WHERE id = 8`, `[[80]]`)
	// Several rows at once, each taking the key the next gives up.
	exec(`UPDATE t SET id = id - 1000 WHERE id BETWEEN 20 AND 22`)
	check(`SELECT grp FROM t WHERE id = -979`, `[[210]]`)
	exec(`UPDATE t SET id = id + 1000 WHERE id < 0`)
	check(`SELECT grp FROM t WHERE id = 21`, `[[210]]`)
	exec(`DELETE FROM t WHERE id = 500`)
	check(`SELECT count(*) FROM t WHERE id = 500`, `[[0]]`)
	check(`SELECT count(*) FROM t`, `[[100]]`)

	// The transaction opened before all of it still reads the old keys.
	rows, err := tx.Query(ctx, `SELECT grp FROM t WHERE id = 7 OR id = 500`)
	if err != nil {
		t.Fatal(err)
	}
	row, ok := rows.Next()
	if !ok || fmt.Sprint(row) != "[70]" {
		t.Fatalf("snapshot reads %v", row)
	}
	_ = tx.Rollback()

	// A rolled-back move leaves the committed keys alone.
	tx, err = d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE t SET id = 900 WHERE id = 9`); err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback()
	check(`SELECT grp FROM t WHERE id = 9`, `[[90]]`)
	check(`SELECT grp FROM t WHERE id = 900`, `[]`)
}
