package cqlite

import (
	"context"
	"fmt"
	"testing"
)

// Cached full-text results must never outlive the data they came from, and a
// LIMIT on a ranked search must return the head of the unlimited result.
func TestFTS5CacheFollowsWrites(t *testing.T) {
	ctx := context.Background()
	d, err := Open(t.TempDir()+"/fts.cq", Options{SyncPolicy: SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := d.Exec(ctx, q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	ids := func(q string, args ...any) []any {
		t.Helper()
		rows, err := d.Query(ctx, q, args...)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		out := []any{}
		for {
			row, ok := rows.Next()
			if !ok {
				return out
			}
			out = append(out, row[0])
		}
	}
	const ranked = "SELECT rowid FROM docs WHERE docs MATCH ? ORDER BY rank"
	check := func(step string, want int) {
		t.Helper()
		all := ids(ranked, "apple")
		if len(all) != want {
			t.Fatalf("%s: %d matches, want %d", step, len(all), want)
		}
		for _, lim := range []struct {
			clause   string
			from, to int
		}{{"LIMIT 3", 0, 3}, {"LIMIT 3 OFFSET 2", 2, 5}, {"LIMIT 2, 3", 2, 5}} {
			got := ids(ranked+" "+lim.clause, "apple")
			head := all[min(lim.from, len(all)):min(lim.to, len(all))]
			if fmt.Sprint(got) != fmt.Sprint(head) {
				t.Fatalf("%s %s: got %v, want %v", step, lim.clause, got, head)
			}
		}
	}

	exec("CREATE VIRTUAL TABLE docs USING fts5(body)")
	check("empty", 0)
	for i := 0; i < 20; i++ {
		body := "banana"
		for range i % 4 {
			body += " apple"
		}
		exec("INSERT INTO docs (body) VALUES (?)", body)
	}
	check("inserted", 15)
	check("cached", 15)
	exec("INSERT INTO docs (body) VALUES ('apple apple apple apple apple')")
	check("after insert", 16)
	exec("UPDATE docs SET body = 'cherry' WHERE docs MATCH 'apple' AND rowid <= 8")
	check("after update", 10)
	exec("DELETE FROM docs WHERE docs MATCH 'apple' AND rowid <= 12")
	check("after delete", 7)

	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO docs (body) VALUES ('apple')"); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(ctx, "SELECT rowid FROM docs WHERE docs MATCH 'apple'")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, ok := rows.Next(); ok; _, ok = rows.Next() {
		n++
	}
	if n != 8 {
		t.Fatalf("inside transaction: %d matches, want 8", n)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	check("after rollback", 7)
}
