package cqlite

import (
	"context"
	"fmt"
	"testing"
)

func TestFTS5BoundMatch(t *testing.T) {
	ctx := context.Background()
	d, err := Open(t.TempDir()+"/match.cq", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	exec := func(q string, args ...any) Result {
		t.Helper()
		r, err := d.Exec(ctx, q, args...)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return r
	}
	query := func(q string, args ...any) string {
		t.Helper()
		rows, err := d.Query(ctx, q, args...)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		var out []any
		for {
			row, ok := rows.Next()
			if !ok {
				return fmt.Sprint(out)
			}
			out = append(out, row[0])
		}
	}
	exec("CREATE VIRTUAL TABLE docs USING fts5(title, body)")
	exec("INSERT INTO docs (title, body) VALUES ('a', 'red apple'), ('b', 'green apple'), ('c', 'red car')")

	for _, c := range []struct {
		q    string
		args []any
		want string
	}{
		{"SELECT title FROM docs WHERE docs MATCH ?", []any{"zebra"}, "[]"},
		{"SELECT title FROM docs WHERE docs MATCH ?", []any{"apple"}, "[a b]"},
		{"SELECT title FROM docs WHERE body MATCH ?", []any{"car"}, "[c]"},
		{"SELECT title FROM docs WHERE title MATCH ?", []any{"apple"}, "[]"},
		{"SELECT title FROM docs WHERE docs MATCH ?", []any{nil}, "[]"},
		{"SELECT title FROM docs WHERE docs MATCH 'red' AND docs MATCH ?", []any{"apple"}, "[a]"},
		{"SELECT title FROM docs WHERE title <> ? AND docs MATCH ?", []any{"a", "apple"}, "[b]"},
		{"SELECT title FROM docs WHERE docs MATCH :q", []any{Named("q", "car")}, "[c]"},
		{"SELECT title FROM docs WHERE docs MATCH 'gre' || 'en'", nil, "[b]"},
	} {
		if got := query(c.q, c.args...); got != c.want {
			t.Errorf("%s %v = %s, want %s", c.q, c.args, got, c.want)
		}
	}

	// UPDATE and DELETE must touch only the matching rows.
	if r := exec("UPDATE docs SET title = ? WHERE docs MATCH ?", "z", "car"); r.RowsAffected != 1 {
		t.Errorf("update affected %d rows", r.RowsAffected)
	}
	if r := exec("DELETE FROM docs WHERE docs MATCH ?", "apple"); r.RowsAffected != 2 {
		t.Errorf("delete affected %d rows", r.RowsAffected)
	}
	if got := query("SELECT title FROM docs"); got != "[z]" {
		t.Errorf("remaining = %s", got)
	}
}
