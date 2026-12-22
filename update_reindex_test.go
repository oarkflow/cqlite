package cqlite

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"testing"
)

// indexDump lists every runtime index entry of a table.
func indexDump(d *DB, table string) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.state.ensureRuntime()
	data := d.state.Tables[table]
	var out strings.Builder
	for _, idx := range runtimeIndexes(d.state.Catalog.Tables[table]) {
		if tr := data.indexes[idx.Name]; tr != nil {
			tr.Scan(nil, nil, func(k, v []byte) bool {
				fmt.Fprintf(&out, "%s %q:", idx.Name, k)
				eachEncodedIndexPosition(v, func(p int) bool {
					fmt.Fprintf(&out, " %d", p)
					return true
				})
				out.WriteByte('\n')
				return true
			})
		}
	}
	return out.String()
}

// Updates move only the changed rows between index keys. The result must be
// what rebuilding the indexes from the rows would give.
func TestUpdateIndexesMatchRebuild(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	run := func(q string, args ...any) error {
		_, err := d.Exec(ctx, q, args...)
		return err
	}
	for _, q := range []string{
		`CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, u INTEGER UNIQUE, s TEXT, n INTEGER)`,
		`CREATE INDEX tg ON t (g)`,
		`CREATE INDEX tgs ON t (g, s)`,
	} {
		if err := run(q); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 400; i++ {
		if err := run(`INSERT INTO t VALUES (?, ?, ?, ?, 0)`, i, i%5, i, fmt.Sprint(i%3)); err != nil {
			t.Fatal(err)
		}
	}
	rng := rand.New(rand.NewSource(1))
	nextU := 1000
	for step := range 600 {
		nextU++
		id, g := rng.Intn(420)+1, rng.Intn(6)
		var q string
		var args []any
		switch rng.Intn(9) {
		case 0:
			q, args = `UPDATE t SET g = ? WHERE id = ?`, []any{g, id}
		case 1:
			q, args = `UPDATE t SET u = ?, s = ? WHERE id = ?`, []any{nextU, fmt.Sprint(g), id}
		case 2: // a few rows at once
			q, args = `UPDATE t SET g = g + 1 WHERE id BETWEEN ? AND ?`, []any{id, id + 7}
		case 3: // enough rows to rebuild instead
			q, args = `UPDATE t SET g = ? WHERE g = ?`, []any{g, rng.Intn(6)}
		case 4: // unchanged values
			q, args = `UPDATE t SET g = g WHERE id = ?`, []any{id}
		case 5: // move the row to another rowid
			q, args = `UPDATE t SET id = ?, g = ? WHERE id = ?`, []any{nextU, g, id}
		case 6:
			q, args = `INSERT INTO t VALUES (?, ?, ?, 'x', 0) ON CONFLICT (id) DO UPDATE SET g = excluded.g, s = 'y'`, []any{id, g, nextU}
		case 7: // fails on the unique column when it reaches two rows
			q, args = `UPDATE t SET u = ? WHERE g = ?`, []any{nextU, g}
		case 8:
			q, args = `DELETE FROM t WHERE id = ?`, []any{id}
		}
		if err := run(q, args...); err != nil && !strings.Contains(err.Error(), "unique") {
			t.Fatalf("step %d %s %v: %v", step, q, args, err)
		}
		got := indexDump(d, "t")
		d.mu.Lock()
		d.state.Tables["t"].rebuildRuntime(d.state.Catalog.Tables["t"])
		d.mu.Unlock()
		// DELETE leaves entries behind for readers to skip.
		if want := indexDump(d, "t"); got != want && !strings.HasPrefix(q, "DELETE") {
			gl, wl := strings.Split(got, "\n"), strings.Split(want, "\n")
			i := 0
			for i < min(len(gl), len(wl))-1 && gl[i] == wl[i] {
				i++
			}
			t.Fatalf("step %d %s %v:\n index   %s\n rebuild %s", step, q, args, gl[i], wl[i])
		}
	}
}
