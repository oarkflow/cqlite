package velocitybench

import (
	"testing"

	cqlite "github.com/oarkflow/cqlite"
)

// Behaviour differences found while matching the two sides. These only log.
func TestKnownDifferences(t *testing.T) {
	for _, s := range sqlSpecs {
		if s.class != nosync {
			continue
		}
		d, stop := s.open(t, t.TempDir())
		exec(t, d, "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, age INTEGER, city TEXT)")
		exec(t, d, insUser, userArgs(1)...)
		rows, err := d.Query("SELECT city, COUNT(*), SUM(age) FROM users GROUP BY city")
		if err == nil {
			cols, _ := rows.Columns()
			t.Logf("%s: column order for SELECT city, COUNT(*), SUM(age): %v", s.name, cols)
			rows.Close()
		}
		stop()
	}
	d, err := cqlite.Open(t.TempDir()+"/f.cq", cqlite.Options{})
	must(t, err)
	defer d.Close()
	_, err = d.Exec(ctx, "CREATE VIRTUAL TABLE docs USING fts5(body)")
	must(t, err)
	_, err = d.Exec(ctx, "INSERT INTO docs (rowid, body) VALUES (1, 'x')")
	t.Logf("cqlite fts5 insert with explicit rowid: %v", err)
	_, err = d.Exec(ctx, "INSERT INTO docs (body) VALUES ('apple')")
	must(t, err)
	rows, err := d.Query(ctx, "SELECT body FROM docs WHERE docs MATCH ?", "zebra")
	must(t, err)
	n := 0
	for _, ok := rows.Next(); ok; _, ok = rows.Next() {
		n++
	}
	t.Logf("cqlite fts5 MATCH ? with a term no document has: %d rows (want 0)", n)
}
