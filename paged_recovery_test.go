package cqlite

import (
	"fmt"
	"os"
	"testing"
)

// residentChunks counts the row chunks of a table that are in memory.
func residentChunks(d *DB, table string) (resident, total int) {
	rows := &d.state.Tables[table].Rows
	for _, p := range rows.pages {
		for _, c := range p.c {
			if c != nil && c.d.Load() != nil {
				resident++
			}
		}
	}
	return resident, rows.nchunks
}

// Replaying the log after a crash must give the committed rows while reading
// only the chunks the logged changes touched.
func TestPagedRecoveryReadsLittle(t *testing.T) { testRecovery(t, true, 60_000) }

// The same logged changes replayed over the ordinary checkpoint files.
func TestRecoveryReplaysChanges(t *testing.T) { testRecovery(t, false, 3_000) }

func testRecovery(t *testing.T, paged bool, rows int) {
	cases := []struct {
		name string
		do   []string
		// rewrites marks changes to t itself, which may read all of it.
		rewrites bool
	}{
		{"update", []string{`UPDATE t SET v=v+1 WHERE id=500`}, false},
		{"insert", []string{`INSERT INTO t VALUES(900000, 'new', 1)`}, false},
		{"delete", []string{`DELETE FROM t WHERE id=500`}, false},
		{"delete range", []string{`DELETE FROM t WHERE id BETWEEN 1000 AND 1100`}, false},
		{"delete by text", []string{`DELETE FROM t WHERE name='n700'`}, false},
		{"delete unindexed expr", []string{`DELETE FROM t WHERE id IN (3, 30000, 59999)`}, false},
		{"delete then reinsert", []string{`DELETE FROM t WHERE id=500`, `INSERT INTO t VALUES(500, 'again', 7)`}, false},
		{"transaction", []string{`BEGIN`, `DELETE FROM t WHERE id=10`, `UPDATE t SET v=9 WHERE id=20`, `INSERT INTO t VALUES(900001, 'tx', 1)`, `COMMIT`}, false},
		{"replace", []string{`INSERT OR REPLACE INTO t VALUES(500, 'n501', 3)`}, false},
		{"upsert", []string{`INSERT INTO t VALUES(500, 'x', 1) ON CONFLICT(id) DO UPDATE SET v=v+5`}, false},
		{"move id", []string{`UPDATE t SET id=900002 WHERE id=600`}, false},
		{"other table created", []string{`CREATE TABLE u(x)`, `INSERT INTO u VALUES(1)`, `DELETE FROM t WHERE id=5`}, false},
		{"other table dropped", []string{`DROP TABLE side`}, false},
		{"view created", []string{`CREATE VIEW w AS SELECT 1`, `UPDATE t SET v=2 WHERE id=7`}, false},
		{"move ids", []string{`UPDATE t SET id=id+1000000 WHERE id BETWEEN 590 AND 610`, `INSERT INTO t VALUES(600, 'back', 2)`}, false},
		{"move id then schema", []string{`UPDATE t SET id=900002 WHERE id=600`, `CREATE TABLE u(x)`, `DELETE FROM t WHERE id=900002`}, false},
		{"create index", []string{`CREATE INDEX tv ON t(v)`, `DELETE FROM t WHERE id=500`}, true},
		{"add column", []string{`ALTER TABLE t ADD COLUMN w INT`, `UPDATE t SET w=1 WHERE id=500`}, true},
	}
	base := t.TempDir()
	o := Options{PagedStorage: paged}
	d, err := Open(base, o)
	if err != nil {
		t.Fatal(err)
	}
	ex := pagedExec(t, d)
	ex(`CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT UNIQUE, v INT)`)
	ex(`CREATE TABLE side(x)`)
	ex(`BEGIN`)
	for i := range rows {
		ex(`INSERT INTO t VALUES(?,?,0)`, i, fmt.Sprintf("n%d", i))
	}
	ex(`COMMIT`)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	summary := `SELECT count(*), sum(v), sum(id), count(DISTINCT name) FROM t`
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.CopyFS(dir, os.DirFS(base)); err != nil {
				t.Fatal(err)
			}
			d, err := Open(dir, o)
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			ex := pagedExec(t, d)
			for _, q := range c.do {
				ex(q)
			}
			// What a crash here would leave behind.
			crashed := t.TempDir()
			if err := os.CopyFS(crashed, os.DirFS(dir)); err != nil {
				t.Fatal(err)
			}
			r, err := Open(crashed, o)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			if resident, total := residentChunks(r, "t"); paged && !c.rewrites && resident > 8 {
				t.Errorf("recovery read %d of %d row chunks", resident, total)
			}
			if got, want := oneInt(t, r, summary), oneInt(t, d, summary); got != want {
				t.Fatalf("recovered %s, want %s", got, want)
			}
			for _, id := range []int{3, 5, 10, 500, 600, 700, 900000, 900002} {
				q := `SELECT name, v FROM t WHERE id=?`
				if got, want := oneInt(t, r, q, id), oneInt(t, d, q, id); got != want {
					t.Fatalf("id %d: %s, want %s", id, got, want)
				}
				q = `SELECT id FROM t WHERE name=?`
				name := fmt.Sprintf("n%d", id)
				if got, want := oneInt(t, r, q, name), oneInt(t, d, q, name); got != want {
					t.Fatalf("name %s: %s, want %s", name, got, want)
				}
			}
			check := func(db *DB) {
				t.Helper()
				if got := oneInt(t, db, `PRAGMA integrity_check`); got != `[]interface {}{"ok"};` {
					t.Fatal(got)
				}
			}
			check(r)
			// The recovered database takes writes, checkpoints and reopens.
			more := pagedExec(t, r)
			more(`DELETE FROM t WHERE id=700`)
			more(`INSERT OR REPLACE INTO t(id, name, v) VALUES(600, 'n600', 4)`)
			more(`INSERT INTO t(id, name, v) VALUES(700, 'n700', 5)`)
			want := oneInt(t, r, summary)
			if err := r.Checkpoint(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			again, err := Open(crashed, o)
			if err != nil {
				t.Fatal(err)
			}
			defer again.Close()
			if got := oneInt(t, again, summary); got != want {
				t.Fatalf("after reopening %s, want %s", got, want)
			}
			check(again)
		})
	}
}
