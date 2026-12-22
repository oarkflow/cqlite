package cqlite

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// Commit re-runs a transaction's statements when others have committed since it
// began; these are the ways that went wrong.
func replayDB(t *testing.T) (*DB, context.Context, func(string) string) {
	t.Helper()
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	for _, q := range []string{
		`CREATE TABLE a (id INTEGER PRIMARY KEY, grp INTEGER, v INTEGER)`,
		`CREATE INDEX a_grp ON a (grp)`,
		`INSERT INTO a VALUES (1, 1, 10), (2, 2, 20), (3, 3, 30)`,
	} {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	return d, ctx, func(q string) string {
		rows, err := d.Query(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		var out []any
		for r, ok := rows.Next(); ok; r, ok = rows.Next() {
			out = append(out, r[0])
		}
		return fmt.Sprint(out)
	}
}

func TestReplayedInsertReachesIndexes(t *testing.T) {
	d, ctx, get := replayDB(t)
	tx, _ := d.Begin(ctx, TxOptions{})
	if _, err := tx.Exec(ctx, `INSERT INTO a VALUES (4, 1, 40)`); err != nil {
		t.Fatal(err)
	}
	d.Exec(ctx, `UPDATE a SET v = 21 WHERE id = 2`)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := get(`SELECT id FROM a WHERE grp = 1 ORDER BY id`); got != "[1 4]" {
		t.Fatalf("index lookup = %s, want [1 4]", got)
	}
}

// Writing the value a row already holds is still a write: it must conflict
// with a concurrent change instead of silently overwriting it.
func TestUnchangedValueStillConflicts(t *testing.T) {
	d, ctx, get := replayDB(t)
	tx, _ := d.Begin(ctx, TxOptions{})
	if _, err := tx.Exec(ctx, `UPDATE a SET v = 10 WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	d.Exec(ctx, `UPDATE a SET v = 99 WHERE id = 1`)
	if err := tx.Commit(); !errors.Is(err, ErrConflict) {
		t.Fatalf("commit = %v, want ErrConflict", err)
	}
	if got := get(`SELECT v FROM a WHERE id = 1`); got != "[99]" {
		t.Fatalf("v = %s, the other writer's 99 was lost", got)
	}
}

// A statement must not reach rows at commit that it did not reach when run.
func TestReplayCannotWriteRowsTheTransactionNeverSaw(t *testing.T) {
	for name, q := range map[string]string{
		"matched nothing": `UPDATE a SET v = 0 WHERE grp = 9`,
		"matched one":     `UPDATE a SET v = 0 WHERE grp = 1`,
		"delete":          `DELETE FROM a WHERE grp = 9`,
	} {
		t.Run(name, func(t *testing.T) {
			d, ctx, get := replayDB(t)
			tx, _ := d.Begin(ctx, TxOptions{})
			if _, err := tx.Exec(ctx, q); err != nil {
				t.Fatal(err)
			}
			tx.Exec(ctx, `INSERT INTO a VALUES (7, 7, 7)`) // so there is something to commit
			to := 9
			if name == "matched one" {
				to = 1
			}
			d.Exec(ctx, `UPDATE a SET grp = ? WHERE id = 2`, to)
			if err := tx.Commit(); !errors.Is(err, ErrConflict) {
				t.Fatalf("commit = %v, want ErrConflict", err)
			}
			if got := get(`SELECT v FROM a WHERE id = 2`); got != "[20]" {
				t.Fatalf("v = %s, the replay wrote a row the transaction never saw", got)
			}
		})
	}
}

// Recovery replays row changes into existing indexes: a key that changes away
// and back must not list the row twice.
func TestRecoveredIndexListsEachRowOnce(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "r.db")
	opts := Options{CheckpointIntervalBytes: 1 << 30}
	d, err := Open(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`CREATE TABLE a (id INTEGER PRIMARY KEY, grp INTEGER)`,
		`CREATE INDEX a_grp ON a (grp)`,
		`INSERT INTO a VALUES (1, 1), (2, 2)`,
		`UPDATE a SET grp = 2 WHERE id = 1`,
		`UPDATE a SET grp = 1 WHERE id = 1`,
		`UPDATE a SET grp = 1 WHERE id = 1`,
	} {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	// Open a copy taken before Close: recovery then comes from the log.
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS(filepath.Dir(path))); err != nil {
		t.Fatal(err)
	}
	d.Close()
	if d, err = Open(filepath.Join(dir, "r.db"), opts); err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for q, want := range map[string]string{
		`SELECT id FROM a WHERE grp = 1`: "[1]",
		`SELECT id FROM a WHERE grp = 2`: "[2]",
	} {
		rows, err := d.Query(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		var out []any
		for r, ok := rows.Next(); ok; r, ok = rows.Next() {
			out = append(out, r[0])
		}
		if got := fmt.Sprint(out); got != want {
			t.Fatalf("%s = %s, want %s", q, got, want)
		}
	}
}

// A handle that sits out another handle's checkpoint must reload it, even when
// the other handle has committed again since.
func TestSecondHandleSurvivesCheckpoint(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "h.db")
	a, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	run := func(d *DB, q string) {
		t.Helper()
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	read := func(d *DB) string {
		t.Helper()
		rows, err := d.Query(ctx, `SELECT id FROM a ORDER BY id`)
		if err != nil {
			t.Fatal(err)
		}
		var out []any
		for r, ok := rows.Next(); ok; r, ok = rows.Next() {
			out = append(out, r[0])
		}
		return fmt.Sprint(out)
	}
	run(a, `CREATE TABLE a (id INTEGER PRIMARY KEY)`)
	run(a, `CREATE TABLE b (id INTEGER PRIMARY KEY)`)
	b, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	run(a, `INSERT INTO a VALUES (1)`)
	if err := a.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	run(a, `INSERT INTO a VALUES (2)`)
	if got := read(b); got != "[1 2]" {
		t.Fatalf("second handle reads %s", got)
	}
	// Its own checkpoint keeps rows it only ever replayed.
	run(b, `INSERT INTO b VALUES (1)`)
	if err := b.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	a.Close()
	b.Close()
	d, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if got := read(d); got != "[1 2]" {
		t.Fatalf("after reopen: %s", got)
	}
}

func TestDropAndRenameTableCarryTriggersAndKeys(t *testing.T) {
	_, ctx, _ := replayDB(t)
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	run := func(q string) error {
		_, err := d.Exec(ctx, q)
		return err
	}
	ok := func(qs ...string) {
		t.Helper()
		for _, q := range qs {
			if err := run(q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
	}
	count := func(q string) int {
		t.Helper()
		rows, err := d.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		n := 0
		for _, more := rows.Next(); more; _, more = rows.Next() {
			n++
		}
		return n
	}
	ok(`PRAGMA foreign_keys = ON`,
		`CREATE TABLE p (id INTEGER PRIMARY KEY)`,
		`CREATE TABLE c (id INTEGER PRIMARY KEY, p INTEGER REFERENCES p(id) ON DELETE CASCADE)`,
		`CREATE TABLE log (id INTEGER)`,
		`CREATE TRIGGER pi AFTER INSERT ON p BEGIN INSERT INTO log VALUES (new.id); END`,
		`ALTER TABLE p RENAME TO q`,
		`INSERT INTO q VALUES (1)`,
		`INSERT INTO c VALUES (1, 1)`,
		`DELETE FROM q WHERE id = 1`)
	if n := count(`SELECT * FROM log`); n != 1 {
		t.Fatalf("trigger fired %d times after rename", n)
	}
	if n := count(`SELECT * FROM c`); n != 0 {
		t.Fatalf("cascade left %d rows after rename", n)
	}
	if err := run(`ALTER TABLE q RENAME TO log`); err == nil {
		t.Fatal("renaming onto an existing table must fail")
	}
	ok(`DROP TABLE c`, `DROP TABLE q`,
		`CREATE TABLE q (id INTEGER PRIMARY KEY)`,
		`INSERT INTO q VALUES (2)`,
		`CREATE TRIGGER pi AFTER INSERT ON q BEGIN INSERT INTO log VALUES (new.id); END`)
	if n := count(`SELECT * FROM log`); n != 1 {
		t.Fatalf("a dropped table's trigger fired: %d rows", n)
	}
}

// SQL ROLLBACK inside a transaction starts over from the latest data, so later
// writes are judged against it, not against the abandoned snapshot.
func TestSQLRollbackTakesNewSnapshot(t *testing.T) {
	d, ctx, read := replayDB(t)
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `CREATE TABLE r (id INTEGER PRIMARY KEY, n INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `INSERT INTO r VALUES (1, 1)`); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`ROLLBACK`, `UPDATE r SET n = n + 1 WHERE id = 1`} {
		if _, err := tx.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := read(`SELECT n FROM r`); got != "[2]" {
		t.Fatalf("n = %s", got)
	}
}
