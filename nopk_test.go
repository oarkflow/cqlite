package cqlite

import (
	"fmt"
	"testing"
	"time"
)

func TestTablesWithoutPrimaryKeys(t *testing.T) {
	d, ctx := memDB(t)
	clock := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	SetClock(func() time.Time { return clock })
	defer SetClock(nil)
	d.Exec(ctx, `CREATE TABLE ev (host TEXT, n INTEGER)`)
	d.Exec(ctx, `INSERT INTO ev VALUES ('a', 1), ('a', 1), ('b', 2)`) // duplicate rows
	if err := d.EnableHistory(ctx, "ev"); err != nil {
		t.Fatal(err)
	}
	t0 := clock.Add(time.Hour)
	clock = t0
	d.Exec(ctx, `UPDATE ev SET n = 10 WHERE host = 'b'`)
	clock = clock.Add(time.Hour)
	d.Exec(ctx, `DELETE FROM ev WHERE host = 'a' AND n = 1 AND rowid = (SELECT min(rowid) FROM ev WHERE host = 'a')`)
	clock = clock.Add(time.Hour)
	q := func(ts time.Time) string {
		rows, err := d.QueryAsOf(ctx, ts, `SELECT host, n FROM ev ORDER BY host, n`)
		return ids(t, rows, err)
	}
	if got := q(clock); got != "[[a 1] [b 10]]" {
		t.Fatalf("now: %s", got)
	}
	if got := q(t0.Add(-time.Minute)); got != "[[a 1] [a 1] [b 2]]" {
		t.Fatalf("before: %s (duplicate rows must keep separate versions)", got)
	}
	if got := q(t0.Add(30 * time.Minute)); got != "[[a 1] [a 1] [b 10]]" {
		t.Fatalf("middle: %s", got)
	}
	vs, err := d.History(ctx, "ev", "b", int64(2))
	if err != nil || len(vs) != 1 || vs[0].ValidTo.IsZero() {
		t.Fatalf("history by row content: %v %+v", err, vs)
	}
	if err := d.RestoreAsOf(ctx, "ev", t0, "b", int64(2)); err == nil {
		t.Fatal("restore needs a key")
	}

	// Branch merge on a keyless table.
	br, err := d.CreateBranch(ctx, "b1")
	if err != nil {
		t.Fatal(err)
	}
	br.DB.Exec(ctx, `INSERT INTO ev VALUES ('c', 3), ('c', 3)`)
	br.DB.Exec(ctx, `DELETE FROM ev WHERE host = 'b'`)
	d.Exec(ctx, `INSERT INTO ev VALUES ('z', 9)`)
	res, err := br.Merge(ctx, d, ConflictManual)
	if err != nil || len(res.Conflicts) != 0 {
		t.Fatalf("merge: %v %+v", err, res)
	}
	if got := fmt.Sprint(mustRows(t, d, ctx, `SELECT host, n FROM ev ORDER BY host, n`)); got != "[[a 1] [c 3] [c 3] [z 9]]" {
		t.Fatalf("merged: %s", got)
	}

	// Sync on keyless tables.
	a, b := memDB2(t)
	a.Exec(ctx, `INSERT INTO ev VALUES ('x', 1), ('x', 1)`)
	b.Exec(ctx, `INSERT INTO ev VALUES ('y', 2)`)
	a.Exec(ctx, `UPDATE ev SET n = 5 WHERE host = 'x' AND rowid = (SELECT min(rowid) FROM ev)`)
	if _, err := Sync(ctx, a, b, "A", "B", SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	want := "[[x 1] [x 5] [y 2]]"
	for name, db := range map[string]*DB{"a": a, "b": b} {
		if got := fmt.Sprint(mustRows(t, db, ctx, `SELECT host, n FROM ev ORDER BY host, n`)); got != want {
			t.Fatalf("%s: %s", name, got)
		}
	}
}

func memDB2(t *testing.T) (*DB, *DB) {
	a, ctx := memDB(t)
	b, _ := memDB(t)
	for _, d := range []*DB{a, b} {
		d.Exec(ctx, `CREATE TABLE ev (host TEXT, n INTEGER)`)
		if err := d.EnableChangeLog(ctx, "ev"); err != nil {
			t.Fatal(err)
		}
	}
	return a, b
}
