package cqlite

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

func syncPair(t *testing.T) (*DB, *DB, func(string, ...any)) {
	a, ctx := memDB(t)
	b, _ := memDB(t)
	for _, d := range []*DB{a, b} {
		d.Exec(ctx, `CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)`)
		if err := d.EnableChangeLog(ctx, "notes"); err != nil {
			t.Fatal(err)
		}
	}
	return a, b, func(sql string, args ...any) {}
}

func TestLocalFirstSync(t *testing.T) {
	a, b, _ := syncPair(t)
	ctx := a.mustCtx()
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	SetClock(func() time.Time { return now })
	defer SetClock(nil)
	step := func() { now = now.Add(time.Second) }

	a.Exec(ctx, `INSERT INTO notes VALUES (1, 'from a')`)
	step()
	b.Exec(ctx, `INSERT INTO notes VALUES (2, 'from b')`)
	step()
	res, err := Sync(ctx, a, b, "A", "B", SyncOptions{})
	if err != nil || res.Applied != 2 {
		t.Fatalf("sync: %v %+v", err, res)
	}
	for name, d := range map[string]*DB{"a": a, "b": b} {
		if got := fmt.Sprint(mustRows(t, d, ctx, `SELECT id, body FROM notes ORDER BY id`)); got != "[[1 from a] [2 from b]]" {
			t.Fatalf("%s: %s", name, got)
		}
	}
	// Nothing echoes: a second sync moves nothing.
	if res, _ := Sync(ctx, a, b, "A", "B", SyncOptions{}); res.Applied != 0 {
		t.Fatalf("echo: %+v", res)
	}
	// Concurrent edits to the same row: the later one wins on both sides.
	a.Exec(ctx, `UPDATE notes SET body = 'a edit' WHERE id = 1`)
	step()
	b.Exec(ctx, `UPDATE notes SET body = 'b edit' WHERE id = 1`)
	step()
	res, err = Sync(ctx, a, b, "A", "B", SyncOptions{})
	if err != nil || res.Skipped == 0 {
		t.Fatalf("conflict: %v %+v", err, res)
	}
	for name, d := range map[string]*DB{"a": a, "b": b} {
		if got := fmt.Sprint(mustRows(t, d, ctx, `SELECT body FROM notes WHERE id = 1`)); got != "[[b edit]]" {
			t.Fatalf("%s after LWW: %s", name, got)
		}
	}
	// Deletes propagate; a later write beats an earlier delete.
	a.Exec(ctx, `DELETE FROM notes WHERE id = 2`)
	step()
	Sync(ctx, a, b, "A", "B", SyncOptions{})
	if got := fmt.Sprint(mustRows(t, b, ctx, `SELECT id FROM notes ORDER BY id`)); got != "[[1]]" {
		t.Fatalf("delete: %s", got)
	}
	b.Exec(ctx, `UPDATE notes SET body = 'later' WHERE id = 1`)
	step()
	a.Exec(ctx, `DELETE FROM notes WHERE id = 1`)
	step()
	b.Exec(ctx, `UPDATE notes SET body = 'latest' WHERE id = 1`)
	step()
	Sync(ctx, a, b, "A", "B", SyncOptions{})
	for name, d := range map[string]*DB{"a": a, "b": b} {
		if got := fmt.Sprint(mustRows(t, d, ctx, `SELECT body FROM notes`)); got != "[[latest]]" {
			t.Fatalf("%s: delete vs later write: %s", name, got)
		}
	}
}

func TestReplicateOneWayAndRelay(t *testing.T) {
	primary, replica, _ := syncPair(t)
	ctx := primary.mustCtx()
	for i := 1; i <= 25; i++ {
		primary.Exec(ctx, `INSERT INTO notes VALUES (?, ?)`, int64(i), fmt.Sprint("n", i))
	}
	primary.Exec(ctx, `UPDATE notes SET body = 'changed' WHERE id = 3`)
	primary.Exec(ctx, `DELETE FROM notes WHERE id = 4`)
	res, err := Replicate(ctx, primary, replica, "r1", SyncOptions{Batch: 10})
	if err != nil || res.Applied != 27 {
		t.Fatalf("replicate: %v %+v", err, res)
	}
	if v, _, _ := replica.queryOne(ctx, `SELECT count(*) FROM notes`); v != int64(24) {
		t.Fatalf("replica rows %v", v)
	}
	if v, _, _ := replica.queryOne(ctx, `SELECT body FROM notes WHERE id = 3`); v != "changed" {
		t.Fatalf("replica update %v", v)
	}
	// Resumes: only new changes move.
	primary.Exec(ctx, `INSERT INTO notes VALUES (100, 'late')`)
	if res, _ := Replicate(ctx, primary, replica, "r1", SyncOptions{}); res.Applied != 1 {
		t.Fatalf("resume: %+v", res)
	}
	// Relay: client1 -> server -> client2, never back to its origin.
	server, _ := memDB(t)
	c1, c2 := primary, replica
	server.Exec(ctx, `CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)`)
	server.EnableChangeLog(ctx, "notes")
	c1.Exec(ctx, `INSERT INTO notes VALUES (500, 'relayed')`)
	Sync(ctx, c1, server, "c1", "srv", SyncOptions{})
	Sync(ctx, c2, server, "c2", "srv", SyncOptions{})
	if v, _, _ := c2.queryOne(ctx, `SELECT body FROM notes WHERE id = 500`); v != "relayed" {
		t.Fatalf("relay: %v", v)
	}
	if res, _ := Sync(ctx, c1, server, "c1", "srv", SyncOptions{}); res.Applied != 0 {
		t.Fatalf("relayed change echoed back to its origin: %+v", res)
	}
}

func TestCounterMergeKeepsBothOfflineDecrements(t *testing.T) {
	ctx := context.Background()
	mk := func() *DB {
		d, _ := memDB(t)
		d.Exec(ctx, `CREATE TABLE stock (sku TEXT PRIMARY KEY, qty INTEGER, hi INTEGER, tags TEXT)`)
		d.EnableChangeLog(ctx, "stock")
		for col, s := range map[string]string{"qty": MergeCounter, "hi": MergeMax, "tags": MergeSet} {
			if err := d.SetMergeStrategy(ctx, "stock", col, s); err != nil {
				t.Fatal(err)
			}
		}
		return d
	}
	a, b, srv := mk(), mk(), mk()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	SetClock(func() time.Time { return now })
	defer SetClock(nil)
	step := func() { now = now.Add(time.Second) }
	a.Exec(ctx, `INSERT INTO stock VALUES ('x', 10, 1, '["a"]')`)
	step()
	syncAll := func() {
		for _, p := range []struct {
			d    *DB
			name string
		}{{a, "A"}, {b, "B"}, {a, "A"}, {b, "B"}} {
			if _, err := Sync(ctx, p.d, srv, p.name, "S", SyncOptions{}); err != nil {
				t.Fatal(err)
			}
		}
	}
	syncAll()
	// Both go offline: A sells 3, B sells 2, each raises a high-water mark and adds a tag.
	a.Exec(ctx, `UPDATE stock SET qty = qty - 3, hi = 5, tags = '["a","fromA"]' WHERE sku = 'x'`)
	step()
	b.Exec(ctx, `UPDATE stock SET qty = qty - 2, hi = 7, tags = '["a","fromB"]' WHERE sku = 'x'`)
	step()
	syncAll()
	for name, d := range map[string]*DB{"A": a, "B": b, "S": srv} {
		rows := mustRows(t, d, ctx, `SELECT qty, hi, tags FROM stock`)
		if rows[0][0] != int64(5) || rows[0][1] != int64(7) {
			t.Fatalf("%s: counter/max not merged: %v", name, rows)
		}
		tags := fmt.Sprint(rows[0][2])
		if !(strings.Contains(tags, "fromA") && strings.Contains(tags, "fromB")) {
			t.Fatalf("%s: set not unioned: %s", name, tags)
		}
	}
	// Converged: another round moves nothing.
	if res, _ := Sync(ctx, a, srv, "A", "S", SyncOptions{}); res.Applied != 0 {
		t.Fatalf("not converged: %+v", res)
	}
	if err := a.SetMergeStrategy(ctx, "stock", "qty", "bogus"); err == nil {
		t.Fatal("bad strategy accepted")
	}
}
