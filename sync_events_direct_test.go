package cqlite

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// Equivalence tests for the direct positioned writes behind sync apply
// and event claim/ack: the gate must engage exactly where it is
// provably equivalent, fall back where it is not, and a failed or
// conflicting batch must leave no partial state.

func TestSyncDirectGateAndFallback(t *testing.T) {
	ctx := context.Background()
	// Integer-PK table without indexes: direct.
	d, _ := perfSyncDB(t, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`, "t")
	b := &applyBatch{tables: map[string]*tableApply{}, pks: map[string][]string{}, fast: true}
	tbl, err := d.userTable("t")
	if err != nil {
		t.Fatal(err)
	}
	b.tables["t"] = newTableApply(tbl, []string{"id"})
	b.pks["t"] = []string{"id"}
	d.annotateApplyTables(b)
	if !b.direct {
		t.Fatal("integer-pk table should take direct apply")
	}
	// A secondary index disqualifies direct apply (updates would leave
	// stale index entries) but keeps batched apply.
	d2, _ := perfSyncDB(t, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`, "t")
	if _, err := d2.Exec(ctx, `CREATE INDEX t_v ON t(v)`); err != nil {
		t.Fatal(err)
	}
	b2 := &applyBatch{tables: map[string]*tableApply{}, pks: map[string][]string{}, fast: true}
	tbl2, _ := d2.userTable("t")
	b2.tables["t"] = newTableApply(tbl2, []string{"id"})
	b2.pks["t"] = []string{"id"}
	d2.annotateApplyTables(b2)
	if b2.direct || !b2.fast {
		t.Fatalf("indexed table direct=%v fast=%v, want direct=false fast=true", b2.direct, b2.fast)
	}
	// An authorizer observes statements, so direct writes must not
	// bypass it.
	d.SetAuthorizer(func(action, table, sql string) error { return nil })
	b3 := &applyBatch{tables: map[string]*tableApply{}, pks: map[string][]string{}, fast: true}
	b3.tables["t"] = newTableApply(tbl, []string{"id"})
	b3.pks["t"] = []string{"id"}
	d.annotateApplyTables(b3)
	if b3.direct {
		t.Fatal("authorizer must disable direct apply")
	}
	d.SetAuthorizer(nil)
}

func TestSyncDirectFailedBatchLeavesNoPartialState(t *testing.T) {
	d, ctx := perfSyncDB(t, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)`, "t")
	entries := []LogEntry{
		{Cursor: 1, TS: 10, Table: "t", Op: "insert", After: map[string]any{"id": int64(1), "v": int64(1)}},
		{Cursor: 2, TS: 20, Table: "t", Op: "insert", After: map[string]any{"id": int64(2), "v": nil}}, // NOT NULL fails mid-batch
		{Cursor: 3, TS: 30, Table: "t", Op: "insert", After: map[string]any{"id": int64(3), "v": int64(3)}},
	}
	if _, err := d.ApplyRemote(ctx, "me", "peer", 3, entries); err == nil {
		t.Fatal("expected NOT NULL failure")
	}
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM t`); v != int64(0) {
		t.Fatalf("partial rows survived failed batch: %v", v)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM _cq_log WHERE origin = 'peer'`); v != int64(0) {
		t.Fatalf("partial log rows survived failed batch: %v", v)
	}
	if cur, err := d.PeerCursor(ctx, "peer"); err != nil || cur != 0 {
		t.Fatalf("cursor moved on failed batch: %d %v", cur, err)
	}
	// The same batch with the bad row fixed applies cleanly.
	entries[1].After["v"] = int64(2)
	res, err := d.ApplyRemote(ctx, "me", "peer", 3, entries)
	if err != nil || res.Applied != 3 {
		t.Fatalf("retry after failure: %+v %v", res, err)
	}
}

func TestSyncDirectUpdateDeleteReinsertAndTriggerRestored(t *testing.T) {
	d, ctx := perfSyncDB(t, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`, "t")
	entries := []LogEntry{
		{Cursor: 1, TS: 10, Table: "t", Op: "insert", After: map[string]any{"id": int64(1), "v": "a"}},
		{Cursor: 2, TS: 20, Table: "t", Op: "update", Before: map[string]any{"id": int64(1), "v": "a"}, After: map[string]any{"id": int64(1), "v": "b"}},
		{Cursor: 3, TS: 30, Table: "t", Op: "delete", Before: map[string]any{"id": int64(1), "v": "b"}},
		{Cursor: 4, TS: 40, Table: "t", Op: "insert", After: map[string]any{"id": int64(1), "v": "c"}},
		{Cursor: 5, TS: 50, Table: "t", Op: "update", Before: map[string]any{"id": int64(1), "v": "c"}, After: map[string]any{"id": int64(1), "v": "d"}},
	}
	res, err := d.ApplyRemote(ctx, "me", "peer", 5, entries)
	if err != nil || res.Applied != 5 {
		t.Fatalf("apply %+v %v", res, err)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT v FROM t WHERE id = 1`); v != "d" {
		t.Fatalf("v=%v want d", v)
	}
	rows, err := d.Query(ctx, `SELECT op, before, after FROM _cq_log WHERE origin = 'peer' ORDER BY seq`)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		got = append(got, fmt.Sprintf("%s|%v|%v", r[0], r[1], r[2]))
	}
	want := []string{
		`insert|<nil>|{"id":1,"v":"a"}`,
		`update|{"id":1,"v":"a"}|{"id":1,"v":"b"}`,
		`delete|{"id":1,"v":"b"}|<nil>`,
		`insert|<nil>|{"id":1,"v":"c"}`,
		`update|{"id":1,"v":"c"}|{"id":1,"v":"d"}`,
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("log images:\n got %q\nwant %q", got, want)
	}
	// Log triggers were never dropped: a local write still logs with
	// OLD/NEW images.
	if _, err := d.Exec(ctx, `UPDATE t SET v = 'e' WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM _cq_log WHERE before LIKE '%"v":"d"%' AND after LIKE '%"v":"e"%'`); v != int64(1) {
		t.Fatalf("local update not logged by trigger: %v", v)
	}
}

func TestSyncDirectConcurrentApplyAndLocalWrites(t *testing.T) {
	d, ctx := perfSyncDB(t, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`, "t")
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	// Two peers applying disjoint batches while local writes land: the
	// direct path must conflict-and-retry, never lose a write.
	for p := 0; p < 2; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			var entries []LogEntry
			for i := 0; i < 100; i++ {
				id := int64(p*1000 + i + 1)
				entries = append(entries, LogEntry{Cursor: id, TS: 1000 + id, Table: "t", Op: "insert",
					After: map[string]any{"id": id, "v": id}})
			}
			if _, err := d.ApplyRemote(ctx, "me", fmt.Sprint("peer", p), 2000, entries); err != nil {
				errs <- err
			}
		}(p)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			if _, err := d.Exec(ctx, `INSERT INTO t VALUES (?, ?)`, int64(5000+i), int64(i)); err != nil {
				errs <- err
				return
			}
		}
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM t`); v != int64(250) {
		t.Fatalf("rows %v want 250", v)
	}
}

func TestEventsDirectGateFallbackWithTrigger(t *testing.T) {
	d, ctx := memDB(t)
	if err := d.EnableEvents(ctx); err != nil {
		t.Fatal(err)
	}
	if !d.directShapeOK("_cq_deliveries", deliveriesCols, deliveriesPK, deliveriesPK) {
		t.Fatal("deliveries should take direct writes")
	}
	// A user trigger on deliveries must observe claim inserts, so the
	// direct path must stand down and the SQL path must fire it.
	if _, err := d.Exec(ctx, `CREATE TABLE seen (event_id INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `CREATE TRIGGER trg AFTER INSERT ON _cq_deliveries BEGIN INSERT INTO seen VALUES (NEW.event_id); END`); err != nil {
		t.Fatal(err)
	}
	if d.directShapeOK("_cq_deliveries", deliveriesCols, deliveriesPK, deliveriesPK) {
		t.Fatal("trigger on deliveries must disable direct writes")
	}
	for i := 0; i < 3; i++ {
		d.Emit(ctx, "t", map[string]any{"i": i})
	}
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	got := 0
	err := d.Consume(cctx, "t", "g", ConsumeOptions{Poll: time.Millisecond}, func(_ context.Context, m Message) error {
		got++
		if got >= 3 {
			cancel()
		}
		return nil
	})
	if err != nil || got != 3 {
		t.Fatalf("consume got=%d err=%v", got, err)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM seen`); v != int64(3) {
		t.Fatalf("trigger saw %v claim inserts, want 3", v)
	}
}

func TestEventsDirectAckNackErrors(t *testing.T) {
	d, ctx := memDB(t)
	if err := d.EnableEvents(ctx); err != nil {
		t.Fatal(err)
	}
	d.Emit(ctx, "t", map[string]any{"i": 1})
	if err := d.Ack(ctx, "g", 1); err == nil {
		t.Fatal("ack of unclaimed message should fail")
	}
	m, err := d.Poll(ctx, "t", "g", ConsumeOptions{})
	if err != nil || m == nil {
		t.Fatalf("poll %+v %v", m, err)
	}
	if err := d.Nack(ctx, "g", m.ID, "boom", 0); err != nil {
		t.Fatal(err)
	}
	m2, err := d.Poll(ctx, "t", "g", ConsumeOptions{})
	if err != nil || m2 == nil || m2.Attempts != 2 {
		t.Fatalf("repoll %+v %v", m2, err)
	}
	if err := d.Ack(ctx, "g", m2.ID); err != nil {
		t.Fatal(err)
	}
	if err := d.Nack(ctx, "g", m2.ID, "late", 0); err == nil {
		t.Fatal("nack of acked message should fail")
	}
	if m3, err := d.Poll(ctx, "t", "g", ConsumeOptions{}); err != nil || m3 != nil {
		t.Fatalf("poll after ack %+v %v", m3, err)
	}
}

func TestDirectWritesSurviveReopen(t *testing.T) {
	ctx := context.Background()
	path := t.TempDir() + "/direct.db"
	d, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if err := d.EnableChangeLog(ctx, "t"); err != nil {
		t.Fatal(err)
	}
	if err := d.EnableEvents(ctx); err != nil {
		t.Fatal(err)
	}
	var entries []LogEntry
	for i := 1; i <= 50; i++ {
		entries = append(entries, LogEntry{Cursor: int64(i), TS: int64(100 + i), Table: "t", Op: "insert",
			After: map[string]any{"id": int64(i), "v": int64(i * 2)}})
	}
	if _, err := d.ApplyRemote(ctx, "me", "peer", 50, entries); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		d.Emit(ctx, "t", map[string]any{"i": i})
	}
	m, err := d.Poll(ctx, "t", "g", ConsumeOptions{})
	if err != nil || m == nil {
		t.Fatalf("poll %+v %v", m, err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d2, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	if v, _, _ := d2.queryOne(ctx, `SELECT count(*) FROM t`); v != int64(50) {
		t.Fatalf("rows after reopen %v want 50", v)
	}
	if v, _, _ := d2.queryOne(ctx, `SELECT v FROM t WHERE id = 50`); v != int64(100) {
		t.Fatalf("v after reopen %v want 100", v)
	}
	if cur, err := d2.PeerCursor(ctx, "peer"); err != nil || cur != 50 {
		t.Fatalf("cursor after reopen %d %v", cur, err)
	}
	if v, _, _ := d2.queryOne(ctx, `SELECT count(*) FROM _cq_log WHERE origin = 'peer'`); v != int64(50) {
		t.Fatalf("log rows after reopen %v want 50", v)
	}
	// The unacked claim is still there and redelivers after visibility.
	m2, err := d2.Poll(ctx, "t", "g", ConsumeOptions{Visibility: time.Millisecond})
	if err != nil || m2 == nil {
		t.Fatalf("poll after reopen %+v %v", m2, err)
	}
}

func TestDirectTxSavepointRollback(t *testing.T) {
	d, ctx := memDB(t)
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`); err != nil {
		t.Fatal(err)
	}
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO t VALUES (1, 1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SAVEPOINT sp`); err != nil {
		t.Fatal(err)
	}
	// Direct write inside the transaction, then roll back to the
	// savepoint: the direct row must vanish with the statement rows.
	tx.markDirect()
	tbl, _ := tx.writes.Catalog.Table("t")
	data := tx.writes.Tables[tbl.Name]
	tx.writes.ensureRuntime()
	data.stageRow(tbl, rowVersion{RowID: 2, Pos: []any{int64(2), int64(2)}, Created: tx.writes.NextTx})
	if _, err := tx.Exec(ctx, `INSERT INTO t VALUES (3, 3)`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `ROLLBACK TO sp`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM t`); v != int64(1) {
		t.Fatalf("rows after savepoint rollback %v want 1", v)
	}
}

func TestDirectTxConflictInsteadOfReplay(t *testing.T) {
	d, ctx := memDB(t)
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`); err != nil {
		t.Fatal(err)
	}
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	tx.markDirect()
	tbl, _ := tx.writes.Catalog.Table("t")
	data := tx.writes.Tables[tbl.Name]
	tx.writes.ensureRuntime()
	data.stageRow(tbl, rowVersion{RowID: 1, Pos: []any{int64(1), int64(1)}, Created: tx.writes.NextTx})
	// Another writer commits in between: replaying ops would drop the
	// direct row, so commit must conflict instead.
	if _, err := d.Exec(ctx, `INSERT INTO t VALUES (9, 9)`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); !errors.Is(err, ErrConflict) {
		t.Fatalf("commit err %v want ErrConflict", err)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM t WHERE id = 1`); v != int64(0) {
		t.Fatalf("direct row leaked through conflict: %v", v)
	}
}
