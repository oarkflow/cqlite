package cqlite

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// Equivalence tests for batched sync apply and batched event claim/ack:
// results, counts, log rows and delivery guarantees must match the
// per-entry behaviour, including duplicates, conflicts, empty batches,
// chunk boundaries and payload mutation safety.

func perfSyncDB(t *testing.T, ddl string, tables ...string) (*DB, context.Context) {
	t.Helper()
	d, ctx := memDB(t)
	if _, err := d.Exec(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	if err := d.EnableChangeLog(ctx, tables...); err != nil {
		t.Fatal(err)
	}
	return d, ctx
}

func TestSyncBatchedApplyCountsAndLog(t *testing.T) {
	d, ctx := perfSyncDB(t, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, name TEXT)`, "t")
	// Local row that is newer than the incoming change for id=2.
	if _, err := d.Exec(ctx, `INSERT INTO t VALUES (2, 200, 'local')`); err != nil {
		t.Fatal(err)
	}
	var entries []LogEntry
	ts := int64(1000)
	add := func(op string, before, after map[string]any) {
		ts += 10
		entries = append(entries, LogEntry{Cursor: int64(len(entries) + 1), TS: ts, Table: "t", Op: op, Before: before, After: after, Origin: "peer"})
	}
	// 250 inserts crossing chunk boundaries (chunk = 80 rows at 3 cols).
	for i := 10; i < 260; i++ {
		add("insert", nil, map[string]any{"id": int64(i), "v": int64(i), "name": fmt.Sprint("n", i)})
	}
	// Duplicate of an insert in the same batch: already in desired state.
	add("insert", nil, map[string]any{"id": int64(10), "v": int64(10), "name": "n10"})
	// Update of a row inserted earlier in the batch.
	add("update", map[string]any{"id": int64(11), "v": int64(11), "name": "n11"}, map[string]any{"id": int64(11), "v": int64(111), "name": "n11b"})
	// Conflict: local row is newer (its log ts is real now >> entry ts).
	add("update", nil, map[string]any{"id": int64(2), "v": int64(999), "name": "remote"})
	// Delete present, delete absent (not counted), reinsert after delete.
	add("delete", map[string]any{"id": int64(12), "v": int64(12), "name": "n12"}, nil)
	add("delete", map[string]any{"id": int64(9999), "v": int64(0), "name": "x"}, nil)
	add("insert", nil, map[string]any{"id": int64(12), "v": int64(1200), "name": "back"})
	// Entry originating from self is ignored by ApplyRemote.
	entries = append(entries, LogEntry{Cursor: 999, TS: ts + 10, Table: "t", Op: "insert", After: map[string]any{"id": int64(777), "v": int64(1), "name": "self"}, Origin: "me"})

	res, err := d.ApplyRemote(ctx, "me", "peer", 999, entries)
	if err != nil {
		t.Fatal(err)
	}
	// 250 inserts + 1 update + 1 delete + 1 reinsert applied; conflict skipped;
	// duplicate and absent delete neither applied nor skipped.
	if res.Applied != 253 || res.Skipped != 1 {
		t.Fatalf("result %+v, want applied=253 skipped=1", res)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT v FROM t WHERE id = 2`); v != int64(200) {
		t.Fatalf("conflict row v=%v, want local 200", v)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT v FROM t WHERE id = 11`); v != int64(111) {
		t.Fatalf("updated row v=%v", v)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT name FROM t WHERE id = 12`); v != "back" {
		t.Fatalf("reinserted row name=%v", v)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM t WHERE id = 777`); v != int64(0) {
		t.Fatalf("self-origin entry applied")
	}
	if cur, err := d.PeerCursor(ctx, "peer"); err != nil || cur != 999 {
		t.Fatalf("cursor %d %v", cur, err)
	}
	// Log rows written by the batch: one per applied write, each with its
	// entry's ts and the peer as origin, in entry order.
	rows, err := d.Query(ctx, `SELECT ts, op, origin FROM _cq_log WHERE origin = 'peer' ORDER BY seq`)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		got = append(got, fmt.Sprintf("%d:%s:%s", toInt64(r[0]), strVal(r[1]), strVal(r[2])))
	}
	if len(got) != 253 {
		t.Fatalf("log rows %d, want 253", len(got))
	}
	if got[0] != "1010:insert:peer" || got[250] != "3520:update:peer" || got[252] != "3560:insert:peer" {
		t.Fatalf("log ts/op order: first=%s [250]=%s last=%s", got[0], got[250], got[252])
	}
	// Re-applying the same batch is a no-op (idempotent): every row is
	// already in the desired state or beaten by the local stamp.
	res, err = d.ApplyRemote(ctx, "me", "peer", 999, entries)
	if err != nil {
		t.Fatal(err)
	}
	if res.Applied != 0 {
		t.Fatalf("re-apply applied %d, want 0 (%+v)", res.Applied, res)
	}
	// Empty batch.
	res, err = d.ApplyRemote(ctx, "me", "peer", 1000, nil)
	if err != nil || res.Applied != 0 || res.Skipped != 0 {
		t.Fatalf("empty batch %+v %v", res, err)
	}
}

func TestSyncBatchedLogImages(t *testing.T) {
	d, ctx := perfSyncDB(t, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, f REAL, b BLOB, n INTEGER)`, "t")
	entries := []LogEntry{
		{Cursor: 1, TS: 10, Table: "t", Op: "insert", After: map[string]any{"id": int64(1), "v": "[1, 2]", "f": 1.0, "b": []byte{0, 0xff}, "n": nil}},
		{Cursor: 2, TS: 20, Table: "t", Op: "insert", After: map[string]any{"id": int64(2), "v": `{"a":1}`, "f": 1.5, "b": "textblob", "n": int64(5)}},
		{Cursor: 3, TS: 30, Table: "t", Op: "update", Before: map[string]any{"id": int64(1)}, After: map[string]any{"id": int64(1), "v": "plain", "f": 1.0, "b": []byte{0, 0xff}, "n": nil}},
	}
	if _, err := d.ApplyRemote(ctx, "me", "peer", 3, entries); err != nil {
		t.Fatal(err)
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
		`insert|<nil>|{"id":1,"v":[1,2],"f":1,"b":"\u0000�","n":null}`,
		`insert|<nil>|{"id":2,"v":{"a":1},"f":1.5,"b":"textblob","n":5}`,
		`update|{"id":1,"v":[1,2],"f":1,"b":"\u0000�","n":null}|{"id":1,"v":"plain","f":1,"b":"\u0000�","n":null}`,
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("log images:\n got %q\nwant %q", got, want)
	}
	// Triggers are back in place after the batch.
	if _, err := d.Exec(ctx, `INSERT INTO t VALUES (9, 'x', 2.0, NULL, 1)`); err != nil {
		t.Fatal(err)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM _cq_log WHERE after LIKE '%"id":9%'`); v != int64(1) {
		t.Fatalf("trigger not restored, log rows for id=9: %v", v)
	}
}

func TestSyncBatchedCompositeAndNoPK(t *testing.T) {
	d, ctx := memDB(t)
	for _, ddl := range []string{
		`CREATE TABLE c (a INTEGER, b TEXT, v INTEGER, PRIMARY KEY (a, b))`,
		`CREATE TABLE m (x INTEGER, y TEXT)`,
	} {
		if _, err := d.Exec(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.EnableChangeLog(ctx, "c", "m"); err != nil {
		t.Fatal(err)
	}
	var entries []LogEntry
	for i := 0; i < 150; i++ {
		entries = append(entries, LogEntry{Cursor: int64(i + 1), TS: int64(100 + i), Table: "c", Op: "insert",
			After: map[string]any{"a": int64(i), "b": fmt.Sprint("k", i%7), "v": int64(i)}})
		entries = append(entries, LogEntry{Cursor: int64(1000 + i), TS: int64(100 + i), Table: "m", Op: "insert",
			After: map[string]any{"x": int64(i), "y": "y"}})
	}
	// Composite delete + no-pk update (remove old, add new).
	entries = append(entries,
		LogEntry{Cursor: 2000, TS: 500, Table: "c", Op: "delete", Before: map[string]any{"a": int64(3), "b": "k3", "v": int64(3)}},
		LogEntry{Cursor: 2001, TS: 501, Table: "m", Op: "update", Before: map[string]any{"x": int64(4), "y": "y"}, After: map[string]any{"x": int64(400), "y": "y"}},
	)
	res, err := d.ApplyRemote(ctx, "me", "peer", 2001, entries)
	if err != nil {
		t.Fatal(err)
	}
	if res.Applied != 302 {
		t.Fatalf("applied %d, want 302", res.Applied)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM c`); v != int64(149) {
		t.Fatalf("c rows %v", v)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM m WHERE x = 400`); v != int64(1) {
		t.Fatalf("m updated rows %v", v)
	}
	// 302 applied writes; the no-pk update logs as delete+insert, so 303
	// log rows.
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM _cq_log WHERE origin = 'peer'`); v != int64(303) {
		t.Fatalf("log rows %v, want 303", v)
	}
}

func TestEventsBatchedConsumeOrderAndAck(t *testing.T) {
	d, ctx := memDB(t)
	if err := d.EnableEvents(ctx); err != nil {
		t.Fatal(err)
	}
	const n = 200
	for i := 0; i < n; i++ {
		if _, err := d.Emit(ctx, "t", map[string]any{"i": i}); err != nil {
			t.Fatal(err)
		}
	}
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var ids []int64
	err := d.Consume(cctx, "t", "g", ConsumeOptions{Poll: time.Millisecond}, func(_ context.Context, m Message) error {
		ids = append(ids, m.ID)
		if m.Attempts != 1 {
			t.Errorf("attempts %d for %d", m.Attempts, m.ID)
		}
		// Mutating the payload must not affect the stored event.
		for i := range m.Payload {
			m.Payload[i] = 'x'
		}
		if len(ids) >= n {
			cancel()
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != n {
		t.Fatalf("got %d messages", len(ids))
	}
	for i, id := range ids {
		if id != int64(i+1) {
			t.Fatalf("order[%d]=%d", i, id)
		}
	}
	// All acked: nothing left for the group.
	if m, err := d.Poll(ctx, "t", "g", ConsumeOptions{}); err != nil || m != nil {
		t.Fatalf("poll after consume: %v %v", m, err)
	}
	// A second group still sees pristine payloads.
	m, err := d.Poll(ctx, "t", "g2", ConsumeOptions{})
	if err != nil || m == nil || string(m.Payload) != `{"i":0}` {
		t.Fatalf("second group first message: %+v %v", m, err)
	}
}

func TestEventsBatchedRetryAndDeadLetter(t *testing.T) {
	d, ctx := memDB(t)
	if err := d.EnableEvents(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 70; i++ {
		d.Emit(ctx, "t", map[string]any{"i": i})
	}
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	attempts := map[int64]int{}
	done := 0
	err := d.Consume(cctx, "t", "g", ConsumeOptions{Poll: time.Millisecond, Backoff: time.Millisecond, MaxAttempts: 3}, func(_ context.Context, m Message) error {
		attempts[m.ID]++
		if m.ID == 5 {
			return fmt.Errorf("poison")
		}
		if m.ID%10 == 0 && attempts[m.ID] == 1 {
			return fmt.Errorf("flaky")
		}
		done++
		if done >= 69 {
			// Give the poison message its remaining attempts a chance
			// to be parked before cancelling.
			go func() {
				time.Sleep(300 * time.Millisecond)
				cancel()
			}()
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if done != 69 {
		t.Fatalf("done %d, want 69", done)
	}
	for id, a := range attempts {
		if id%10 == 0 && a != 2 {
			t.Fatalf("flaky %d attempts %d, want 2", id, a)
		}
	}
	dead, err := d.DeadLetters(ctx, "t", "g")
	if err != nil || len(dead) != 1 || dead[0].Message.ID != 5 {
		t.Fatalf("dead letters %+v %v", dead, err)
	}
	// Retrying the dead letter delivers it again.
	if err := d.RetryDeadLetter(ctx, "g", 5); err != nil {
		t.Fatal(err)
	}
	m, err := d.Poll(ctx, "t", "g", ConsumeOptions{})
	if err != nil || m == nil || m.ID != 5 || m.Attempts != 1 {
		t.Fatalf("retried poll %+v %v", m, err)
	}
	if err := d.Ack(ctx, "g", 5); err != nil {
		t.Fatal(err)
	}
}

func TestEventsBatchedMultiWorkerExactlyOnce(t *testing.T) {
	d, ctx := memDB(t)
	if err := d.EnableEvents(ctx); err != nil {
		t.Fatal(err)
	}
	const n = 200
	for i := 0; i < n; i++ {
		d.Emit(ctx, "t", map[string]any{"i": i})
	}
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var mu sync.Mutex
	got := map[int64]int{}
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d.Consume(cctx, "t", "g", ConsumeOptions{Poll: time.Millisecond}, func(_ context.Context, m Message) error {
				mu.Lock()
				got[m.ID]++
				if len(got) >= n {
					cancel()
				}
				mu.Unlock()
				return nil
			})
		}()
	}
	wg.Wait()
	if len(got) != n {
		t.Fatalf("got %d distinct", len(got))
	}
	for id, c := range got {
		if c != 1 {
			t.Fatalf("message %d delivered %d times", id, c)
		}
	}
}
