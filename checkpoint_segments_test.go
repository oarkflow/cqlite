package cqlite

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

// Segment checkpointing: rows changed between checkpoints land in delta
// segments; load merges them (last wins, tombstones delete), and after
// maxTableSegments the checkpoint compacts to a single base segment.
func TestSegmentCheckpointMergeAndCompaction(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "db")
	opts := Options{SyncPolicy: SyncOff, CheckpointIntervalBytes: 1 << 30}
	d, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 50; i++ {
		if _, err := d.Exec(ctx, `INSERT INTO t VALUES (?, ?)`, int64(i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	// Several delta checkpoints: update, delete, insert.
	for round := 0; round < 4; round++ {
		if _, err := d.Exec(ctx, `UPDATE t SET v = ? WHERE id = ?`, fmt.Sprintf("round%d", round), int64(round+1)); err != nil {
			t.Fatal(err)
		}
		if err := d.Checkpoint(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.Exec(ctx, `DELETE FROM t WHERE id = 10`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `INSERT INTO t VALUES (100, 'new')`); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	if got := len(d.tableSegs["t"]); got < 2 || got > maxTableSegments {
		t.Fatalf("segments = %d, want 2..%d", got, maxTableSegments)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	d, err = Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	assertRow := func(id int64, want string) {
		t.Helper()
		rows, err := d.Query(ctx, `SELECT v FROM t WHERE id = ?`, id)
		if err != nil {
			t.Fatal(err)
		}
		row, ok := rows.Next()
		if want == "" {
			if ok {
				t.Fatalf("id %d: got %v, want deleted", id, row)
			}
			return
		}
		if !ok || row[0] != want {
			t.Fatalf("id %d: got %v ok=%v, want %q", id, row, ok, want)
		}
	}
	assertRow(1, "round0")
	assertRow(4, "round3")
	assertRow(5, "v5")
	assertRow(10, "")
	assertRow(100, "new")

	// Force compaction: many small checkpoints.
	for i := 0; i < maxTableSegments+2; i++ {
		if _, err := d.Exec(ctx, `UPDATE t SET v = ? WHERE id = 5`, fmt.Sprintf("c%d", i)); err != nil {
			t.Fatal(err)
		}
		if err := d.Checkpoint(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(d.tableSegs["t"]); got > maxTableSegments {
		t.Fatalf("segments after compaction = %d, want <= %d", got, maxTableSegments)
	}
	problems, err := d.IntegrityCheck(ctx, false)
	if err != nil || len(problems) != 0 {
		t.Fatalf("integrity: %v %v", problems, err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d, err = Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	assertRow(5, fmt.Sprintf("c%d", maxTableSegments+1))
	assertRow(10, "")
	assertRow(100, "new")
}

// CDC events must fire for the fast simple-plan path too (previously a
// known gap): autocommit insert/update/delete by primary key.
func TestCDCSimplePlanPath(t *testing.T) {
	ctx := context.Background()
	d, err := Open(filepath.Join(t.TempDir(), "db"), Options{SyncPolicy: SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	sub := d.SubscribeHandle(16)
	defer sub.Close()
	if _, err := d.Exec(ctx, `INSERT INTO t VALUES (1, 'a')`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `UPDATE t SET v = 'b' WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `DELETE FROM t WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	var ops []string
	deadline := time.After(2 * time.Second)
	for len(ops) < 3 {
		select {
		case ev := <-sub.C:
			ops = append(ops, ev.Op)
			if ev.Table != "t" || ev.RowID != 1 {
				t.Fatalf("event %+v", ev)
			}
		case <-deadline:
			t.Fatalf("got ops %v, want insert/update/delete", ops)
		}
	}
	want := []string{ChangeInsert, ChangeUpdate, ChangeDelete}
	for i := range want {
		if ops[i] != want[i] {
			t.Fatalf("ops %v want %v", ops, want)
		}
	}
}

func TestMarkerSlotRoundTripAndLegacy(t *testing.T) {
	data := make([]byte, markerFileSize)
	copy(data, formatMarkerSlot(7, 123, 1))
	copy(data[markerSlotSize:], formatMarkerSlot(0, 0, 2))
	tx, walSize, ok := parseMarkerData(data)
	if !ok || tx != 0 || walSize != 0 {
		t.Fatalf("newest seq wins: tx=%d wal=%d ok=%v", tx, walSize, ok)
	}
	// Torn newest slot: CRC fails, older slot wins.
	data[markerSlotSize+3] ^= 0xFF
	tx, walSize, ok = parseMarkerData(data)
	if !ok || tx != 7 || walSize != 123 {
		t.Fatalf("torn slot fallback: tx=%d wal=%d ok=%v", tx, walSize, ok)
	}
	tx, walSize, ok = parseMarkerData([]byte("42:100"))
	if !ok || tx != 42 || walSize != 100 {
		t.Fatalf("legacy: tx=%d wal=%d ok=%v", tx, walSize, ok)
	}
}
