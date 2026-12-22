package cqlite

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func heapInUse() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

func loadBig(t *testing.T, d *DB, n int) {
	t.Helper()
	ctx := context.Background()
	if _, err := d.Exec(ctx, `CREATE TABLE big (id INTEGER PRIMARY KEY, grp INTEGER, name TEXT, amt REAL)`); err != nil {
		t.Fatal(err)
	}
	pad := strings.Repeat("p", 100)
	for start := 0; start < n; start += 20000 {
		tx, err := d.Begin(ctx, TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		for i := start; i < start+20000 && i < n; i++ {
			if _, err := tx.Exec(ctx, `INSERT INTO big VALUES (?,?,?,?)`, int64(i), int64(i%50), fmt.Sprintf("n%d-%s", i, pad), float64(i)); err != nil {
				t.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
}

func checkBig(t *testing.T, d *DB, n int) {
	t.Helper()
	if got := oneValue(t, d, `SELECT count(*) FROM big`); got != int64(n) {
		t.Fatalf("count = %v want %d", got, n)
	}
	if got := oneValue(t, d, `SELECT sum(grp) FROM big`); got != int64(n/50*(49*50/2)) {
		t.Fatalf("sum(grp) = %v", got)
	}
	for _, id := range []int64{0, 1023, 1024, int64(n / 2), int64(n - 1)} {
		if got := oneValue(t, d, `SELECT amt FROM big WHERE id = ?`, id); got != float64(id) {
			t.Fatalf("point read %d = %v", id, got)
		}
	}
	if got := oneValue(t, d, `SELECT count(*) FROM big WHERE name LIKE '%99-%'`); got == nil {
		t.Fatal("filter returned nothing")
	}
}

// A table several times the memory limit loads, queries, updates, survives a
// transaction snapshot and a reopen, with row memory held near the limit.
func TestTableLargerThanMemoryLimit(t *testing.T) {
	if defaultMemoryLimit > 0 {
		t.Skip("sets its own limits")
	}
	if testing.Short() {
		t.Skip("loads a few hundred MB through the spill file")
	}
	const n, limit = 400000, 16 << 20 // about 120 MB of rows
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "spill.cq")
	base := heapInUse()
	d, err := Open(path, Options{MemoryLimit: limit, SyncPolicy: SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	loadBig(t, d, n)
	st := d.Stats()
	t.Logf("after load: resident rows %d B (limit %d), spill file %d B, heap +%d MB",
		st.ResidentRowBytes, limit, st.SpillBytes, (heapInUse()-base)>>20)
	if st.SpillBytes == 0 {
		t.Fatal("nothing spilled")
	}
	if st.ResidentRowBytes > 3*limit {
		t.Fatalf("resident row bytes %d, limit %d", st.ResidentRowBytes, limit)
	}
	checkBig(t, d, n)

	// Writes to spilled chunks, a snapshot that must not see them, then commit.
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{5, 123456, 399999} {
		if _, err := d.Exec(ctx, `UPDATE big SET amt = ? WHERE id = ?`, -1.0, id); err != nil {
			t.Fatal(err)
		}
	}
	rows, _ := tx.Query(ctx, `SELECT amt FROM big WHERE id = 123456`)
	if r, _ := rows.Next(); r[0] != 123456.0 {
		t.Fatalf("snapshot sees live write: %v", r[0])
	}
	if _, err := tx.Exec(ctx, `UPDATE big SET amt = ? WHERE id = ?`, -2.0, int64(7)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := oneValue(t, d, `SELECT amt FROM big WHERE id = 123456`); got != -1.0 {
		t.Fatalf("update lost: %v", got)
	}
	if got := oneValue(t, d, `SELECT amt FROM big WHERE id = 7`); got != -2.0 {
		t.Fatalf("tx update lost: %v", got)
	}
	if _, err := d.Exec(ctx, `UPDATE big SET amt = id WHERE id IN (5, 123456, 399999, 7)`); err != nil {
		t.Fatal(err)
	}
	checkBig(t, d, n)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen under the same limit: the table streams in without being held.
	before := heapInUse()
	d, err = Open(path, Options{MemoryLimit: limit, SyncPolicy: SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	checkBig(t, d, n)
	st = d.Stats()
	t.Logf("after reopen: resident rows %d B, spill file %d B, heap +%d MB", st.ResidentRowBytes, st.SpillBytes, (heapInUse()-before)>>20)
	if st.ResidentRowBytes > 3*limit {
		t.Fatalf("resident row bytes after reopen %d, limit %d", st.ResidentRowBytes, limit)
	}
}

// Secondary indexes spill with their table: the heap of an indexed table under
// a limit stays far below the same table unbounded, and index lookups work
// through spilled leaves.
func TestIndexedTableLargerThanMemoryLimit(t *testing.T) {
	if defaultMemoryLimit > 0 {
		t.Skip("sets its own limits")
	}
	if testing.Short() {
		t.Skip("loads a few hundred MB through the spill file")
	}
	const n = 300000
	ctx := context.Background()
	build := func(limit int64) (*DB, uint64, string) {
		base := heapInUse()
		dbPath := filepath.Join(t.TempDir(), "idx.cq")
		d, err := Open(dbPath, Options{MemoryLimit: limit, SyncPolicy: SyncOff})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := d.Exec(ctx, `CREATE TABLE big (id INTEGER PRIMARY KEY, grp INTEGER, name TEXT, amt REAL)`); err != nil {
			t.Fatal(err)
		}
		for _, q := range []string{`CREATE INDEX big_name ON big(name)`, `CREATE INDEX big_grp ON big(grp)`} {
			if _, err := d.Exec(ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		pad := strings.Repeat("p", 60)
		for start := 0; start < n; start += 20000 {
			tx, _ := d.Begin(ctx, TxOptions{})
			for i := start; i < start+20000; i++ {
				if _, err := tx.Exec(ctx, `INSERT INTO big VALUES (?,?,?,?)`, int64(i), int64(i%1000), fmt.Sprintf("k%08d-%s", i, pad), float64(i)); err != nil {
					t.Fatal(err)
				}
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		}
		// Touch every index so it is built.
		oneValue(t, d, `SELECT count(*) FROM big WHERE name = 'k00000007-`+pad+`'`)
		return d, heapInUse() - base, dbPath
	}
	free, freeHeap, _ := build(0)
	free.Close()
	d, heap, path := build(12 << 20)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen the checkpointed database under the limit: indexes are rebuilt
	// by streaming the table, not by holding it.
	before := heapInUse()
	d, err := Open(path, Options{MemoryLimit: 12 << 20, SyncPolicy: SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	oneValue(t, d, `SELECT count(*) FROM big WHERE grp = 1`)
	t.Logf("after reopen heap +%d MB", (heapInUse()-before)>>20)
	t.Logf("heap unbounded %d MB, with 12 MB limit %d MB", freeHeap>>20, heap>>20)
	pad := strings.Repeat("p", 60)
	if got := oneValue(t, d, `SELECT id FROM big WHERE name = ?`, "k00123456-"+pad); got != int64(123456) {
		t.Fatalf("index point lookup = %v", got)
	}
	if got := oneValue(t, d, `SELECT count(*) FROM big WHERE grp = 17`); got != int64(n/1000) {
		t.Fatalf("index count = %v", got)
	}
	if got := oneValue(t, d, `SELECT count(*) FROM big WHERE name >= ? AND name < ?`, "k00100000", "k00100100"); got != int64(100) {
		t.Fatalf("index range = %v", got)
	}
	if heap*2 > freeHeap {
		t.Fatalf("limit did not halve the heap: %d MB vs %d MB", heap>>20, freeHeap>>20)
	}
}

// A table checkpointed in several segments (updates, deletes, re-inserts)
// reopens identically under a memory limit, merging segments as a stream.
func TestMultiSegmentOpenUnderMemoryLimit(t *testing.T) {
	if defaultMemoryLimit > 0 {
		t.Skip("sets its own limits")
	}
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "seg.cq")
	d, err := Open(path, Options{SyncPolicy: SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `CREATE TABLE s (id INTEGER PRIMARY KEY, v INTEGER, note TEXT)`); err != nil {
		t.Fatal(err)
	}
	want := map[int64]int64{}
	tx, _ := d.Begin(ctx, TxOptions{})
	for i := int64(0); i < 5000; i++ {
		if _, err := tx.Exec(ctx, `INSERT INTO s VALUES (?,?,?)`, i, i*10, "n"); err != nil {
			t.Fatal(err)
		}
		want[i] = i * 10
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	step := func(f func()) {
		f()
		if err := d.Checkpoint(ctx); err != nil {
			t.Fatal(err)
		}
	}
	step(func() {
		for i := int64(0); i < 5000; i += 7 {
			if _, err := d.Exec(ctx, `UPDATE s SET v = ? WHERE id = ?`, -i, i); err != nil {
				t.Fatal(err)
			}
			want[i] = -i
		}
	})
	step(func() {
		for i := int64(3); i < 5000; i += 11 {
			if _, err := d.Exec(ctx, `DELETE FROM s WHERE id = ?`, i); err != nil {
				t.Fatal(err)
			}
			delete(want, i)
		}
	})
	step(func() {
		for i := int64(3); i < 600; i += 22 { // revive some deleted ids
			if _, err := d.Exec(ctx, `INSERT INTO s VALUES (?,?,?)`, i, 77, "again"); err != nil {
				t.Fatal(err)
			}
			want[i] = 77
		}
		for i := int64(5000); i < 5100; i++ {
			if _, err := d.Exec(ctx, `INSERT INTO s VALUES (?,?,?)`, i, i, "new"); err != nil {
				t.Fatal(err)
			}
			want[i] = i
		}
	})
	d.mu.RLock()
	segs := len(d.tableSegs["s"])
	d.mu.RUnlock()
	if segs < 2 {
		t.Fatalf("test needs several checkpoint segments, have %d", segs)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	for _, limit := range []int64{0, 1 << 20} {
		d, err = Open(path, Options{MemoryLimit: limit, SyncPolicy: SyncOff})
		if err != nil {
			t.Fatal(err)
		}
		rows, err := d.Query(ctx, `SELECT id, v FROM s ORDER BY id`)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for {
			r, ok := rows.Next()
			if !ok {
				break
			}
			if w, present := want[r[0].(int64)]; !present || w != r[1].(int64) {
				t.Fatalf("limit %d: row %v unexpected (want %v, present %v)", limit, r, w, present)
			}
			n++
		}
		if n != len(want) {
			t.Fatalf("limit %d: %d rows, want %d", limit, n, len(want))
		}
		d.Close()
	}
}
