package cqlite

// Equivalence tests for the allocation-floor work in branch.go,
// extras.go and live.go: the encoded branch snapshot and batched
// merge apply, the arena/bulk CSV import, and the typed live
// snapshot. Each fast path is checked against the results the
// general path produced, including the cases that must fall back.

import (
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
)

// The encoded base snapshot must report exactly the changes the
// decode-everything snapshot did, with the same Before/After values.
func TestBranchEncodedDiffMergeEquivalence(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, grp INTEGER, v REAL, name TEXT, data BLOB)`)
	tx, _ := d.Begin(ctx, TxOptions{})
	for i := 1; i <= 500; i++ {
		tx.Exec(ctx, `INSERT INTO t VALUES (?, ?, ?, ?, ?)`, int64(i), int64(i%10), float64(i)/2, fmt.Sprint("name", i), []byte{byte(i), 0, 255})
	}
	tx.Commit()
	d.Exec(ctx, `UPDATE t SET name = NULL WHERE id = 7`)

	br, err := d.CreateBranch(ctx, "x")
	if err != nil {
		t.Fatal(err)
	}
	defer br.DB.Close()
	br.DB.Exec(ctx, `UPDATE t SET v = -1.5, name = 'changed' WHERE id = 10`)
	br.DB.Exec(ctx, `DELETE FROM t WHERE id = 20`)
	br.DB.Exec(ctx, `INSERT INTO t VALUES (501, 1, 2.5, 'new', X'00ff')`)
	br.DB.Exec(ctx, `UPDATE t SET data = X'0102' WHERE id = 30`)

	diff, err := br.Diff(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if ins, upd, del := diff.Counts(); ins != 1 || upd != 2 || del != 1 {
		t.Fatalf("diff counts %d %d %d: %+v", ins, upd, del, diff.Changes)
	}
	byKey := map[string]RowChange{}
	for _, c := range diff.Changes {
		byKey[c.Key] = c
	}
	if c := byKey["[10]"]; c.Op != "update" || c.Before["name"] != "name10" || c.After["name"] != "changed" ||
		c.Before["v"] != float64(5) || c.After["v"] != float64(-1.5) {
		t.Fatalf("update 10: %+v", c)
	}
	if c := byKey["[20]"]; c.Op != "delete" || c.Before["name"] != "name20" || c.After != nil {
		t.Fatalf("delete 20: %+v", c)
	}
	if c := byKey["[501]"]; c.Op != "insert" || c.After["name"] != "new" {
		t.Fatalf("insert 501: %+v", c)
	}
	if c := byKey["[30]"]; c.Op != "update" || fmt.Sprint(c.After["data"]) != "[1 2]" {
		t.Fatalf("update 30: %+v", c)
	}

	// Retained diff values survive GC (arena-boxed keys and decoded
	// rows must keep their slabs alive), and Merge after Diff reuses
	// the cached base snapshot with the same result.
	runtime.GC()
	if byKey["[10]"].Before["name"] != "name10" {
		t.Fatalf("diff value lost after GC: %+v", byKey["[10]"])
	}
	res, err := br.Merge(ctx, d, ConflictManual)
	if err != nil || res.Applied != 4 || len(res.Conflicts) != 0 {
		t.Fatalf("merge: %v %+v", err, res)
	}
	got := mustRows(t, d, ctx, `SELECT id, v, name FROM t WHERE id IN (10, 20, 501) ORDER BY id`)
	if fmt.Sprint(got) != "[[10 -1.5 changed] [501 2.5 new]]" {
		t.Fatalf("after merge: %v", got)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM t`); v != int64(500) {
		t.Fatalf("count after merge: %v", v)
	}
	// Second cycle: base advanced, nothing left.
	diff, err = br.Diff(ctx, nil)
	if err != nil || len(diff.Changes) != 0 {
		t.Fatalf("second diff: %v %+v", err, diff.Changes)
	}
	res, err = br.Merge(ctx, d, ConflictManual)
	if err != nil || res.Applied != 0 {
		t.Fatalf("second merge: %v %+v", err, res)
	}
}

// Encoded bytes differing does not prove rows differ: INTEGER 1 vs
// REAL 1.0 and a blob vs its base64 text compare equal under the
// historical JSON equality, and a different Created stamp is not a
// change. The encoded compare must fall back and report no diff.
func TestBranchEncodedCompareFallbackEquality(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, x ANY)`)
	d.Exec(ctx, `INSERT INTO t VALUES (1, 1), (2, X'6869'), (3, 'same')`)
	br, err := d.CreateBranch(ctx, "x")
	if err != nil {
		t.Fatal(err)
	}
	defer br.DB.Close()
	br.DB.Exec(ctx, `UPDATE t SET x = 1.0 WHERE id = 1`)
	br.DB.Exec(ctx, `UPDATE t SET x = 'aGk=' WHERE id = 2`) // base64 of "hi"
	diff, err := br.Diff(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(diff.Changes) != 0 {
		t.Fatalf("equal-under-JSON rows reported as changes: %+v", diff.Changes)
	}
	res, err := br.Merge(ctx, d, ConflictManual)
	if err != nil || res.Applied != 0 || len(res.Conflicts) != 0 {
		t.Fatalf("merge of equal rows: %v %+v", err, res)
	}
}

// Conflicts, column-level merging and the fast apply fallbacks:
// a row both sides changed in different columns combines; the same
// column conflicts; ConflictTheirs over a target-deleted row
// re-inserts it.
func TestBranchMergeFastApplyConflicts(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT)`)
	d.Exec(ctx, `INSERT INTO t VALUES (1, 1, 'one'), (2, 2, 'two'), (3, 3, 'three')`)
	br, err := d.CreateBranch(ctx, "x")
	if err != nil {
		t.Fatal(err)
	}
	defer br.DB.Close()
	br.DB.Exec(ctx, `UPDATE t SET a = 10 WHERE id = 1`) // branch: a
	br.DB.Exec(ctx, `UPDATE t SET a = 20 WHERE id = 2`) // branch: a (conflict)
	br.DB.Exec(ctx, `UPDATE t SET b = 'THREE' WHERE id = 3`)
	d.Exec(ctx, `UPDATE t SET b = 'ONE' WHERE id = 1`) // target: b (combines)
	d.Exec(ctx, `UPDATE t SET a = 99 WHERE id = 2`)    // target: a (conflict)
	d.Exec(ctx, `DELETE FROM t WHERE id = 3`)          // target: deleted

	res, err := br.Merge(ctx, d, ConflictManual)
	if err != nil || res.Applied != 0 || len(res.Conflicts) != 2 {
		t.Fatalf("manual merge: %v %+v", err, res)
	}
	res, err = br.Merge(ctx, d, ConflictTheirs)
	if err != nil || res.Applied != 3 {
		t.Fatalf("theirs merge: %v %+v", err, res)
	}
	got := mustRows(t, d, ctx, `SELECT id, a, b FROM t ORDER BY id`)
	if fmt.Sprint(got) != "[[1 10 ONE] [2 20 two] [3 3 THREE]]" {
		t.Fatalf("after theirs merge: %v", got)
	}
}

// Tables that must not take the fast apply (triggers, unique
// columns, NOT NULL changed columns, text primary keys) still merge
// with the general upsert semantics.
func TestBranchMergeFallbackShapes(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT UNIQUE, n INTEGER NOT NULL)`)
	d.Exec(ctx, `INSERT INTO u VALUES (1, 'a', 1), (2, 'b', 2)`)
	d.Exec(ctx, `CREATE TABLE log (msg TEXT)`)
	d.Exec(ctx, `CREATE TRIGGER trg AFTER UPDATE ON u BEGIN INSERT INTO log VALUES ('u'); END`)
	d.Exec(ctx, `CREATE TABLE s (k TEXT PRIMARY KEY, v INTEGER)`)
	d.Exec(ctx, `INSERT INTO s VALUES ('x', 1)`)
	br, err := d.CreateBranch(ctx, "x")
	if err != nil {
		t.Fatal(err)
	}
	defer br.DB.Close()
	br.DB.Exec(ctx, `UPDATE u SET code = 'a2', n = 10 WHERE id = 1`)
	br.DB.Exec(ctx, `INSERT INTO u VALUES (3, 'c', 3)`)
	br.DB.Exec(ctx, `UPDATE s SET v = 2 WHERE k = 'x'`)
	res, err := br.Merge(ctx, d, ConflictManual)
	if err != nil || len(res.Conflicts) != 0 {
		t.Fatalf("merge: %v %+v", err, res)
	}
	if got := mustRows(t, d, ctx, `SELECT id, code, n FROM u ORDER BY id`); fmt.Sprint(got) != "[[1 a2 10] [2 b 2] [3 c 3]]" {
		t.Fatalf("u after merge: %v", got)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT v FROM s WHERE k = 'x'`); v != int64(2) {
		t.Fatalf("s after merge: %v", v)
	}
	// Two log rows: the branch's own trigger log merged as an insert,
	// plus the target update trigger firing once for the merged row.
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM log`); v != int64(2) {
		t.Fatalf("log rows %v, want 2 (merged branch log + target trigger)", v)
	}
}

// Concurrent Diffs share the cached base snapshot safely.
func TestBranchConcurrentDiff(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`)
	tx, _ := d.Begin(ctx, TxOptions{})
	for i := 1; i <= 200; i++ {
		tx.Exec(ctx, `INSERT INTO t VALUES (?, ?)`, int64(i), int64(i))
	}
	tx.Commit()
	br, err := d.CreateBranch(ctx, "x")
	if err != nil {
		t.Fatal(err)
	}
	defer br.DB.Close()
	br.DB.Exec(ctx, `UPDATE t SET v = -1 WHERE id = 5`)
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 5; i++ {
				diff, err := br.Diff(ctx, nil)
				if err != nil || len(diff.Changes) != 1 {
					errs <- fmt.Errorf("diff %v %+v", err, diff.Changes)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

// The bulk CSV path stores exactly what per-row inserts did,
// including types, quoting, NULLs and retained-string safety after
// the scanner buffer is reused and GC runs.
func TestImportCSVBulkEquivalence(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, grp INTEGER, v REAL, name TEXT, note TEXT)`)
	var csv strings.Builder
	csv.WriteString("id,grp,v,name,note\n")
	for i := 1; i <= 9000; i++ { // crosses the 4096-row chunk boundary
		fmt.Fprintf(&csv, "%d,%d,%d.5,name%d,\"quoted, \"\"x\"\" %d\"\n", i, i%100, i%1000, i, i)
	}
	csv.WriteString("9001,,,\"multi\nline\",tail\n")
	n, err := d.ImportCSV(ctx, strings.NewReader(csv.String()), "t")
	if err != nil || n != 9001 {
		t.Fatalf("import: %v %d", err, n)
	}
	runtime.GC()
	got := mustRows(t, d, ctx, `SELECT id, grp, v, name, note FROM t WHERE id IN (1, 4096, 4097, 9000, 9001) ORDER BY id`)
	want := `[[1 1 1.5 name1 quoted, "x" 1] [4096 96 96.5 name4096 quoted, "x" 4096] [4097 97 97.5 name4097 quoted, "x" 4097] [9000 0 0.5 name9000 quoted, "x" 9000] [9001 <nil> <nil> multi` + "\n" + `line tail]]`
	if fmt.Sprint(got) != want {
		t.Fatalf("rows:\n got %v\nwant %v", got, want)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT sum(id) FROM t`); v != int64(9001*9002/2) {
		t.Fatalf("sum(id) %v", v)
	}
	// A second import reuses scanner buffers; the first import's
	// retained strings must not change.
	if _, err := d.ImportCSV(ctx, strings.NewReader("id,grp,v,name,note\n10001,1,1.5,other,x\n"), "t"); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	if v, _, _ := d.queryOne(ctx, `SELECT name FROM t WHERE id = 1`); v != "name1" {
		t.Fatalf("retained string mutated: %v", v)
	}
}

// Bulk CSV errors keep the per-row loop's row number and atomicity.
func TestImportCSVBulkErrorRowAndAtomicity(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)`)
	d.Exec(ctx, `INSERT INTO t VALUES (1, 'keep')`)
	var csv strings.Builder
	csv.WriteString("id,name\n")
	for i := 2; i <= 5000; i++ {
		fmt.Fprintf(&csv, "%d,name%d\n", i, i)
	}
	csv.WriteString("1,duplicate\n") // row 5000: PK conflict with existing
	_, err := d.ImportCSV(ctx, strings.NewReader(csv.String()), "t")
	if err == nil || !strings.Contains(err.Error(), "row 5000:") {
		t.Fatalf("error: %v", err)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM t`); v != int64(1) {
		t.Fatalf("failed import left rows behind: %v", v)
	}
	// Duplicate within the file, in the first chunk.
	_, err = d.ImportCSV(ctx, strings.NewReader("id,name\n5,a\n6,b\n5,c\n"), "t")
	if err == nil || !strings.Contains(err.Error(), "row 3:") {
		t.Fatalf("in-file duplicate error: %v", err)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM t`); v != int64(1) {
		t.Fatalf("failed import left rows behind: %v", v)
	}
}

// Shapes that must fall back from bulk CSV: subset header with
// defaults, reordered header, text primary key, triggers, unique
// columns. Results and side effects match per-row inserts.
func TestImportCSVFallbackShapes(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT DEFAULT 'dflt', v INTEGER DEFAULT 42)`)
	if n, err := d.ImportCSV(ctx, strings.NewReader("id\n1\n2\n"), "t"); err != nil || n != 2 {
		t.Fatalf("subset header: %v %d", err, n)
	}
	if got := mustRows(t, d, ctx, `SELECT id, name, v FROM t ORDER BY id`); fmt.Sprint(got) != "[[1 dflt 42] [2 dflt 42]]" {
		t.Fatalf("defaults: %v", got)
	}
	if n, err := d.ImportCSV(ctx, strings.NewReader("v,name,id\n7,seven,3\n"), "t"); err != nil || n != 1 {
		t.Fatalf("reordered header: %v %d", err, n)
	}
	d.Exec(ctx, `CREATE TABLE s (k TEXT PRIMARY KEY, v INTEGER)`)
	if n, err := d.ImportCSV(ctx, strings.NewReader("k,v\na,1\nb,2\n"), "s"); err != nil || n != 2 {
		t.Fatalf("text pk: %v %d", err, n)
	}
	d.Exec(ctx, `CREATE TABLE log (msg TEXT)`)
	d.Exec(ctx, `CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT UNIQUE)`)
	d.Exec(ctx, `CREATE TRIGGER trg AFTER INSERT ON u BEGIN INSERT INTO log VALUES ('i'); END`)
	if n, err := d.ImportCSV(ctx, strings.NewReader("id,code\n1,a\n2,b\n"), "u"); err != nil || n != 2 {
		t.Fatalf("trigger/unique table: %v %d", err, n)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM log`); v != int64(2) {
		t.Fatalf("insert trigger fired %v times, want 2", v)
	}
	d.Exec(ctx, `CREATE TABLE u2 (id INTEGER PRIMARY KEY, code TEXT UNIQUE)`)
	if _, err := d.ImportCSV(ctx, strings.NewReader("id,code\n1,a\n2,a\n"), "u2"); err == nil {
		t.Fatal("unique violation must fail")
	}
	// Header only and empty input keep their old behaviour.
	if n, err := d.ImportCSV(ctx, strings.NewReader("id,code\n"), "u"); err != nil || n != 0 {
		t.Fatalf("header only: %v %d", err, n)
	}
	if _, err := d.ImportCSV(ctx, strings.NewReader(""), "u"); err == nil {
		t.Fatal("empty input must fail")
	}
}

// Map and typed live snapshots carry the same rows in the same
// order; the typed form is the allocation-light one (see
// LiveOptions.TypedSnapshot for the map form's floor).
func TestLiveSnapshotMapTypedEquivalence(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, name TEXT)`)
	tx, _ := d.Begin(ctx, TxOptions{})
	for i := 1; i <= 100; i++ {
		tx.Exec(ctx, `INSERT INTO t VALUES (?, ?, ?)`, int64(i), int64(i*2), fmt.Sprint("n", i))
	}
	tx.Commit()

	lqMap, err := d.Live(ctx, `SELECT id, v, name FROM t WHERE v >= 0`, LiveOptions{Buffer: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer lqMap.Close()
	mapSnap := liveNext(t, lqMap)

	lqTyped, err := d.Live(ctx, `SELECT id, v, name FROM t WHERE v >= 0`, LiveOptions{Buffer: 4, TypedSnapshot: true})
	if err != nil {
		t.Fatal(err)
	}
	defer lqTyped.Close()
	typedSnap := liveNext(t, lqTyped)

	if len(mapSnap.Rows) != 100 || len(typedSnap.Values) != 100 || typedSnap.Rows != nil {
		t.Fatalf("snapshot shapes: map %d typed %d", len(mapSnap.Rows), len(typedSnap.Values))
	}
	for i := range mapSnap.Rows {
		for j, col := range typedSnap.Columns {
			if mapSnap.Rows[i][col] != typedSnap.Values[i][j] {
				t.Fatalf("row %d col %s: map %v typed %v", i, col, mapSnap.Rows[i][col], typedSnap.Values[i][j])
			}
		}
	}
	// Mutating the typed snapshot does not disturb live state: the
	// next update event still reports the stored row.
	typedSnap.Values[0][1] = int64(-999)
	d.Exec(ctx, `UPDATE t SET v = 12345 WHERE id = 1`)
	ev := liveNext(t, lqTyped)
	if ev.Type != LiveUpdated || ev.Row["v"] != int64(12345) || ev.Changes["v"].Old != int64(2) {
		t.Fatalf("update after snapshot mutation: %+v", ev)
	}
}
