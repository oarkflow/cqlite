package cqlite

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
)

func scaleTable(tb testing.TB, d *DB, n int) {
	tb.Helper()
	ctx := context.Background()
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, grp INTEGER, name TEXT, amt REAL, note TEXT)`); err != nil {
		tb.Fatal(err)
	}
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		tb.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if _, err := tx.Exec(ctx, `INSERT INTO t VALUES (?,?,?,?,?)`, int64(i), int64(i%100), fmt.Sprintf("name-%d", i), float64(i)*1.5, "note"); err != nil {
			tb.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		tb.Fatal(err)
	}
}

func oneValue(tb testing.TB, d *DB, q string, args ...any) any {
	tb.Helper()
	rows, err := d.Query(context.Background(), q, args...)
	if err != nil {
		tb.Fatal(err)
	}
	row, ok := rows.Next()
	if !ok {
		return nil
	}
	return row[0]
}

// UPDATE t SET c = ? WHERE k = ? has its own logged plan: it must update the
// row, survive a reopen from the WAL, and roll back on error.
func TestSetUpdatePlan(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "set.cq")
	d, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	scaleTable(t, d, 100)
	if r, err := d.Exec(ctx, `UPDATE t SET amt = ? WHERE id = ?`, 99.5, int64(7)); err != nil || r.RowsAffected != 1 {
		t.Fatalf("update: %v %v", r, err)
	}
	if r, err := d.Exec(ctx, `UPDATE t SET amt = ? WHERE id = ?`, 1.0, int64(5000)); err != nil || r.RowsAffected != 0 {
		t.Fatalf("missing row: %v %v", r, err)
	}
	if r, err := d.Exec(ctx, `UPDATE t SET note = ? WHERE id = ?`, nil, int64(8)); err != nil || r.RowsAffected != 1 {
		t.Fatalf("null set: %v %v", r, err)
	}
	if got := oneValue(t, d, `SELECT amt FROM t WHERE id = 7`); got != 99.5 {
		t.Fatalf("amt = %v", got)
	}
	if got := oneValue(t, d, `SELECT note FROM t WHERE id = 8`); got != nil {
		t.Fatalf("note = %v", got)
	}
	// Rolled back inside a transaction.
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE t SET amt = ? WHERE id = ?`, -1.0, int64(9)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := oneValue(t, d, `SELECT amt FROM t WHERE id = 9`); got != 13.5 {
		t.Fatalf("rollback kept amt = %v", got)
	}
	// Reopen without a clean close: the WAL replays the logged plan.
	d.Close()
	d, err = Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if got := oneValue(t, d, `SELECT amt FROM t WHERE id = 7`); got != 99.5 {
		t.Fatalf("after reopen amt = %v", got)
	}
	if got := oneValue(t, d, `SELECT note FROM t WHERE id = 8`); got != nil {
		t.Fatalf("after reopen note = %v", got)
	}
}

// The WHERE prefilter must give exactly the rows the unfiltered scan gives.
func TestScanPrefilterMatchesGenericPath(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	scaleTable(t, d, 2000)
	for _, where := range []string{
		`name LIKE '%99%'`, `amt > 500 AND grp = 5`, `grp IN (1, 2, '3')`, `note IS NOT NULL AND id BETWEEN 10 AND 900`,
		`t.grp = ? OR name = 'name-4'`, `NOT (grp < 50)`, `CAST(grp AS TEXT) = '7'`,
	} {
		var args []any
		if where == `t.grp = ? OR name = 'name-4'` {
			args = []any{int64(3)}
		}
		fast, err := d.Query(ctx, `SELECT id, name FROM t WHERE `+where+` ORDER BY id`, args...)
		if err != nil {
			t.Fatalf("%s: %v", where, err)
		}
		// A scalar subquery makes the clause non-prefilterable: the reference result.
		ref, err := d.Query(ctx, `SELECT id, name FROM t WHERE (`+where+`) AND (SELECT 1) = 1 ORDER BY id`, args...)
		if err != nil {
			t.Fatalf("%s (ref): %v", where, err)
		}
		n := 0
		for {
			a, ok1 := fast.Next()
			b, ok2 := ref.Next()
			if ok1 != ok2 {
				t.Fatalf("%s: row counts differ at %d", where, n)
			}
			if !ok1 {
				break
			}
			if a[0] != b[0] || a[1] != b[1] {
				t.Fatalf("%s: %v != %v", where, a, b)
			}
			n++
		}
		if n == 0 {
			t.Fatalf("%s matched nothing; test is vacuous", where)
		}
	}
}

// Autocommit writes must not scale with table size (they once copied every row
// header per statement).
func TestAutocommitUpdateDoesNotScaleWithTable(t *testing.T) {
	if defaultMemoryLimit > 0 {
		t.Skip("allocation budgets assume rows stay resident")
	}
	ctx := context.Background()
	perOp := func(n int) uint64 {
		d, err := Open(":memory:", Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		scaleTable(t, d, n)
		oneValue(t, d, `SELECT count(*) FROM t`)
		if _, err := d.Exec(ctx, `UPDATE t SET amt = ? WHERE id = ?`, 1.0, int64(1)); err != nil {
			t.Fatal(err)
		}
		const ops = 200
		var a, b runtime.MemStats
		runtime.ReadMemStats(&a)
		for i := 0; i < ops; i++ {
			if _, err := d.Exec(ctx, `UPDATE t SET amt = ? WHERE id = ?`, float64(i), int64(i%n)); err != nil {
				t.Fatal(err)
			}
		}
		runtime.ReadMemStats(&b)
		return (b.TotalAlloc - a.TotalAlloc) / ops
	}
	small, large := perOp(1000), perOp(50000)
	t.Logf("bytes/op: 1k rows %d, 50k rows %d", small, large)
	if large > 64<<10 || large > small*8+16<<10 {
		t.Fatalf("update cost grows with the table: %d B/op at 1k rows, %d B/op at 50k rows", small, large)
	}
}

func allocBytes(fn func()) uint64 {
	var a, b runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&a)
	fn()
	runtime.ReadMemStats(&b)
	return b.TotalAlloc - a.TotalAlloc
}

// A transaction keeps seeing the table as it was when it began, however the
// live table changes underneath it, and its own writes stay private until
// commit. The rows span several storage chunks.
func TestTransactionSnapshotIsolationAcrossChunks(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	scaleTable(t, d, 5000)
	if _, err := d.Exec(ctx, `CREATE INDEX t_grp ON t(grp)`); err != nil {
		t.Fatal(err)
	}
	oneValue(t, d, `SELECT count(*) FROM t`)

	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	txVal := func(q string, args ...any) any {
		rows, err := tx.Query(ctx, q, args...)
		if err != nil {
			t.Fatal(err)
		}
		r, ok := rows.Next()
		if !ok {
			return nil
		}
		return r[0]
	}
	// Live writers: several rows in different chunks, twice each, plus insert/delete.
	for round := 0; round < 2; round++ {
		for _, id := range []int64{3, 1500, 3000, 4999} {
			if _, err := d.Exec(ctx, `UPDATE t SET amt = ? WHERE id = ?`, float64(-round-1), id); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := d.Exec(ctx, `INSERT INTO t VALUES (?,?,?,?,?)`, int64(9000), int64(7), "new", 1.0, "n"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `DELETE FROM t WHERE id = ?`, int64(10)); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{3, 1500, 3000, 4999} {
		if got := txVal(`SELECT amt FROM t WHERE id = ?`, id); got != float64(id)*1.5 {
			t.Fatalf("tx sees live write on id %d: %v", id, got)
		}
	}
	if got := txVal(`SELECT count(*) FROM t`); got != int64(5000) {
		t.Fatalf("tx row count = %v", got)
	}
	if got := txVal(`SELECT count(*) FROM t WHERE id = 10`); got != int64(1) {
		t.Fatalf("tx lost a row the live table deleted: %v", got)
	}
	// The transaction's own writes.
	if _, err := tx.Exec(ctx, `UPDATE t SET amt = ? WHERE id = ?`, 111.0, int64(1500)); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO t VALUES (?,?,?,?,?)`, int64(9100), int64(7), "tx", 2.0, "n"); err != nil {
		t.Fatal(err)
	}
	if got := txVal(`SELECT amt FROM t WHERE id = 1500`); got != 111.0 {
		t.Fatalf("tx does not see its own write: %v", got)
	}
	if got := txVal(`SELECT count(*) FROM t WHERE grp = 7`); got != int64(5000/100)+1 {
		t.Fatalf("tx index count = %v", got)
	}
	if got := oneValue(t, d, `SELECT amt FROM t WHERE id = 1500`); got != -2.0 {
		t.Fatalf("live sees uncommitted tx write: %v", got)
	}
	if got := oneValue(t, d, `SELECT count(*) FROM t WHERE id = 9100`); got != int64(0) {
		t.Fatalf("live sees uncommitted insert: %v", got)
	}
}

func TestSavepointRollbackAcrossChunks(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	scaleTable(t, d, 3000)
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := tx.Exec(ctx, q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec(`UPDATE t SET amt = ? WHERE id = ?`, 5.0, int64(2000))
	exec(`SAVEPOINT sp`)
	exec(`UPDATE t SET amt = ? WHERE id = ?`, 6.0, int64(2000))
	exec(`UPDATE t SET amt = ? WHERE id = ?`, 7.0, int64(10))
	exec(`DELETE FROM t WHERE id = ?`, int64(2500))
	exec(`ROLLBACK TO sp`)
	rows, err := tx.Query(ctx, `SELECT amt FROM t WHERE id IN (2000, 10, 2500) ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	var got []any
	for {
		r, ok := rows.Next()
		if !ok {
			break
		}
		got = append(got, r[0])
	}
	if len(got) != 3 || got[0] != 15.0 || got[1] != 5.0 || got[2] != 3750.0 {
		t.Fatalf("after ROLLBACK TO: %v", got)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := oneValue(t, d, `SELECT amt FROM t WHERE id = 2000`); got != 5.0 {
		t.Fatalf("committed amt = %v", got)
	}
}

// Moving a row onto another row's INTEGER PRIMARY KEY is refused, in one
// statement or many, and leaves the table unchanged; moving to a free id works.
func TestPrimaryKeyUpdateRefusesDuplicate(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for _, q := range []string{`CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`, `INSERT INTO t VALUES (1,10),(2,20),(3,30)`} {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		q    string
		args []any
	}{
		{`UPDATE t SET id = 1 WHERE id = 2`, nil},
		{`UPDATE t SET id = ? WHERE id = ?`, []any{int64(3), int64(1)}},
		{`UPDATE t SET id = id + 1`, nil}, // 1 -> 2 collides with the live row 2
		{`UPDATE t SET id = 5`, nil},      // every row to the same id
	} {
		if _, err := d.Exec(ctx, c.q, c.args...); err == nil || !strings.Contains(err.Error(), "unique constraint failed") {
			t.Fatalf("%s: err = %v", c.q, err)
		}
	}
	if got := oneValue(t, d, `SELECT count(*) FROM t`); got != int64(3) {
		t.Fatalf("rows = %v", got)
	}
	if got := oneValue(t, d, `SELECT sum(v) FROM t`); got != int64(60) {
		t.Fatalf("sum = %v", got)
	}
	if _, err := d.Exec(ctx, `UPDATE t SET id = 10 WHERE id = 3`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `UPDATE t SET id = id - 1 WHERE id IN (1, 2)`); err != nil {
		t.Fatalf("shifting into freed ids: %v", err)
	}
	for id, want := range map[int64]int64{0: 10, 1: 20, 10: 30} {
		if got := oneValue(t, d, `SELECT v FROM t WHERE id = ?`, id); got != want {
			t.Fatalf("id %d -> %v, want %d", id, got, want)
		}
	}
	if got := oneValue(t, d, `SELECT count(*) FROM t WHERE id = 3`); got != int64(0) {
		t.Fatalf("old key still visible: %v", got)
	}
}

// A composite index answers equality on its leading column alone, with the
// same rows as a scan: through plain WHERE, join key narrowing, after updates
// and deletes, and for integer, real and text probes.
func TestCompositeIndexLeadingColumnProbe(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for _, q := range []string{
		`CREATE TABLE ix (id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL)`,
		`CREATE TABLE sc (id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL)`, // same data, no index
		`CREATE INDEX ix_ab ON ix(a, b)`,
		`CREATE INDEX ix_bc ON ix(b, c)`,
		`CREATE TABLE small (id INTEGER PRIMARY KEY, a INTEGER)`,
	} {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	both := func(q string, args ...any) {
		t.Helper()
		for _, tbl := range []string{"ix", "sc"} {
			if _, err := d.Exec(ctx, strings.ReplaceAll(q, "@", tbl), args...); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
	}
	for i := int64(0); i < 3000; i++ {
		both(`INSERT INTO @ VALUES (?,?,?,?)`, i, i%37, fmt.Sprint("b", i%5), float64(i%11)/2)
	}
	for i := int64(0); i < 30; i++ {
		if _, err := d.Exec(ctx, `INSERT INTO small VALUES (?,?)`, i, i%7); err != nil {
			t.Fatal(err)
		}
	}
	both(`UPDATE @ SET a = a + 100 WHERE id % 13 = 0`)
	both(`DELETE FROM @ WHERE id % 29 = 0`)
	both(`UPDATE @ SET b = 'moved' WHERE id % 17 = 0`)
	collect := func(q string, args ...any) string {
		t.Helper()
		rows, err := d.Query(ctx, q, args...)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		var out []string
		for {
			r, ok := rows.Next()
			if !ok {
				break
			}
			out = append(out, fmt.Sprint(r...))
		}
		sort.Strings(out)
		return fmt.Sprint(len(out), out)
	}
	for _, c := range []struct {
		q    string
		args []any
	}{
		{`SELECT id, b FROM @ WHERE a = 5 ORDER BY id`, nil},
		{`SELECT id FROM @ WHERE a = ?`, []any{int64(112)}},
		{`SELECT id FROM @ WHERE a = ?`, []any{5.0}},
		{`SELECT id FROM @ WHERE a = ?`, []any{"5"}},
		{`SELECT id FROM @ WHERE a = 5 AND b = 'b3'`, nil},
		{`SELECT id FROM @ WHERE b = 'moved'`, nil},
		{`SELECT id FROM @ WHERE b = ? AND c > 1`, []any{"b2"}},
		{`SELECT count(*) FROM @ WHERE a = 6`, nil},
		{`SELECT count(*) FROM @ WHERE a = 999`, nil},
		{`SELECT count(*) FROM @ WHERE a = NULL`, nil},
	} {
		got := collect(strings.ReplaceAll(c.q, "@", "ix"), c.args...)
		want := collect(strings.ReplaceAll(c.q, "@", "sc"), c.args...)
		if got != want {
			t.Errorf("%s %v\n indexed %s\n scan    %s", c.q, c.args, got, want)
		}
	}
	// Join: a few left rows narrow the big right table through its index.
	jq := `SELECT s.id, x.id FROM small s JOIN @ x ON x.a = s.a WHERE s.id < ?`
	for _, lim := range []int64{3, 30} {
		got := collect(strings.ReplaceAll(jq, "@", "ix"), lim)
		want := collect(strings.ReplaceAll(jq, "@", "sc"), lim)
		if got != want {
			t.Errorf("join (s.id < %d) differs:\n indexed %.200s\n scan    %.200s", lim, got, want)
		}
	}
}
