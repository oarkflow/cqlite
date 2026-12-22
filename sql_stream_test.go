package cqlite

import (
	"context"
	"fmt"
	"runtime"
	"testing"
)

func runAll(t *testing.T, d *DB, q string, args ...any) []string {
	t.Helper()
	rows, err := d.Query(context.Background(), q, args...)
	if err != nil {
		return []string{"ERR " + err.Error()}
	}
	var out []string
	for {
		r, ok := rows.Next()
		if !ok {
			break
		}
		out = append(out, fmt.Sprintf("%#v", r))
	}
	return out
}

// Streaming aggregation and top-N must return exactly what the materialising
// executor returns, in the same order.
func TestStreamingMatchesMaterialisingExecutor(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for _, q := range []string{
		`CREATE TABLE s (id INTEGER PRIMARY KEY, g INTEGER, h TEXT, v REAL, n INTEGER, w TEXT)`,
		`CREATE INDEX s_h ON s(h)`,
	} {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 600; i++ {
		var v, n, w any
		if i%7 != 0 {
			v = float64(i%13) * 1.25
		}
		if i%5 != 0 {
			n = int64(i % 11)
		}
		if i%9 != 0 {
			w = fmt.Sprintf("w%d", i%17)
		}
		if _, err := d.Exec(ctx, `INSERT INTO s VALUES (?,?,?,?,?,?)`, int64(i), int64(i%6), fmt.Sprintf("h%d", i%4), v, n, w); err != nil {
			t.Fatal(err)
		}
	}
	queries := []string{
		`SELECT g, count(*), sum(v), avg(v), min(v), max(v), total(n) FROM s GROUP BY g`,
		`SELECT g, h, count(n), sum(n), min(w), max(w) FROM s GROUP BY g, h`,
		`SELECT h, count(*) AS c FROM s WHERE v > 3 GROUP BY h HAVING c > 20`,
		`SELECT h, sum(v) FROM s GROUP BY h HAVING sum(v) > 100 ORDER BY 2 DESC`,
		`SELECT count(*), sum(n), avg(n), min(id), max(id) FROM s`,
		`SELECT count(*), sum(n), max(w) FROM s WHERE id < 0`,
		`SELECT g, sum(v) + 1, round(avg(v), 2), CASE WHEN count(*) > 90 THEN 'big' ELSE 'small' END FROM s GROUP BY g`,
		`SELECT w, count(*) FROM s GROUP BY w ORDER BY w`,
		`SELECT h, count(*) FROM s WHERE h = 'h1' GROUP BY h`,
		`SELECT g, count(*) FROM s GROUP BY 1 ORDER BY 2, 1 LIMIT 3`,
		`SELECT g, group_concat(w) FROM s GROUP BY g`,
		`SELECT g, count(DISTINCT w) FROM s GROUP BY g`,
		`SELECT id, v FROM s ORDER BY v DESC, id LIMIT 7`,
		`SELECT id, v FROM s ORDER BY v LIMIT 5 OFFSET 3`,
		`SELECT id, w FROM s ORDER BY w, id DESC LIMIT 20`,
		`SELECT id, n FROM s WHERE g = 2 ORDER BY n DESC NULLS FIRST LIMIT 9`,
		`SELECT n, id FROM s ORDER BY n LIMIT 15`,
		`SELECT id FROM s ORDER BY v LIMIT 0`,
		`SELECT id FROM s ORDER BY id DESC LIMIT ?`,
		`SELECT DISTINCT g FROM s ORDER BY g DESC LIMIT 4`,
		`SELECT id, g FROM s LIMIT 11`,
		`SELECT id, g FROM s WHERE v IS NULL LIMIT 4 OFFSET 2`,
		`SELECT id AS k, v * 2 AS vv FROM s ORDER BY vv, k LIMIT 12`,
		`SELECT id FROM s ORDER BY n, w COLLATE NOCASE, id LIMIT 30`,
		`SELECT id FROM s WHERE h IN ('h1', 'h2') ORDER BY id LIMIT 6`,
		`SELECT * FROM s WHERE id BETWEEN 100 AND 110 ORDER BY id DESC`,
	}
	for _, q := range queries {
		var args []any
		if q == `SELECT id FROM s ORDER BY id DESC LIMIT ?` {
			args = []any{int64(8)}
		}
		streamingDisabled = true
		want := runAll(t, d, q, args...)
		streamingDisabled = false
		got := runAll(t, d, q, args...)
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("%s\n got  %v\n want %v", q, got, want)
		}
		if len(want) == 0 && q != `SELECT id FROM s ORDER BY v LIMIT 0` {
			t.Errorf("%s returned nothing; test is vacuous", q)
		}
	}
}

func TestStreamingMemoryDoesNotScaleWithRows(t *testing.T) {
	if defaultMemoryLimit > 0 {
		t.Skip("allocation budgets assume rows stay resident")
	}
	ctx := context.Background()
	cost := func(n int, q string) uint64 {
		d, err := Open(":memory:", Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		scaleTable(t, d, n)
		runAll(t, d, q)
		return allocBytes(func() {
			rows, err := d.Query(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			for {
				if _, ok := rows.Next(); !ok {
					break
				}
			}
		})
	}
	for _, q := range []string{
		`SELECT grp, count(*), sum(amt) FROM t GROUP BY grp`,
		`SELECT id, name FROM t ORDER BY amt DESC LIMIT 10`,
		`SELECT count(*), avg(amt) FROM t WHERE name LIKE '%9%'`,
	} {
		small, large := cost(2000, q), cost(100000, q)
		t.Logf("%-70s 2k rows: %8d B   100k rows: %8d B", q, small, large)
		if large > 512<<10 || large > small*6+64<<10 {
			t.Errorf("%s allocates %d B at 100k rows (%d B at 2k): memory scales with rows", q, large, small)
		}
	}
}

// Dense rowids (consecutive ids, no tree) must behave exactly like the tree
// when the run is broken, rows are deleted, ranges are read and the key moves.
func TestDenseRowIDTransitions(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	must := func(q string, args ...any) {
		t.Helper()
		if _, err := d.Exec(ctx, q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	count := func(q string) int64 {
		t.Helper()
		v, _ := oneValue(t, d, q).(int64)
		return v
	}
	must(`CREATE TABLE r (id INTEGER PRIMARY KEY, v INTEGER)`)
	tx, _ := d.Begin(ctx, TxOptions{})
	for i := 10; i < 510; i++ { // dense run starting at 10
		if _, err := tx.Exec(ctx, `INSERT INTO r VALUES (?, ?)`, int64(i), int64(i*2)); err != nil {
			t.Fatal(err)
		}
	}
	tx.Commit()
	if got := count(`SELECT v FROM r WHERE id = 100`); got != 200 {
		t.Fatalf("dense point read = %d", got)
	}
	if got := count(`SELECT count(*) FROM r WHERE id >= 20 AND id < 30`); got != 10 {
		t.Fatalf("dense range = %d", got)
	}
	if got := count(`SELECT count(*) FROM r WHERE id BETWEEN 505 AND 9999`); got != 5 {
		t.Fatalf("dense tail range = %d", got)
	}
	if got := count(`SELECT count(*) FROM r WHERE id < 10`); got != 0 {
		t.Fatalf("below base = %d", got)
	}
	must(`DELETE FROM r WHERE id = 100`)
	if got := count(`SELECT count(*) FROM r WHERE id = 100`); got != 0 {
		t.Fatalf("deleted row visible: %d", got)
	}
	must(`UPDATE r SET v = ? WHERE id = ?`, int64(-1), int64(101))
	if got := count(`SELECT v FROM r WHERE id = 101`); got != -1 {
		t.Fatalf("update in dense run = %d", got)
	}
	// Breaks the run: an id far from the sequence.
	must(`INSERT INTO r VALUES (100000, 7)`)
	if got := count(`SELECT v FROM r WHERE id = 100000`); got != 7 {
		t.Fatalf("sparse insert = %d", got)
	}
	if got := count(`SELECT v FROM r WHERE id = 300`); got != 600 {
		t.Fatalf("old row after run broke = %d", got)
	}
	// Moves a row by changing its key.
	must(`UPDATE r SET id = 5000 WHERE id = 200`)
	if got := count(`SELECT v FROM r WHERE id = 5000`); got != 400 {
		t.Fatalf("moved row = %d", got)
	}
	if got := count(`SELECT count(*) FROM r WHERE id = 200`); got != 0 {
		t.Fatalf("old key still visible: %d", got)
	}
	if got := count(`SELECT count(*) FROM r`); got != 500 {
		t.Fatalf("row count = %d", got)
	}
}

func TestResidentBytesPerRow(t *testing.T) {
	if defaultMemoryLimit > 0 {
		t.Skip("allocation budgets assume rows stay resident")
	}
	const n = 100000
	var a, b runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&a)
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	scaleTable(t, d, n)
	oneValue(t, d, `SELECT count(*) FROM t`)
	runtime.GC()
	runtime.ReadMemStats(&b)
	per := float64(b.HeapAlloc-a.HeapAlloc) / n
	t.Logf("resident heap: %.0f B/row", per)
	if per > 330 {
		t.Errorf("resident heap %.0f B/row; expected under 330", per)
	}
}
