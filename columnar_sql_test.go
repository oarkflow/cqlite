package cqlite

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

const factsDDL = `CREATE VIRTUAL TABLE cf USING columnar(id INTEGER, cat INTEGER, amount REAL, region TEXT, flag BOOLEAN, note TEXT, rowgroup=64)`

func colFmt(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	}
	return fmt.Sprint(v)
}

func colRows(t testing.TB, d *DB, q string, args ...any) []string {
	t.Helper()
	rows, err := d.Query(context.Background(), q, args...)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	var out []string
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		parts := make([]string, len(r))
		for i, v := range r {
			parts[i] = colFmt(v)
		}
		out = append(out, strings.Join(parts, "|"))
	}
	return out
}

func sameResult(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		pa, pb := strings.Split(a[i], "|"), strings.Split(b[i], "|")
		if len(pa) != len(pb) {
			return false
		}
		for j := range pa {
			if pa[j] == pb[j] {
				continue
			}
			x, e1 := strconv.ParseFloat(pa[j], 64)
			y, e2 := strconv.ParseFloat(pb[j], 64)
			if e1 != nil || e2 != nil || math.Abs(x-y) > 1e-9*math.Max(1, math.Abs(x)) {
				return false
			}
		}
	}
	return true
}

func loadFacts(t testing.TB, d *DB, n int, seed int64) {
	t.Helper()
	ctx := context.Background()
	for _, s := range []string{factsDDL, `CREATE TABLE rf (id INTEGER, cat INTEGER, amount REAL, region TEXT, flag INTEGER, note TEXT)`} {
		if _, err := d.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	rnd := rand.New(rand.NewSource(seed))
	regions := []string{"eu", "us", "ap", "sa"}
	tx, _ := d.Begin(ctx, TxOptions{})
	for i := 0; i < n; i++ {
		var cat, note, region any = int64(rnd.Intn(10)), fmt.Sprint("n", rnd.Intn(50)), regions[rnd.Intn(4)]
		if rnd.Intn(15) == 0 {
			cat = nil
		}
		if rnd.Intn(15) == 0 {
			note = nil
		}
		row := []any{int64(i), cat, float64(rnd.Intn(100000)) / 100, region, int64(rnd.Intn(2)), note}
		for _, tbl := range []string{"cf", "rf"} {
			if _, err := tx.Exec(ctx, `INSERT INTO `+tbl+` VALUES (?, ?, ?, ?, ?, ?)`, row...); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestColumnarTableMatchesRowTable(t *testing.T) {
	for seed := int64(1); seed <= 3; seed++ {
		d, _ := geoDB(t)
		loadFacts(t, d, 700+int(seed)*100, seed)
		queries := []struct {
			q       string
			ordered bool
			push    bool // expected to run in the column engine
			args    []any
		}{
			{`SELECT count(*), sum(amount), min(amount), max(amount), avg(amount) FROM {T}`, false, true, nil},
			{`SELECT count(cat), sum(cat), min(note), max(note) FROM {T} WHERE id > 100`, false, true, nil},
			{`SELECT region, count(*), sum(amount) FROM {T} GROUP BY region ORDER BY region`, true, true, nil},
			{`SELECT cat, region, count(*) AS n, avg(amount) FROM {T} WHERE flag = 1 GROUP BY cat, region ORDER BY cat, region`, true, true, nil},
			{`SELECT id, amount FROM {T} WHERE region = 'eu' AND cat IN (1, 2, 3) AND amount > 500 ORDER BY id LIMIT 20`, true, true, nil},
			{`SELECT id FROM {T} WHERE note IS NULL ORDER BY id`, true, true, nil},
			{`SELECT region, count(*) FROM {T} WHERE id >= ? AND id < :hi GROUP BY region ORDER BY 2 DESC, 1`, true, true, []any{int64(100), Named("hi", 500)}},
			{`SELECT * FROM {T} WHERE id BETWEEN 10 AND 20 ORDER BY id`, true, true, nil},
			{`SELECT flag, count(*) FROM {T} GROUP BY flag ORDER BY flag`, true, true, nil},
			// outside the engine's subset: the generic path must still answer
			{`SELECT region, count(*) FROM {T} GROUP BY region HAVING count(*) > 100 ORDER BY region`, true, false, nil},
			{`SELECT id, amount * 2 FROM {T} WHERE id < 5 ORDER BY id`, true, false, nil},
			{`SELECT count(DISTINCT region) FROM {T}`, false, false, nil},
			{`SELECT id FROM {T} WHERE id = 3 OR id = 7 ORDER BY id`, true, false, nil},
			{`SELECT id FROM {T} WHERE region = 'eu' AND note LIKE 'n1%' ORDER BY id LIMIT 10`, true, false, nil},
			{`SELECT upper(region), count(*) FROM {T} GROUP BY upper(region) ORDER BY 1`, true, false, nil},
		}
		for _, c := range queries {
			before := columnarPushdowns.Load()
			got := colRows(t, d, strings.ReplaceAll(c.q, "{T}", "cf"), c.args...)
			pushed := columnarPushdowns.Load() > before
			want := colRows(t, d, strings.ReplaceAll(c.q, "{T}", "rf"), c.args...)
			if !c.ordered {
				sort.Strings(got)
				sort.Strings(want)
			}
			if !sameResult(got, want) {
				t.Fatalf("seed %d: %s\n--- columnar table (%d rows)\n%s\n--- row table (%d rows)\n%s", seed, c.q, len(got), strings.Join(got[:min(len(got), 8)], "\n"), len(want), strings.Join(want[:min(len(want), 8)], "\n"))
			}
			if pushed != c.push {
				t.Errorf("%s: column engine used = %v, want %v", c.q, pushed, c.push)
			}
		}
	}
}

func TestColumnarTableInsertForms(t *testing.T) {
	d, ctx := geoDB(t)
	must := func(_ Result, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(d.Exec(ctx, `CREATE VIRTUAL TABLE m USING columnar(ts INTEGER, who TEXT, score REAL, ok BOOLEAN, rowgroup=16)`))
	must(d.Exec(ctx, `INSERT INTO m VALUES (1, 'a', 1.5, 1), (2, 'b', 2, 0)`))
	must(d.Exec(ctx, `INSERT INTO m VALUES (?, ?, ?, ?)`, 3, "c", 3.5, true))
	must(d.Exec(ctx, `INSERT INTO m VALUES (:ts, :who, :score, :ok)`, Named("ts", 4), Named("who", "d"), Named("score", 4.5), Named("ok", false)))
	must(d.Exec(ctx, `INSERT INTO m (who, ts) VALUES ('e', 5)`))     // score and ok are NULL
	must(d.Exec(ctx, `INSERT INTO m VALUES ('6', 'f', '6.5', '1')`)) // strings coerce by column affinity
	var batch []map[string]any
	for i := 7; i <= 60; i++ {
		batch = append(batch, map[string]any{"ts": i, "who": fmt.Sprint("p", i), "score": float64(i), "ok": i%2 == 0})
	}
	res, err := d.Exec(ctx, `INSERT INTO m VALUES :rows`, Named("rows", batch))
	if err != nil || res.RowsAffected != 54 {
		t.Fatalf("payload insert: %v %+v", err, res)
	}
	must(d.Exec(ctx, `CREATE TABLE src (a INTEGER, b TEXT)`))
	must(d.Exec(ctx, `INSERT INTO src VALUES (100, 'x'), (101, 'y')`))
	must(d.Exec(ctx, `INSERT INTO m (ts, who) SELECT a, b FROM src`))
	if got := colRows(t, d, `SELECT count(*), sum(ts), count(score), sum(ok) FROM m`); got[0] != "62|1991|59|28" {
		// ts: 1..60 = 1830, + 100 + 101 = 2031? computed below
		want := 0
		for i := 1; i <= 60; i++ {
			want += i
		}
		want += 201
		okSum := 1 + 0 + 1 + 0 + 0 + 1 // rows 1..6
		for i := 7; i <= 60; i++ {
			if i%2 == 0 {
				okSum++
			}
		}
		if got[0] != fmt.Sprintf("62|%d|59|%d", want, okSum) {
			t.Fatalf("totals: %v want %d %d", got, want, okSum)
		}
	}
	if got := colRows(t, d, `SELECT who, ok FROM m WHERE ts = 5`); got[0] != "e|NULL" {
		t.Fatalf("NULL columns: %v", got)
	}
	if got := colRows(t, d, `SELECT ts, who, score, ok FROM m WHERE ts = 6`); got[0] != "6|f|6.5|1" {
		t.Fatalf("string coercion: %v", got)
	}
	// Append-only.
	for _, q := range []string{`UPDATE m SET who = 'z'`, `DELETE FROM m WHERE ts = 1`} {
		if _, err := d.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "append-only") {
			t.Errorf("%s: %v", q, err)
		}
	}
	if _, err := d.Exec(ctx, `INSERT INTO m VALUES ('not a number', 'x', 1, 1)`); err == nil {
		t.Error("a non-numeric string in an INTEGER column must be refused")
	}
	// Rowid and joins use the generic path.
	if got := colRows(t, d, `SELECT m.who, src.b FROM m JOIN src ON src.a = m.ts ORDER BY m.ts`); fmt.Sprint(got) != "[x|x y|y]" {
		t.Fatalf("join: %v", got)
	}
	// Dropping removes the shadow tables too.
	must(d.Exec(ctx, `DROP TABLE m`))
	if _, err := d.Query(ctx, `SELECT * FROM m_groups`); err == nil {
		t.Error("shadow table survived DROP TABLE")
	}
}

func TestColumnarTableTransactionsAndPersistence(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	d, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := d.Exec(ctx, `CREATE VIRTUAL TABLE e USING columnar(id INTEGER, kind TEXT, rowgroup=32)`); err != nil {
		t.Fatal(err)
	}
	insert := func(tx *Tx, from, to int) {
		for i := from; i < to; i++ {
			if _, err := tx.Exec(ctx, `INSERT INTO e VALUES (?, ?)`, i, []string{"a", "b", "c"}[i%3]); err != nil {
				t.Fatal(err)
			}
		}
	}
	tx, _ := d.Begin(ctx, TxOptions{})
	insert(tx, 0, 100) // crosses three group boundaries
	if got := colRows(t, d, `SELECT count(*) FROM e`); got[0] != "0" {
		t.Fatalf("uncommitted rows visible: %v", got)
	}
	if got, _ := func() ([]string, error) {
		rows, err := tx.Query(ctx, `SELECT count(*) FROM e`)
		if err != nil {
			return nil, err
		}
		r, _ := rows.Next()
		return []string{fmt.Sprint(r[0])}, nil
	}(); got[0] != "100" {
		t.Fatalf("a transaction cannot see its own rows: %v", got)
	}
	tx.Rollback()
	if got := colRows(t, d, `SELECT count(*) FROM e`); got[0] != "0" {
		t.Fatalf("rollback left %v rows", got)
	}
	tx, _ = d.Begin(ctx, TxOptions{})
	insert(tx, 0, 100)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	want := colRows(t, d, `SELECT kind, count(*), sum(id) FROM e GROUP BY kind ORDER BY kind`)
	d.Checkpoint(ctx)
	d.Close()
	d, err = Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if got := colRows(t, d, `SELECT kind, count(*), sum(id) FROM e GROUP BY kind ORDER BY kind`); strings.Join(got, ";") != strings.Join(want, ";") {
		t.Fatalf("after reopen: %v want %v", got, want)
	}
	// Appending after a reopen continues the sequence.
	d.Exec(ctx, `INSERT INTO e VALUES (100, 'z')`)
	if got := colRows(t, d, `SELECT count(*), max(id) FROM e`); got[0] != "101|100" {
		t.Fatalf("append after reopen: %v", got)
	}
	// Export and import into a fresh database.
	var sb strings.Builder
	if err := d.ExportSQL(ctx, &sb); err != nil {
		t.Fatal(err)
	}
	d2, _ := geoDB(t)
	if err := d2.ImportSQL(ctx, strings.NewReader(sb.String())); err != nil {
		t.Fatalf("import: %v\n%s", err, sb.String()[:min(len(sb.String()), 600)])
	}
	if got := colRows(t, d2, `SELECT count(*), sum(id) FROM e`); got[0] != "101|5050" {
		t.Fatalf("after export/import: %v", got)
	}
}
