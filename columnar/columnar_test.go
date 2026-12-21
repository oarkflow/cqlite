package columnar_test

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strconv"
	"strings"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
	. "github.com/oarkflow/cqlite/columnar"
)

var schema = []Column{{"id", Int}, {"cat", Int}, {"amount", Float}, {"region", Text}, {"flag", Bool}, {"note", Text}}

func fmtVal(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	case bool:
		if x {
			return "1"
		}
		return "0"
	}
	return fmt.Sprint(v)
}

func genRows(rnd *rand.Rand, n int) [][]any {
	regions := []string{"eu", "us", "ap", "sa", "af"}
	var rows [][]any
	for i := 0; i < n; i++ {
		row := []any{int64(i), int64(rnd.Intn(12)), float64(rnd.Intn(100000)) / 100, regions[rnd.Intn(len(regions))], rnd.Intn(2) == 0, fmt.Sprint("note-", rnd.Intn(300))}
		for _, c := range []int{1, 2, 3, 5} { // some NULLs
			if rnd.Intn(12) == 0 {
				row[c] = nil
			}
		}
		rows = append(rows, row)
	}
	return rows
}

func loadBoth(t testing.TB, rows [][]any, opts Options) (*Table, *cqlite.DB) {
	t.Helper()
	tb, err := New(schema, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := tb.Append(rows...); err != nil {
		t.Fatal(err)
	}
	db, err := cqlite.Open(":memory:", cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ctx := context.Background()
	db.Exec(ctx, `CREATE TABLE f (id INTEGER, cat INTEGER, amount REAL, region TEXT, flag INTEGER, note TEXT)`)
	tx, _ := db.Begin(ctx, cqlite.TxOptions{})
	for _, r := range rows {
		a := append([]any(nil), r...)
		if b, ok := a[4].(bool); ok {
			if b {
				a[4] = int64(1)
			} else {
				a[4] = int64(0)
			}
		}
		if _, err := tx.Exec(ctx, `INSERT INTO f VALUES (?,?,?,?,?,?)`, a...); err != nil {
			t.Fatal(err)
		}
	}
	tx.Commit()
	return tb, db
}

func rowsOf(rows *cqlite.Rows) []string {
	var out []string
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		parts := make([]string, len(r))
		for i, v := range r {
			parts[i] = fmtVal(v)
		}
		out = append(out, strings.Join(parts, "|"))
	}
	return out
}

func TestAgainstTheRowStore(t *testing.T) {
	for seed := int64(1); seed <= 6; seed++ {
		rnd := rand.New(rand.NewSource(seed))
		rows := genRows(rnd, 3000+rnd.Intn(4000))
		tb, db := loadBoth(t, rows, Options{RowGroupSize: 500 + rnd.Intn(1500)})
		ctx := context.Background()
		queries := []struct {
			sql     string
			ordered bool
			args    []any
		}{
			{`SELECT count(*), sum(amount), min(amount), max(amount), avg(amount) FROM f`, false, nil},
			{`SELECT count(cat), sum(cat), min(note), max(note) FROM f WHERE id > 100`, false, nil},
			{`SELECT region, count(*), sum(amount) FROM f GROUP BY region ORDER BY region`, true, nil},
			{`SELECT cat, region, count(*) AS n, avg(amount) FROM f WHERE flag = 1 GROUP BY cat, region ORDER BY cat, region`, true, nil},
			{`SELECT cat, max(id), min(id) FROM f WHERE amount BETWEEN 100 AND 400 GROUP BY cat ORDER BY 1`, true, nil},
			{`SELECT id, amount FROM f WHERE region = 'eu' AND cat IN (1, 2, 3) AND amount > 500 ORDER BY id LIMIT 25`, true, nil},
			{`SELECT id FROM f WHERE note IS NULL ORDER BY id`, true, nil},
			{`SELECT id FROM f WHERE cat IS NOT NULL AND cat <> 3 AND region <> 'us' ORDER BY id DESC LIMIT 10 OFFSET 5`, true, nil},
			{`SELECT region, count(*) FROM f WHERE id >= ? AND id < ? GROUP BY region ORDER BY 2 DESC, 1`, true, []any{int64(500), int64(1500)}},
			{`SELECT count(*) FROM f WHERE id < 0`, false, nil},
			{`SELECT sum(amount), count(*) FROM f WHERE 100 < id AND id <= 200`, false, nil},
			{`SELECT note, count(*) FROM f GROUP BY note ORDER BY 2 DESC, 1 LIMIT 5`, true, nil},
			{`SELECT flag, count(*), sum(cat) FROM f GROUP BY flag ORDER BY flag`, true, nil},
			{`SELECT amount FROM f WHERE amount = 12.5 ORDER BY id`, true, nil},
		}
		for _, q := range queries {
			got, err := tb.Query(q.sql, q.args...)
			if err != nil {
				t.Fatalf("seed %d %s: %v", seed, q.sql, err)
			}
			want, err := db.Query(ctx, q.sql, q.args...)
			if err != nil {
				t.Fatalf("seed %d row store %s: %v", seed, q.sql, err)
			}
			g, w := rowsOf(got), rowsOf(want)
			if !q.ordered {
				sort.Strings(g)
				sort.Strings(w)
			}
			if !sameRows(g, w) {
				for i := 0; i < min(len(g), len(w)); i++ {
					if g[i] != w[i] {
						t.Logf("first difference at row %d: columnar %q, row store %q", i, g[i], w[i])
						break
					}
				}
				t.Fatalf("seed %d: %s %v\n--- columnar (%d)\n%s\n--- row store (%d)\n%s", seed, q.sql, q.args, len(g), strings.Join(g[:min(len(g), 12)], "\n"), len(w), strings.Join(w[:min(len(w), 12)], "\n"))
			}
		}
	}
}

func TestZoneMapsSkipGroups(t *testing.T) {
	tb, _ := New(schema, Options{RowGroupSize: 1000})
	var rows [][]any
	for i := 0; i < 20000; i++ {
		rows = append(rows, []any{int64(i), int64(i % 7), float64(i), "r", true, "n"})
	}
	tb.Append(rows...)
	tb.Flush()
	res, err := tb.QueryResult(`SELECT count(*) FROM f WHERE id BETWEEN 4500 AND 5200`)
	if err != nil {
		t.Fatal(err)
	}
	if res.Rows[0][0] != int64(701) {
		t.Fatalf("count %v", res.Rows[0])
	}
	if res.GroupsScanned != 2 || res.GroupsSkipped != 18 {
		t.Fatalf("scanned %d skipped %d, want 2 and 18", res.GroupsScanned, res.GroupsSkipped)
	}
	res, _ = tb.QueryResult(`SELECT count(*) FROM f WHERE id > 99999`)
	if res.GroupsScanned != 0 || res.Rows[0][0] != int64(0) {
		t.Fatalf("%+v", res)
	}
	st := tb.Stats()
	raw := st.Rows * (8*3 + 8 + 8)
	if st.EncodedBytes >= raw/2 {
		t.Fatalf("encoded %d bytes for %d rows (raw ~%d): not compact", st.EncodedBytes, st.Rows, raw)
	}
}

func TestPersistence(t *testing.T) {
	dir := t.TempDir()
	rnd := rand.New(rand.NewSource(3))
	rows := genRows(rnd, 5000)
	tb, err := New(schema, Options{RowGroupSize: 1000, Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	tb.Append(rows...)
	before, _ := tb.Query(`SELECT region, count(*), sum(amount) FROM f GROUP BY region ORDER BY 1`)
	want := rowsOf(before)
	if err := tb.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := New(schema, Options{RowGroupSize: 1000, Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if st := again.Stats(); st.Rows != 5000 {
		t.Fatalf("reopened %d rows", st.Rows)
	}
	after, _ := again.Query(`SELECT region, count(*), sum(amount) FROM f GROUP BY region ORDER BY 1`)
	if strings.Join(rowsOf(after), ";") != strings.Join(want, ";") {
		t.Fatal("results changed across reopen")
	}
	// Appending continues with new files.
	again.Append([]any{int64(9999), int64(1), 1.0, "eu", true, "x"})
	again.Flush()
	third, _ := New(schema, Options{RowGroupSize: 1000, Dir: dir})
	if third.Stats().Rows != 5001 {
		t.Fatalf("rows %d", third.Stats().Rows)
	}
}

func TestErrors(t *testing.T) {
	tb, _ := New(schema, Options{})
	tb.Append([]any{int64(1), int64(1), 1.0, "a", true, "n"})
	for _, q := range []string{
		`SELECT nosuch FROM f`, `SELECT id FROM f WHERE note = 5`, `SELECT region, count(*) FROM f`,
		`SELECT sum(region) FROM f`, `SELECT id FROM f WHERE id = 1 OR id = 2`, `SELECT region, count(*) FROM f ORDER BY amount`,
		`SELECT id FROM f JOIN g ON 1`, `SELECT median(id) FROM f`,
	} {
		if _, err := tb.Query(q); err == nil {
			t.Errorf("%q should fail", q)
		}
	}
	if err := tb.Append([]any{"x", int64(1), 1.0, "a", true, "n"}); err == nil {
		t.Error("a text value in an integer column must be refused")
	}
	if err := tb.Append([]any{int64(1)}); err == nil {
		t.Error("a short row must be refused")
	}
}

func TestImportFromRowStore(t *testing.T) {
	_, db := loadBoth(t, genRows(rand.New(rand.NewSource(9)), 2500), Options{})
	tb, _ := New(schema, Options{RowGroupSize: 1000})
	rows, err := db.Query(context.Background(), `SELECT id, cat, amount, region, flag, note FROM f`)
	if err != nil {
		t.Fatal(err)
	}
	n, err := tb.Import(rows)
	if err != nil || n != 2500 {
		t.Fatalf("imported %d: %v", n, err)
	}
}

// sameRows compares result rows, allowing floats to differ in the last digits
// (parallel summation adds in a different order).
func sameRows(a, b []string) bool {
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
