package columnar_test

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
	. "github.com/oarkflow/cqlite/columnar"
)

// Grouping and aggregation semantics that the typed fast paths must preserve:
// NULL keys, -0/+0 and NaN float keys, bool keys, multi-key groups, min/max
// of every type, and cross-type numeric comparisons.
func TestTypedPathEquivalence(t *testing.T) {
	cols := []Column{{"i", Int}, {"f", Float}, {"s", Text}, {"b", Bool}}
	tb, _ := New(cols, Options{RowGroupSize: 4}) // several groups: merge paths run
	rows := [][]any{
		{int64(1), 0.0, "a", true},
		{int64(1), math.Copysign(0, -1), "a", false},
		{nil, math.NaN(), nil, nil},
		{int64(2), math.NaN(), "b", true},
		{int64(2), 1.5, "b", true},
		{nil, nil, nil, false},
		{int64(-5), -2.5, "", false},
		{int64(1), 0.0, "a", true},
	}
	if err := tb.Append(rows...); err != nil {
		t.Fatal(err)
	}
	q := func(sql string) []string {
		t.Helper()
		res, err := tb.QueryResult(sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		var out []string
		for _, r := range res.Rows {
			parts := make([]string, len(r))
			for i, v := range r {
				switch x := v.(type) {
				case nil:
					parts[i] = "NULL"
				case float64:
					if math.IsNaN(x) {
						parts[i] = "NaN"
					} else if x == 0 && math.Signbit(x) {
						parts[i] = "-0"
					} else {
						parts[i] = fmt.Sprint(x)
					}
				default:
					parts[i] = fmt.Sprint(v)
				}
			}
			out = append(out, strings.Join(parts, "|"))
		}
		sort.Strings(out)
		return out
	}
	cases := []struct {
		sql  string
		want string
	}{
		// -0 and +0 are distinct groups, all NaNs one group, NULL its own.
		{`SELECT f, count(*) FROM t GROUP BY f`, "-0|1,-2.5|1,0|2,1.5|1,NULL|1,NaN|2"},
		{`SELECT b, count(*) FROM t GROUP BY b`, "NULL|1,false|3,true|4"},
		{`SELECT i, s, count(*) FROM t GROUP BY i, s`, "-5||1,1|a|3,2|b|2,NULL|NULL|2"},
		{`SELECT i, s, b, count(*) FROM t GROUP BY i, s, b`, "-5||false|1,1|a|false|1,1|a|true|2,2|b|true|2,NULL|NULL|NULL|1,NULL|NULL|false|1"},
		{`SELECT count(*), count(i), count(f), sum(i), min(i), max(i), min(s), max(s), min(b), max(b) FROM t`, "8|6|7|2|-5|2||b|false|true"},
		{`SELECT count(*) FROM t WHERE i > 1.5`, "2"}, // int column, float constant
		{`SELECT count(*) FROM t WHERE f > 1`, "1"},   // float column, int constant; NaN compares equal, not greater
		{`SELECT count(*) FROM t WHERE f = 999`, "2"}, // NaN = anything in this engine's semantics
		{`SELECT count(*) FROM t WHERE i IN (1, 2.0, 9)`, "5"},
		{`SELECT count(*) FROM t WHERE s IN ('a', 'zz')`, "3"},
		{`SELECT count(*) FROM t WHERE b = 1`, "4"},
		{`SELECT count(*) FROM t WHERE b BETWEEN 0 AND 0`, "3"},
		{`SELECT count(*) FROM t WHERE s IS NULL`, "2"},
		{`SELECT sum(f), avg(i) FROM t WHERE i < 0`, "-2.5|-5"},
		{`SELECT sum(i) FROM t WHERE i > 100`, "NULL"},
		{`SELECT count(*) FROM t WHERE i > 100`, "0"},
	}
	for _, c := range cases {
		if got := strings.Join(q(c.sql), ","); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.sql, got, c.want)
		}
	}
}

// A bad row mid-Append leaves earlier rows in and the bad row out, and the
// tail snapshot cache must not serve stale results after more appends.
func TestAppendErrorAndTailCache(t *testing.T) {
	tb, _ := New(schema, Options{RowGroupSize: 100})
	good := []any{int64(1), int64(1), 1.0, "eu", true, "n"}
	if err := tb.Append(good, []any{"bad", int64(1), 1.0, "eu", true, "n"}, good); err == nil {
		t.Fatal("bad row accepted")
	}
	res, _ := tb.QueryResult(`SELECT count(*) FROM f`)
	if res.Rows[0][0] != int64(1) {
		t.Fatalf("after failed append count=%v, want 1", res.Rows[0][0])
	}
	// Repeated queries over the unflushed tail, then append more.
	for i := 0; i < 3; i++ {
		res, _ = tb.QueryResult(`SELECT count(*), sum(amount) FROM f`)
		if res.Rows[0][0] != int64(1) {
			t.Fatalf("tail query %d count=%v", i, res.Rows[0][0])
		}
	}
	tb.Append(good, good)
	res, _ = tb.QueryResult(`SELECT count(*) FROM f`)
	if res.Rows[0][0] != int64(3) {
		t.Fatalf("stale tail snapshot: count=%v, want 3", res.Rows[0][0])
	}
	tb.Flush()
	res, _ = tb.QueryResult(`SELECT count(*) FROM f`)
	if res.Rows[0][0] != int64(3) {
		t.Fatalf("after flush count=%v", res.Rows[0][0])
	}
}

// Concurrent queries and appends (race detector exercises the plan cache,
// tail snapshot and scratch pool).
func TestConcurrentQueryAppend(t *testing.T) {
	tb, _ := New(schema, Options{RowGroupSize: 256})
	rnd := rand.New(rand.NewSource(7))
	tb.Append(genRows(rnd, 5000)...)
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if _, err := tb.Query(`SELECT region, count(*), avg(amount) FROM f GROUP BY region`); err != nil {
					t.Error(err)
					return
				}
				if _, err := tb.Query(`SELECT sum(amount) FROM f WHERE cat < ?`, int64(w)); err != nil {
					t.Error(err)
					return
				}
			}
		}(w)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		r := rand.New(rand.NewSource(8))
		for i := 0; i < 20; i++ {
			tb.Append(genRows(r, 100)...)
		}
	}()
	wg.Wait()
}

// Scans and aggregates allocate O(groups + output), not O(rows): a 100k-row
// aggregate must stay in the hundreds of allocations, not hundreds of
// thousands. Thresholds are generous; the point is catching a per-row
// regression (boxing, string keys, slice decode).
func TestScanAllocations(t *testing.T) {
	if testing.Short() {
		t.Skip("alloc regression")
	}
	rnd := rand.New(rand.NewSource(1))
	tb, _ := New(schema, Options{})
	tb.Append(genRows(rnd, 100000)...)
	tb.Flush()
	for _, q := range []string{
		`SELECT sum(amount), count(*) FROM f`,
		`SELECT sum(amount) FROM f WHERE region = 'eu' AND cat < 4`,
		`SELECT region, count(*), avg(amount) FROM f GROUP BY region`,
		`SELECT cat, region, sum(amount) FROM f GROUP BY cat, region`,
		`SELECT count(*), max(amount) FROM f WHERE id BETWEEN 50000 AND 51000`,
	} {
		if _, err := tb.Query(q); err != nil { // warm plan cache + scratch pool
			t.Fatal(err)
		}
		allocs := testing.AllocsPerRun(5, func() {
			if _, err := tb.Query(q); err != nil {
				t.Fatal(err)
			}
		})
		t.Logf("%s: %.0f allocs/run", q, allocs)
		if allocs > 2000 {
			t.Errorf("%s: %.0f allocs/run over 100k rows, want O(groups) (<2000)", q, allocs)
		}
	}
	// Append of 10k pre-boxed rows: typed buffers box nothing per row.
	rows := genRows(rand.New(rand.NewSource(2)), 10000)
	tb2, _ := New(schema, Options{})
	allocs := testing.AllocsPerRun(5, func() {
		if err := tb2.Append(rows...); err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("Append 10k rows: %.0f allocs/run", allocs)
	if allocs > 2000 {
		t.Errorf("Append: %.0f allocs/run for 10k rows, want <2000", allocs)
	}
}

// The SQL virtual table over a tail that is not a whole row group, including
// a BOOLEAN column and the generic (non-pushdown) path.
func TestColumnarVTabTailAndBool(t *testing.T) {
	db, err := cqlite.Open(":memory:", cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, `CREATE VIRTUAL TABLE cf USING columnar(id INTEGER, amount REAL, region TEXT, flag BOOLEAN, rowgroup=64)`); err != nil {
		t.Fatal(err)
	}
	tx, _ := db.Begin(ctx, cqlite.TxOptions{})
	regions := []string{"eu", "us"}
	for i := 0; i < 200; i++ { // 3 sealed groups of 64 + tail of 8
		if _, err := tx.Exec(ctx, `INSERT INTO cf VALUES (?, ?, ?, ?)`, i, float64(i)/2, regions[i%2], i%3 == 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	one := func(sql string) string {
		t.Helper()
		rows, err := db.Query(ctx, sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		var out []string
		for r, ok := rows.Next(); ok; r, ok = rows.Next() {
			parts := make([]string, len(r))
			for i, v := range r {
				parts[i] = fmt.Sprint(v)
			}
			out = append(out, strings.Join(parts, "|"))
		}
		return strings.Join(out, ",")
	}
	if got := one(`SELECT count(*), sum(amount) FROM cf`); got != "200|9950" {
		t.Errorf("sum over groups+tail: %s", got)
	}
	if got := one(`SELECT region, count(*) FROM cf GROUP BY region ORDER BY region`); got != "eu|100,us|100" {
		t.Errorf("group by: %s", got)
	}
	if got := one(`SELECT count(*) FROM cf WHERE flag = 1`); got != "67" {
		t.Errorf("bool filter: %s", got)
	}
	if got := one(`SELECT id, flag FROM cf WHERE id IN (63, 64, 199) ORDER BY id`); got != "63|1,64|0,199|0" {
		t.Errorf("generic path rows: %s", got)
	}
	if got := one(`SELECT count(*) FROM cf WHERE id BETWEEN 190 AND 199`); got != "10" {
		t.Errorf("tail range: %s", got)
	}
}
