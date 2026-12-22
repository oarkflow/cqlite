package cqlite

// Equivalence tests for the allocation pass: each case pins semantics that
// a fast path could silently change (NULL three-valued logic, numeric
// grouping equality, CSV quoting, CTE recursion, branch diff keys).

import (
	"bytes"
	"context"
	"encoding/csv"
	"reflect"
	"strings"
	"testing"
)

func perfDB(t *testing.T) (*DB, context.Context) {
	t.Helper()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d, context.Background()
}

func perfQuery(t *testing.T, d *DB, ctx context.Context, q string, args ...any) [][]any {
	t.Helper()
	rows, err := d.Query(ctx, q, args...)
	if err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
	return expandRows(rows)
}

func perfExec(t *testing.T, d *DB, ctx context.Context, q string, args ...any) {
	t.Helper()
	if _, err := d.Exec(ctx, q, args...); err != nil {
		t.Fatalf("exec %q: %v", q, err)
	}
}

func TestPerfEquivInLogic(t *testing.T) {
	d, ctx := perfDB(t)
	perfExec(t, d, ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`)
	perfExec(t, d, ctx, `INSERT INTO t VALUES (1, 10), (2, NULL), (3, 30)`)
	cases := []struct {
		q    string
		want [][]any
	}{
		{`SELECT 1 WHERE 10 IN (SELECT v FROM t)`, [][]any{{int64(1)}}},
		{`SELECT 1 WHERE 99 IN (SELECT v FROM t)`, nil},     // NULL candidate -> UNKNOWN
		{`SELECT 1 WHERE 99 NOT IN (SELECT v FROM t)`, nil}, // NOT IN with NULL -> UNKNOWN
		{`SELECT 1 WHERE 10 NOT IN (SELECT v FROM t WHERE v IS NOT NULL)`, nil},
		{`SELECT 1 WHERE 99 NOT IN (SELECT v FROM t WHERE v IS NOT NULL)`, [][]any{{int64(1)}}},
		{`SELECT 1 WHERE NULL IN (SELECT v FROM t)`, nil},
		{`SELECT 1 WHERE 1 IN (SELECT v FROM t WHERE 0)`, nil}, // empty set
		{`SELECT 1 WHERE 1 NOT IN (SELECT v FROM t WHERE 0)`, [][]any{{int64(1)}}},
		{`SELECT 1 WHERE NULL NOT IN (SELECT v FROM t WHERE 0)`, [][]any{{int64(1)}}},
		{`SELECT id FROM t WHERE v IN (10, NULL) ORDER BY id`, [][]any{{int64(1)}}},
		{`SELECT id FROM t WHERE v NOT IN (10, 30) ORDER BY id`, nil},
	}
	for _, c := range cases {
		got := perfQuery(t, d, ctx, c.q)
		if len(got) == 0 && len(c.want) == 0 {
			continue
		}
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s = %v, want %v", c.q, got, c.want)
		}
	}
	// Wrong column count in IN subquery is an error even with no rows.
	if _, err := d.Query(ctx, `SELECT 1 WHERE 1 IN (SELECT id, v FROM t WHERE 0)`); err == nil {
		t.Error("IN subquery with 2 columns: expected error")
	}
}

func TestPerfEquivGroupNumericEquality(t *testing.T) {
	d, ctx := perfDB(t)
	// SQLite: 1 and 1.0 are the same GROUP BY / DISTINCT key; '1' and
	// x'31' are not; NULLs group together.
	got := perfQuery(t, d, ctx, `SELECT count(*) FROM (SELECT 1 AS x UNION ALL SELECT 1.0 UNION ALL SELECT '1' UNION ALL SELECT x'31' UNION ALL SELECT NULL UNION ALL SELECT NULL) GROUP BY x`)
	if len(got) != 4 {
		t.Errorf("group count = %d (%v), want 4", len(got), got)
	}
	got = perfQuery(t, d, ctx, `SELECT DISTINCT x FROM (SELECT 1 AS x UNION ALL SELECT 1.0 UNION ALL SELECT 2)`)
	if len(got) != 2 {
		t.Errorf("distinct = %v, want 2 rows", got)
	}
	// Separator-looking text must not collide in compound keys.
	got = perfQuery(t, d, ctx, `SELECT 'a;s;b' UNION SELECT 'a'`)
	if len(got) != 2 {
		t.Errorf("union separator = %v, want 2 rows", got)
	}
}

func TestPerfEquivRecursiveCTE(t *testing.T) {
	d, ctx := perfDB(t)
	got := perfQuery(t, d, ctx, `WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n<10) SELECT sum(n), count(*) FROM r`)
	if !reflect.DeepEqual(got, [][]any{{int64(55), int64(10)}}) {
		t.Errorf("recursive sum = %v", got)
	}
	// UNION (dedup) terminates on a cycle.
	got = perfQuery(t, d, ctx, `WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT (n%3)+1 FROM r) SELECT count(*) FROM r`)
	if !reflect.DeepEqual(got, [][]any{{int64(3)}}) {
		t.Errorf("recursive union cycle = %v", got)
	}
	// Alias-qualified reference and LIMIT on the outer query.
	got = perfQuery(t, d, ctx, `WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n<100) SELECT x.n FROM r AS x WHERE x.n > 97 LIMIT 2`)
	if !reflect.DeepEqual(got, [][]any{{int64(98)}, {int64(99)}}) {
		t.Errorf("recursive alias/limit = %v", got)
	}
	// ORDER BY / DISTINCT over a CTE go through the generic path.
	got = perfQuery(t, d, ctx, `WITH r(n) AS (SELECT 3 UNION ALL SELECT 1 UNION ALL SELECT 3) SELECT DISTINCT n FROM r ORDER BY n`)
	if !reflect.DeepEqual(got, [][]any{{int64(1)}, {int64(3)}}) {
		t.Errorf("cte distinct/order = %v", got)
	}
}

func TestPerfEquivFunctions(t *testing.T) {
	d, ctx := perfDB(t)
	cases := []struct {
		q    string
		want any
	}{
		{`SELECT upper('aBc')`, "ABC"},
		{`SELECT upper('ABC')`, "ABC"},
		{`SELECT lower('AbC')`, "abc"},
		{`SELECT length('héllo')`, int64(5)},
		{`SELECT length(x'0102')`, int64(2)},
		{`SELECT substr('héllo', 2, 3)`, "éll"},
		{`SELECT substr('hello', -2)`, "lo"},
		{`SELECT substr('hello', 2, -1)`, "h"},
		{`SELECT substr(x'010203', 2)`, []byte{2, 3}},
		{`SELECT abs(-3)`, int64(3)},
		{`SELECT abs(-3.5)`, 3.5},
		{`SELECT coalesce(NULL, NULL, 7)`, int64(7)},
		{`SELECT ifnull(NULL, 'x')`, "x"},
		{`SELECT nullif(1, 1.0)`, nil},
		{`SELECT typeof(1)`, "integer"},
		{`SELECT sign(-2)`, int64(-1)},
		{`SELECT upper(NULL)`, nil},
		{`SELECT substr('abc', NULL)`, nil},
	}
	for _, c := range cases {
		got := perfQuery(t, d, ctx, c.q)
		if len(got) != 1 || !reflect.DeepEqual(got[0][0], c.want) {
			t.Errorf("%s = %v, want %v", c.q, got, c.want)
		}
	}
	if _, err := d.Query(ctx, `SELECT upper('a', 'b')`); err == nil {
		t.Error("upper with 2 args: expected error")
	}
	if _, err := d.Query(ctx, `SELECT substr('a')`); err == nil {
		t.Error("substr with 1 arg: expected error")
	}
}

func TestPerfEquivCSVQuoting(t *testing.T) {
	fields := []string{"", "plain", "a,b", `say "hi"`, "line1\nline2", "cr\rhere", " leading", "\ttab", `\.`, " nbsp", "trailing "}
	var want bytes.Buffer
	w := csv.NewWriter(&want)
	for _, f := range fields {
		if err := w.Write([]string{f, "x"}); err != nil {
			t.Fatal(err)
		}
	}
	w.Flush()
	var got bytes.Buffer
	for _, f := range fields {
		got.Write(appendCSVField(nil, []byte(f)))
		got.WriteString(",x\n")
	}
	if got.String() != want.String() {
		t.Errorf("csv quoting mismatch:\ngot  %q\nwant %q", got.String(), want.String())
	}
}

func TestPerfEquivCSVImportExport(t *testing.T) {
	d, ctx := perfDB(t)
	perfExec(t, d, ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, v REAL)`)
	n, err := d.ImportCSV(ctx, strings.NewReader("id,name,v\n1,alpha,1.5\n2,,2\n3,gamma,\n"), "t")
	if err != nil || n != 3 {
		t.Fatalf("import = %d, %v", n, err)
	}
	got := perfQuery(t, d, ctx, `SELECT id, name, v FROM t ORDER BY id`)
	want := [][]any{{int64(1), "alpha", 1.5}, {int64(2), nil, float64(2)}, {int64(3), "gamma", nil}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("imported = %v, want %v", got, want)
	}
	// Malformed CSV inserts nothing (transaction rollback).
	if _, err := d.ImportCSV(ctx, strings.NewReader("id,name,v\n4,\"unterminated\n"), "t"); err == nil {
		t.Error("malformed csv: expected error")
	}
	got = perfQuery(t, d, ctx, `SELECT count(*) FROM t`)
	if !reflect.DeepEqual(got, [][]any{{int64(3)}}) {
		t.Errorf("after malformed import count = %v, want 3", got)
	}
	// Duplicate headers keep last-wins map semantics.
	perfExec(t, d, ctx, `CREATE TABLE u (a TEXT, b TEXT)`)
	if _, err := d.ImportCSV(ctx, strings.NewReader("a,a\nfirst,second\n"), "u"); err != nil {
		t.Fatal(err)
	}
	got = perfQuery(t, d, ctx, `SELECT a, b FROM u`)
	if !reflect.DeepEqual(got, [][]any{{"second", nil}}) {
		t.Errorf("duplicate header = %v", got)
	}
}

func TestPerfEquivParseScalar(t *testing.T) {
	cases := map[string]any{
		"42": int64(42), "-0": int64(0), "+7": int64(7), "1.5": 1.5,
		"1.": 1.0, ".5": 0.5, "1e3": 1000.0, "name123": "name123",
		"1e": "1e", " 1": " 1", "1 ": "1 ", "0x10": "0x10",
		"99999999999999999999": 1e20,
	}
	for in, want := range cases {
		if got := parseScalar(in); !reflect.DeepEqual(got, want) {
			t.Errorf("parseScalar(%q) = %#v, want %#v", in, got, want)
		}
	}
}

func TestPerfEquivUpdateScopeReuse(t *testing.T) {
	d, ctx := perfDB(t)
	perfExec(t, d, ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, grp INTEGER, v INTEGER)`)
	perfExec(t, d, ctx, `INSERT INTO t VALUES (1,1,10),(2,1,20),(3,2,30),(4,2,40)`)
	perfExec(t, d, ctx, `UPDATE t SET v = v + t.grp WHERE grp IN (SELECT grp FROM t WHERE id = 1)`)
	got := perfQuery(t, d, ctx, `SELECT id, v FROM t ORDER BY id`)
	want := [][]any{{int64(1), int64(11)}, {int64(2), int64(21)}, {int64(3), int64(30)}, {int64(4), int64(40)}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("update subquery = %v, want %v", got, want)
	}
	perfExec(t, d, ctx, `DELETE FROM t WHERE rowid IN (SELECT id FROM t WHERE v > 25)`)
	got = perfQuery(t, d, ctx, `SELECT id FROM t ORDER BY id`)
	if !reflect.DeepEqual(got, [][]any{{int64(1)}, {int64(2)}}) {
		t.Errorf("delete subquery = %v", got)
	}
}

func TestPerfEquivBranchKeys(t *testing.T) {
	// pkRowKey must keep the historical JSON key format.
	if k := pkRowKey([]string{"id"}, map[string]any{"id": "b"}); k != `["b"]` {
		t.Errorf("pkRowKey text = %s", k)
	}
	if k := pkRowKey([]string{"id"}, map[string]any{"id": int64(7)}); k != `[7]` {
		t.Errorf("pkRowKey int = %s", k)
	}
	if k := pkRowKey([]string{"id"}, map[string]any{"id": `a"<&`}); k != `["a\"\u003c\u0026"]` {
		t.Errorf("pkRowKey html escape = %s", k)
	}
	// sameValue preserves the old JSON-comparison equality.
	if !sameValue(int64(1), 1.0) {
		t.Error("1 should equal 1.0")
	}
	if sameValue(int64(0), negZero()) {
		t.Error("0 should not equal -0.0")
	}
	if !sameValue(nil, []byte(nil)) {
		t.Error("nil blob should equal NULL")
	}
	if !sameValue([]byte("hi"), "aGk=") {
		t.Error("blob should equal its base64 text (legacy JSON comparison)")
	}
	if sameValue(true, int64(1)) {
		t.Error("true should not equal 1")
	}
}

func negZero() float64 {
	f := 0.0
	return -f
}
