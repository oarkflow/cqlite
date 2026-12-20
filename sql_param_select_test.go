package cqlite

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// Positional parameters in the select list must bind identically for every
// row and must precede WHERE parameters.
func TestSelectListParamsAcrossRows(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for _, q := range []string{
		`CREATE TABLE p (id INTEGER PRIMARY KEY, e TEXT)`,
		`INSERT INTO p VALUES (1,'a'),(2,'b'),(3,'c')`,
	} {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := d.Query(ctx, `SELECT id, upper(?) FROM p WHERE id >= ? ORDER BY id`, "x", int64(2))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		got = append(got, r[1].(string))
	}
	if len(got) != 2 || got[0] != "X" || got[1] != "X" {
		t.Fatalf("got %v", got)
	}
}

// RETURNING must report the updated row when ON CONFLICT DO UPDATE fires.
func TestUpsertReturningOnUpdate(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := d.Exec(ctx, `CREATE TABLE c (name TEXT PRIMARY KEY, n INTEGER)`); err != nil {
		t.Fatal(err)
	}
	for want := int64(1); want <= 3; want++ {
		rows, err := d.Query(ctx, `INSERT INTO c VALUES ('v',1) ON CONFLICT(name) DO UPDATE SET n = n + 1 RETURNING n`)
		if err != nil {
			t.Fatal(err)
		}
		r, ok := rows.Next()
		if !ok || r[0] != want {
			t.Fatalf("iteration %d: got %v ok=%v", want, r, ok)
		}
	}
}

// Scalar functions wrapping aggregates must see the aggregated value.
func TestScalarFuncOverAggregate(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for _, q := range []string{
		`CREATE TABLE b (id INTEGER PRIMARY KEY, a INTEGER, price REAL)`,
		`INSERT INTO b VALUES (1,1,9.99),(2,1,7.5),(3,2,8.25)`,
	} {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := d.Query(ctx, `SELECT a, round(avg(price),2), coalesce(sum(price),0) FROM b GROUP BY a ORDER BY a`)
	if err != nil {
		t.Fatal(err)
	}
	r, _ := rows.Next()
	if r[1] != 8.75 || r[2].(float64) < 17.48 || r[2].(float64) > 17.50 {
		t.Fatalf("group 1: %v", r)
	}
	r, _ = rows.Next()
	if r[1] != 8.25 {
		t.Fatalf("group 2: %v", r)
	}
}

func TestGeoDistanceUnits(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	// Kathmandu -> Pokhara.
	rows, err := d.Query(ctx, `SELECT geo_distance(27.7048,85.3076,28.2096,83.9856),
		geo_distance(27.7048,85.3076,28.2096,83.9856,'km'),
		geo_distance(27.7048,85.3076,28.2096,83.9856,'MI'),
		geo_distance(27.7048,85.3076,28.2096,83.9856,'yd'),
		geo_distance(27.7048,85.3076,28.2096,83.9856,'y'),
		geo_distance(27.7048,85.3076,28.2096,83.9856,'ft')`)
	if err != nil {
		t.Fatal(err)
	}
	r, _ := rows.Next()
	m := r[0].(float64)
	want := []float64{m, m / 1000, m / 1609.344, m / 0.9144, m / 0.9144, m / 0.3048}
	for i, w := range want {
		if got := r[i].(float64); got < w*0.9999 || got > w*1.0001 {
			t.Fatalf("col %d = %v, want %v", i, got, w)
		}
	}
	if _, err := d.Query(ctx, `SELECT geo_distance(0,0,1,1,'parsec')`); err == nil {
		t.Fatal("expected error for unknown unit")
	}
}

func TestDistanceLiteralsAndStrings(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	// Kathmandu -> Pokhara is ~141.5 km.
	const g = `geo_distance(27.7048,85.3076,28.2096,83.9856)`
	rows, err := d.Query(ctx, `SELECT 1km, 2.5mi, 100yd, 3ft, 1 IN (1,2), 5m,
		`+g+` < 150km, `+g+` < 100km, `+g+` < '150km', `+g+` > '100 km', '90mi' > `+g+`, `+g+` < 100mi`)
	if err != nil {
		t.Fatal(err)
	}
	r, _ := rows.Next()
	want := []any{1000.0, 2.5 * 1609.344, 91.44, 0.9144, int64(1), 5.0, int64(1), int64(0), int64(1), int64(1), int64(1), int64(0)}
	for i, w := range want {
		if i == 11 {
			continue
		}
		if f, ok := w.(float64); ok {
			if got, _ := r[i].(float64); got < f*0.999999 || got > f*1.000001 {
				t.Fatalf("col %d = %v, want %v", i, r[i], w)
			}
			continue
		}
		if r[i] != w {
			t.Fatalf("col %d = %v (%T), want %v", i, r[i], r[i], w)
		}
	}
	// Units still work after a number with whitespace and as identifiers.
	if _, err := d.Exec(ctx, `CREATE TABLE t (km INTEGER, id INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `INSERT INTO t VALUES (7, 1)`); err != nil {
		t.Fatal(err)
	}
	rows, err = d.Query(ctx, `SELECT km, 1 AS m FROM t WHERE km = 7`)
	if err != nil {
		t.Fatal(err)
	}
	if r, _ := rows.Next(); r[0] != int64(7) || r[1] != int64(1) {
		t.Fatalf("plain identifiers broken: %v", r)
	}
}

// An explicit NULL for an INTEGER PRIMARY KEY auto-assigns the rowid.
func TestNullIntegerPrimaryKeyAutoAssigns(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := d.Exec(ctx, `CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`INSERT INTO a VALUES (NULL,'x')`, `INSERT INTO a VALUES (NULL,'y')`} {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	if _, err := d.Exec(ctx, `INSERT INTO a VALUES (?, 'z')`, nil); err != nil {
		t.Fatal(err)
	}
	rows, _ := d.Query(ctx, `SELECT group_concat(id) FROM (SELECT id FROM a ORDER BY id)`)
	if r, _ := rows.Next(); r[0] != "1,2,3" {
		t.Fatalf("ids = %v", r)
	}
	if _, err := d.Exec(ctx, `INSERT INTO a VALUES (NULL, NULL)`); err == nil {
		t.Fatal("NOT NULL on other columns must still be enforced")
	}
}

// Rows with rowid 123 (and every 256th after) have a key whose first byte is
// '{'; they must survive a checkpoint and reopen.
func TestRowsSurviveCheckpointPastRowid123(t *testing.T) {
	ctx := context.Background()
	path := t.TempDir() + "/rows"
	d, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 700; i++ {
		if _, err := d.Exec(ctx, `INSERT INTO a VALUES (?, 'v')`, int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d, err = Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	rows, err := d.Query(ctx, `SELECT count(*), max(id) FROM a`)
	if err != nil {
		t.Fatal(err)
	}
	if r, _ := rows.Next(); r[0] != int64(700) || r[1] != int64(700) {
		t.Fatalf("after reopen: %v", r)
	}
}

// AND/OR short-circuit must keep positional placeholders aligned and keep
// three-valued logic intact.
func TestShortCircuitKeepsParamsAligned(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for _, q := range []string{
		`CREATE TABLE s (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, c INTEGER)`,
		`INSERT INTO s VALUES (1,0,5,7),(2,1,5,0),(3,1,6,7),(4,NULL,5,7),(5,NULL,0,0)`,
	} {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	ids := func(q string, args ...any) string {
		t.Helper()
		rows, err := d.Query(ctx, q+` ORDER BY id`, args...)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		var out []string
		for r, ok := rows.Next(); ok; r, ok = rows.Next() {
			out = append(out, fmt.Sprint(r[0]))
		}
		return strings.Join(out, ",")
	}
	// Row 1 skips "b = ?" (a=0) so "c = ?" must still read the 2nd argument.
	if got := ids(`SELECT id FROM s WHERE (a = 1 AND b = ?) OR c = ?`, int64(5), int64(7)); got != "1,2,3,4" {
		t.Errorf("(a AND b=?) OR c=? => %q", got)
	}
	// a=1 rows are 2 (c=0 matches) and 3 (b=6 matches); id < 3 keeps row 2.
	if got := ids(`SELECT id FROM s WHERE a = 1 AND (b = ? OR c = ?) AND id < ?`, int64(6), int64(0), int64(3)); got != "2" {
		t.Errorf("a=1 AND (b=? OR c=?) AND id<? => %q", got)
	}
	// NULL does not short-circuit: NULL AND false = false, NULL OR true = true.
	if got := ids(`SELECT id FROM s WHERE NOT (a = 1 AND b = 0)`); got != "1,2,3,4" {
		t.Errorf("NOT (NULL-able AND) => %q", got)
	}
	if got := ids(`SELECT id FROM s WHERE a = 1 OR b = 5`); got != "1,2,3,4" {
		t.Errorf("OR with NULL left => %q", got)
	}
	// Named parameters are unaffected.
	if got := ids(`SELECT id FROM s WHERE (a = 1 AND b = :b) OR c = :c`, Named("b", int64(5)), Named("c", int64(7))); got != "1,2,3,4" {
		t.Errorf("named params => %q", got)
	}
}

// Positional placeholders are numbered by their position in the statement
// text, wherever they appear: CTEs, derived tables, IN/EXISTS subqueries,
// select lists, UPDATE/DELETE with subqueries.
func TestPositionalParamsByTextualOrdinal(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for _, q := range []string{
		`CREATE TABLE s (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)`,
		`INSERT INTO s VALUES (1,10,1),(2,20,2),(3,30,3),(4,40,4)`,
	} {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	list := func(q string, args ...any) string {
		t.Helper()
		rows, err := d.Query(ctx, q, args...)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		var out []string
		for r, ok := rows.Next(); ok; r, ok = rows.Next() {
			out = append(out, fmt.Sprint(r...))
		}
		return strings.Join(out, ",")
	}
	cases := []struct {
		name, q string
		args    []any
		want    string
	}{
		{"cte then outer", `WITH c AS (SELECT id, a FROM s WHERE a >= ?) SELECT id FROM c WHERE a < ? ORDER BY id`, []any{int64(20), int64(40)}, "2,3"},
		{"derived table", `SELECT id FROM (SELECT id, a FROM s WHERE a > ?) WHERE id < ? ORDER BY id`, []any{int64(10), int64(4)}, "2,3"},
		{"derived with alias", `SELECT x.id FROM (SELECT id FROM s WHERE a > ?) AS x ORDER BY x.id`, []any{int64(25)}, "3,4"},
		{"aggregate over derived", `SELECT count(*) FROM (SELECT id FROM s WHERE a = ?)`, []any{int64(20)}, "1"},
		{"IN subquery", `SELECT id FROM s WHERE a > ? AND id IN (SELECT id FROM s WHERE b < ?) ORDER BY id`, []any{int64(10), int64(4)}, "2,3"},
		{"EXISTS subquery", `SELECT id FROM s WHERE EXISTS (SELECT 1 FROM s t WHERE t.a = ?) AND id = ?`, []any{int64(30), int64(1)}, "1"},
		{"select list then where", `SELECT id, ? FROM s WHERE a >= ? ORDER BY id`, []any{"k", int64(30)}, "3k,4k"},
		{"between", `SELECT id FROM s WHERE a BETWEEN ? AND ? ORDER BY id`, []any{int64(20), int64(30)}, "2,3"},
		{"limit offset", `SELECT id FROM s WHERE a > ? ORDER BY id LIMIT ? OFFSET ?`, []any{int64(10), int64(2), int64(1)}, "3,4"},
		{"named and positional", `SELECT id FROM s WHERE a > ? AND b < :b ORDER BY id`, []any{int64(10), Named("b", int64(4))}, "2,3"},
	}
	for _, c := range cases {
		if got := list(c.q, c.args...); got != c.want {
			t.Errorf("%s: got %q want %q", c.name, got, c.want)
		}
	}
	// UPDATE / DELETE with subqueries.
	if _, err := d.Exec(ctx, `UPDATE s SET b = ? WHERE id IN (SELECT id FROM s WHERE a >= ?)`, int64(99), int64(30)); err != nil {
		t.Fatal(err)
	}
	if got := list(`SELECT id FROM s WHERE b = ? ORDER BY id`, int64(99)); got != "3,4" {
		t.Errorf("update with subquery: %q", got)
	}
	if _, err := d.Exec(ctx, `DELETE FROM s WHERE id IN (SELECT id FROM s WHERE a = ?) AND b <> ?`, int64(10), int64(99)); err != nil {
		t.Fatal(err)
	}
	if got := list(`SELECT count(*) FROM s`); got != "3" {
		t.Errorf("delete with subquery: %q", got)
	}
}

// WITHOUT ROWID tables have no rowid alias: a NULL primary key is an error.
func TestWithoutRowIDRejectsNullPrimaryKey(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := d.Exec(ctx, `CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT) WITHOUT ROWID`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `INSERT INTO a VALUES (NULL, 'x')`); err == nil {
		t.Fatal("NULL primary key accepted in a WITHOUT ROWID table")
	}
	if _, err := d.Exec(ctx, `INSERT INTO a VALUES (1, 'x')`); err != nil {
		t.Fatalf("explicit key rejected: %v", err)
	}
}

// Closing a database releases its in-memory GeoJSON/vector/geo indexes.
func TestCloseReleasesExtensionIndexes(t *testing.T) {
	d, ctx := geoDB(t)
	if _, err := d.ImportGeoJSON(ctx, strings.NewReader(sampleFC), GeoJSONImportOptions{Table: "r"}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.BuildGeoJSONIndex(ctx, "i", "r", "geom"); err != nil {
		t.Fatal(err)
	}
	if _, ok := extIndexes.Load(d); !ok {
		t.Fatal("index set not registered")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := extIndexes.Load(d); ok {
		t.Fatal("index set leaked after Close")
	}
}
