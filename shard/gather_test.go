package shard

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
)

// Gather equivalence: a query that falls back to gathering must return
// exactly what one database holding every row returns, across types,
// NULLs, blobs and unicode, and across the row counts where the old
// multi-row chunking changed shape (1000-row chunks, wide tables whose
// chunk exceeded the parameter limit).

func gatherRouter(t testing.TB, shards int, limit int) *Router {
	t.Helper()
	r, err := Open(context.Background(), Config{Shards: newLocals(t, shards), Buckets: 64, GatherLimit: limit})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func singleDB(t testing.TB, ddls ...string) *cqlite.DB {
	t.Helper()
	db, err := cqlite.Open(":memory:", cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	for _, ddl := range ddls {
		if _, err := db.Exec(context.Background(), ddl); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

// both runs sql on the router (asserting it gathers) and on the single
// database, and requires identical rows.
func both(t testing.TB, r *Router, single *cqlite.DB, sql string, args ...any) [][]any {
	t.Helper()
	plan, err := r.Explain(sql, args...)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(plan, "gather") {
		t.Fatalf("%s: plan %q, want gather", sql, plan)
	}
	got := q(t, r, sql, args...)
	rows, err := single.Query(context.Background(), sql, args...)
	want := rowsOf(t, rows, err)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s\ngather: %v\nsingle: %v", sql, got, want)
	}
	return got
}

func TestGatherTypesNullBlobUnicode(t *testing.T) {
	ctx := context.Background()
	ddl := `CREATE TABLE vals (id INTEGER PRIMARY KEY, i INTEGER, f REAL, s TEXT, b BLOB, anyv)`
	r := gatherRouter(t, 3, 0)
	if err := r.CreateTable(ctx, ddl, TableSpec{Key: "id"}); err != nil {
		t.Fatal(err)
	}
	single := singleDB(t, ddl)
	data := [][]any{
		{int64(1), int64(-9223372036854775808), 1.5, "héllo 🌍", []byte{0, 1, 255}, nil},
		{int64(2), nil, nil, nil, nil, int64(7)},
		{int64(3), int64(0), -0.25, "", []byte{}, "text in any"},
		{int64(4), int64(42), 1e300, "it's \"quoted\" \\ ; --", []byte("blob\x00bytes"), 2.5},
		{int64(5), nil, 3.0, "日本語テスト", nil, []byte{9, 9}},
	}
	for _, row := range data {
		mustExec(t, r, `INSERT INTO vals VALUES (?, ?, ?, ?, ?, ?)`, row...)
		if _, err := single.Exec(ctx, `INSERT INTO vals VALUES (?, ?, ?, ?, ?, ?)`, row...); err != nil {
			t.Fatal(err)
		}
	}
	// Subquery forces gather; order by id makes the comparison exact.
	both(t, r, single, `SELECT id, i, f, s, b, anyv, typeof(i), typeof(f), typeof(s), typeof(b), typeof(anyv)
		FROM vals WHERE id IN (SELECT id FROM vals) ORDER BY id`)
	both(t, r, single, `SELECT count(*), count(i), count(s), sum(i), avg(f) FROM vals WHERE id IN (SELECT id FROM vals)`)
	both(t, r, single, `SELECT id FROM vals WHERE s IN (SELECT s FROM vals WHERE s IS NOT NULL) ORDER BY id`)
}

func TestGatherEmptyAndBoundaries(t *testing.T) {
	ctx := context.Background()
	ddl := `CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER, label TEXT)`
	for _, n := range []int{0, 1, 999, 1000, 1001, 2500} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			r := gatherRouter(t, 3, 0)
			if err := r.CreateTable(ctx, ddl, TableSpec{Key: "id"}); err != nil {
				t.Fatal(err)
			}
			single := singleDB(t, ddl)
			for lo := 1; lo <= n; lo += 250 {
				var vals []string
				var args []any
				for i := lo; i < lo+250 && i <= n; i++ {
					vals = append(vals, "(?, ?, ?)")
					var label any = fmt.Sprint("item-", i)
					if i%7 == 0 {
						label = nil
					}
					args = append(args, int64(i), int64(i%5), label)
				}
				sql := `INSERT INTO items VALUES ` + strings.Join(vals, ", ")
				mustExec(t, r, sql, args...)
				if _, err := single.Exec(ctx, sql, args...); err != nil {
					t.Fatal(err)
				}
			}
			both(t, r, single, `SELECT grp, count(*), count(label), sum(id) FROM items
				WHERE id IN (SELECT id FROM items) GROUP BY grp ORDER BY grp`)
			both(t, r, single, `SELECT id, label FROM items WHERE id IN (SELECT id FROM items WHERE grp = 3) ORDER BY id`)
		})
	}
}

func TestGatherWideTable(t *testing.T) {
	// 40 columns: the old 1000-row chunk needed 40000 parameters, over
	// the scratch database's default limit, so wide gathers failed.
	ctx := context.Background()
	cols := []string{"id INTEGER PRIMARY KEY"}
	names := []string{"id"}
	for i := 0; i < 39; i++ {
		cols = append(cols, fmt.Sprintf("c%d TEXT", i))
		names = append(names, fmt.Sprintf("c%d", i))
	}
	ddl := `CREATE TABLE wide (` + strings.Join(cols, ", ") + `)`
	r := gatherRouter(t, 2, 0)
	if err := r.CreateTable(ctx, ddl, TableSpec{Key: "id"}); err != nil {
		t.Fatal(err)
	}
	single := singleDB(t, ddl)
	ph := "(" + strings.TrimSuffix(strings.Repeat("?, ", len(names)), ", ") + ")"
	for id := int64(1); id <= 30; id++ {
		row := []any{id}
		for i := 0; i < 39; i++ {
			row = append(row, fmt.Sprintf("v%d-%d", id, i))
		}
		mustExec(t, r, `INSERT INTO wide VALUES `+ph, row...)
		if _, err := single.Exec(ctx, `INSERT INTO wide VALUES `+ph, row...); err != nil {
			t.Fatal(err)
		}
	}
	both(t, r, single, `SELECT id, c0, c38 FROM wide WHERE id IN (SELECT id FROM wide WHERE c5 = 'v7-5') ORDER BY id`)
}

func TestGatherNoIntegerPKAndQuotedNames(t *testing.T) {
	ctx := context.Background()
	// No integer PK (text key, reference table) and a keyword table name
	// that must stay quoted in the scratch insert.
	ddls := []string{
		`CREATE TABLE "order" (k TEXT PRIMARY KEY, v INTEGER)`,
		`CREATE TABLE plain (k TEXT, v REAL)`,
	}
	r := gatherRouter(t, 3, 0)
	if err := r.CreateTable(ctx, ddls[0], TableSpec{Key: "k"}); err != nil {
		t.Fatal(err)
	}
	if err := r.CreateTable(ctx, ddls[1], TableSpec{Reference: true}); err != nil {
		t.Fatal(err)
	}
	single := singleDB(t, ddls...)
	for i := 0; i < 50; i++ {
		k := fmt.Sprintf("k%02d", i)
		mustExec(t, r, `INSERT INTO "order" VALUES (?, ?)`, k, int64(i))
		if _, err := single.Exec(ctx, `INSERT INTO "order" VALUES (?, ?)`, k, int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	mustExec(t, r, `INSERT INTO plain VALUES ('a', 1.5), ('b', NULL)`)
	if _, err := single.Exec(ctx, `INSERT INTO plain VALUES ('a', 1.5), ('b', NULL)`); err != nil {
		t.Fatal(err)
	}
	both(t, r, single, `SELECT k, v FROM "order" WHERE k IN (SELECT k FROM "order" WHERE v >= 48) ORDER BY k`)
	both(t, r, single, `SELECT count(*) FROM "order" o JOIN plain p ON p.k = 'a' WHERE o.v IN (SELECT v FROM "order")`)
}

func TestGatherLimitAndErrorLeaveNoPartialState(t *testing.T) {
	ctx := context.Background()
	ddl := `CREATE TABLE dup (id INTEGER PRIMARY KEY, v TEXT)`
	r := gatherRouter(t, 3, 10)
	if err := r.CreateTable(ctx, ddl, TableSpec{Key: "id"}); err != nil {
		t.Fatal(err)
	}
	for i := int64(1); i <= 20; i++ {
		mustExec(t, r, `INSERT INTO dup VALUES (?, ?)`, i, fmt.Sprint("v", i))
	}
	// Over the limit: error, and the router keeps working afterwards.
	if _, err := r.Query(ctx, `SELECT count(*) FROM dup WHERE id IN (SELECT id FROM dup)`); err == nil ||
		!strings.Contains(err.Error(), "GatherLimit") {
		t.Fatalf("over-limit gather: err = %v", err)
	}
	if got := q(t, r, `SELECT v FROM dup WHERE id = 3`); len(got) != 1 || got[0][0] != "v3" {
		t.Fatalf("after limit error: %v", got)
	}

	// Duplicate integer PK across shards (same id routed by v in a
	// second table): the scratch insert must fail the gather, not
	// silently drop or overwrite a row.
	ddl2 := `CREATE TABLE byv (id INTEGER PRIMARY KEY, v INTEGER)`
	r2 := gatherRouter(t, 3, 0)
	if err := r2.CreateTable(ctx, ddl2, TableSpec{Key: "v"}); err != nil {
		t.Fatal(err)
	}
	// Find two v values on different shards, insert the same id on both.
	first := int64(1)
	s0, err := r2.ShardFor("byv", first)
	if err != nil {
		t.Fatal(err)
	}
	second := int64(2)
	for {
		s, err := r2.ShardFor("byv", second)
		if err != nil {
			t.Fatal(err)
		}
		if s != s0 {
			break
		}
		second++
	}
	mustExec(t, r2, `INSERT INTO byv VALUES (1, ?)`, first)
	mustExec(t, r2, `INSERT INTO byv VALUES (1, ?)`, second)
	if _, err := r2.Query(ctx, `SELECT count(*) FROM byv WHERE v IN (SELECT v FROM byv)`); err == nil {
		t.Fatal("duplicate PK across shards: gather succeeded, want error")
	}
	// No partial state: both rows still readable through the router.
	if got := q(t, r2, `SELECT count(*) FROM byv`); len(got) != 1 || got[0][0] != int64(2) {
		t.Fatalf("after duplicate-PK gather error: %v", got)
	}
}

// A blob in a gathered result must not alias the shard's stored blob:
// mutating it cannot corrupt the shard (bulk transfer copies blobs even
// though it reuses text/scalar values).
func TestGatherBlobResultDoesNotAliasShard(t *testing.T) {
	ctx := context.Background()
	ddl := `CREATE TABLE blobs (id INTEGER PRIMARY KEY, b BLOB, s TEXT)`
	r := gatherRouter(t, 2, 0)
	if err := r.CreateTable(ctx, ddl, TableSpec{Key: "id"}); err != nil {
		t.Fatal(err)
	}
	mustExec(t, r, `INSERT INTO blobs VALUES (1, x'010203', 'a'), (2, x'0405', 'b')`)
	got := q(t, r, `SELECT b FROM blobs WHERE id IN (SELECT id FROM blobs) ORDER BY id`)
	got[0][0].([]byte)[0] = 99
	again := q(t, r, `SELECT b FROM blobs WHERE id = 1`)
	if b := again[0][0].([]byte); len(b) != 3 || b[0] != 1 {
		t.Fatalf("shard blob corrupted through gathered result: %v", b)
	}
}
