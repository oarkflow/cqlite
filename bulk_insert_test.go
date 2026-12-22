package cqlite

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"unsafe"

	"github.com/oarkflow/cqlite/internal/catalog"
)

func bulkRowsOf(t *testing.T, rows *Rows, err error) [][]any {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	var out [][]any
	for row, ok := rows.Next(); ok; row, ok = rows.Next() {
		out = append(out, append([]any(nil), row...))
	}
	return out
}

func bulkQuery(t *testing.T, db *DB, sql string, args ...any) [][]any {
	t.Helper()
	rows, err := db.Query(context.Background(), sql, args...)
	return bulkRowsOf(t, rows, err)
}

func bulkOpen(t *testing.T, ddls ...string) *DB {
	t.Helper()
	db, err := Open(":memory:", Options{})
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

// coerceBulk must store exactly what coerce stores, with the same errors;
// only the retention copy differs (slab vs per-value clone).
func TestCoerceBulkMatchesCoerce(t *testing.T) {
	cols := []catalog.Column{
		{Name: "i", Type: catalog.Integer, DeclType: "INTEGER"},
		{Name: "r", Type: catalog.Real, DeclType: "REAL"},
		{Name: "s", Type: catalog.Text, DeclType: "TEXT"},
		{Name: "b", Type: catalog.Blob, DeclType: "BLOB"},
		{Name: "n", Type: catalog.Numeric, DeclType: "NUMERIC"},
		{Name: "a", Type: catalog.Any, DeclType: ""},
		{Name: "j", Type: catalog.JSON, DeclType: "JSON"},
		{Name: "u", Type: catalog.Text, DeclType: "UUID"},
		{Name: "d", Type: catalog.Text, DeclType: "DATE"},
		{Name: "nn", Type: catalog.Text, DeclType: "TEXT", NotNull: true},
		{Name: "pk", Type: catalog.Integer, DeclType: "INTEGER", NotNull: true, PrimaryKey: true},
	}
	vals := []any{
		nil, int64(-5), int64(0), int(7), 1.5, 3.0, true, false,
		"hello", "", "42", "4.5", "2024-01-02", "not-a-date",
		"550e8400-e29b-41d4-a716-446655440000", "nope",
		`{"a":1}`, `[1,2]`, "{bad", []byte{0, 1, 255}, []byte{},
		[]byte("text"), []byte(nil), float32(2.5), int32(9),
	}
	for _, owned := range []bool{false, true} {
		for _, strict := range []bool{false, true} {
			for _, col := range cols {
				for _, v := range vals {
					want, wantErr := coerce(col, v, strict)
					slab := newByteSlab(64)
					got, gotErr := coerceBulk(col, v, strict, slab, owned)
					if (wantErr == nil) != (gotErr == nil) {
						t.Errorf("strict=%v col=%s v=%#v: coerce err=%v bulk err=%v", strict, col.Name, v, wantErr, gotErr)
						continue
					}
					if wantErr != nil {
						if wantErr.Error() != gotErr.Error() {
							t.Errorf("strict=%v col=%s v=%#v: errors %q vs %q", strict, col.Name, v, wantErr, gotErr)
						}
						continue
					}
					if !reflect.DeepEqual(want, got) {
						t.Errorf("owned=%v strict=%v col=%s v=%#v: coerce %#v bulk %#v", owned, strict, col.Name, v, want, got)
					}
				}
			}
		}
	}
}

// Bulk results must be identical to per-row INSERT, across types, NULLs,
// blobs and unicode, on the DB, Tx and ScratchDB entry points.
func TestBulkInsertEquivalence(t *testing.T) {
	ctx := context.Background()
	ddl := `CREATE TABLE vals (id INTEGER PRIMARY KEY, i INTEGER, f REAL, s TEXT, b BLOB, anyv)`
	flat := []any{
		int64(1), int64(-9223372036854775808), 1.5, "héllo 🌍", []byte{0, 1, 255}, nil,
		int64(2), nil, nil, nil, nil, int64(7),
		int64(3), int64(0), -0.25, "", []byte{}, "text in any",
		int64(4), int64(42), 1e300, "it's \"quoted\" \\ ; --", []byte("blob\x00bytes"), 2.5,
		int64(5), nil, 3.0, "日本語テスト", nil, []byte{9, 9},
		nil, int64(9), 0.5, "auto rowid", []byte{1}, nil,
	}
	want := bulkQuery(t, func() *DB {
		db := bulkOpen(t, ddl)
		for r := 0; r < len(flat)/6; r++ {
			if _, err := db.Exec(ctx, `INSERT INTO vals VALUES (?, ?, ?, ?, ?, ?)`, flat[r*6:(r+1)*6]...); err != nil {
				t.Fatal(err)
			}
		}
		return db
	}(), `SELECT id, i, f, s, b, anyv, typeof(i), typeof(f), typeof(s), typeof(b), typeof(anyv) FROM vals ORDER BY id`)

	db := bulkOpen(t, ddl)
	res, err := db.BulkInsert(ctx, "vals", flat, 6)
	if err != nil {
		t.Fatal(err)
	}
	if res.RowsAffected != 6 {
		t.Fatalf("RowsAffected = %d", res.RowsAffected)
	}
	if got := bulkQuery(t, db, `SELECT id, i, f, s, b, anyv, typeof(i), typeof(f), typeof(s), typeof(b), typeof(anyv) FROM vals ORDER BY id`); !reflect.DeepEqual(got, want) {
		t.Fatalf("DB bulk:\n got %v\nwant %v", got, want)
	}

	txDB := bulkOpen(t, ddl)
	tx, err := txDB.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.BulkInsert(ctx, "vals", flat, 6); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(ctx, `SELECT id, i, f, s, b, anyv, typeof(i), typeof(f), typeof(s), typeof(b), typeof(anyv) FROM vals ORDER BY id`)
	if got := bulkRowsOf(t, rows, err); !reflect.DeepEqual(got, want) {
		t.Fatalf("Tx bulk:\n got %v\nwant %v", got, want)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := bulkQuery(t, txDB, `SELECT count(*) FROM vals`); got[0][0] != int64(6) {
		t.Fatalf("after commit count = %v", got)
	}

	scratch := NewScratchDB()
	defer scratch.Close()
	if _, err := scratch.Exec(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	if _, err := scratch.BulkInsert(ctx, "vals", flat, 6); err != nil {
		t.Fatal(err)
	}
	srows, err := scratch.Query(ctx, `SELECT id, i, f, s, b, anyv, typeof(i), typeof(f), typeof(s), typeof(b), typeof(anyv) FROM vals ORDER BY id`)
	if got := bulkRowsOf(t, srows, err); !reflect.DeepEqual(got, want) {
		t.Fatalf("Scratch bulk:\n got %v\nwant %v", got, want)
	}
}

func TestBulkInsertWideAndEmpty(t *testing.T) {
	ctx := context.Background()
	cols := []string{"id INTEGER PRIMARY KEY"}
	for i := 0; i < 45; i++ {
		cols = append(cols, fmt.Sprintf("c%d TEXT", i))
	}
	ddl := `CREATE TABLE wide (` + strings.Join(cols, ", ") + `)`
	db := bulkOpen(t, ddl)
	// Empty bulk is a no-op, even with a zero-length flat.
	if res, err := db.BulkInsert(ctx, "wide", nil, 46); err != nil || res.RowsAffected != 0 {
		t.Fatalf("empty bulk: %v %v", res, err)
	}
	var flat []any
	for id := int64(1); id <= 40; id++ {
		flat = append(flat, id)
		for i := 0; i < 45; i++ {
			if (id+int64(i))%7 == 0 {
				flat = append(flat, nil)
			} else {
				flat = append(flat, fmt.Sprintf("v%d-%d", id, i))
			}
		}
	}
	if _, err := db.BulkInsert(ctx, "wide", flat, 46); err != nil {
		t.Fatal(err)
	}
	got := bulkQuery(t, db, `SELECT id, c0, c44 FROM wide WHERE id IN (1, 40) ORDER BY id`)
	want := [][]any{{int64(1), "v1-0", "v1-44"}, {int64(40), "v40-0", nil}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("wide: got %v want %v", got, want)
	}
	// Width errors.
	if _, err := db.BulkInsert(ctx, "wide", flat, 45); err == nil {
		t.Fatal("wrong width accepted")
	}
	if _, err := db.BulkInsert(ctx, "wide", flat[:47], 46); err == nil {
		t.Fatal("ragged flat accepted")
	}
	if _, err := db.BulkInsert(ctx, "nope", flat, 46); err == nil {
		t.Fatal("missing table accepted")
	}
}

// Mutating the caller's flat slice, []byte values, or the backing bytes
// of an unsafe string after the call must not corrupt stored rows.
func TestBulkInsertMutationAfterBind(t *testing.T) {
	ctx := context.Background()
	db := bulkOpen(t, `CREATE TABLE m (id INTEGER PRIMARY KEY, s TEXT, b BLOB)`)
	blob := []byte{1, 2, 3}
	buf := []byte("mutable-text")
	alias := unsafe.String(&buf[0], len(buf))
	flat := []any{int64(1), alias, blob, int64(2), "plain", []byte{9}}
	if _, err := db.BulkInsert(ctx, "m", flat, 3); err != nil {
		t.Fatal(err)
	}
	blob[0] = 99
	copy(buf, "MUTATED!!!!!")
	flat[1] = "replaced"
	flat[4] = "replaced"
	got := bulkQuery(t, db, `SELECT s, b FROM m ORDER BY id`)
	want := [][]any{{"mutable-text", []byte{1, 2, 3}}, {"plain", []byte{9}}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("mutation leaked into stored rows: got %v want %v", got, want)
	}
}

// An error anywhere in the batch stores nothing, and a Tx stays usable.
func TestBulkInsertAtomicOnError(t *testing.T) {
	ctx := context.Background()
	db := bulkOpen(t, `CREATE TABLE a (id INTEGER PRIMARY KEY, s TEXT NOT NULL)`)
	if _, err := db.Exec(ctx, `INSERT INTO a VALUES (1, 'keep')`); err != nil {
		t.Fatal(err)
	}
	// Duplicate PK on the last row, duplicate within the batch, NOT NULL.
	for _, flat := range [][]any{
		{int64(2), "x", int64(3), "y", int64(1), "dup-existing"},
		{int64(2), "x", int64(2), "dup-batch"},
		{int64(2), "x", int64(3), nil},
	} {
		if _, err := db.BulkInsert(ctx, "a", flat, 2); err == nil {
			t.Fatalf("bulk %v succeeded, want error", flat)
		}
		if got := bulkQuery(t, db, `SELECT id, s FROM a`); !reflect.DeepEqual(got, [][]any{{int64(1), "keep"}}) {
			t.Fatalf("partial bulk stored: %v", got)
		}
	}
	tx, err := db.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.BulkInsert(ctx, "a", []any{int64(2), "x", int64(2), "dup"}, 2); err == nil {
		t.Fatal("tx dup bulk succeeded")
	}
	if _, err := tx.BulkInsert(ctx, "a", []any{int64(2), "x", int64(3), "y"}, 2); err != nil {
		t.Fatalf("tx bulk after error: %v", err)
	}
	rows, err := tx.Query(ctx, `SELECT count(*) FROM a`)
	if got := bulkRowsOf(t, rows, err); got[0][0] != int64(3) {
		t.Fatalf("tx count = %v", got)
	}
}

// Tables the slab path cannot cover fall back with identical results and
// atomicity: unique text PK, CHECK, generated column, trigger effects.
func TestBulkInsertFallbackTables(t *testing.T) {
	ctx := context.Background()
	db := bulkOpen(t,
		`CREATE TABLE u (k TEXT PRIMARY KEY, v INTEGER)`,
		`CREATE TABLE c (id INTEGER PRIMARY KEY, v INTEGER CHECK (v > 0))`,
		`CREATE TABLE g (id INTEGER PRIMARY KEY, v INTEGER, d INTEGER GENERATED ALWAYS AS (v * 2) STORED)`,
		`CREATE TABLE log (id INTEGER PRIMARY KEY, note TEXT)`,
		`CREATE TABLE src (id INTEGER PRIMARY KEY, v TEXT)`,
		`CREATE TRIGGER trg AFTER INSERT ON src BEGIN INSERT INTO log VALUES (NEW.id, NEW.v); END`,
	)
	if _, err := db.BulkInsert(ctx, "u", []any{"a", int64(1), "b", int64(2)}, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := db.BulkInsert(ctx, "u", []any{"c", int64(3), "a", int64(4)}, 2); err == nil {
		t.Fatal("unique fallback dup accepted")
	}
	if got := bulkQuery(t, db, `SELECT k FROM u ORDER BY k`); !reflect.DeepEqual(got, [][]any{{"a"}, {"b"}}) {
		t.Fatalf("unique fallback partial: %v", got)
	}
	if _, err := db.BulkInsert(ctx, "c", []any{int64(1), int64(5), int64(2), int64(-1)}, 2); err == nil {
		t.Fatal("check fallback violation accepted")
	}
	if got := bulkQuery(t, db, `SELECT count(*) FROM c`); got[0][0] != int64(0) {
		t.Fatalf("check fallback partial: %v", got)
	}
	if _, err := db.BulkInsert(ctx, "g", []any{int64(1), int64(21), int64(0)}, 3); err != nil {
		t.Fatal(err)
	}
	if got := bulkQuery(t, db, `SELECT d FROM g`); got[0][0] != int64(42) {
		t.Fatalf("generated = %v", got)
	}
	if _, err := db.BulkInsert(ctx, "src", []any{int64(1), "x", int64(2), "y"}, 2); err != nil {
		t.Fatal(err)
	}
	if got := bulkQuery(t, db, `SELECT id, note FROM log ORDER BY id`); !reflect.DeepEqual(got, [][]any{{int64(1), "x"}, {int64(2), "y"}}) {
		t.Fatalf("trigger log = %v", got)
	}
	// Trigger side effects roll back with a failing batch.
	if _, err := db.BulkInsert(ctx, "src", []any{int64(3), "z", int64(1), "dup"}, 2); err == nil {
		t.Fatal("trigger dup accepted")
	}
	if got := bulkQuery(t, db, `SELECT count(*) FROM log`); got[0][0] != int64(2) {
		t.Fatalf("trigger side effect leaked: %v", got)
	}
}

// Bulk rows survive close/reopen through the WAL, in both the pending
// batch encoding (bulk-only tx) and the op log (bulk mixed with other
// statements, and bulk after a query made the runtime live).
func TestBulkInsertPersistence(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "bulk.db")
	open := func() *DB {
		db, err := Open(path, Options{})
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	db := open()
	if _, err := db.Exec(ctx, `CREATE TABLE p (id INTEGER PRIMARY KEY, s TEXT, b BLOB)`); err != nil {
		t.Fatal(err)
	}
	var flat []any
	for i := int64(1); i <= 500; i++ {
		flat = append(flat, i, fmt.Sprint("s", i), []byte{byte(i)})
	}
	if _, err := db.BulkInsert(ctx, "p", flat, 3); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO p VALUES (1000, 'op', x'01')`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.BulkInsert(ctx, "p", []any{int64(1001), "mixed", []byte{2}}, 3); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	tx, err = db.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(ctx, `SELECT count(*) FROM p`) // runtime live now
	bulkRowsOf(t, rows, err)
	if _, err := tx.BulkInsert(ctx, "p", []any{int64(1002), "live", []byte{3}}, 3); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	defer db.Close()
	got := bulkQuery(t, db, `SELECT count(*), sum(id) FROM p`)
	if got[0][0] != int64(503) {
		t.Fatalf("reopened count = %v", got)
	}
	got = bulkQuery(t, db, `SELECT s, b FROM p WHERE id IN (500, 1000, 1001, 1002) ORDER BY id`)
	want := [][]any{{"s500", []byte{244}}, {"op", []byte{1}}, {"mixed", []byte{2}}, {"live", []byte{3}}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("reopened rows: got %v want %v", got, want)
	}
}

func TestScratchDBLifecycle(t *testing.T) {
	ctx := context.Background()
	s := NewScratchDB()
	if _, err := s.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BulkInsert(ctx, "t", []any{int64(1), "a", int64(2), "b"}, 2); err != nil {
		t.Fatal(err)
	}
	rows, err := s.Query(ctx, `SELECT v FROM t WHERE id IN (SELECT id FROM t) ORDER BY id`)
	got := bulkRowsOf(t, rows, err)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, [][]any{{"a"}, {"b"}}) {
		t.Fatalf("scratch rows after close: %v", got)
	}
	if _, err := s.Query(ctx, `SELECT * FROM t`); err == nil {
		t.Fatal("query after close accepted")
	}
	if _, err := s.BulkInsert(ctx, "t", []any{int64(3), "c"}, 2); err == nil {
		t.Fatal("bulk after close accepted")
	}
}

// A 10k-row bulk insert into a scratch table is a handful of allocations,
// not a few per row.
func TestBulkInsertAllocs(t *testing.T) {
	ctx := context.Background()
	const n = 10000
	flat := make([]any, 0, n*3)
	for i := 0; i < n; i++ {
		flat = append(flat, int64(i+1), fmt.Sprint("name-", i), "eu")
	}
	run := func(owned bool) float64 {
		return testing.AllocsPerRun(3, func() {
			s := NewScratchDB()
			defer s.Close()
			if _, err := s.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, region TEXT)`); err != nil {
				t.Fatal(err)
			}
			var err error
			if owned {
				_, err = s.BulkInsertOwned(ctx, "t", flat, 3)
			} else {
				_, err = s.BulkInsert(ctx, "t", flat, 3)
			}
			if err != nil {
				t.Fatal(err)
			}
		})
	}
	// Ownership transfer reuses the interface values as passed: a
	// handful of allocations for the whole batch. The copying form
	// additionally boxes each retained text value once (the []any row
	// storage holds a header per value), still far below per-row Exec.
	owned := run(true)
	t.Logf("scratch create+bulk-owned %d rows: %.0f allocs", n, owned)
	if owned > 400 {
		t.Fatalf("bulk-owned allocs = %.0f for %d rows, want a handful", owned, n)
	}
	safe := run(false)
	t.Logf("scratch create+bulk %d rows: %.0f allocs", n, safe)
	if safe > float64(2*n+400) {
		t.Fatalf("bulk allocs = %.0f for %d rows, want at most one box per text value", safe, n)
	}
}

// Non-integer values in an INTEGER PRIMARY KEY are stored as given with a
// separately assigned rowid, and duplicates are judged by value.
func TestBulkInsertNonIntegerPK(t *testing.T) {
	ctx := context.Background()
	db := bulkOpen(t, `CREATE TABLE np (id INTEGER PRIMARY KEY, v TEXT)`)
	if _, err := db.BulkInsert(ctx, "np", []any{1.5, "a", "abc", "b", int64(7), "c"}, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := db.BulkInsert(ctx, "np", []any{1.5, "dup"}, 2); err == nil {
		t.Fatal("duplicate non-integer PK accepted")
	}
	if _, err := db.BulkInsert(ctx, "np", []any{"x", "a", "x", "dup-in-batch"}, 2); err == nil {
		t.Fatal("in-batch duplicate non-integer PK accepted")
	}
	got := bulkQuery(t, db, `SELECT id, v FROM np ORDER BY v`)
	want := [][]any{{1.5, "a"}, {"abc", "b"}, {int64(7), "c"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("non-integer PK rows: got %v want %v", got, want)
	}
}
