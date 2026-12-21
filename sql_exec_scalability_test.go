package cqlite

import (
	"context"
	"testing"

	"github.com/oarkflow/cqlite/internal/sqlparser"
)

func TestFastJoinAggregateSelectAliasedAndReorderedOutputs(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, query := range []string{
		`CREATE TABLE dims (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE facts (id INTEGER PRIMARY KEY, dim_id INTEGER, amount REAL)`,
		`INSERT INTO dims VALUES (1, 'a'), (2, 'b')`,
		`INSERT INTO facts VALUES (1, 1, 1.5), (2, 1, 2.5), (3, 2, 8.0)`,
	} {
		if _, err := db.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	query := `SELECT SUM(f.amount) AS total, d.name AS label, COUNT(*), AVG(f.amount) AS average
		FROM facts f JOIN dims d ON d.id = f.dim_id GROUP BY d.name`
	stmt, err := sqlparser.ParseStatement(query)
	if err != nil {
		t.Fatal(err)
	}
	selectStmt, ok := stmt.(*sqlparser.SelectStmt)
	if !ok {
		t.Fatalf("parsed statement type %T", stmt)
	}
	state := db.snapshotForRead()
	state.ensureRuntime()
	fast, handled, err := fastJoinAggregateSelect(&state, selectStmt, nil)
	if err != nil || !handled {
		t.Fatalf("fast path handled=%v err=%v", handled, err)
	}
	if got, want := fast.Columns, []string{"total", "label", "expr", "average"}; len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] || got[3] != want[3] {
		t.Fatalf("fast columns = %v, want %v", got, want)
	}
	actual, err := db.Query(ctx, query)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string][]any{}
	for {
		row, ok := actual.Next()
		if !ok {
			break
		}
		got[row[1].(string)] = row
	}
	if len(got) != 2 {
		t.Fatalf("rows = %d, want 2", len(got))
	}
	if got["a"][0] != 4.0 || got["a"][2] != int64(2) || got["a"][3] != 2.0 {
		t.Fatalf("aggregate for a = %#v", got["a"])
	}
	if got["b"][0] != 8.0 || got["b"][2] != int64(1) || got["b"][3] != 8.0 {
		t.Fatalf("aggregate for b = %#v", got["b"])
	}
}

func TestJoinFilterPropagationNeverTruncatesLargeKeySets(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, query := range []string{
		`CREATE TABLE left_rows (id INTEGER PRIMARY KEY)`,
		`CREATE TABLE right_rows (id INTEGER PRIMARY KEY)`,
		`BEGIN`,
	} {
		if _, err := db.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	const count = 5000 // above the propagation cap; the filter must fall back whole
	for i := 1; i <= count; i++ {
		if _, err := db.Exec(ctx, `INSERT INTO left_rows VALUES (?)`, i); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `INSERT INTO right_rows VALUES (?)`, i); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(ctx, `COMMIT`); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(ctx, `SELECT l.id, r.id FROM left_rows l JOIN right_rows r ON l.id = r.id WHERE l.id > 0`)
	if err != nil {
		t.Fatal(err)
	}
	got := 0
	for {
		if _, ok := rows.Next(); !ok {
			break
		}
		got++
	}
	if got != count {
		t.Fatalf("join returned %d rows, want %d", got, count)
	}
}
