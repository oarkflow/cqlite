package cqlite

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"testing"
)

// Strings the parser hands out (identifiers and function names written with
// capital letters) end up in long-lived places: the function-name cache, the
// catalog. They must not point into the parser's reusable arena, which is
// zeroed and overwritten by the next statement. Before this was fixed, the
// first call of a built-in written in capitals could corrupt the cache and
// crash the process ("ran out of hash bits") once the arena was reused.
func TestParsedNamesSurviveArenaReuse(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := d.Exec(ctx, `CREATE TABLE Orders (Id INTEGER PRIMARY KEY, Total REAL, Note TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `INSERT INTO ORDERS VALUES (1, 10.5, 'x'), (2, 20, NULL)`); err != nil {
		t.Fatal(err)
	}
	// Many different capitalised built-ins, each seen for the first time while
	// other statements keep reusing and clearing the arena.
	funcs := []string{"COALESCE(NULL, 1)", "ABS(-2)", "UPPER('a')", "LOWER('A')", "LENGTH('abc')", "IFNULL(NULL, 3)",
		"ROUND(2.5)", "TYPEOF(1)", "SUBSTR('hello', 2, 3)", "REPLACE('aXb', 'X', '-')", "TRIM(' a ')", "MAX(1, 2)", "MIN(1, 2)",
		"NULLIF(1, 1)", "INSTR('abc', 'c')", "PRINTF('%d', 7)", "HEX('a')", "RANDOMBLOB(2)", "JSON_EXTRACT('{\"a\":1}', '$.a')"}
	for round := 0; round < 40; round++ {
		for _, f := range funcs {
			rows, err := d.Query(ctx, "SELECT "+f)
			if err != nil {
				t.Fatalf("SELECT %s: %v", f, err)
			}
			if _, ok := rows.Next(); !ok {
				t.Fatalf("SELECT %s returned no row", f)
			}
			// Churn the arena with statements of different shapes between calls.
			if _, err := d.Query(ctx, fmt.Sprintf("SELECT %s FROM ORDERS WHERE ID = %d", strings.Repeat("Id + ", round%5)+"Total", 1+round%2)); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Names written with capitals still resolve after all that.
	rows, err := d.Query(ctx, `SELECT Id, TOTAL FROM Orders ORDER BY ID`)
	if err != nil {
		t.Fatal(err)
	}
	r, ok := rows.Next()
	if !ok || r[0] != int64(1) || r[1] != 10.5 {
		t.Fatalf("first row = %v", r)
	}
	for _, name := range []string{"orders", "ORDERS", "Orders"} {
		if _, err := d.Query(ctx, "SELECT count(*) FROM "+name); err != nil {
			t.Fatalf("table %s: %v", name, err)
		}
	}
}

// An expression too large for the first arena slab still parses into one valid
// tree (ParseExpression retries with a bigger slab until it fits in one).
func TestParseExpressionLargerThanOneSlab(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	var terms []string
	for i := 0; i < 3000; i++ {
		terms = append(terms, fmt.Sprintf("a <> %d", i+10))
	}
	check := strings.Join(terms, " AND ")
	if _, err := d.Exec(ctx, `CREATE TABLE big (a INTEGER CHECK (`+check+`))`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `INSERT INTO big VALUES (1)`); err != nil {
		t.Fatalf("a value that satisfies a 3000-term CHECK: %v", err)
	}
	if _, err := d.Exec(ctx, `INSERT INTO big VALUES (2999)`); err == nil {
		t.Fatal("a value that violates the last term was accepted")
	}
}

// Names the parser lowercases (OLD, NEW, capitalised identifiers) are kept by the
// parsed tree of a reused trigger body. They must stay valid across garbage
// collections: when they were heap strings referenced only from the parser's
// arena, a collection could free them and OLD.id then read as NULL, writing
// change-log entries with every value NULL.
func TestTriggerOldNewSurviveGarbageCollection(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for _, q := range []string{
		`CREATE TABLE Items (Id INTEGER PRIMARY KEY, Label TEXT)`,
		`CREATE TABLE Audit (Op TEXT, OldId INTEGER, NewLabel TEXT, OldLabel TEXT)`,
		`CREATE TRIGGER Items_Upd AFTER UPDATE ON Items BEGIN INSERT INTO Audit VALUES ('update', OLD.Id, NEW.Label, OLD.Label); END`,
		`CREATE TRIGGER Items_Del AFTER DELETE ON Items BEGIN INSERT INTO Audit VALUES ('delete', OLD.Id, NULL, OLD.Label); END`,
	} {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 400; i++ {
		if _, err := d.Exec(ctx, `INSERT INTO Items VALUES (?, ?)`, i, fmt.Sprint("a", i)); err != nil {
			t.Fatal(err)
		}
		if _, err := d.Exec(ctx, `UPDATE Items SET Label = ? WHERE Id = ?`, fmt.Sprint("b", i), i); err != nil {
			t.Fatal(err)
		}
		if i%2 == 0 {
			if _, err := d.Exec(ctx, `DELETE FROM Items WHERE Id = ?`, i); err != nil {
				t.Fatal(err)
			}
		}
		if i%3 == 0 {
			runtime.GC() // collect while the pooled trigger bodies sit idle
		}
	}
	if n := count(t, d, ctx, `SELECT count(*) FROM Audit`); n != 600 {
		t.Fatalf("audit rows = %d, want 600", n)
	}
	if n := count(t, d, ctx, `SELECT count(*) FROM Audit WHERE OldId IS NULL OR OldLabel IS NULL AND Op = 'update'`); n != 0 {
		t.Fatalf("%d audit rows have NULL OLD values: OLD was lost after a collection", n)
	}
}
