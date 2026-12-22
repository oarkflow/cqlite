package cqlite

import (
	"context"
	"strings"
	"testing"
)

// UNIQUE must be enforced whether or not the table carries triggers:
// trigger-armed tables take the row-by-row executor, which must apply
// the same constraint checks as the fast insert/update paths.
// Oracle (sqlite3 3.45.1): every duplicate below fails with
// "UNIQUE constraint failed: t.u" (case differs in this engine).
func TestUniqueEnforcedWithTriggers(t *testing.T) {
	ctx := context.Background()
	d, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	exec := func(stmt string, args ...any) error {
		_, err := d.Exec(ctx, stmt, args...)
		return err
	}
	must := func(stmt string, args ...any) {
		t.Helper()
		if err := exec(stmt, args...); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	mustUniqueFail := func(stmt string, args ...any) {
		t.Helper()
		err := exec(stmt, args...)
		if err == nil {
			t.Errorf("%s: succeeded, want unique constraint failure", stmt)
		} else if !strings.Contains(strings.ToLower(err.Error()), "unique constraint failed") {
			t.Errorf("%s: error %v, want unique constraint failure", stmt, err)
		}
	}
	count := func() int64 {
		t.Helper()
		rows, err := d.Query(ctx, "SELECT count(*) FROM t")
		if err != nil {
			t.Fatal(err)
		}
		row, ok := rows.Next()
		if !ok {
			t.Fatal("count returned no row")
		}
		n, _ := asInt(row[0])
		return n
	}

	must("CREATE TABLE t (id INTEGER PRIMARY KEY, u TEXT UNIQUE, v INTEGER)")
	must("CREATE TABLE log (x TEXT)")
	must("INSERT INTO t VALUES (1, 'a', 10)")
	// Baseline without triggers.
	mustUniqueFail("INSERT INTO t VALUES (2, 'a', 20)")

	// AFTER INSERT trigger present.
	must("CREATE TRIGGER trg_ai AFTER INSERT ON t BEGIN INSERT INTO log VALUES (NEW.u); END")
	mustUniqueFail("INSERT INTO t VALUES (2, 'a', 20)")
	mustUniqueFail("INSERT INTO t VALUES (?, ?, ?)", int64(2), "a", int64(20))
	mustUniqueFail("INSERT INTO t (u, v) VALUES ('a', 20)")
	if n := count(); n != 1 {
		t.Fatalf("rows after rejected inserts = %d, want 1", n)
	}
	// A fresh value still inserts and fires the trigger.
	must("INSERT INTO t VALUES (2, 'b', 20)")
	if n := count(); n != 2 {
		t.Fatalf("rows = %d, want 2", n)
	}

	// BEFORE INSERT trigger present too.
	must("CREATE TRIGGER trg_bi BEFORE INSERT ON t BEGIN SELECT 1; END")
	mustUniqueFail("INSERT INTO t VALUES (3, 'b', 30)")

	// UPDATE trigger: updating into a duplicate must fail.
	must("CREATE TRIGGER trg_au AFTER UPDATE ON t BEGIN INSERT INTO log VALUES (NEW.u); END")
	mustUniqueFail("UPDATE t SET u = 'a' WHERE id = 2")
	mustUniqueFail("UPDATE t SET u = ? WHERE id = ?", "a", int64(2))

	// Upsert variants: ON CONFLICT(u) DO UPDATE is the sanctioned path;
	// a conflict on a different unique column must still fail.
	must("CREATE TABLE t2 (id INTEGER PRIMARY KEY, u TEXT UNIQUE, w TEXT UNIQUE)")
	must("CREATE TRIGGER trg2 AFTER INSERT ON t2 BEGIN SELECT 1; END")
	must("INSERT INTO t2 VALUES (1, 'a', 'x')")
	must("INSERT INTO t2 VALUES (2, 'a', 'y') ON CONFLICT(u) DO UPDATE SET w = excluded.w")
	mustUniqueFail("INSERT INTO t2 VALUES (3, 'c', 'y') ON CONFLICT(u) DO UPDATE SET w = excluded.w")
	must("INSERT INTO t2 VALUES (3, 'a', 'z') ON CONFLICT(u) DO NOTHING")
	mustUniqueFail("INSERT INTO t2 VALUES (1, 'd', 'q')") // duplicate PK, trigger present
}

func TestUniqueTriggerVariantsProbe(t *testing.T) {
	ctx := context.Background()
	d, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	exec := func(stmt string, args ...any) error { _, err := d.Exec(ctx, stmt, args...); return err }
	must := func(stmt string, args ...any) {
		t.Helper()
		if err := exec(stmt, args...); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	fail := func(stmt string, args ...any) {
		t.Helper()
		if err := exec(stmt, args...); err == nil {
			t.Errorf("%s: succeeded, want failure", stmt)
		} else {
			t.Logf("%s -> %v", stmt, err)
		}
	}
	// trigger before first insert, unique index (not column)
	must("CREATE TABLE a (id INTEGER PRIMARY KEY, u TEXT)")
	must("CREATE UNIQUE INDEX a_u ON a(u)")
	must("CREATE TRIGGER a_trg AFTER INSERT ON a BEGIN SELECT 1; END")
	must("INSERT INTO a VALUES (1,'x')")
	fail("INSERT INTO a VALUES (2,'x')")
	fail("INSERT INTO a VALUES (3,'y'),(4,'y')")
	fail("INSERT INTO a SELECT 5,'x'")
	// composite unique + trigger
	must("CREATE TABLE b (x INTEGER, y INTEGER, UNIQUE(x,y))")
	must("CREATE TRIGGER b_trg BEFORE INSERT ON b BEGIN SELECT 1; END")
	must("INSERT INTO b VALUES (1,2)")
	fail("INSERT INTO b VALUES (1,2)")
	// without rowid pk + trigger
	must("CREATE TABLE c (k TEXT PRIMARY KEY, v INTEGER) WITHOUT ROWID")
	must("CREATE TRIGGER c_trg AFTER INSERT ON c BEGIN SELECT 1; END")
	must("INSERT INTO c VALUES ('k',1)")
	fail("INSERT INTO c VALUES ('k',2)")
	// partial unique index + trigger
	must("CREATE TABLE e (id INTEGER PRIMARY KEY, u TEXT, live INTEGER)")
	must("CREATE UNIQUE INDEX e_u ON e(u) WHERE live=1")
	must("CREATE TRIGGER e_trg AFTER INSERT ON e BEGIN SELECT 1; END")
	must("INSERT INTO e VALUES (1,'x',1)")
	fail("INSERT INTO e VALUES (2,'x',1)")
	// in explicit transaction
	must("BEGIN")
	fail("INSERT INTO a VALUES (9,'x')")
	must("ROLLBACK")
	// tx API
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO a VALUES (9,'x')"); err == nil {
		t.Errorf("tx insert duplicate succeeded")
	}
	tx.Rollback()
}

func TestUniqueTriggerPendingProbe(t *testing.T) {
	ctx := context.Background()
	d, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	exec := func(stmt string, args ...any) error { _, err := d.Exec(ctx, stmt, args...); return err }
	must := func(stmt string, args ...any) {
		t.Helper()
		if err := exec(stmt, args...); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	fail := func(stmt string, args ...any) {
		t.Helper()
		if err := exec(stmt, args...); err == nil {
			t.Errorf("%s %v: succeeded, want failure", stmt, args)
		} else {
			t.Logf("%s -> %v", stmt, err)
		}
	}
	must("CREATE TABLE t (id INTEGER PRIMARY KEY, u TEXT UNIQUE, v INTEGER)")
	must("INSERT INTO t VALUES (?, ?, ?)", int64(1), "a", int64(10)) // fast path, staged pending?
	must("CREATE TRIGGER trg AFTER INSERT ON t BEGIN SELECT 1; END")
	fail("INSERT INTO t VALUES (?, ?, ?)", int64(2), "a", int64(20))
	fail("INSERT INTO t VALUES (2, 'a', 20)")
	// trigger body inserting duplicate into unique table
	must("CREATE TABLE u (k TEXT UNIQUE)")
	must("INSERT INTO u VALUES ('x')")
	must("CREATE TABLE src (v TEXT)")
	must("CREATE TRIGGER src_trg AFTER INSERT ON src BEGIN INSERT INTO u VALUES (NEW.v); END")
	fail("INSERT INTO src VALUES ('x')")
	// many fast inserts then trigger then dup of last
	must("CREATE TABLE m (id INTEGER PRIMARY KEY, u TEXT UNIQUE)")
	for i := 0; i < 50; i++ {
		must("INSERT INTO m VALUES (?, ?)", int64(i), string(rune('a'+i%26))+string(rune('0'+i/26)))
	}
	must("CREATE TRIGGER m_trg AFTER INSERT ON m BEGIN SELECT 1; END")
	fail("INSERT INTO m VALUES (?, ?)", int64(100), "a0")
}
