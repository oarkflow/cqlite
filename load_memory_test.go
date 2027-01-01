package cqlite

import (
	"fmt"
	"testing"
)

// A rowid deleted in one delta segment and inserted again in a later one is one
// row after a reopen, with or without a memory limit.
func TestReusedRowidAcrossSegments(t *testing.T) {
	for _, limit := range []int64{0, 1 << 20} {
		dir := t.TempDir()
		d, err := Open(dir, Options{MemoryLimit: limit})
		if err != nil {
			t.Fatal(err)
		}
		ex := func(q string) {
			if _, err := d.Exec(t.Context(), q); err != nil {
				t.Fatal(q, err)
			}
		}
		checkpoint := func() {
			if err := d.Checkpoint(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		ex(`CREATE TABLE t(id INTEGER PRIMARY KEY, v INT)`)
		for i := 1; i <= 100; i++ {
			ex(fmt.Sprintf(`INSERT INTO t VALUES(%d, %d)`, i, i))
		}
		checkpoint()
		ex(`DELETE FROM t WHERE id = 7`)
		checkpoint()
		ex(`INSERT INTO t VALUES(7, 700)`)
		checkpoint()
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		if d, err = Open(dir, Options{MemoryLimit: limit}); err != nil {
			t.Fatal(err)
		}
		got := fmt.Sprint(queryAll(t, d, `SELECT count(*), sum(v) FROM t`))
		if got != `[]interface {}{100, 5743};` {
			t.Fatalf("limit %d: %s", limit, got)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		if len(d.state.Tables) != 0 {
			t.Fatal("a closed database still holds its tables")
		}
	}
}

// Stored rows carry no value map; every constraint must still hold.
func TestConstraintsOnPositionalRows(t *testing.T) {
	d, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ex := func(q string, a ...any) error { _, err := d.Exec(t.Context(), q, a...); return err }
	ok := func(q string, a ...any) {
		t.Helper()
		if err := ex(q, a...); err != nil {
			t.Fatal(q, err)
		}
	}
	refused := func(q string, a ...any) {
		t.Helper()
		if ex(q, a...) == nil {
			t.Fatal("accepted:", q, a)
		}
	}
	ok(`CREATE TABLE u(k TEXT PRIMARY KEY, e TEXT UNIQUE, n INT CHECK(n>0), d INT)`)
	ok(`INSERT INTO u VALUES(?,?,?,?)`, "a", "x", 1, 1)
	ok(`BEGIN`)
	ok(`INSERT INTO u VALUES(?,?,?,?)`, "b", "y", 1, 1)
	refused(`INSERT INTO u VALUES(?,?,?,?)`, "b", "z", 1, 1)
	refused(`INSERT INTO u VALUES(?,?,?,?)`, "c", "y", 1, 1)
	ok(`COMMIT`)
	refused(`UPDATE u SET e='x' WHERE k='b'`)
	refused(`UPDATE u SET n=0 WHERE k='b'`)
	refused(`CREATE UNIQUE INDEX ud ON u(d)`)
	ok(`UPDATE u SET n=5 WHERE k='b'`)
	ok(`INSERT INTO u VALUES('a','q',1,1) ON CONFLICT(k) DO UPDATE SET n=u.n+10`)
	got := fmt.Sprint(queryAll(t, d, `SELECT * FROM u ORDER BY k`))
	if got != `[]interface {}{"a", "x", 11, 1};[]interface {}{"b", "y", 5, 1};` {
		t.Fatal(got)
	}
	for _, row := range d.state.Tables["u"].Rows.All() {
		if row.Values != nil {
			t.Fatal("a stored row kept a value map", row.Values)
		}
	}
}
