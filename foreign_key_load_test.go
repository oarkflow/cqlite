package cqlite

import (
	"fmt"
	"strings"
	"testing"
)

// Foreign keys must hold whether the other table's rows are in memory, still
// staged by a transaction, or only in a checkpoint.
func TestForeignKeysSeeEveryRow(t *testing.T) {
	for _, action := range []string{"", "ON DELETE CASCADE", "ON DELETE SET NULL"} {
		for _, opt := range []Options{{}, {MemoryLimit: 1 << 20}} {
			t.Run(fmt.Sprintf("%s limit=%d", action, opt.MemoryLimit), func(t *testing.T) {
				dir := t.TempDir()
				var d *DB
				open := func() {
					var err error
					if d, err = Open(dir, opt); err != nil {
						t.Fatal(err)
					}
					if _, err := d.Exec(t.Context(), `PRAGMA foreign_keys=ON`); err != nil {
						t.Fatal(err)
					}
				}
				reopen := func() {
					if err := d.Checkpoint(t.Context()); err != nil {
						t.Fatal(err)
					}
					if err := d.Close(); err != nil {
						t.Fatal(err)
					}
					open()
				}
				ex := func(q string, a ...any) {
					t.Helper()
					if _, err := d.Exec(t.Context(), q, a...); err != nil {
						t.Fatalf("%s %v: %v", q, a, err)
					}
				}
				refused := func(q string, a ...any) {
					t.Helper()
					if _, err := d.Exec(t.Context(), q, a...); err == nil || !strings.Contains(err.Error(), "foreign key") {
						t.Fatalf("%s %v: want a foreign key error, got %v", q, a, err)
					}
				}
				open()
				defer func() { d.Close() }()
				ex(`CREATE TABLE p(id INTEGER PRIMARY KEY)`)
				ex(`CREATE TABLE c(id INTEGER PRIMARY KEY, p INT REFERENCES p(id) ` + action + `)`)

				// Parent and child both staged with bound parameters.
				ex(`BEGIN`)
				ex(`INSERT INTO p VALUES(?)`, 1)
				ex(`INSERT INTO c VALUES(?, ?)`, 10, 1)
				ex(`INSERT INTO p VALUES(?)`, 2)
				ex(`INSERT INTO c VALUES(?, ?)`, 20, 2)
				refused(`INSERT INTO c VALUES(?, ?)`, 30, 9)
				ex(`COMMIT`)
				want := `[]interface {}{1};[]interface {}{2};|[]interface {}{10, 1};[]interface {}{20, 2};`
				state := func() string {
					return fmt.Sprint(queryAll(t, d, `SELECT * FROM p ORDER BY id`), "|", queryAll(t, d, `SELECT * FROM c ORDER BY id`))
				}
				if got := state(); got != want {
					t.Fatalf("after commit: %s", got)
				}
				d.Close() // replay the WAL
				open()
				if got := state(); got != want {
					t.Fatalf("after replay: %s", got)
				}

				reopen() // both tables now come from the checkpoint
				refused(`INSERT INTO c VALUES(30, 9)`)
				if action == "" {
					refused(`DELETE FROM p WHERE id = 1`)
					refused(`DELETE FROM p WHERE id = ?`, 1)
					refused(`UPDATE p SET id = 5 WHERE id = 1`)
					return
				}
				ex(`DELETE FROM p WHERE id = ?`, 1)
				left := queryAll(t, d, `SELECT * FROM c ORDER BY id`)
				wantLeft := `[]interface {}{20, 2};`
				if action == "ON DELETE SET NULL" {
					wantLeft = `[]interface {}{10, interface {}(nil)};[]interface {}{20, 2};`
				}
				if fmt.Sprint(left) != wantLeft {
					t.Fatalf("children after delete: %v", left)
				}
			})
		}
	}
}

// Deleted rows leave tombstones in delta segments; they are not damage.
func TestIntegrityCheckAfterCheckpointedDeletes(t *testing.T) {
	d, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ex := func(q string, a ...any) {
		if _, err := d.Exec(t.Context(), q, a...); err != nil {
			t.Fatal(q, err)
		}
	}
	ex(`CREATE TABLE c(id INTEGER PRIMARY KEY, v INT)`)
	for i := 1; i <= 40; i++ {
		ex(`INSERT INTO c VALUES(?, ?)`, i, i)
		if i%5 == 0 {
			ex(`DELETE FROM c WHERE id = ?`, i-3)
		}
		if i%17 == 0 {
			if err := d.Checkpoint(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := d.Checkpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(queryAll(t, d, `PRAGMA integrity_check`)); got != `[]interface {}{"ok"};` {
		t.Fatal(got)
	}
}
