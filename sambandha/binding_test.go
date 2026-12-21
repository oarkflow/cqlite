package sambandha

import (
	"database/sql"
	"fmt"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
)

// Every binding source works the same way for Exec, Query, ExecBatch and
// QueryBatch: structs, pointers to structs, string-keyed maps of any value type,
// named arguments, scalars, and slices of any of them.

type bindCustomer struct {
	Email string `db:"email"`
	Name  string `db:"name"`
}

type bindAudit struct { // embedded struct fields bind too
	bindCustomer
	Plan string `db:"plan"`
}

func bindDB(t *testing.T) *DB {
	t.Helper()
	db, _ := Open(":memory:", Options{})
	mustExec(t, db, `thing Cust { email: text NATURAL KEY, name: text, plan: text }`)
	return db
}

func emails(t *testing.T, db *DB) []string {
	t.Helper()
	rows, err := db.Query(`SELECT email FROM Cust ORDER BY email`)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, r := range rows {
		out = append(out, fmt.Sprint(r["email"]))
	}
	return out
}

func TestBindingShapesForExec(t *testing.T) {
	const insert = `INSERT INTO Cust { email: :email, name: :name }`
	cases := []struct {
		name string
		args []any
	}{
		{"struct", []any{bindCustomer{"a@x", "A"}}},
		{"pointer to struct", []any{&bindCustomer{"a@x", "A"}}},
		{"embedded struct", []any{bindAudit{bindCustomer{"a@x", "A"}, "pro"}}},
		{"map[string]any", []any{map[string]any{"email": "a@x", "name": "A"}}},
		{"map[string]string", []any{map[string]string{"email": "a@x", "name": "A"}}},
		{"cqlite.Named", []any{cqlite.Named("email", "a@x"), cqlite.Named("name", "A")}},
		{"sql.Named", []any{sql.Named("email", "a@x"), sql.Named("name", "A")}},
		{"values split across sources", []any{map[string]any{"email": "a@x"}, bindCustomer{Name: "A"}}},
		{"slice of sources", []any{[]any{map[string]any{"email": "a@x"}, cqlite.Named("name", "A")}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			db := bindDB(t)
			mustExec(t, db, insert, c.args...)
			rows, err := db.Query(`SELECT name FROM Cust WHERE email = :email`, c.args...)
			if err != nil || len(rows) != 1 || rows[0]["name"] != "A" {
				t.Fatalf("%v %v", rows, err)
			}
		})
	}
	t.Run("positional scalars", func(t *testing.T) {
		db := bindDB(t)
		mustExec(t, db, `INSERT INTO Cust { email: ?, name: ? }`, "a@x", "A")
		if got := emails(t, db); len(got) != 1 || got[0] != "a@x" {
			t.Fatal(got)
		}
	})
	t.Run("scalar and named together", func(t *testing.T) {
		db := bindDB(t)
		mustExec(t, db, `INSERT INTO Cust { email: ?, name: :name }`, "a@x", map[string]any{"name": "A"})
		if got := emails(t, db); len(got) != 1 {
			t.Fatal(got)
		}
	})
}

func TestBindingShapesForBatches(t *testing.T) {
	const insert = `INSERT INTO Cust { email: :email, name: :name }`
	people := []bindCustomer{{"a@x", "A"}, {"b@x", "B"}, {"c@x", "C"}}
	ptrs := []*bindCustomer{{"a@x", "A"}, {"b@x", "B"}, {"c@x", "C"}}
	maps := []map[string]any{{"email": "a@x", "name": "A"}, {"email": "b@x", "name": "B"}, {"email": "c@x", "name": "C"}}
	anyMaps := []any{maps[0], maps[1], maps[2]}
	strMaps := []map[string]string{{"email": "a@x", "name": "A"}, {"email": "b@x", "name": "B"}, {"email": "c@x", "name": "C"}}
	array := [3]bindCustomer{people[0], people[1], people[2]}
	mixed := []any{people[0], &people[1], maps[2]}
	named := [][]any{{cqlite.Named("email", "a@x"), cqlite.Named("name", "A")}, {cqlite.Named("email", "b@x"), cqlite.Named("name", "B")}, {cqlite.Named("email", "c@x"), cqlite.Named("name", "C")}}

	for name, records := range map[string]any{
		"slice of struct": people, "slice of pointer": ptrs, "slice of map": maps, "slice of any maps": anyMaps,
		"slice of string maps": strMaps, "array of struct": array, "mixed structs and maps": mixed,
		"slice of named-arg lists": named,
	} {
		t.Run(name, func(t *testing.T) {
			db := bindDB(t)
			res, err := db.ExecBatch(insert, records)
			if err != nil || len(res) != 3 {
				t.Fatalf("%v %v", res, err)
			}
			if got := emails(t, db); fmt.Sprint(got) != "[a@x b@x c@x]" {
				t.Fatal(got)
			}
			// the same shapes drive QueryBatch
			sets, err := db.QueryBatch(`SELECT name FROM Cust WHERE email = :email`, records)
			if err != nil || len(sets) != 3 || len(sets[1]) != 1 || sets[1][0]["name"] != "B" {
				t.Fatalf("QueryBatch: %v %v", sets, err)
			}
		})
	}

	t.Run("one record, not a slice", func(t *testing.T) {
		for _, one := range []any{people[0], &people[0], maps[0], cqlite.Named("email", "a@x")} {
			db := bindDB(t)
			stmt := insert
			if _, isNamed := one.(cqlite.NamedArg); isNamed {
				stmt = `INSERT INTO Cust { email: :email, name: 'n' }` // the other value is not parameterised here
			}
			if res, err := db.ExecBatch(stmt, one); err != nil || len(res) != 1 {
				t.Fatalf("%T: %v %v", one, res, err)
			}
		}
	})

	t.Run("scalar records bind the single ?", func(t *testing.T) {
		db := bindDB(t)
		res, err := db.ExecBatch(`INSERT INTO Cust { email: ? }`, []string{"a@x", "b@x", "c@x"})
		if err != nil || len(res) != 3 {
			t.Fatalf("%v %v", res, err)
		}
		if got := emails(t, db); fmt.Sprint(got) != "[a@x b@x c@x]" {
			t.Fatal(got)
		}
		// numbers too
		db2, _ := Open(":memory:", Options{})
		mustExec(t, db2, `thing N { v: int NATURAL KEY }`)
		if _, err := db2.ExecBatch(`INSERT INTO N { v: ? }`, []int{1, 2, 3}); err != nil {
			t.Fatal(err)
		}
		sets, err := db2.QueryBatch(`SELECT v FROM N WHERE v = ?`, []int64{2, 9})
		if err != nil || len(sets[0]) != 1 || len(sets[1]) != 0 {
			t.Fatalf("%v %v", sets, err)
		}
	})

	t.Run("positional lists", func(t *testing.T) {
		db := bindDB(t)
		res, err := db.ExecBatch(`INSERT INTO Cust { email: ?, name: ? }`, [][]any{{"a@x", "A"}, {"b@x", "B"}})
		if err != nil || len(res) != 2 {
			t.Fatalf("%v %v", res, err)
		}
		if got := emails(t, db); fmt.Sprint(got) != "[a@x b@x]" {
			t.Fatal(got)
		}
	})

	t.Run("positional and named in one record", func(t *testing.T) {
		db := bindDB(t)
		_, err := db.ExecBatch(`INSERT INTO Cust { email: ?, name: :name }`,
			[][]any{{"a@x", map[string]any{"name": "A"}}, {"b@x", bindCustomer{Name: "B"}}})
		if err != nil {
			t.Fatal(err)
		}
		if got := emails(t, db); fmt.Sprint(got) != "[a@x b@x]" {
			t.Fatal(got)
		}
	})

	t.Run("a bad record rolls the whole batch back", func(t *testing.T) {
		db := bindDB(t)
		if _, err := db.ExecBatch(insert, []any{people[0], map[string]any{"email": "x@x"}}); err == nil {
			t.Fatal("record with a missing :name accepted")
		}
		if got := emails(t, db); len(got) != 0 {
			t.Fatalf("earlier record survived the failed batch: %v", got)
		}
	})
}

func TestExecSQLAcceptsEveryBindingShape(t *testing.T) {
	for name, args := range map[string][]any{
		"map": {map[string]any{"ref": "z", "id": 2}},
		"struct": {struct {
			Ref string `db:"ref"`
			ID  int    `db:"id"`
		}{"z", 2}},
		"pointer": {&struct {
			Ref string `db:"ref"`
			ID  int    `db:"id"`
		}{"z", 2}},
		"named":     {cqlite.Named("ref", "z"), cqlite.Named("id", 2)},
		"sql.Named": {sql.Named("ref", "z"), sql.Named("id", 2)},
	} {
		t.Run(name, func(t *testing.T) {
			db, src := adoptedFixture(t, "orders")
			if _, err := db.ExecSQL(`UPDATE orders SET ref = :ref WHERE id = :id`, args...); err != nil {
				t.Fatal(err)
			}
			if rows, _ := db.Query(`SELECT ref FROM Order_ WHERE ref = :ref`, map[string]any{"ref": "z"}); len(rows) != 1 {
				t.Fatalf("contract side: %v", rows)
			}
			if n := countRows(t, src, "orders"); n != 3 {
				t.Fatalf("source rows %d", n)
			}
		})
	}
	t.Run("positional", func(t *testing.T) {
		db, _ := adoptedFixture(t, "orders")
		if _, err := db.ExecSQL(`UPDATE orders SET ref = ? WHERE id = ?`, "z", 2); err != nil {
			t.Fatal(err)
		}
	})
}
