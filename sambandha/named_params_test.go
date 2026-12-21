package sambandha

import (
	"database/sql"
	"reflect"
	"strings"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
)

func TestNamedParameters(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []any
	}{
		{"cqlite", []any{cqlite.Named("name", "O'Brien"), cqlite.Named("id", "p1")}},
		{"database_sql", []any{sql.Named("name", "O'Brien"), sql.Named("id", "p1")}},
		{"map", []any{map[string]any{"id": "p1", "name": "O'Brien"}}},
		{"typed_map", []any{map[string]string{"id": "p1", "name": "O'Brien"}}},
		{"struct", []any{struct{ ID, Name string }{"p1", "O'Brien"}}},
		{"struct_pointer_tags", []any{&struct {
			Code  string `db:"id"`
			Label string `json:"name,omitempty"`
		}{"p1", "O'Brien"}}},
		{"slice", []any{[]any{map[string]string{"id": "p1"}, struct{ Name string }{"O'Brien"}}}},
		{"typed_slice", []any{[]map[string]string{{"id": "p1"}, {"name": "O'Brien"}}}},
		{"struct_slice", []any{[]struct{ ID, Name string }{{"p1", "O'Brien"}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := Open(":memory:", Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			run := func(q string, args ...any) {
				t.Helper()
				if _, err := db.Exec(q, args...); err != nil {
					t.Fatal(err)
				}
			}
			run(`thing Person { code:text NATURAL KEY, name:text, nickname:text }`)
			// No whitespace after field colons: declarations and objects must retain
			// their existing syntax. A named value can be reused and contain quotes.
			run(`INSERT INTO Person {code::id,name::name,nickname::name}`, tc.args...)
			rows, err := db.Query(`SELECT name, nickname FROM Person WHERE code = :id`, tc.args...)
			if err != nil || len(rows) != 1 || rows[0]["name"] != "O'Brien" || rows[0]["nickname"] != "O'Brien" {
				t.Fatalf("named insert/query: %v, %v", rows, err)
			}
			// Reusing a cached statement must bind this call's values.
			run(`UPDATE Person SET name = :name WHERE code = :id`, cqlite.Named("id", "p1"), cqlite.Named("name", "First"))
			run(`UPDATE Person SET name = :name WHERE code = :id`, cqlite.Named("name", "Second"), cqlite.Named("id", "p1"))
			rows, err = db.Query(`SELECT name FROM Person WHERE code = :id`, tc.args...)
			if err != nil || len(rows) != 1 || rows[0]["name"] != "Second" {
				t.Fatalf("cached binding: %v, %v", rows, err)
			}
			// Mixing named and positional bindings must not shift the positional value.
			run(`UPDATE Person SET name = ? WHERE code = :id`, cqlite.Named("id", "p1"), "Third")
			rows, err = db.Query(`SELECT name FROM Person WHERE code = ?`, "p1")
			if err != nil || len(rows) != 1 || rows[0]["name"] != "Third" {
				t.Fatalf("positional binding: %v, %v", rows, err)
			}
			if _, err := db.Exec(`UPDATE Person SET name = :missing WHERE code = :id`, tc.args...); err == nil || !strings.Contains(err.Error(), "missing named parameter :missing") {
				t.Fatalf("missing binding: %v", err)
			}
			run(`DELETE FROM Person WHERE code = :id`, tc.args...)
			rows, err = db.Query(`SELECT name FROM Person`)
			if err != nil || len(rows) != 0 {
				t.Fatalf("named delete: %v, %v", rows, err)
			}
		})
	}
}

func TestNamedContainerEdges(t *testing.T) {
	type key string
	var nilPointer *struct{ Name string }
	cycle := make([]any, 1)
	cycle[0] = cycle
	for _, tc := range []struct {
		label string
		arg   any
		name  string
		want  any
		found bool
	}{
		{"nil", nil, "name", nil, false},
		{"nil pointer", nilPointer, "name", nil, false},
		{"cycle", cycle, "name", nil, false},
		{"nil binding", map[string]any{"name": nil}, "name", nil, true},
		{"named key type", map[key]string{"name": "Ada"}, "name", "Ada", true},
		{"non string key", map[int]string{1: "Ada"}, "name", nil, false},
		{"hidden", struct{ name string }{"Ada"}, "name", nil, false},
		{"ignored", struct {
			Name string `db:"-"`
		}{"Ada"}, "name", nil, false},
		{"tag precedence", struct {
			Name string `db:"person" json:"name"`
		}{"Ada"}, "name", nil, false},
		{"tag value", struct {
			Name string `db:"person" json:"name"`
		}{"Ada"}, "person", "Ada", true},
		{"decimal", map[string]any{"amount": Decimal("39.90")}, "amount", Decimal("39.90"), true},
		{"slice value", map[string]any{"names": []string{"Ada"}}, "names", []string{"Ada"}, true},
		{"first source wins", []map[string]string{{"name": "Ada"}, {"name": "Mina"}}, "name", "Ada", true},
		{"bytes", []byte("name"), "name", nil, false},
	} {
		t.Run(tc.label, func(t *testing.T) {
			got, found := lookupNamed(reflect.ValueOf(tc.arg), tc.name, 0)
			if found != tc.found || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got (%v, %v), want (%v, %v)", got, found, tc.want, tc.found)
			}
		})
	}
}
