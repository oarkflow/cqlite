package cqlite

import (
	"context"
	"database/sql"
	"reflect"
	"testing"
	"time"
)

func TestExpandNamedSources(t *testing.T) {
	type row struct {
		ID    int    `db:"id"`
		Email string `json:"email"`
		Plan  string
		skip  string
	}
	got := ExpandNamedSources([]any{
		7, // a positional scalar keeps its place
		row{ID: 1, Email: "a@x", Plan: "pro"},
		map[string]any{"city": "Pokhara"},
		&row{ID: 2},
		Named("explicit", 5),
		sql.Named("fromsql", 6), // database/sql's own named argument is one value, not a struct to split
		time.Time{},             // a time is a value, not a source
		[]byte("raw"),
	})
	names := map[string]any{}
	var positional []any
	for _, a := range got {
		if n, ok := a.(NamedArg); ok {
			names[n.Name] = n.Value
		} else {
			positional = append(positional, a)
		}
	}
	if names["fromsql"] != 6 || names["name"] != nil || names["value"] != nil {
		t.Errorf("sql.Named was split instead of passed on: %v", names)
	}
	for name, want := range map[string]any{"id": 2, "email": "", "plan": "", "city": "Pokhara", "explicit": 5} {
		if _, ok := names[name]; !ok {
			t.Errorf("missing :%s in %v", name, names)
		} else if name == "city" || name == "explicit" {
			if !reflect.DeepEqual(names[name], want) {
				t.Errorf(":%s = %v, want %v", name, names[name], want)
			}
		}
	}
	if len(positional) != 3 || positional[0] != 7 {
		t.Fatalf("positional arguments changed: %v", positional)
	}
	if _, isTime := positional[1].(time.Time); !isTime {
		t.Fatalf("a time.Time was expanded: %v", positional)
	}
	// and the local engine accepts the same sources directly
	db, err := Open(t.TempDir(), Options{SyncPolicy: SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(context.Background(), `CREATE TABLE t (id INTEGER, email TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(context.Background(), `INSERT INTO t VALUES (:id, :email)`, row{ID: 9, Email: "z@x"}); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(context.Background(), `SELECT email FROM t WHERE id = :id`, map[string]any{"id": 9})
	if err != nil {
		t.Fatal(err)
	}
	if r, ok := rows.Next(); !ok || r[0] != "z@x" {
		t.Fatalf("%v", r)
	}
}
