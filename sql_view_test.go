package cqlite

import (
	"context"
	"fmt"
	"testing"
)

// A CREATE VIEW written over several lines used to create a view that could
// never be queried: the body was found by searching for " as ", which "AS\n"
// does not match, so it started at the first AS inside the select list.
func TestCreateViewAcceptsAnyWhitespace(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, d, ctx, `CREATE TABLE a (id INTEGER PRIMARY KEY, name TEXT)`)
	mustExec(t, d, ctx, `INSERT INTO a VALUES (1, 'cash'), (2, 'rent')`)
	views := map[string]string{
		"newline_after_as":  "CREATE VIEW newline_after_as AS\nSELECT name AS account FROM a",
		"tabs_after_as":     "CREATE VIEW tabs_after_as AS\n\t\t\tSELECT name AS account FROM a",
		"newline_before_as": "CREATE VIEW newline_before_as\nAS SELECT name AS account FROM a",
		"crlf":              "CREATE VIEW crlf\r\nAS\r\nSELECT name AS account FROM a",
		"column_list":       "CREATE VIEW column_list (account)\nAS\nSELECT name FROM a",
		"lowercase":         "create view lowercase as select name as account from a",
		"comment_between":   "CREATE VIEW comment_between AS -- the accounts\nSELECT name AS account FROM a",
		"quoted_as_name":    "CREATE VIEW \"as\" AS SELECT name AS account FROM a",
		"with_cte":          "CREATE VIEW with_cte AS\nWITH x AS (SELECT name AS account FROM a)\nSELECT account FROM x",
	}
	check := func(d *DB, when string) {
		for name := range views {
			q := fmt.Sprintf(`SELECT account FROM %q ORDER BY account`, name)
			if name == "quoted_as_name" {
				q = `SELECT account FROM "as" ORDER BY account`
			}
			rows, err := d.Query(ctx, q)
			if err != nil {
				t.Errorf("%s: querying view %s: %v", when, name, err)
				continue
			}
			var got [][]any
			for r, ok := rows.Next(); ok; r, ok = rows.Next() {
				got = append(got, append([]any(nil), r...))
			}
			if fmt.Sprint(got) != "[[cash] [rent]]" {
				t.Errorf("%s: view %s = %v", when, name, got)
			}
		}
	}
	for name, ddl := range views {
		if _, err := d.Exec(ctx, ddl); err != nil {
			t.Fatalf("creating %s: %v", name, err)
		}
	}
	check(d, "after creating")
	// The stored definition must survive a close and reopen.
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d, err = Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	check(d, "after reopening")
}
