package cqlite

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
)

// Index range scans, index-ordered scans and index equality lookups must give
// exactly the rows and order a full scan gives. The expectations below come
// from sqlite3. Before this was fixed, REAL keys were ordered as text, NULLs
// sorted between integers and strings, exclusive bounds were inclusive,
// 7 = 7.0 missed on an index, and "n = NULL" matched NULL rows.

func idList(t *testing.T, d *DB, q string, args ...any) string {
	t.Helper()
	rows, err := d.Query(context.Background(), q, args...)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	var ids []string
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		ids = append(ids, fmt.Sprint(r[0]))
	}
	if !strings.Contains(strings.ToUpper(q), "ORDER BY") {
		sort.Strings(ids) // without ORDER BY the row order is unspecified
	}
	return strings.Join(ids, ",")
}

func TestIndexRangeOrderAndEqualityMatchSQLite(t *testing.T) {
	d, ctx := geoDB(t)
	for _, s := range []string{
		"CREATE TABLE p (id INTEGER PRIMARY KEY, price REAL, n INTEGER, s TEXT UNIQUE)",
		"CREATE INDEX p_price ON p(price)",
		"CREATE INDEX p_n ON p(n)",
		"INSERT INTO p VALUES (1,9.5,-3,'a'),(2,10.25,1,'b'),(3,100.5,2,'c'),(4,2.5,NULL,NULL),(5,NULL,1.5,'zz'),(6,-1.5,7,'B')",
		"CREATE TABLE q (id INTEGER PRIMARY KEY, r REAL, n INTEGER, s TEXT)",
		"CREATE INDEX q_r ON q(r)",
		"CREATE INDEX q_n ON q(n)",
		"CREATE INDEX q_s ON q(s)",
		"INSERT INTO q VALUES (1,10.0,7,'7'),(2,2.5,2,'x'),(3,NULL,NULL,NULL),(4,7,1,'1.0')",
	} {
		if _, err := d.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	cases := []struct{ q, want string }{
		// range scans (REAL, mixed INTEGER/REAL, TEXT; exclusive and inclusive)
		{"SELECT id FROM p WHERE price > 9.6 ORDER BY id", "2,3"},
		{"SELECT id FROM p WHERE price < 10 ORDER BY id", "1,4,6"},
		{"SELECT id FROM p WHERE price >= 9.5 AND price <= 100.5 ORDER BY id", "1,2,3"},
		{"SELECT id FROM p WHERE n > 1 ORDER BY id", "3,5,6"},
		{"SELECT id FROM p WHERE n < 2 ORDER BY id", "1,2,5"},
		{"SELECT id FROM p WHERE n BETWEEN 1 AND 7 ORDER BY id", "2,3,5,6"},
		{"SELECT id FROM p WHERE s > 'a' ORDER BY id", "2,3,5"},
		{"SELECT id FROM p WHERE s <= 'b' ORDER BY id", "1,2,6"},
		{"SELECT id FROM p WHERE n >= 1 ORDER BY id", "2,3,5,6"},
		// the same without ORDER BY (fast single-table path)
		{"SELECT id FROM p WHERE n > 1", "3,5,6"},
		// ordering through an index
		{"SELECT id FROM p ORDER BY price", "5,6,4,1,2,3"},
		{"SELECT id FROM p ORDER BY price DESC", "3,2,1,4,6,5"},
		{"SELECT id FROM p ORDER BY n", "4,1,2,5,3,6"},
		{"SELECT id FROM p ORDER BY n LIMIT 2", "4,1"},
		{"SELECT id FROM p ORDER BY s", "4,6,1,2,3,5"},
		{"SELECT id FROM p WHERE s > 'a' ORDER BY s", "2,3,5"},
		{"SELECT id FROM p WHERE n > 0 ORDER BY n", "2,5,3,6"},
		// integer primary-key ranges with fractional and text bounds
		{"SELECT id FROM p WHERE id < 2.5 ORDER BY id", "1,2"},
		{"SELECT id FROM p WHERE id >= 1.5 ORDER BY id", "2,3,4,5,6"},
		{"SELECT id FROM p WHERE id < 'x' ORDER BY id", "1,2,3,4,5,6"},
		{"SELECT id FROM p WHERE n < 'x' ORDER BY id", "1,2,3,5,6"},
		// equality: 7 = 7.0, text bound converted by affinity, NULL never equal
		{"SELECT id FROM q WHERE r = 10", "1"},
		{"SELECT id FROM q WHERE r = 7", "4"},
		{"SELECT id FROM q WHERE n = 2.0", "2"},
		{"SELECT id FROM q WHERE n = 2.5", ""},
		{"SELECT id FROM q WHERE id = 2.5", ""},
		{"SELECT id FROM q WHERE id = 2.0", "2"},
		{"SELECT id FROM q WHERE id = '2'", "2"},
		{"SELECT id FROM q WHERE n = '7'", "1"},
		{"SELECT id FROM q WHERE s = 7", "1"},
		{"SELECT id FROM q WHERE s = 1", ""},
		{"SELECT id FROM q WHERE n = NULL", ""},
		{"SELECT id FROM q WHERE r = 10 AND n = 7", "1"},
		{"SELECT id FROM q WHERE r > '5' ORDER BY id", "1,4"},
		{"SELECT id FROM q WHERE n >= '2' ORDER BY n", "2,1"},
	}
	for _, c := range cases {
		if got := idList(t, d, c.q); got != c.want {
			t.Errorf("%s\n   got  %q\n   want %q", c.q, got, c.want)
		}
	}
	// The bound may arrive as a parameter.
	if got := idList(t, d, "SELECT id FROM q WHERE n >= ? ORDER BY n", "2"); got != "2,1" {
		t.Errorf("parameter bound: got %q", got)
	}
}

// For a comparison of two columns SQLite uses the left operand's collation,
// BINARY included, so the operand order decides.
func TestComparisonCollationFollowsLeftOperand(t *testing.T) {
	d, ctx := geoDB(t)
	for _, s := range []string{
		"CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT)",
		"CREATE TABLE b (id INTEGER PRIMARY KEY, v TEXT COLLATE NOCASE)",
		"INSERT INTO a VALUES (1,'x'),(2,'X')",
		"INSERT INTO b VALUES (1,'x')",
	} {
		if _, err := d.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	if got := idList(t, d, "SELECT a.id FROM a JOIN b ON a.v = b.v ORDER BY 1"); got != "1" {
		t.Errorf("a.v = b.v (BINARY on the left): got %q, want 1", got)
	}
	if got := idList(t, d, "SELECT a.id FROM a JOIN b ON b.v = a.v ORDER BY 1"); got != "1,2" {
		t.Errorf("b.v = a.v (NOCASE on the left): got %q, want 1,2", got)
	}
}

// A LEFT JOIN against an empty table has no right-hand row to take column
// names from; o.id must still be NULL, not the preserved side's id.
func TestOuterJoinWithEmptySideYieldsNulls(t *testing.T) {
	d, ctx := geoDB(t)
	for _, s := range []string{
		"CREATE TABLE c (id INTEGER PRIMARY KEY, name TEXT)",
		"CREATE TABLE o (id INTEGER PRIMARY KEY, cid INTEGER, amount INTEGER)",
		"INSERT INTO c VALUES (1,'a'),(2,'b')",
	} {
		if _, err := d.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	checkEdges(t, []edgeCase{
		{name: "left join empty right", got: rowsText(d, ctx, "SELECT c.id, o.id, o.amount FROM c LEFT JOIN o ON o.cid = c.id ORDER BY 1"), want: "[[1 <nil> <nil>] [2 <nil> <nil>]]"},
		{name: "count over empty right", got: rowsText(d, ctx, "SELECT c.id, count(o.id), count(*), count(o.amount) FROM c LEFT JOIN o ON o.cid = c.id GROUP BY c.id ORDER BY 1"), want: "[[1 0 1 0] [2 0 1 0]]"},
		{name: "right join empty left", got: rowsText(d, ctx, "SELECT x.id, c.id FROM o x RIGHT JOIN c ON x.cid = c.id ORDER BY 2"), want: "[[<nil> 1] [<nil> 2]]"},
		{name: "aliased self", got: rowsText(d, ctx, "SELECT a.id, b.id FROM c a LEFT JOIN o b ON b.cid = a.id AND 0 ORDER BY 1"), want: "[[1 <nil>] [2 <nil>]]"},
	})
}
