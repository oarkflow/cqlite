package cqlite

import (
	"fmt"
	"os/exec"
	"testing"
)

// GROUP BY and ORDER BY accept output-column positions. GROUP BY 1, 2 used to
// be read as the constants 1 and 2 (everything landed in one group) and, in an
// aggregate query, ORDER BY 1 ordered by nothing at all.
func TestGroupAndOrderByOrdinalsMatchSQLite(t *testing.T) {
	if _, err := exec.LookPath("sqlite3"); err != nil {
		t.Skip("sqlite3 binary not available")
	}
	setup := []string{
		`CREATE TABLE o (id INTEGER PRIMARY KEY, a TEXT, b TEXT, v REAL)`,
		`INSERT INTO o VALUES (1,'x','p',1),(2,'x','q',2),(3,'y','p',3),(4,'x','p',4)`,
	}
	queries := []string{
		`SELECT a, b, sum(v) FROM o GROUP BY 1, 2 ORDER BY 1, 2`,
		`SELECT a, sum(v) FROM o GROUP BY 1 ORDER BY 2 DESC`,
		`SELECT b, a, count(*) FROM o GROUP BY 2, 1 ORDER BY 3 DESC, 1`,
		`SELECT b, a, count(*) FROM o GROUP BY 2, 1 ORDER BY 1`,
		`SELECT upper(a), count(*) FROM o GROUP BY 1 ORDER BY 1`,
		`SELECT a, count(*) FROM o GROUP BY 1 HAVING count(*) > 1`,
		`SELECT b, a, v FROM o ORDER BY 1, 2 DESC, 3`,
		`SELECT a, count(*) FROM o GROUP BY a ORDER BY 2 DESC, 1 DESC`,
		`SELECT a FROM o GROUP BY 1 ORDER BY 1 DESC`,
	}
	got, want := runCustomDB(t, setup, queries), runSQLite(t, setup, queries)
	for i, q := range queries {
		if fmt.Sprint(got[i]) != fmt.Sprint(want[i]) {
			t.Errorf("%s\n  cqlite: %v\n  sqlite: %v", q, got[i], want[i])
		}
	}
}
