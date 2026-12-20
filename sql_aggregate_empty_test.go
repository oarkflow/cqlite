package cqlite

import (
	"fmt"
	"os/exec"
	"testing"
)

// An aggregate query without GROUP BY always returns one row, even over no
// input, and expressions around the aggregates are evaluated: COALESCE(max(x),
// 0) is 0 and count(*) + 1 is 1. They used to come back as NULL.
func TestExpressionsAroundAggregatesOverNoRowsMatchSQLite(t *testing.T) {
	if _, err := exec.LookPath("sqlite3"); err != nil {
		t.Skip("sqlite3 binary not available")
	}
	setup := []string{
		`CREATE TABLE empty (id INTEGER PRIMARY KEY, n INTEGER, s TEXT)`,
		`CREATE TABLE some (id INTEGER PRIMARY KEY, n INTEGER, s TEXT)`,
		`INSERT INTO some VALUES (1, 5, 'a'), (2, 7, 'b')`,
	}
	queries := []string{
		`SELECT COALESCE(max(n), 0) FROM empty`,
		`SELECT IFNULL(sum(n), 0) FROM empty`,
		`SELECT count(*) + 1 FROM empty`,
		`SELECT max(n) + 1 FROM empty`,
		`SELECT COALESCE(max(n), 0), count(*) FROM empty`,
		`SELECT abs(min(n)) FROM empty`,
		`SELECT CASE WHEN count(*) = 0 THEN 'empty' ELSE 'has' END FROM empty`,
		`SELECT upper('x'), count(*) FROM empty`,
		`SELECT COALESCE(max(n), -1) FROM some WHERE n > 100`,
		`SELECT COALESCE(max(n), -1) FROM some`,
		`SELECT round(avg(n), 1), count(*) * 2 FROM some WHERE n > 100`,
		`SELECT (SELECT COALESCE(max(n), 0) FROM empty) + 10`,
		`SELECT id FROM some WHERE n >= (SELECT COALESCE(max(n), 0) FROM empty)`,
		`SELECT COALESCE(max(n), 0) FROM empty GROUP BY id`,
	}
	got, want := runCustomDB(t, setup, queries), runSQLite(t, setup, queries)
	for i, q := range queries {
		if fmt.Sprint(got[i]) != fmt.Sprint(want[i]) {
			t.Errorf("%s\n  cqlite: %v\n  sqlite: %v", q, got[i], want[i])
		}
	}
}
