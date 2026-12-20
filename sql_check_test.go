package cqlite

import (
	"context"
	"fmt"
	"os/exec"
	"testing"
)

// CHECK constraints accept any expression. They used to be matched as text and
// only handled AND-ed comparisons: IN, BETWEEN, LIKE, OR, NOT, CASE and function
// calls made every insert fail with "unsupported check expression".
func TestCheckConstraintsMatchSQLite(t *testing.T) {
	if _, err := exec.LookPath("sqlite3"); err != nil {
		t.Skip("sqlite3 binary not available")
	}
	type tc struct {
		name, ddl string
		rows      []string // INSERT value lists
	}
	cases := []tc{
		{"IN list", `CREATE TABLE c (status TEXT CHECK (status IN ('draft', 'posted')))`, []string{"'draft'", "'posted'", "'other'", "NULL", "''"}},
		{"NOT IN", `CREATE TABLE c (n INTEGER CHECK (n NOT IN (1, 2, 3)))`, []string{"0", "1", "4", "NULL"}},
		{"BETWEEN", `CREATE TABLE c (n INTEGER CHECK (n BETWEEN 1 AND 10))`, []string{"0", "1", "5", "10", "11", "NULL"}},
		{"OR", `CREATE TABLE c (a INTEGER, b INTEGER, CHECK (a > 0 OR b > 0))`, []string{"1, 0", "0, 1", "0, 0", "-1, 5", "NULL, 0", "NULL, 1"}},
		{"AND + OR + parens", `CREATE TABLE c (a INTEGER, b INTEGER, CHECK ((a > 0 AND b > 0) OR a = b))`, []string{"1, 1", "1, 0", "0, 0", "2, -1", "-1, -1"}},
		{"LIKE", `CREATE TABLE c (code TEXT CHECK (code LIKE 'AB%'))`, []string{"'AB1'", "'ab'", "'XAB'", "NULL"}},
		{"length()", `CREATE TABLE c (code TEXT CHECK (length(code) = 3))`, []string{"'abc'", "'ab'", "'abcd'", "NULL"}},
		{"NOT", `CREATE TABLE c (a INTEGER, b INTEGER, CHECK (NOT (a = b)))`, []string{"1, 2", "1, 1", "NULL, 1"}},
		{"IS NOT NULL OR", `CREATE TABLE c (a INTEGER, b INTEGER, CHECK (a IS NOT NULL OR b IS NOT NULL))`, []string{"1, NULL", "NULL, 2", "NULL, NULL"}},
		{"arithmetic", `CREATE TABLE c (a INTEGER, b INTEGER, CHECK (a * b < 100))`, []string{"9, 9", "10, 10", "-20, 20", "NULL, 5"}},
		{"CASE", `CREATE TABLE c (a INTEGER, b INTEGER, CHECK (CASE WHEN a > 0 THEN b > 0 ELSE 1 END))`, []string{"1, 1", "1, 0", "0, -5", "-1, 0"}},
		{"column comparison", `CREATE TABLE c (starts INTEGER, ends INTEGER, CHECK (ends >= starts))`, []string{"1, 2", "2, 2", "3, 2", "NULL, 1"}},
		{"column-level", `CREATE TABLE c (qty INTEGER NOT NULL CHECK (qty > 0 AND qty <= 100))`, []string{"1", "100", "0", "101"}},
		{"abs / upper", `CREATE TABLE c (a INTEGER, s TEXT, CHECK (abs(a) < 5 AND upper(s) = s))`, []string{"3, 'AB'", "-4, 'X'", "6, 'A'", "1, 'ab'"}},
	}
	ctx := context.Background()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d, err := Open(":memory:", Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			path := t.TempDir() + "/ref.db"
			if _, err := d.Exec(ctx, c.ddl); err != nil {
				t.Fatalf("cqlite rejected the table: %v", err)
			}
			runSQLiteScript(t, path, []string{c.ddl})
			for _, vals := range c.rows {
				q := "INSERT INTO c VALUES (" + vals + ")"
				_, mine := d.Exec(ctx, q)
				_, theirs := trySQLiteScriptQuery(path, []string{q})
				if (mine == nil) != (theirs == nil) {
					t.Errorf("%s: %s\n  cqlite error: %v\n  sqlite error: %v", c.name, q, mine, theirs)
				}
			}
			// UPDATE is checked the same way.
			if c.name == "BETWEEN" {
				d.Exec(ctx, `INSERT INTO c VALUES (5)`)
				_, e1 := d.Exec(ctx, `UPDATE c SET n = 50 WHERE n = 5`)
				if e1 == nil {
					t.Error("an UPDATE that violates the CHECK was accepted")
				}
			}
		})
	}
	_ = fmt.Sprint
}
