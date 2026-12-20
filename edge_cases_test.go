package cqlite

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// Regression tests for edge cases found while hardening the engine. They are
// expectation-based (not oracle-based) because they cover behaviour that is
// either engine-specific or an intentional extension.

func edgeDB(t *testing.T) (*DB, context.Context) {
	t.Helper()
	d, ctx := geoDB(t)
	for _, s := range auditSetup {
		if _, err := d.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	return d, ctx
}

func rowsText(d *DB, ctx context.Context, q string, args ...any) string {
	rows, err := d.Query(ctx, q, args...)
	if err != nil {
		return "ERR: " + err.Error()
	}
	var out [][]any
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		out = append(out, append([]any(nil), r...))
	}
	return fmt.Sprint(out)
}

func execText(d *DB, ctx context.Context, q string, args ...any) string {
	res, err := d.Exec(ctx, q, args...)
	if err != nil {
		return "ERR: " + err.Error()
	}
	return fmt.Sprintf("ok affected=%d", res.RowsAffected)
}

type edgeCase struct {
	name, got, want string
	contains        bool // want is a substring (for error messages)
}

func checkEdges(t *testing.T, cases []edgeCase) {
	t.Helper()
	for _, c := range cases {
		ok := c.got == c.want
		if c.contains {
			ok = strings.Contains(c.got, c.want)
		}
		if !ok {
			t.Errorf("%s:\n   got  %s\n   want %s", c.name, c.got, c.want)
		}
	}
}

func TestEdgeParameters(t *testing.T) {
	d, ctx := edgeDB(t)
	checkEdges(t, []edgeCase{
		{"?NNN numbered, reused", rowsText(d, ctx, `SELECT ?1, ?2, ?1`, int64(7), int64(8)), "[[7 8 7]]", false},
		{"?NNN out of order", rowsText(d, ctx, `SELECT ?2 - ?1`, int64(1), int64(10)), "[[9]]", false},
		{"bare ? after ?NNN continues after the largest", rowsText(d, ctx, `SELECT ?2, ?`, int64(1), int64(2), int64(3)), "[[2 3]]", false},
		{"unbound parameter that is reached", rowsText(d, ctx, `SELECT ?`), "not enough bind parameters", true},
		{"extra arguments are ignored", rowsText(d, ctx, `SELECT ?`, int64(1), int64(2)), "[[1]]", false},
		{"named parameter reused", rowsText(d, ctx, `SELECT :a + :a`, Named("a", int64(4))), "[[8]]", false},
		{"nil binds NULL", rowsText(d, ctx, `SELECT id FROM w WHERE score IS ?`, nil), "[[4]]", false},
		{"[]byte binds a blob", rowsText(d, ctx, `SELECT typeof(?)`, []byte("x")), "[[blob]]", false},
		{"LIMIT/OFFSET parameters", rowsText(d, ctx, `SELECT id FROM w ORDER BY id LIMIT ? OFFSET ?`, int64(2), int64(1)), "[[2] [3]]", false},
		{"out-of-range index", rowsText(d, ctx, `SELECT ?0`), "out of range", true},
	})
	if n := countPlaceholders(`SELECT ?1, ?2, ?1, ?`); n != 3 {
		t.Errorf("countPlaceholders(?1,?2,?1,?) = %d, want 3", n)
	}
}

func TestEdgeScripts(t *testing.T) {
	d, ctx := edgeDB(t)
	checkEdges(t, []edgeCase{
		{"only semicolons", execText(d, ctx, `;;`), "ok affected=0", false},
		{"only a comment", execText(d, ctx, `-- nothing here`), "ok affected=0", false},
		{"trailing comment", rowsText(d, ctx, `SELECT 1; -- done`), "[[1]]", false},
		{"Query returns the last statement", rowsText(d, ctx, `SELECT 1; SELECT 2`), "[[2]]", false},
		{"SELECT inside an Exec script is allowed", execText(d, ctx, `SELECT 1; CREATE TABLE s0(a)`), "ok affected=0", false},
		{"failure names the statement", execText(d, ctx, `CREATE TABLE s1(a); INSERT INTO nope VALUES (1); CREATE TABLE s2(a)`), "statement 2 of 3", true},
		{"statements before the failure stay (autocommit)", rowsText(d, ctx, `SELECT count(*) FROM s1`), "[[0]]", false},
		{"statements after the failure do not run", rowsText(d, ctx, `SELECT count(*) FROM sqlite_schema WHERE name = 's2'`), "[[0]]", false},
		{"explicit transaction commits", execText(d, ctx, `BEGIN; CREATE TABLE s3(a); INSERT INTO s3 VALUES (1); COMMIT;`), "ok affected=1", false},
		{"explicit transaction rolls back", execText(d, ctx, `BEGIN; INSERT INTO s3 VALUES (2); ROLLBACK;`), "ok affected=1", false},
		{"rolled back row is gone", rowsText(d, ctx, `SELECT count(*) FROM s3`), "[[1]]", false},
		{"parameters are rejected", execText(d, ctx, `INSERT INTO s3 VALUES (?); SELECT 1`, int64(1)), "not supported in multi-statement", true},
		{"semicolon inside a string", execText(d, ctx, `INSERT INTO s3 VALUES ('a;b'); INSERT INTO s3 VALUES (9)`), "ok affected=2", false},
		{"trigger body keeps its semicolons", execText(d, ctx, `CREATE TABLE lg(m); CREATE TRIGGER tg AFTER INSERT ON s3 BEGIN INSERT INTO lg VALUES ('x'); INSERT INTO lg VALUES (CASE WHEN 1 THEN 'y' END); END; INSERT INTO s3 VALUES (5)`), "ok affected=1", false},
		{"trigger fired twice-per-row body", rowsText(d, ctx, `SELECT count(*) FROM lg`), "[[2]]", false},
	})
	// Scripts on a transaction run inside it.
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO s3 VALUES (100); INSERT INTO s3 VALUES (101)`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := rowsText(d, ctx, `SELECT count(*) FROM s3 WHERE typeof(a) = 'integer' AND a >= 100`); got != "[[0]]" {
		t.Errorf("script inside a rolled-back Tx leaked rows: %s", got)
	}
	// Oversized scripts are refused before they are split.
	small, err := Open(":memory:", Options{MaxSQLBytes: 64})
	if err != nil {
		t.Fatal(err)
	}
	defer small.Close()
	big := strings.Repeat("SELECT 1; ", 50)
	if _, err := small.Exec(ctx, big); err == nil {
		t.Error("a script larger than MaxSQLBytes must be rejected")
	}
}

func TestEdgeCTEWrites(t *testing.T) {
	d, ctx := edgeDB(t)
	checkEdges(t, []edgeCase{
		{"INSERT ... WITH inside", execText(d, ctx, `CREATE TABLE d1(a); INSERT INTO d1 WITH x(v) AS (VALUES (1),(2)) SELECT v FROM x`), "ok affected=2", false},
		{"INSERT OR REPLACE with CTE", execText(d, ctx, `WITH x AS (SELECT 1 AS v) INSERT OR REPLACE INTO d1 SELECT v FROM x`), "ok affected=1", false},
		{"UPDATE FROM CTE (VALUES)", execText(d, ctx, `WITH x(id, n) AS (VALUES (1,'one'),(2,'two')) UPDATE w SET name = x.n FROM x WHERE w.id = x.id`), "ok affected=2", false},
		{"  rows updated", rowsText(d, ctx, `SELECT group_concat(name) FROM (SELECT name FROM w ORDER BY id LIMIT 3)`), "[[one,two,Carol]]", false},
		{"UPDATE FROM plain table", execText(d, ctx, `CREATE TABLE src(id, n); INSERT INTO src VALUES (3,'three'); UPDATE w SET name = src.n FROM src WHERE w.id = src.id`), "ok affected=2", false}, // INSERT + UPDATE: a script sums its statements
		{"UPDATE FROM with alias", execText(d, ctx, `UPDATE w SET name = s.n FROM src AS s WHERE s.id = w.id`), "ok affected=1", false},
		{"DELETE ... RETURNING with CTE", rowsText(d, ctx, `WITH g AS (SELECT 7 AS i) DELETE FROM w WHERE id IN (SELECT i FROM g) RETURNING id`), "[[7]]", false},
		{"upsert driven by a CTE", execText(d, ctx, `CREATE TABLE u1(k PRIMARY KEY, n); WITH s AS (SELECT 'a' k, 1 n) INSERT INTO u1 SELECT k, n FROM s ON CONFLICT(k) DO UPDATE SET n = n + 1`), "ok affected=1", false},
		{"upsert conflict path", execText(d, ctx, `WITH s AS (SELECT 'a' k, 1 n) INSERT INTO u1 SELECT k, n FROM s WHERE true ON CONFLICT(k) DO UPDATE SET n = n + 1`), "ok affected=1", false},
		{"  upserted value", rowsText(d, ctx, `SELECT n FROM u1`), "[[2]]", false},
		{"UPDATE SET with a nested WITH subquery", execText(d, ctx, `CREATE TABLE s9(a); INSERT INTO s9 VALUES (9); UPDATE s9 SET a = (WITH q AS (SELECT 42 v) SELECT v FROM q) WHERE a = 9`), "ok affected=2", false},
		{"  result", rowsText(d, ctx, `SELECT a FROM s9`), "[[42]]", false},
		{"INSERT VALUES with a subquery", execText(d, ctx, `INSERT INTO s9 VALUES ((SELECT max(a) FROM s9) + 1)`), "ok affected=1", false},
		{"  result", rowsText(d, ctx, `SELECT max(a) FROM s9`), "[[43]]", false},
		{"duplicate CTE name", rowsText(d, ctx, `WITH a AS (SELECT 1), a AS (SELECT 2) SELECT * FROM a`), "duplicate WITH table name", true},
		{"CTE column count mismatch", rowsText(d, ctx, `WITH a(x, y) AS (SELECT 1) SELECT * FROM a`), "has 1 values for 2 columns", true},
		{"recursive CTE, negative LIMIT is unlimited", rowsText(d, ctx, `WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n < 4 LIMIT -1) SELECT count(*) FROM r`), "[[4]]", false},
		{"recursive CTE, negative OFFSET is zero", rowsText(d, ctx, `WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r LIMIT 3 OFFSET -2) SELECT group_concat(n) FROM r`), "[[1,2,3]]", false},
	})
}

func TestEdgeLimitsDoNotPanic(t *testing.T) {
	d, ctx := edgeDB(t)
	checkEdges(t, []edgeCase{
		{"max int64 LIMIT with OFFSET", rowsText(d, ctx, `SELECT id FROM w LIMIT 9223372036854775807 OFFSET 5`), "[[6] [7]]", false},
		{"max int64 LIMIT, ORDER BY", rowsText(d, ctx, `SELECT id FROM w ORDER BY id LIMIT 9223372036854775807 OFFSET 6`), "[[7]]", false},
		{"max int64 OFFSET", rowsText(d, ctx, `SELECT id FROM w ORDER BY id LIMIT 3 OFFSET 9223372036854775807`), "[]", false},
		{"max int64 LIMIT + OFFSET (flat plan)", rowsText(d, ctx, `SELECT id, name FROM w LIMIT 9223372036854775807 OFFSET 9223372036854775807`), "[]", false},
		{"negative LIMIT and OFFSET", rowsText(d, ctx, `SELECT count(*) FROM (SELECT id FROM w LIMIT -1 OFFSET -3)`), "[[7]]", false},
		{"LIMIT 0", rowsText(d, ctx, `SELECT id FROM w LIMIT 0`), "[]", false},
		{"LIMIT as a parameter at int64 max", rowsText(d, ctx, `SELECT id FROM w ORDER BY id LIMIT ? OFFSET ?`, int64(9223372036854775807), int64(6)), "[[7]]", false},
	})
}

func TestEdgeLogicAndPatterns(t *testing.T) {
	d, ctx := edgeDB(t)
	checkEdges(t, []edgeCase{
		{"! is NOT", rowsText(d, ctx, `SELECT !1, !0, !NULL, !!1, !!0, !'abc', !'1abc'`), "[[0 1 <nil> 1 0 1 0]]", false},
		{"!(...) in WHERE", rowsText(d, ctx, `SELECT id FROM w WHERE !(score > 70) ORDER BY id`), "[[3] [6] [7]]", false},
		{"!EXISTS", rowsText(d, ctx, `SELECT id FROM w WHERE !EXISTS (SELECT 1 FROM w x WHERE x.parent = w.id) ORDER BY id`), "[[4] [5] [6] [7]]", false},
		{"! binds tighter than comparison", rowsText(d, ctx, `SELECT !1 + 1, 5 - !0`), "[[1 4]]", false},
		{"!= still means not equal", rowsText(d, ctx, `SELECT 1 != 2, 1 != 1`), "[[1 0]]", false},
		{"! with LIKE / GLOB", rowsText(d, ctx, `SELECT id FROM w WHERE !(name LIKE 'a%') AND !(name GLOB '[A-Z]*') ORDER BY id`), "[[2] [4] [6]]", false},
		{"!~ is a regex operator, not NOT ~", rowsText(d, ctx, `SELECT id FROM w WHERE name !~ '^[A-Za-z]' ORDER BY id`), "[[6]]", false},
		{"unbalanced regex is an error", rowsText(d, ctx, `SELECT 'a' REGEXP '('`), "invalid regular expression", true},
		{"backreferences are rejected, not silently wrong", rowsText(d, ctx, `SELECT 'aa' REGEXP '(a)\1'`), "invalid regular expression", true},
		{"REGEXP on non-text", rowsText(d, ctx, `SELECT 12345 REGEXP '^1.*5$'`), "[[1]]", false},
		{"invalid UTF-8 does not crash REGEXP", rowsText(d, ctx, `SELECT CAST(x'ff' AS TEXT) REGEXP 'a'`), "[[0]]", false},
		{"LIKE ESCAPE longer than one character", rowsText(d, ctx, `SELECT 'a' LIKE 'a' ESCAPE 'xy'`), "ESCAPE expression must be a single character", true},
	})
}

func TestEdgeDivergencesAreDeliberate(t *testing.T) {
	// Documented differences from SQLite, pinned so a change is noticed.
	d, ctx := edgeDB(t)
	// Ambiguous unqualified column names resolve to one side instead of erroring.
	if got := rowsText(d, ctx, `WITH t AS (SELECT 1 AS n UNION ALL SELECT 2) SELECT count(*) FROM t t1, t t2 WHERE t1.n < t2.n`); got != "[[1]]" {
		t.Errorf("self-join through aliases: %s", got)
	}
	// An unknown function on a branch that is never evaluated is not reported.
	if got := rowsText(d, ctx, `SELECT 0 AND no_such_fn(1)`); got != "[[0]]" {
		t.Errorf("short-circuited unknown function: %s", got)
	}
}

func TestEdgeRecursiveCTETermination(t *testing.T) {
	d, ctx := edgeDB(t)
	SetMaxRecursiveCTERows(5000)
	defer SetMaxRecursiveCTERows(0)
	done := make(chan string, 1)
	go func() {
		done <- rowsText(d, ctx, `WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r) SELECT count(*) FROM r`)
	}()
	select {
	case got := <-done:
		if !strings.Contains(got, "exceeded 5000 rows") {
			t.Errorf("runaway recursion should hit the configured row cap, got %s", got)
		}
	case <-time.After(60 * time.Second):
		t.Fatal("runaway recursive CTE did not stop")
	}
}

func TestEdgeOperatorWordsAsIdentifiers(t *testing.T) {
	d, ctx := edgeDB(t)
	checkEdges(t, []edgeCase{
		{"alias named regexp", rowsText(d, ctx, `SELECT id regexp FROM w WHERE id = 1`), "[[1]]", false},
		{"alias named ilike", rowsText(d, ctx, `SELECT id ilike FROM w WHERE id = 1`), "[[1]]", false},
		{"alias named similar", rowsText(d, ctx, `SELECT id similar FROM w WHERE id = 1`), "[[1]]", false},
		{"column named regexp used as an operand", rowsText(d, ctx, `WITH t(regexp) AS (SELECT 'a') SELECT regexp FROM t`), "[[a]]", false},
		{"REGEXP operator still works", rowsText(d, ctx, `SELECT 'abc' REGEXP 'b'`), "[[1]]", false},
		{"NOT REGEXP still works", rowsText(d, ctx, `SELECT 'abc' NOT REGEXP 'z'`), "[[1]]", false},
		{"SIMILAR TO still works", rowsText(d, ctx, `SELECT 'abc' SIMILAR TO 'a%'`), "[[1]]", false},
	})
}
