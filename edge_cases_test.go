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
		{"a failing script is atomic: earlier statements are rolled back", rowsText(d, ctx, `SELECT count(*) FROM sqlite_schema WHERE name = 's1'`), "[[0]]", false},
		{"statements after the failure do not run", rowsText(d, ctx, `SELECT count(*) FROM sqlite_schema WHERE name = 's2'`), "[[0]]", false},
		{"explicit transaction commits", execText(d, ctx, `BEGIN; CREATE TABLE s3(a); INSERT INTO s3 VALUES (1); COMMIT;`), "ok affected=1", false},
		{"explicit transaction rolls back", execText(d, ctx, `BEGIN; INSERT INTO s3 VALUES (2); ROLLBACK;`), "ok affected=1", false},
		{"rolled back row is gone", rowsText(d, ctx, `SELECT count(*) FROM s3 WHERE a = 2`), "[[0]]", false},
		{"parameters are spread over the statements", execText(d, ctx, `INSERT INTO s3 VALUES (?); INSERT INTO s3 VALUES (?)`, int64(41), int64(42)), "ok affected=2", false},
		{"each statement got its own parameter", rowsText(d, ctx, `SELECT a FROM s3 WHERE a IN (41, 42) ORDER BY a`), "[[41] [42]]", false},
		{"named parameters reach every statement", execText(d, ctx, `INSERT INTO s3 VALUES (:v); INSERT INTO s3 VALUES (:v + 1)`, Named("v", int64(50))), "ok affected=2", false},
		{"too few parameters", execText(d, ctx, `INSERT INTO s3 VALUES (?); INSERT INTO s3 VALUES (?)`, int64(1)), "not enough bind parameters", true},
		{"too many parameters", execText(d, ctx, `INSERT INTO s3 VALUES (?); INSERT INTO s3 VALUES (1)`, int64(1), int64(2)), "bound parameters", true},
		{"query script with parameters", rowsText(d, ctx, `INSERT INTO s3 VALUES (?); SELECT count(*) FROM s3 WHERE a = ?`, int64(77), int64(77)), "[[1]]", false},
		{"a failing parameterised script rolls back", execText(d, ctx, `INSERT INTO s3 VALUES (?); INSERT INTO nope VALUES (?)`, int64(88), int64(1)), "statement 2 of 2", true},
		{"nothing from the failed script remains", rowsText(d, ctx, `SELECT count(*) FROM s3 WHERE a = 88`), "[[0]]", false},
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

func TestEdgeFormerDivergencesAreFixed(t *testing.T) {
	// Documented differences from SQLite, pinned so a change is noticed.
	d, ctx := edgeDB(t)
	// Qualified columns in a self-join through aliases are fine ...
	if got := rowsText(d, ctx, `WITH t AS (SELECT 1 AS n UNION ALL SELECT 2) SELECT count(*) FROM t t1, t t2 WHERE t1.n < t2.n`); got != "[[1]]" {
		t.Errorf("self-join through aliases: %s", got)
	}
	// ... but an unqualified name present in both sources is ambiguous, as in SQLite.
	for _, q := range []string{
		`WITH t AS (SELECT 1 AS n UNION ALL SELECT 2) SELECT n FROM t t1, t t2`,
		`WITH t AS (SELECT 1 AS n) SELECT 1 FROM t t1 JOIN t t2 ON n = 1`,
		`WITH t AS (SELECT 1 AS n) SELECT t1.n FROM t t1, t t2 WHERE n > 0`,
		`WITH t AS (SELECT 1 AS n) SELECT t1.n FROM t t1, t t2 ORDER BY n`,
	} {
		if got := rowsText(d, ctx, q); !strings.Contains(got, "ambiguous column name: n") {
			t.Errorf("%s: want ambiguous column error, got %s", q, got)
		}
	}
	// USING merges the column; a select alias wins in ORDER BY; qualified is fine.
	for _, q := range []string{
		`WITH t AS (SELECT 1 AS n) SELECT n FROM t t1 JOIN t t2 USING (n)`,
		`WITH t AS (SELECT 1 AS n) SELECT n FROM t t1 NATURAL JOIN t t2`,
		`WITH t AS (SELECT 1 AS n) SELECT t1.n AS n FROM t t1, t t2 ORDER BY n`,
	} {
		if got := rowsText(d, ctx, q); strings.Contains(got, "ambiguous") {
			t.Errorf("%s: must not be ambiguous, got %s", q, got)
		}
	}
	// An unknown function is reported even on a branch that is never evaluated.
	if got := rowsText(d, ctx, `SELECT 0 AND no_such_fn(1)`); !strings.Contains(got, "no such function: no_such_fn") {
		t.Errorf("short-circuited unknown function: %s", got)
	}
	if got := rowsText(d, ctx, `SELECT CASE WHEN 1 THEN 'ok' ELSE nope(2) END`); !strings.Contains(got, "no such function: nope") {
		t.Errorf("unknown function in an untaken CASE arm: %s", got)
	}
	if got := rowsText(d, ctx, `SELECT 0 AND abs(1), coalesce(NULL, 3), count(*) OVER ()`); strings.Contains(got, "no such function") {
		t.Errorf("built-in functions must resolve: %s", got)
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

func TestEdgeRecursiveCTEOuterLimit(t *testing.T) {
	d, ctx := edgeDB(t)
	SetMaxRecursiveCTERows(5000)
	defer SetMaxRecursiveCTERows(0)
	const cte = `WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r) `
	checkEdges(t, []edgeCase{
		{"outer LIMIT stops an unbounded CTE", rowsText(d, ctx, cte+`SELECT n FROM r LIMIT 5`), "[[1] [2] [3] [4] [5]]", false},
		{"LIMIT with OFFSET", rowsText(d, ctx, cte+`SELECT n FROM r LIMIT 3 OFFSET 4`), "[[5] [6] [7]]", false},
		{"WHERE keeps growing the budget until it is satisfied", rowsText(d, ctx, cte+`SELECT n FROM r WHERE n % 1000 = 0 LIMIT 3`), "[[1000] [2000] [3000]]", false},
		{"LIMIT as a parameter", rowsText(d, ctx, cte+`SELECT n * 2 FROM r LIMIT ?`, int64(3)), "[[2] [4] [6]]", false},
		{"LIMIT 0", rowsText(d, ctx, cte+`SELECT n FROM r LIMIT 0`), "[]", false},
		{"a CTE that ends by itself", rowsText(d, ctx, `WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n < 3) SELECT n FROM r LIMIT 10`), "[[1] [2] [3]]", false},
		{"ORDER BY still needs a bounded CTE", rowsText(d, ctx, cte+`SELECT n FROM r ORDER BY n LIMIT 2`), "exceeded 5000 rows", true},
		{"an unsatisfiable WHERE still reports the cap", rowsText(d, ctx, cte+`SELECT n FROM r WHERE n < 0 LIMIT 1`), "exceeded 5000 rows", true},
	})
}

func TestEdgeGeoAntimeridianPolygon(t *testing.T) {
	d, ctx := edgeDB(t)
	const fiji = `'{"type":"Polygon","coordinates":[[[177,-19],[-178,-19],[-178,-16],[177,-16],[177,-19]]]}'`
	checkEdges(t, []edgeCase{
		{"inside, east of the seam", rowsText(d, ctx, `SELECT geo_contains(`+fiji+`, -17.5, 179)`), "[[1]]", false},
		{"inside, west of the seam", rowsText(d, ctx, `SELECT geo_contains(`+fiji+`, -17.5, -179)`), "[[1]]", false},
		{"outside, the long way round", rowsText(d, ctx, `SELECT geo_contains(`+fiji+`, -17.5, 0)`), "[[0]]", false},
		{"distance across the seam", rowsText(d, ctx, `SELECT geo_distance_to(`+fiji+`, -17.5, 175, 'km') BETWEEN 200 AND 215`), "[[1]]", false},
	})
}

func TestEdgeUpsertFiresUpdateTriggersAndGroupAlias(t *testing.T) {
	d, ctx := edgeDB(t)
	checkEdges(t, []edgeCase{
		{"setup", execText(d, ctx, `CREATE TABLE ua(id INTEGER PRIMARY KEY, v INT); CREATE TABLE ulog(x TEXT);
			CREATE TRIGGER ua_u AFTER UPDATE ON ua BEGIN INSERT INTO ulog VALUES ('u:' || OLD.v || '>' || NEW.v); END;
			CREATE TRIGGER ua_i AFTER INSERT ON ua BEGIN INSERT INTO ulog VALUES ('i:' || NEW.v); END;
			INSERT INTO ua VALUES (1, 1)`), "ok affected=1", false},
		{"ON CONFLICT DO UPDATE fires the UPDATE trigger", execText(d, ctx, `INSERT INTO ua VALUES (1, 2) ON CONFLICT(id) DO UPDATE SET v = excluded.v`), "ok affected=1", false},
		{"trigger log", rowsText(d, ctx, `SELECT x FROM ulog ORDER BY rowid`), "[[i:1] [u:1>2]]", false},
		{"GROUP BY a select alias", rowsText(d, ctx, `SELECT upper(substr(name, 1, 1)) AS initial, count(*) FROM w GROUP BY initial ORDER BY initial LIMIT 2`), "[[A 2] [B 1]]", false},
	})
}

func TestEdgeDMLSubqueryIsEvaluatedBeforeChanges(t *testing.T) {
	d, ctx := edgeDB(t)
	checkEdges(t, []edgeCase{
		{"setup", execText(d, ctx, `CREATE TABLE dq(id INTEGER PRIMARY KEY, g TEXT); INSERT INTO dq VALUES (1,'a'),(2,'a'),(3,'a'),(4,'b')`), "ok affected=4", false},
		{"delete exactly one row via LIMIT 1", execText(d, ctx, `DELETE FROM dq WHERE rowid IN (SELECT rowid FROM dq WHERE g = 'a' LIMIT 1)`), "ok affected=1", false},
		{"update once, not once per row", execText(d, ctx, `UPDATE dq SET g = 'z' WHERE id = (SELECT min(id) FROM dq WHERE g = 'a')`), "ok affected=1", false},
		{"counts", rowsText(d, ctx, `SELECT g, count(*) FROM dq GROUP BY g ORDER BY g`), "[[a 1] [b 1] [z 1]]", false},
	})
}

func TestEdgeUpdatingIntegerPrimaryKeyMovesTheRow(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	d, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	d.Exec(ctx, `CREATE TABLE pk(id INTEGER PRIMARY KEY, v TEXT)`)
	d.Exec(ctx, `INSERT INTO pk VALUES (3,'a'),(4,'b')`)
	checkEdges(t, []edgeCase{
		{"update the key", execText(d, ctx, `UPDATE pk SET id = 30 WHERE id = 3`), "ok affected=1", false},
		{"found by the new key", rowsText(d, ctx, `SELECT rowid, id, v FROM pk WHERE id = 30`), "[[30 30 a]]", false},
		{"old key is gone", rowsText(d, ctx, `SELECT count(*) FROM pk WHERE id = 3`), "[[0]]", false},
		{"delete by the new key", execText(d, ctx, `DELETE FROM pk WHERE id = 30`), "ok affected=1", false},
		{"collision is rejected", execText(d, ctx, `UPDATE pk SET id = 4 WHERE id = 4`), "ok affected=1", false},
	})
	d.Exec(ctx, `INSERT INTO pk VALUES (5,'e')`)
	d.Exec(ctx, `UPDATE pk SET id = 50 WHERE id = 5`)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d, err = Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if got := rowsText(d, ctx, `SELECT rowid, id, v FROM pk ORDER BY id`); got != "[[4 4 b] [50 50 e]]" {
		t.Errorf("after reopen: %s", got)
	}
}

func TestEdgeJoinsAndSubqueriesKeepTheirMeaning(t *testing.T) {
	d, ctx := edgeDB(t)
	checkEdges(t, []edgeCase{
		{"setup", execText(d, ctx, `CREATE TABLE ja(id INTEGER PRIMARY KEY, k TEXT, n INTEGER); CREATE TABLE jb(id INTEGER PRIMARY KEY, k TEXT, n REAL, ci TEXT COLLATE NOCASE);
			INSERT INTO ja VALUES (1,'a',1),(2,'b',2),(3,NULL,3),(4,'a',4),(5,'z',5),(6,'q',6),(7,'r',7),(8,'s',8),(9,'t',9),(10,'u',10);
			INSERT INTO jb VALUES (1,'a',1.0,'X'),(2,'a',2.0,'Y'),(3,NULL,3.0,'x'),(4,'c',4.0,'y'),(5,'z',9.5,'Z'),(6,'q',6.0,'a'),(7,'r',7.0,'a'),(8,'s',8.0,'a'),(9,'t',9.0,'a'),(10,'u',10.0,'a')`), "ok affected=20", false},
		{"inner join on text key", rowsText(d, ctx, `SELECT ja.id, jb.id FROM ja JOIN jb ON ja.k = jb.k ORDER BY ja.id, jb.id LIMIT 5`), "[[1 1] [1 2] [4 1] [4 2] [5 5]]", false},
		{"int = real key", rowsText(d, ctx, `SELECT count(*) FROM ja JOIN jb ON ja.n = jb.n`), "[[9]]", false},
		{"NULL keys never match", rowsText(d, ctx, `SELECT count(*) FROM ja JOIN jb ON ja.k = jb.k WHERE ja.id = 3`), "[[0]]", false},
		{"left join keeps unmatched left rows", rowsText(d, ctx, `SELECT ja.id, jb.id FROM ja LEFT JOIN jb ON ja.k = jb.k AND jb.n > 1.5 WHERE ja.id IN (1,3) ORDER BY ja.id`), "[[1 2] [3 <nil>]]", false},
		{"right join", rowsText(d, ctx, `SELECT count(*) FROM ja RIGHT JOIN jb ON ja.k = jb.k`), "[[12]]", false},
		{"USING", rowsText(d, ctx, `SELECT count(*) FROM ja JOIN jb USING (k)`), "[[10]]", false},
		{"NOCASE collation is respected", rowsText(d, ctx, `SELECT count(*) FROM jb a JOIN jb b ON a.ci = b.ci WHERE a.id < 3 AND b.id < 5`), "[[4]]", false},
		{"comma join with WHERE equality", rowsText(d, ctx, `SELECT count(*) FROM ja, jb WHERE ja.k = jb.k AND jb.n > 1.5`), "[[8]]", false},
		{"comma join, equality under OR is not used to prune", rowsText(d, ctx, `SELECT count(*) FROM ja, jb WHERE ja.id = 1 AND (ja.k = jb.k OR jb.id = 4)`), "[[3]]", false},
		{"correlated EXISTS through an aliased table", rowsText(d, ctx, `SELECT id FROM ja WHERE NOT EXISTS (SELECT 1 FROM ja x WHERE x.n > ja.n) ORDER BY id`), "[[10]]", false},
		{"uncorrelated IN", rowsText(d, ctx, `SELECT id FROM ja WHERE k IN (SELECT k FROM jb WHERE n > 5) ORDER BY id`), "[[5] [6] [7] [8] [9] [10]]", false},
		{"scalar subquery computed once per statement", rowsText(d, ctx, `SELECT id FROM ja WHERE n = (SELECT max(n) FROM ja)`), "[[10]]", false},
		{"update with a subquery in WHERE", execText(d, ctx, `UPDATE ja SET n = n + 100 WHERE k IN (SELECT k FROM jb WHERE n > 5)`), "ok affected=6", false},
		{"trigger sees the changes made by earlier steps", execText(d, ctx, `CREATE TABLE tg(x INTEGER); CREATE TABLE tl(c INTEGER);
			CREATE TRIGGER tg_i AFTER INSERT ON tg BEGIN INSERT INTO tl SELECT count(*) FROM tl; END;
			INSERT INTO tg VALUES (1); INSERT INTO tg VALUES (2)`), "ok affected=2", false},
		{"subquery in a trigger is not stale", rowsText(d, ctx, `SELECT group_concat(c) FROM (SELECT c FROM tl ORDER BY rowid)`), "[[0,1]]", false},
	})
}
