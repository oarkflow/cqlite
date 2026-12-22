package cqlite

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// auditQueries compares every query against the sqlite3 oracle and reports
// every divergence rather than stopping at the first.
func auditQueries(t *testing.T, setup, queries []string) {
	t.Helper()
	ctx := context.Background()
	d, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for _, s := range setup {
		if _, err := d.Exec(ctx, s); err != nil {
			t.Fatalf("setup %q: %v", s, err)
		}
	}
	dbPath := t.TempDir() + "/o.db"
	runSQLiteScript(t, dbPath, setup)
	bad := 0
	for _, q := range queries {
		var custom string
		rows, err := d.Query(ctx, q)
		if err != nil {
			custom = "ERR: " + err.Error()
		} else {
			var res [][]string
			for r, ok := rows.Next(); ok; r, ok = rows.Next() {
				res = append(res, normalizeRow(r))
			}
			custom = fmt.Sprint(res)
		}
		raw, serr := trySQLiteQuery(dbPath, q)
		var oracle string
		if serr != nil {
			oracle = "ERR: " + strings.TrimPrefix(serr.Error(), "in prepare, ")
		} else if raw == "" {
			oracle = fmt.Sprint([][]string(nil))
		} else {
			var res [][]string
			for _, line := range splitLines(raw) {
				res = append(res, canonSQLiteCells(splitTabs(line)))
			}
			oracle = fmt.Sprint(res)
		}
		if custom != oracle {
			bad++
			t.Errorf("\nQ: %s\n  cqlite: %s\n  sqlite: %s", q, custom, oracle)
		}
	}
	if bad > 0 {
		t.Logf("%d/%d queries diverge", bad, len(queries))
	}
}

func splitLines(s string) []string {
	var out []string
	cur := ""
	for _, c := range s {
		if c == '\n' {
			out = append(out, cur)
			cur = ""
		} else {
			cur += string(c)
		}
	}
	return out
}
func splitTabs(s string) []string {
	var out []string
	cur := ""
	for _, c := range s {
		if c == '\t' {
			out = append(out, cur)
			cur = ""
		} else {
			cur += string(c)
		}
	}
	return append(out, cur)
}

// auditSetup is the shared fixture for the parity tests below.
var auditSetup = []string{
	`CREATE TABLE w (id INTEGER PRIMARY KEY, name TEXT, email TEXT, score INTEGER, grp TEXT, parent INTEGER)`,
	`INSERT INTO w VALUES (1,'Alice','alice@example.com',90,'a',NULL),(2,'bob','Bob@Test.org',75,'b',1),(3,'Carol','carol@example.com',60,'a',1),(4,'dave_x','dave@x.io',NULL,'c',2),(5,'Eve%','eve@test.org',88,'b',2),(6,'Ünal','unal@ex.com',70,'a',3),(7,'a.b','a_b@c.d',55,NULL,3)`,
}

func TestParityPatternMatching(t *testing.T) {
	requireSQLite3(t)
	queries := []string{
		`SELECT name FROM w WHERE name LIKE 'a%' ORDER BY id`,
		`SELECT name FROM w WHERE name LIKE '%L%' ORDER BY id`,
		`SELECT name FROM w WHERE name LIKE '_ob' ORDER BY id`,
		`SELECT name FROM w WHERE name NOT LIKE '%a%' ORDER BY id`,
		`SELECT name FROM w WHERE name LIKE 'dave\_x' ESCAPE '\' ORDER BY id`,
		`SELECT name FROM w WHERE name LIKE 'Eve\%' ESCAPE '\' ORDER BY id`,
		`SELECT name FROM w WHERE name LIKE 'dave_x' ORDER BY id`,
		`SELECT 'ABC' LIKE 'abc', 'abc' LIKE 'ABC', 'é' LIKE 'É', 'a' LIKE NULL, NULL LIKE 'a'`,
		`SELECT name FROM w WHERE email LIKE '%@%.org' ORDER BY id`,
		`SELECT name FROM w WHERE name GLOB 'A*' ORDER BY id`,
		`SELECT name FROM w WHERE name GLOB '[a-c]*' ORDER BY id`,
		`SELECT name FROM w WHERE name GLOB '[^a-c]*' ORDER BY id`,
		`SELECT name FROM w WHERE name GLOB '?ob' ORDER BY id`,
		`SELECT name FROM w WHERE name NOT GLOB '*[0-9]*' ORDER BY id`,
		`SELECT 'abc' GLOB 'a*', 'ABC' GLOB 'a*', 'a.b' GLOB 'a.b', 'a*b' GLOB 'a[*]b'`,
		`SELECT like('a%','abc'), like('A%','abc'), glob('a*','abc'), like('a\%','a%','\')`,
		`SELECT name FROM w WHERE name REGEXP '^[A-Z]' ORDER BY id`,
		`SELECT name FROM w WHERE email REGEXP '@(test|ex)\.' ORDER BY id`,
		`SELECT name FROM w WHERE name NOT REGEXP 'a' ORDER BY id`,
		`SELECT regexp('a+','caat'), regexp('^b','abc')`,
		`SELECT name FROM w WHERE name MATCH 'x' ORDER BY id`,
		`SELECT instr(email,'@'), substr(email,1,instr(email,'@')-1) FROM w ORDER BY id`,
		`SELECT name FROM w WHERE lower(name) LIKE 'b%' OR upper(name) GLOB 'C*' ORDER BY id`,
		`SELECT name FROM w WHERE name LIKE '%' || 'o' || '%' ORDER BY id`,
		`SELECT name FROM w WHERE name LIKE (SELECT 'a%') ORDER BY id`,
		`SELECT count(*) FROM w WHERE email LIKE '%@example.com'`,
		`SELECT name FROM w WHERE score LIKE '9%' ORDER BY id`,
	}
	if hasSQLiteICULike() {
		t.Log("sqlite3 oracle has ICU Unicode LIKE folding; skipping the standard SQLite ASCII-only LIKE comparison")
		filtered := queries[:0]
		for _, query := range queries {
			if strings.Contains(query, "'é' LIKE 'É'") {
				continue
			}
			filtered = append(filtered, query)
		}
		queries = filtered
	}
	auditQueries(t, auditSetup, queries)
}

func TestParityCase(t *testing.T) {
	requireSQLite3(t)
	auditQueries(t, auditSetup, []string{
		`SELECT name, CASE WHEN score >= 80 THEN 'high' WHEN score >= 60 THEN 'mid' ELSE 'low' END FROM w ORDER BY id`,
		`SELECT name, CASE grp WHEN 'a' THEN 1 WHEN 'b' THEN 2 END FROM w ORDER BY id`,
		`SELECT name, CASE WHEN score IS NULL THEN 'none' ELSE 'some' END FROM w ORDER BY id`,
		`SELECT CASE WHEN 1 THEN 'x' END, CASE WHEN 0 THEN 'x' END, CASE NULL WHEN NULL THEN 1 ELSE 2 END`,
		`SELECT CASE 1 WHEN 1 THEN CASE 2 WHEN 2 THEN 'nested' END END`,
		`SELECT grp, sum(CASE WHEN score >= 70 THEN 1 ELSE 0 END), count(CASE WHEN score IS NULL THEN 1 END) FROM w GROUP BY grp ORDER BY grp`,
		`SELECT name FROM w ORDER BY CASE WHEN grp = 'a' THEN 0 ELSE 1 END, name`,
		`SELECT name FROM w WHERE CASE WHEN score > 80 THEN 1 ELSE 0 END = 1 ORDER BY id`,
		`SELECT CASE WHEN 1=1 THEN 1 ELSE 1/0 END`,
		`SELECT typeof(CASE WHEN 1 THEN 1 ELSE 'a' END), typeof(CASE WHEN 0 THEN 1.5 ELSE 2 END)`,
		`SELECT CASE name WHEN 'bob' THEN 'B' WHEN 'Alice' THEN 'A' ELSE upper(substr(name,1,1)) END FROM w ORDER BY id`,
		`SELECT grp, CASE WHEN count(*) > 2 THEN 'big' ELSE 'small' END FROM w GROUP BY grp ORDER BY grp`,
		`SELECT iif(score>80,'hi','lo'), coalesce(score,-1), nullif(grp,'a'), ifnull(grp,'?') FROM w ORDER BY id`,
		`SELECT name, CASE WHEN score BETWEEN 60 AND 80 THEN 'mid' WHEN name LIKE 'A%' THEN 'A' END FROM w ORDER BY id`,
		`SELECT sum(CASE grp WHEN 'a' THEN score END), avg(CASE WHEN grp='b' THEN score END) FROM w`,
		`SELECT CASE WHEN EXISTS (SELECT 1 FROM w WHERE score > 89) THEN 'y' ELSE 'n' END`,
		`SELECT CASE WHEN (SELECT max(score) FROM w) > 80 THEN 'y' ELSE 'n' END`,
	})
}

func TestParityCTEs(t *testing.T) {
	requireSQLite3(t)
	auditQueries(t, auditSetup, []string{
		`WITH a AS (SELECT id, score FROM w WHERE score > 60), b AS (SELECT id FROM a WHERE score < 90) SELECT id FROM b ORDER BY id`,
		`WITH a(x) AS (SELECT 1 UNION ALL SELECT 2), b(y) AS (SELECT x*10 FROM a) SELECT x, y FROM a, b ORDER BY x, y`,
		`WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM t WHERE n < 5) SELECT sum(n), count(*) FROM t`,
		`WITH RECURSIVE tree(id, name, depth) AS (SELECT id, name, 0 FROM w WHERE parent IS NULL UNION ALL SELECT w.id, w.name, tree.depth+1 FROM w JOIN tree ON w.parent = tree.id) SELECT id, name, depth FROM tree ORDER BY id`,
		`WITH RECURSIVE anc(id, path) AS (SELECT id, name FROM w WHERE id = 6 UNION ALL SELECT w.id, anc.path || '<' || w.name FROM w JOIN anc ON w.id = (SELECT parent FROM w x WHERE x.id = anc.id)) SELECT path FROM anc ORDER BY length(path) DESC LIMIT 1`,
		`WITH RECURSIVE c(n) AS (VALUES(1) UNION SELECT (n*2)%7 FROM c) SELECT n FROM c ORDER BY n`,
		`WITH RECURSIVE fib(a,b) AS (SELECT 0,1 UNION ALL SELECT b,a+b FROM fib WHERE b < 100) SELECT group_concat(a) FROM fib`,
		`WITH RECURSIVE a(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM a WHERE n<3), b(m) AS (SELECT n FROM a UNION ALL SELECT m+10 FROM b WHERE m<30) SELECT m FROM b ORDER BY m`,
		`WITH s AS (SELECT grp, sum(score) t FROM w GROUP BY grp) SELECT grp, t, t*100.0/(SELECT sum(t) FROM s) FROM s ORDER BY grp`,
		`WITH a AS MATERIALIZED (SELECT id FROM w WHERE id<3), b AS NOT MATERIALIZED (SELECT id FROM w WHERE id>5) SELECT id FROM a UNION ALL SELECT id FROM b ORDER BY id`,
		`WITH a AS (SELECT 1 x) SELECT * FROM a UNION SELECT 2 ORDER BY 1`,
		`WITH a AS (SELECT id FROM w) SELECT count(*) FROM a WHERE id IN (SELECT id FROM a WHERE id > 3)`,
		`WITH a AS (SELECT id, score FROM w), r AS (SELECT id, score, rank() OVER (ORDER BY score DESC) rk FROM a WHERE score IS NOT NULL) SELECT id, rk FROM r WHERE rk <= 3 ORDER BY rk, id`,
		`WITH t AS (SELECT * FROM w WHERE grp='a') SELECT t.name, u.name FROM t JOIN t u ON u.id = t.parent ORDER BY t.id`,
		`WITH nums(n) AS (VALUES (1),(2),(3)) SELECT n*n FROM nums WHERE n IN (SELECT n FROM nums WHERE n > 1) ORDER BY 1`,
		`SELECT * FROM (WITH q AS (SELECT 5 v) SELECT v+1 FROM q)`,
		`SELECT (WITH q AS (SELECT 5 v) SELECT v*2 FROM q)`,
		`SELECT id FROM w WHERE id IN (WITH q AS (SELECT 2 v) SELECT v FROM q)`,
		`WITH RECURSIVE d(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM d LIMIT 4) SELECT x FROM d`,
		`WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM cnt WHERE x<1000) SELECT count(*), max(x) FROM cnt`,
	})
}

func TestParityCTEWrites(t *testing.T) {
	requireSQLite3(t)
	setup := append([]string{}, auditSetup...)
	setup = append(setup,
		`CREATE TABLE log (id INTEGER PRIMARY KEY, msg TEXT)`,
		`WITH src AS (SELECT id, name FROM w WHERE id < 3) INSERT INTO log(msg) SELECT name FROM src`,
		`WITH hi AS (SELECT id FROM w WHERE score > 80) UPDATE w SET grp = 'top' WHERE id IN (SELECT id FROM hi)`,
		`WITH low AS (SELECT id FROM w WHERE score < 60) DELETE FROM w WHERE id IN (SELECT id FROM low)`,
		`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<5) INSERT INTO log(msg) SELECT 'n' || i FROM n`,
	)
	auditQueries(t, setup, []string{
		`SELECT msg FROM log ORDER BY id`,
		`SELECT id, grp FROM w ORDER BY id`,
	})
}

func TestParityCTEComplex(t *testing.T) {
	requireSQLite3(t)
	auditQueries(t, auditSetup, []string{
		// shadowing a real table, nested WITH, chained dependencies
		`WITH w AS (SELECT 1 AS id, 'shadow' AS name) SELECT * FROM w`,
		`WITH a AS (SELECT id FROM w WHERE id<4), b AS (SELECT a.id, (SELECT count(*) FROM a x WHERE x.id <= a.id) rn FROM a) SELECT * FROM b ORDER BY id`,
		`SELECT (WITH q AS (SELECT max(score) m FROM w) SELECT m FROM q), (SELECT count(*) FROM w)`,
		`SELECT * FROM (WITH r(n) AS (VALUES(1),(2)) SELECT n FROM r) ORDER BY n DESC`,
		// set operations over CTEs
		`WITH x AS (SELECT id FROM w WHERE id<4), y AS (SELECT id FROM w WHERE id>2) SELECT id FROM x INTERSECT SELECT id FROM y`,
		`WITH x AS (SELECT id FROM w WHERE id<4), y AS (SELECT id FROM w WHERE id>2) SELECT id FROM x EXCEPT SELECT id FROM y ORDER BY id`,
		`WITH x AS (SELECT id FROM w WHERE id<3), y AS (SELECT id FROM w WHERE id>5) SELECT id FROM x UNION ALL SELECT id FROM y ORDER BY id DESC`,
		// aggregation / window over CTE
		`WITH t AS (SELECT grp, score FROM w WHERE score IS NOT NULL) SELECT grp, count(*), round(avg(score),1), max(score) FROM t GROUP BY grp HAVING count(*) > 1 ORDER BY grp`,
		`WITH t AS (SELECT id, grp, score FROM w WHERE score IS NOT NULL) SELECT id, sum(score) OVER (PARTITION BY grp ORDER BY id), row_number() OVER (ORDER BY score DESC) FROM t ORDER BY id`,
		// recursive patterns
		`WITH RECURSIVE dates(d) AS (SELECT '2024-01-30' UNION ALL SELECT date(d,'+1 day') FROM dates WHERE d < '2024-02-02') SELECT d FROM dates`,
		`WITH RECURSIVE r(n, s) AS (SELECT 1, 'a' UNION ALL SELECT n+1, s||'a' FROM r WHERE n<4) SELECT n, s FROM r WHERE n % 2 = 0`,
		`WITH RECURSIVE paths(id, path) AS (SELECT id, CAST(id AS TEXT) FROM w WHERE parent IS NULL UNION ALL SELECT w.id, paths.path||'/'||w.id FROM w JOIN paths ON w.parent=paths.id) SELECT path FROM paths ORDER BY path`,
		`WITH RECURSIVE x(a) AS (SELECT 1 UNION ALL SELECT a+1 FROM x LIMIT 5 OFFSET 2) SELECT a FROM x`,
		`WITH RECURSIVE sub(id) AS (SELECT id FROM w WHERE id=2 UNION SELECT w.id FROM w JOIN sub ON w.parent=sub.id) SELECT count(*), group_concat(id) FROM (SELECT id FROM sub ORDER BY id)`,
		// CTE + CASE + pattern matching together
		`WITH c AS (SELECT name, CASE WHEN name LIKE '%a%' THEN 'has_a' WHEN name GLOB '[A-Z]*' THEN 'upper' ELSE 'other' END kind FROM w) SELECT kind, count(*) FROM c GROUP BY kind ORDER BY kind`,
		`WITH c AS (SELECT email, substr(email, instr(email,'@')+1) dom FROM w) SELECT dom, count(*) FROM c WHERE dom REGEXP '\.(com|org)$' GROUP BY dom ORDER BY dom`,
		`WITH big AS (SELECT * FROM w WHERE score > 70) SELECT name FROM big WHERE name NOT LIKE '%o%' AND EXISTS (SELECT 1 FROM big b2 WHERE b2.id <> big.id AND b2.grp = big.grp) ORDER BY id`,
		`WITH t(a,b) AS (VALUES (1,'x'),(2,'y'),(3,'z')) SELECT a, b, CASE b WHEN 'y' THEN 'Y!' ELSE upper(b) END FROM t ORDER BY a`,
	})
}

func TestMultiStatementScripts(t *testing.T) {
	requireSQLite3(t)
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	script := `
		CREATE TABLE emp (id INTEGER PRIMARY KEY, name TEXT, mgr INTEGER, salary INTEGER);
		INSERT INTO emp VALUES (1,'ceo',NULL,300),(2,'cto',1,200),(3,'dev1',2,100),(4,'dev2',2,110),(5,'cfo',1,190);
		CREATE TABLE audit (id INTEGER PRIMARY KEY, note TEXT);
		WITH RECURSIVE chain(id, depth) AS (SELECT id, 0 FROM emp WHERE mgr IS NULL UNION ALL SELECT e.id, chain.depth+1 FROM emp e JOIN chain ON e.mgr = chain.id)
		INSERT INTO audit(note) SELECT 'depth ' || depth || ': ' || (SELECT name FROM emp WHERE emp.id = chain.id) FROM chain ORDER BY depth, id;
		WITH raise AS (SELECT id FROM emp WHERE salary < 150) UPDATE emp SET salary = salary + 10 WHERE id IN (SELECT id FROM raise);
		WITH gone AS (SELECT id FROM emp WHERE name LIKE 'cfo') DELETE FROM emp WHERE id IN (SELECT id FROM gone);
	`
	if _, err := d.Exec(ctx, script); err != nil {
		t.Fatalf("multi-statement Exec: %v", err)
	}
	rows, err := d.Query(ctx, `SELECT note FROM audit ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	var notes []string
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		notes = append(notes, fmt.Sprint(r[0]))
	}
	want := "[depth 0: ceo depth 1: cto depth 1: cfo depth 2: dev1 depth 2: dev2]"
	if fmt.Sprint(notes) != want {
		t.Errorf("audit notes = %v, want %s", notes, want)
	}
	rows, _ = d.Query(ctx, `SELECT group_concat(name || ':' || salary) FROM (SELECT * FROM emp ORDER BY id)`)
	r, _ := rows.Next()
	if r[0] != "ceo:300,cto:200,dev1:110,dev2:120" {
		t.Errorf("emp = %v", r[0])
	}
	// RETURNING from a CTE-driven write.
	rows, err = d.Query(ctx, `WITH t AS (SELECT 'x' v) INSERT INTO audit(note) SELECT v FROM t RETURNING id, note`)
	if err != nil {
		t.Fatalf("WITH ... INSERT RETURNING: %v", err)
	}
	if r, ok := rows.Next(); !ok || r[1] != "x" {
		t.Errorf("returning = %v", r)
	}
}

// Extensions SQLite does not have (PostgreSQL-style operators) are specified
// explicitly rather than compared against the oracle.
func TestPatternMatchingExtensions(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for _, s := range auditSetup {
		if _, err := d.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	names := func(q string) string {
		t.Helper()
		rows, err := d.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		var out []string
		for r, ok := rows.Next(); ok; r, ok = rows.Next() {
			out = append(out, fmt.Sprint(r[0]))
		}
		return fmt.Sprint(out)
	}
	cases := []struct{ q, want string }{
		{`SELECT name FROM w WHERE name ILIKE 'a%' ORDER BY id`, "[Alice a.b]"},
		{`SELECT name FROM w WHERE name NOT ILIKE '%A%' ORDER BY id`, "[bob Eve%]"},
		{`SELECT name FROM w WHERE name ILIKE 'ünal'`, "[Ünal]"},
		{`SELECT name FROM w WHERE name SIMILAR TO '(A|b)%' ORDER BY id`, "[Alice bob]"},
		{`SELECT name FROM w WHERE name NOT SIMILAR TO '[A-Z]%' ORDER BY id`, "[bob dave_x Ünal a.b]"},
		{`SELECT name FROM w WHERE name SIMILAR TO 'bo_'`, "[bob]"},
		{`SELECT name FROM w WHERE name ~ '^A' ORDER BY id`, "[Alice]"},
		{`SELECT name FROM w WHERE name ~* '^a' ORDER BY id`, "[Alice a.b]"},
		{`SELECT name FROM w WHERE name !~ '^[A-Z]' ORDER BY id`, "[bob dave_x Ünal a.b]"},
		{`SELECT name FROM w WHERE name !~* 'a' ORDER BY id`, "[bob Eve%]"},
		{`SELECT regexp('^b', name) FROM w WHERE id = 2`, "[1]"},
		{`SELECT ilike('A%', 'alice'), ilike('x', NULL)`, "[1]"},
		// '_' matches a character, not a byte; LIKE folds ASCII only (as SQLite)
		{`SELECT 'é' LIKE '_', 'é' LIKE 'É', 'Z' LIKE 'z'`, "[1]"},
		// || binds tighter than LIKE/GLOB/REGEXP
		{`SELECT name FROM w WHERE name GLOB 'A' || 'l*'`, "[Alice]"},
		{`SELECT name FROM w WHERE name REGEXP '^' || 'bo' ORDER BY id`, "[bob]"},
	}
	for _, c := range cases {
		got := names(c.q)
		if c.q == `SELECT 'é' LIKE '_', 'é' LIKE 'É', 'Z' LIKE 'z'` {
			rows, _ := d.Query(ctx, c.q)
			r, _ := rows.Next()
			got = fmt.Sprint(r)
			if got != "[1 0 1]" {
				t.Errorf("%s = %s", c.q, got)
			}
			continue
		}
		if c.q == `SELECT ilike('A%', 'alice'), ilike('x', NULL)` {
			rows, _ := d.Query(ctx, c.q)
			r, _ := rows.Next()
			if r[0] != int64(1) || r[1] != nil {
				t.Errorf("%s = %v", c.q, r)
			}
			continue
		}
		if got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.q, got, c.want)
		}
	}
	// Invalid patterns are errors, not silent non-matches.
	if _, err := d.Query(ctx, `SELECT 'a' REGEXP '('`); err == nil {
		t.Error("expected an error for an invalid regular expression")
	}
	// Pathological patterns must run in linear time (these hang a naive
	// backtracking matcher).
	long := strings.Repeat("a", 5000)
	for _, q := range []string{
		`SELECT '` + long + `' LIKE '%a%a%a%a%a%a%a%a%a%a%b'`,
		`SELECT '` + long + `' GLOB '*a*a*a*a*a*a*a*a*a*a*b'`,
		`SELECT '` + long + `' REGEXP '(a*)*b'`,
	} {
		done := make(chan struct{})
		go func() {
			rows, err := d.Query(ctx, q)
			if err != nil {
				t.Errorf("%.40s: %v", q, err)
			} else if r, _ := rows.Next(); r[0] != int64(0) {
				t.Errorf("%.40s = %v", q, r)
			}
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("pattern match did not finish: %.40s", q)
		}
	}
}
