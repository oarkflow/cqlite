package cqlite

import "testing"

// Edge-case batteries compared against the sqlite3 oracle (see auditQueries).

func TestParityEdgeBattery(t *testing.T) {
	requireSQLite3(t)
	auditQueries(t, auditSetup, []string{
		// LIKE / GLOB corner cases
		`SELECT 'a' LIKE '', '' LIKE '', '' LIKE '%', '' LIKE '_', NULL LIKE NULL`,
		`SELECT 'a%b' LIKE 'a\%b' ESCAPE '\', 'axb' LIKE 'a\%b' ESCAPE '\', 'a\b' LIKE 'a\\b' ESCAPE '\'`,
		`SELECT 'abc' LIKE 'a%c%', 'abc' LIKE '%%%', 'abc' LIKE 'a_c', 'ab' LIKE 'a_c'`,
		`SELECT 'a_b' LIKE 'a!_b' ESCAPE '!', 'a!b' LIKE 'a!!b' ESCAPE '!', 'a%' LIKE 'a!' ESCAPE '!'`,
		`SELECT 5 LIKE '5', 5.5 LIKE '5.%', x'41' LIKE 'A', 'A' LIKE x'61'`,
		`SELECT x'41' NOT LIKE 'A', x'41' GLOB 'A', 'A' GLOB x'41', x'41' GLOB 'a', like(x'41','A'), x'4142' LIKE 'a%'`,
		`SELECT 'abc' LIKE 'ABC' ESCAPE 'x', 'abc' LIKE 'a%' ESCAPE ''`,
		`SELECT 'a]' GLOB 'a[]]', 'ab' GLOB 'a[!b]', 'ac' GLOB 'a[!b]', 'a-' GLOB 'a[a-]', 'a-' GLOB 'a[-a]', 'ab' GLOB 'a[^b]'`,
		`SELECT 'abc' GLOB 'a[', 'a[' GLOB 'a[', 'abc' GLOB '', '' GLOB '', '' GLOB '*', '' GLOB '?'`,
		`SELECT 'a*' GLOB 'a[*]', 'a?' GLOB 'a[?]', 'AB' GLOB 'a*', 'é' GLOB '?', 'éa' GLOB '?a'`,
		`SELECT 'abc' GLOB '[a-c][a-c][a-c]', 'abd' GLOB '[a-c][a-c][a-c]', 'a' GLOB '[c-a]'`,
		// REGEXP corner cases
		`SELECT 'abc' REGEXP '', '' REGEXP '', NULL REGEXP 'a', 'a' REGEXP NULL`,
		`SELECT 5 REGEXP '^5$', 12.5 REGEXP '\.'`,
		// CASE edge cases
		`SELECT CASE WHEN NULL THEN 'a' ELSE 'b' END, CASE NULL WHEN NULL THEN 'a' ELSE 'b' END, CASE 1 WHEN 1.0 THEN 'eq' END`,
		`SELECT CASE '1' WHEN 1 THEN 'eq' ELSE 'ne' END, CASE 1 WHEN '1' THEN 'eq' ELSE 'ne' END`,
		`SELECT CASE WHEN 1 THEN NULL ELSE 1 END, typeof(CASE WHEN 0 THEN 1 END)`,
		`SELECT CASE 'a' WHEN 'A' THEN 1 ELSE 0 END, CASE 'a' COLLATE NOCASE WHEN 'A' THEN 1 ELSE 0 END`,
		`SELECT CASE WHEN 'abc' THEN 1 ELSE 0 END, CASE WHEN '1abc' THEN 1 ELSE 0 END, CASE WHEN 0.0 THEN 1 ELSE 0 END`,
		`SELECT CASE WHEN score > 80 THEN 'a' WHEN score > 60 THEN 'b' END FROM w ORDER BY id`,
		`SELECT sum(CASE WHEN score IS NULL THEN 1 ELSE 0 END), max(CASE WHEN grp='a' THEN score END), min(CASE WHEN grp='zz' THEN score END) FROM w`,
		`SELECT CASE WHEN count(*) = 0 THEN 'empty' ELSE 'rows' END FROM w WHERE id > 100`,
		`SELECT CASE WHEN max(score) IS NULL THEN 'none' ELSE 'some' END FROM w WHERE id > 100`,
		`SELECT grp, CASE WHEN sum(score) > 150 THEN 'hi' WHEN sum(score) IS NULL THEN 'null' ELSE 'lo' END FROM w GROUP BY grp ORDER BY grp`,
		`SELECT grp FROM w GROUP BY grp HAVING CASE WHEN count(*) > 1 THEN 1 ELSE 0 END ORDER BY grp`,
		`SELECT id FROM w ORDER BY CASE grp WHEN 'a' THEN 2 WHEN 'b' THEN 1 ELSE 3 END DESC, id`,
		// ORDER BY NULL placement and collations
		`SELECT score FROM w ORDER BY score`,
		`SELECT score FROM w ORDER BY score DESC`,
		`SELECT score FROM w ORDER BY score NULLS LAST`,
		`SELECT grp, count(*) c FROM w GROUP BY grp ORDER BY grp DESC`,
		`SELECT grp, count(*) FROM w GROUP BY grp ORDER BY 1 NULLS LAST`,
		`SELECT name FROM w ORDER BY name COLLATE NOCASE, id`,
		`SELECT name FROM w ORDER BY lower(name) DESC, id`,
		// CTE edge cases
		`WITH a(x) AS (SELECT 1), a2(x) AS (SELECT x+1 FROM a) SELECT * FROM a2`,
		`WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r LIMIT 0) SELECT n FROM r`,
		`WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r LIMIT 3 OFFSET -2) SELECT n FROM r`,
		`WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n < 3) SELECT n FROM r ORDER BY n DESC LIMIT 2`,
		`WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT 1 FROM r) SELECT n FROM r`,
		`WITH RECURSIVE r(n) AS (SELECT 5 UNION ALL SELECT n-1 FROM r WHERE n > 0) SELECT group_concat(n) FROM r`,
		`WITH RECURSIVE r(a,b) AS (SELECT 1,'x' UNION ALL SELECT a+1, b||'y' FROM r WHERE a<3) SELECT * FROM r`,
		`WITH t AS (SELECT * FROM w) SELECT count(*) FROM t WHERE t.id IN (SELECT id FROM t WHERE score > 70)`,
		`WITH t(a) AS (VALUES (1),(2),(3)) SELECT sum(a), avg(a), group_concat(a) FROM t`,
		`WITH t AS (VALUES (1,'a'),(2,'b')) SELECT column1, column2 FROM t`,
		`VALUES (1,2),(3,4)`,
		`VALUES (1),(2) UNION ALL VALUES (3)`,
		`SELECT * FROM (VALUES (1,'a'),(2,'b')) ORDER BY column1 DESC`,
		`SELECT column1 FROM (VALUES (3),(1),(2)) ORDER BY 1 LIMIT 2`,
		`WITH s AS (SELECT id FROM w WHERE id < 0) SELECT count(*), max(id), group_concat(id) FROM s`,
		`WITH s AS (SELECT id FROM w) SELECT id FROM s EXCEPT SELECT id FROM s WHERE id > 2 ORDER BY id`,
		`SELECT id FROM w WHERE id IN (WITH q(v) AS (VALUES (1),(3)) SELECT v FROM q) ORDER BY id`,
		`SELECT (WITH q(v) AS (VALUES (7)) SELECT v FROM q) + 1`,
		`SELECT EXISTS (WITH q AS (SELECT 1) SELECT * FROM q)`,
	})
}

func TestParityNotPrecedence(t *testing.T) {
	requireSQLite3(t)
	auditQueries(t, auditSetup, []string{
		`SELECT id FROM w WHERE NOT score > 70 ORDER BY id`,
		`SELECT id FROM w WHERE NOT score IS NULL AND grp = 'a' ORDER BY id`,
		`SELECT id FROM w WHERE NOT grp = 'a' OR id = 1 ORDER BY id`,
		`SELECT id FROM w WHERE NOT name LIKE 'a%' ORDER BY id`,
		`SELECT id FROM w WHERE NOT id IN (1,2,3) ORDER BY id`,
		`SELECT id FROM w WHERE NOT id BETWEEN 2 AND 5 ORDER BY id`,
		`SELECT id FROM w WHERE NOT EXISTS (SELECT 1 FROM w x WHERE x.parent = w.id) ORDER BY id`,
		`SELECT id FROM w WHERE NOT (score > 70 AND grp = 'a') ORDER BY id`,
		`SELECT id FROM w WHERE NOT NOT score > 70 ORDER BY id`,
		`SELECT NOT 1, NOT 0, NOT NULL, NOT '1abc', NOT 'abc', NOT 1 = 2, NOT 1 + 1 = 2`,
		`SELECT 1 + NOT 0, 1 = NOT 0`,
		`SELECT id FROM w WHERE score > 60 AND NOT grp = 'b' ORDER BY id`,
		`SELECT NOT 5 BETWEEN 1 AND 10, NOT 'a' GLOB 'b*', NOT 1 IS NULL, NOT 1 IS NOT NULL`,
	})
}

func TestParityColumnComparisons(t *testing.T) {
	requireSQLite3(t)
	setup := append([]string{}, auditSetup...)
	setup = append(setup,
		`CREATE TABLE cc (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, c TEXT)`,
		`CREATE INDEX cc_a ON cc(a)`,
		`INSERT INTO cc VALUES (1,1,1,'x'),(2,2,5,'y'),(3,9,3,'z'),(4,4,4,'w'),(5,NULL,5,'v'),(6,6,NULL,'u')`,
	)
	auditQueries(t, setup, []string{
		`SELECT id FROM cc WHERE id = a ORDER BY id`,
		`SELECT id FROM cc WHERE a = id ORDER BY id`,
		`SELECT id FROM cc WHERE a = b ORDER BY id`,
		`SELECT id FROM cc WHERE a > b ORDER BY id`,
		`SELECT id FROM cc WHERE a <= b ORDER BY id`,
		`SELECT id FROM cc WHERE b < a AND a > 1 ORDER BY id`,
		`SELECT id FROM cc WHERE id = a + 0 ORDER BY id`,
		`SELECT id FROM cc WHERE id = (SELECT 3) ORDER BY id`,
		`SELECT id FROM cc WHERE a = (SELECT max(b) FROM cc WHERE b < 5) ORDER BY id`,
		`SELECT id FROM cc WHERE a BETWEEN 2 AND b ORDER BY id`,
		`SELECT id FROM cc WHERE a IN (b, 1) ORDER BY id`,
		`SELECT cc.id FROM cc JOIN w ON w.id = cc.a ORDER BY cc.id`,
		`SELECT id FROM w WHERE id = parent ORDER BY id`,
		`SELECT id FROM w WHERE parent = id - 1 ORDER BY id`,
	})
	// UPDATE / DELETE with column comparands, checked through resulting state.
	setup2 := append(append([]string{}, setup...),
		`UPDATE cc SET c = 'same' WHERE id = a`,
		`UPDATE cc SET c = 'gt' WHERE a > b`,
		`UPDATE cc SET b = 0 WHERE id = b`,
		`DELETE FROM cc WHERE a = b AND id > 1`,
		`UPDATE w SET score = 1 WHERE id = parent + 1`,
	)
	auditQueries(t, setup2, []string{
		`SELECT id, a, b, c FROM cc ORDER BY id`,
		`SELECT id, score FROM w ORDER BY id`,
	})
}

func TestParityInNullSemantics(t *testing.T) {
	requireSQLite3(t)
	auditQueries(t, auditSetup, []string{
		`SELECT 1 IN (2, NULL), 1 NOT IN (2, NULL), NULL IN (1), NULL NOT IN (1), 2 IN (2, NULL), 2 NOT IN (2,NULL)`,
		`SELECT NULL IN (), 1 IN (), 1 NOT IN (), NULL NOT IN ()`,
		`SELECT id FROM w WHERE score IN (90, NULL) ORDER BY id`,
		`SELECT id FROM w WHERE score NOT IN (90, NULL) ORDER BY id`,
		`SELECT id FROM w WHERE score NOT IN (SELECT score FROM w WHERE id = 99) ORDER BY id`,
		`SELECT id FROM w WHERE score NOT IN (SELECT score FROM w WHERE id = 4) ORDER BY id`,
		`SELECT id FROM w WHERE score IN (SELECT score FROM w WHERE id IN (1,4)) ORDER BY id`,
		`SELECT 1 IN (SELECT NULL), 1 NOT IN (SELECT NULL), NULL IN (SELECT 1), NULL IN (SELECT 1 WHERE 0)`,
		`SELECT 'a' IN ('A'), 'a' COLLATE NOCASE IN ('A'), 1 IN ('1'), '1' IN (1)`,
	})
}

func TestParitySchemaTable(t *testing.T) {
	requireSQLite3(t)
	setup := append([]string{}, auditSetup...)
	setup = append(setup,
		`CREATE INDEX w_grp ON w(grp)`,
		`CREATE VIEW wv AS SELECT id FROM w`,
	)
	auditQueries(t, setup, []string{
		`SELECT count(*) FROM sqlite_schema`,
		`SELECT count(*) FROM sqlite_schema WHERE name = 'nope'`,
		`SELECT type, count(*) FROM sqlite_schema GROUP BY type ORDER BY type`,
		`SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name`,
		`SELECT name FROM sqlite_master WHERE type IN ('index','view') ORDER BY name DESC LIMIT 1`,
		`SELECT DISTINCT tbl_name FROM sqlite_schema ORDER BY 1`,
		`SELECT group_concat(name) FROM (SELECT name FROM sqlite_schema ORDER BY name)`,
		`SELECT s.name FROM sqlite_schema s WHERE s.type = 'view'`,
		`SELECT max(length(sql)) > 0 FROM sqlite_schema WHERE type = 'table'`,
	})
}

func TestParityRowValues(t *testing.T) {
	requireSQLite3(t)
	setup := append([]string{}, auditSetup...)
	setup = append(setup,
		`CREATE TABLE rv (a INTEGER, b INTEGER, c TEXT)`,
		`INSERT INTO rv VALUES (1,2,'x'),(1,3,'y'),(2,2,'z'),(NULL,2,'n'),(3,NULL,'m')`,
	)
	auditQueries(t, setup, []string{
		`SELECT (1,2) = (1,2), (1,2) = (1,3), (1,2) <> (1,3), (1,2) < (1,3), (1,2) < (2,0), (2,1) > (1,9), (1,2) <= (1,2), (1,2) >= (1,3)`,
		`SELECT (1,NULL) = (1,2), (1,NULL) = (2,2), (1,NULL) < (1,2), (1,NULL) < (2,0), (NULL,1) = (1,1)`,
		`SELECT (1,2) IN ((1,2),(3,4)), (1,3) IN ((1,2),(3,4)), (1,2) NOT IN ((1,2)), (1,NULL) IN ((1,2)), (1,NULL) IN ((2,2))`,
		`SELECT c FROM rv WHERE (a, b) = (1, 3) ORDER BY c`,
		`SELECT c FROM rv WHERE (a, b) > (1, 2) ORDER BY c`,
		`SELECT c FROM rv WHERE (a, b) IN ((1,2),(2,2),(3,NULL)) ORDER BY c`,
		`SELECT c FROM rv WHERE (a, b) NOT IN ((1,2),(2,2)) ORDER BY c`,
		`SELECT c FROM rv WHERE (a, b) IN (SELECT 1, 2 UNION ALL SELECT 2, 2) ORDER BY c`,
		`SELECT c FROM rv WHERE (a, b) IN (SELECT a, b FROM rv WHERE c IN ('x','z')) ORDER BY c`,
		`SELECT c FROM rv WHERE (a, b) IN (SELECT a, b FROM rv) ORDER BY c`,
		`SELECT c FROM rv WHERE (a, b) NOT IN (SELECT a, b FROM rv WHERE c = 'x') ORDER BY c`,
		`SELECT c FROM rv WHERE a IN (SELECT 1, 2)`,
		`SELECT c FROM rv WHERE (a, b) IN (SELECT 1)`,
		`SELECT (1,2) = 1`,
		`SELECT (1,2) = (1,2,3)`,
		`SELECT (1,2)`,
		`SELECT c FROM rv WHERE (a, c) = (1, 'y')`,
		`SELECT c FROM rv WHERE (a + 1, b) = (2, 2) ORDER BY c`,
		`SELECT (1, 2) IN (VALUES (1,2), (3,4))`,
	})
}
