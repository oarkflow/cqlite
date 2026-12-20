package cqlite

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"
)

// Regression tests for the SQLite-oracle audit (v2.2.0): wrong-result bugs
// in joins, aggregates, expression semantics and DDL, plus extended types.
func TestSQLRobustnessOracleAudit(t *testing.T) {
	ctx := context.Background()
	d, err := Open(filepath.Join(t.TempDir(), "db"), Options{SyncPolicy: SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	exec := func(sql string) {
		t.Helper()
		if _, err := d.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	query := func(sql string) [][]any {
		t.Helper()
		rows, err := d.Query(ctx, sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		var out [][]any
		for {
			row, ok := rows.Next()
			if !ok {
				break
			}
			out = append(out, row)
		}
		return out
	}
	check := func(sql string, want [][]any) {
		t.Helper()
		if got := query(sql); !reflect.DeepEqual(got, want) {
			t.Fatalf("%s\n got %v\nwant %v", sql, got, want)
		}
	}

	// Expression semantics: three-valued logic, CAST, concat, CASE.
	check(`SELECT NULL AND 1, NULL OR 1, NOT NULL, 1 < 2, 'a' = 'A' COLLATE NOCASE`,
		[][]any{{nil, int64(1), nil, int64(1), int64(1)}})
	check(`SELECT CAST(1.9 AS INTEGER), CAST('12x' AS INTEGER), CAST('x' AS INTEGER), typeof(CAST(1 AS BLOB))`,
		[][]any{{int64(1), int64(12), int64(0), "blob"}})
	check(`SELECT NULL || 'x', CASE 2 WHEN 1 THEN 'a' WHEN 2 THEN 'b' END, 5 IS DISTINCT FROM NULL`,
		[][]any{{nil, "b", int64(1)}})
	check(`SELECT ~5, 6 & 3, 1 << 4, 'abc' GLOB 'a*'`,
		[][]any{{int64(-6), int64(2), int64(16), int64(1)}})

	// Joins: LEFT/FULL/USING/NATURAL/self.
	exec(`CREATE TABLE e(id INT PRIMARY KEY, name TEXT, mgr INT)`)
	exec(`INSERT INTO e VALUES(1, 'boss', NULL), (2, 'w1', 1), (3, 'w2', 1)`)
	check(`SELECT e.name, m.name FROM e LEFT JOIN e m ON e.mgr = m.id ORDER BY e.id`,
		[][]any{{"boss", nil}, {"w1", "boss"}, {"w2", "boss"}})
	exec(`CREATE TABLE a(id INT, x TEXT)`)
	exec(`CREATE TABLE b(id INT, y TEXT)`)
	exec(`INSERT INTO a VALUES(1, 'a1'), (2, 'a2')`)
	exec(`INSERT INTO b VALUES(2, 'b2'), (3, 'b3')`)
	check(`SELECT a.id, b.id FROM a FULL JOIN b ON a.id = b.id ORDER BY coalesce(a.id, b.id)`,
		[][]any{{int64(1), nil}, {int64(2), int64(2)}, {nil, int64(3)}})
	check(`SELECT id, x, y FROM a JOIN b USING(id)`,
		[][]any{{int64(2), "a2", "b2"}})
	check(`SELECT id, x, y FROM a NATURAL JOIN b`,
		[][]any{{int64(2), "a2", "b2"}})

	// Aggregates: FILTER, DISTINCT, ORDER BY, HAVING alias.
	exec(`CREATE TABLE s(g TEXT, v INT)`)
	exec(`INSERT INTO s VALUES('a', 10), ('a', 10), ('a', 20), ('b', 5)`)
	check(`SELECT sum(v) FILTER (WHERE v > 10), count(DISTINCT v), group_concat(v ORDER BY v DESC) FROM s WHERE g = 'a'`,
		[][]any{{int64(20), int64(2), "20,10,10"}})
	check(`SELECT g, sum(v) AS total FROM s GROUP BY g HAVING total > 15 ORDER BY g`,
		[][]any{{"a", int64(40)}})

	// Correlated subquery, subquery/VALUES/table functions in FROM.
	check(`SELECT name, (SELECT count(*) FROM e w WHERE w.mgr = e.id) FROM e ORDER BY id`,
		[][]any{{"boss", int64(2)}, {"w1", int64(0)}, {"w2", int64(0)}})
	check(`SELECT sum(n) FROM (SELECT 1 AS n UNION ALL SELECT 2) t`,
		[][]any{{int64(3)}})
	check(`SELECT value FROM generate_series(1, 3)`,
		[][]any{{int64(1)}, {int64(2)}, {int64(3)}})
	check(`SELECT key, value FROM json_each('{"a":1}')`,
		[][]any{{"a", int64(1)}})

	// DDL: generated, unique NULLs, WITHOUT ROWID, AUTOINCREMENT.
	exec(`CREATE TABLE g(a INT, b INT GENERATED ALWAYS AS (a * 2) STORED)`)
	exec(`INSERT INTO g(a) VALUES(21)`)
	check(`SELECT a, b FROM g`, [][]any{{int64(21), int64(42)}})
	exec(`CREATE TABLE u(x TEXT UNIQUE)`)
	exec(`INSERT INTO u VALUES(NULL), (NULL), ('x')`)
	check(`SELECT count(*) FROM u`, [][]any{{int64(3)}})
	exec(`CREATE TABLE wr(a TEXT PRIMARY KEY, b INT) WITHOUT ROWID`)
	exec(`INSERT INTO wr VALUES('x', 1)`)
	check(`SELECT a, b FROM wr`, [][]any{{"x", int64(1)}})
	exec(`CREATE TABLE ai(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)`)
	exec(`INSERT INTO ai(v) VALUES('a'), ('b')`)
	exec(`DELETE FROM ai WHERE id = 2`)
	exec(`INSERT INTO ai(v) VALUES('c')`)
	check(`SELECT max(id) FROM ai`, [][]any{{int64(3)}})

	// Extended data types validate and canonicalize.
	exec(`CREATE TABLE x(id SERIAL PRIMARY KEY, b BOOLEAN, u UUID, j JSONB, d DATE,
		status ENUM('new','done'), v VECTOR(3), arr TEXT[], ip INET, dec DECIMAL(10,2))`)
	exec(`INSERT INTO x(b, u, j, d, status, v, arr, ip, dec) VALUES(true,
		'550E8400-E29B-41D4-A716-446655440000', '{"b":1}', '2024-03-15', 'new',
		'[1, 2, 3]', '["a"]', '192.168.1.1', 12.345)`)
	check(`SELECT id, b, u, d, status, v FROM x`,
		[][]any{{int64(1), int64(1), "550e8400-e29b-41d4-a716-446655440000", "2024-03-15", "new", "[1,2,3]"}})
	if _, err := d.Exec(ctx, `INSERT INTO x(u) VALUES('not-a-uuid')`); err == nil {
		t.Fatal("invalid UUID accepted")
	}
	if _, err := d.Exec(ctx, `INSERT INTO x(status) VALUES('bogus')`); err == nil {
		t.Fatal("invalid ENUM accepted")
	}
	if _, err := d.Exec(ctx, `INSERT INTO x(v) VALUES('[1,2]')`); err == nil {
		t.Fatal("wrong-dimension VECTOR accepted")
	}

	// UPDATE FROM, upsert WHERE, RETURNING via Query, rtree.
	exec(`CREATE TABLE t2(id INT PRIMARY KEY, v INT)`)
	exec(`INSERT INTO t2 VALUES(1, 0), (2, 0)`)
	exec(`UPDATE t2 SET v = s.v FROM (SELECT 1 AS id, 10 AS v UNION ALL SELECT 2, 20) s WHERE s.id = t2.id`)
	check(`SELECT id, v FROM t2 ORDER BY id`, [][]any{{int64(1), int64(10)}, {int64(2), int64(20)}})
	exec(`INSERT INTO t2 VALUES(1, 99) ON CONFLICT(id) DO UPDATE SET v = excluded.v WHERE excluded.v < 50`)
	check(`SELECT v FROM t2 WHERE id = 1`, [][]any{{int64(10)}})
	check(`INSERT INTO t2 VALUES(3, 30) RETURNING id, v`, [][]any{{int64(3), int64(30)}})
	exec(`CREATE VIRTUAL TABLE rt USING rtree(id, x0, x1, y0, y1)`)
	exec(`INSERT INTO rt VALUES(1, 0, 1, 0, 1), (2, 5, 6, 5, 6)`)
	check(`SELECT id FROM rt WHERE x0 < 2 AND x1 > 0`, [][]any{{int64(1)}})

	// Connection state + date fixes.
	check(`SELECT datetime(0, 'unixepoch'), time('2024-03-15 10:20:30')`,
		[][]any{{"1970-01-01 00:00:00", "10:20:30"}})
	rows := query(`SELECT changes() >= 0, total_changes() > 0, sqlite_version() IS NOT NULL`)
	if len(rows) != 1 || rows[0][0] != int64(1) || rows[0][2] != int64(1) {
		t.Fatalf("conn funcs: %v", rows)
	}
}
