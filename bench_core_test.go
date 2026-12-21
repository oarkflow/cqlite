package cqlite

// Core benchmarks. They use only API that exists both before and after the
// modern layer was added, so the same file can be run against the pre-change
// code to measure what the changes cost or gained (see BENCHMARKS.md).

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

func benchDB(b *testing.B) (*DB, context.Context) {
	b.Helper()
	d, err := Open(":memory:", Options{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { d.Close() })
	return d, context.Background()
}

// seedT creates t(id PK, grp, v, name) with n rows.
func seedT(b *testing.B, d *DB, ctx context.Context, n int) {
	b.Helper()
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, grp INTEGER, v INTEGER, name TEXT)`); err != nil {
		b.Fatal(err)
	}
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		b.Fatal(err)
	}
	for i := 1; i <= n; i++ {
		if _, err := tx.Exec(ctx, `INSERT INTO t VALUES (?, ?, ?, ?)`, int64(i), int64(i%100), int64(i*7%1000), fmt.Sprint("name", i)); err != nil {
			b.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
}

func drain(rows *Rows) int {
	n := 0
	for _, ok := rows.Next(); ok; _, ok = rows.Next() {
		n++
	}
	return n
}

func BenchmarkCoreInsertAutocommit(b *testing.B) {
	d, ctx := benchDB(b)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := d.Exec(ctx, `INSERT INTO t VALUES (?, ?)`, int64(i+1), int64(i)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCoreInsertBatch100InTx(b *testing.B) {
	d, ctx := benchDB(b)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`)
	b.ResetTimer()
	id := int64(0)
	for i := 0; i < b.N; i++ {
		tx, _ := d.Begin(ctx, TxOptions{})
		for j := 0; j < 100; j++ {
			id++
			tx.Exec(ctx, `INSERT INTO t VALUES (?, ?)`, id, id)
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N)*100/b.Elapsed().Seconds(), "rows/s")
}

func BenchmarkCoreSelectByPK(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 10000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, `SELECT name FROM t WHERE id = ?`, int64(i%10000+1))
		if err != nil || drain(rows) != 1 {
			b.Fatal(err)
		}
	}
}

func BenchmarkCoreScanFilter10k(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 10000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, `SELECT id, name FROM t WHERE v > 500 AND grp < 50`)
		if err != nil || drain(rows) == 0 {
			b.Fatal(err)
		}
	}
}

func BenchmarkCoreGroupBy10k(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 10000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, `SELECT grp, count(*), sum(v) FROM t GROUP BY grp`)
		if err != nil || drain(rows) != 100 {
			b.Fatal(err)
		}
	}
}

func BenchmarkCoreGroupByAlias10k(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 10000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, `SELECT v % 10 AS bucket, count(*) FROM t GROUP BY v % 10`)
		if err != nil || drain(rows) != 10 {
			b.Fatal(err)
		}
	}
}

func BenchmarkCoreJoin1k(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 1000)
	d.Exec(ctx, `CREATE TABLE u (id INTEGER PRIMARY KEY, t_id INTEGER, w INTEGER)`)
	tx, _ := d.Begin(ctx, TxOptions{})
	for i := 1; i <= 1000; i++ {
		tx.Exec(ctx, `INSERT INTO u VALUES (?, ?, ?)`, int64(i), int64(i), int64(i%7))
	}
	tx.Commit()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, `SELECT t.name, u.w FROM t JOIN u ON u.t_id = t.id WHERE u.w > 2`)
		if err != nil || drain(rows) == 0 {
			b.Fatal(err)
		}
	}
}

func BenchmarkCoreUpdateByPK(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 10000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := d.Exec(ctx, `UPDATE t SET v = ? WHERE id = ?`, int64(i), int64(i%10000+1)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCoreUpdateSubqueryWhere(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 2000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := d.Exec(ctx, `UPDATE t SET v = v + 1 WHERE grp IN (SELECT grp FROM t WHERE id = ?)`, int64(i%2000+1)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCoreUpsert(b *testing.B) {
	d, ctx := benchDB(b)
	d.Exec(ctx, `CREATE TABLE c (k INTEGER PRIMARY KEY, n INTEGER)`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := d.Exec(ctx, `INSERT INTO c VALUES (?, 1) ON CONFLICT(k) DO UPDATE SET n = n + 1`, int64(i%100)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCoreUpsertWithTrigger(b *testing.B) {
	d, ctx := benchDB(b)
	d.Exec(ctx, `CREATE TABLE c (k INTEGER PRIMARY KEY, n INTEGER)`)
	d.Exec(ctx, `CREATE TABLE lg (x INTEGER)`)
	d.Exec(ctx, `CREATE TRIGGER tg AFTER UPDATE ON c BEGIN INSERT INTO lg VALUES (NEW.n); END`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := d.Exec(ctx, `INSERT INTO c VALUES (?, 1) ON CONFLICT(k) DO UPDATE SET n = n + 1`, int64(i%100)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCoreScriptThreeStatements(b *testing.B) {
	d, ctx := benchDB(b)
	d.Exec(ctx, `CREATE TABLE s (a INTEGER)`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := d.Exec(ctx, `INSERT INTO s VALUES (1); INSERT INTO s VALUES (2); INSERT INTO s VALUES (3)`); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCoreFunctionCalls(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 1000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, `SELECT upper(name), length(name), abs(v), coalesce(v, 0), substr(name, 1, 3) FROM t WHERE id <= 200`)
		if err != nil || drain(rows) != 200 {
			b.Fatal(err)
		}
	}
}

func BenchmarkCoreTinyQuery(b *testing.B) { // statement overhead: parse, guard, plan
	d, ctx := benchDB(b)
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, `SELECT 1 + 1, upper('a')`)
		if err != nil || drain(rows) != 1 {
			b.Fatal(err)
		}
	}
}

func BenchmarkCoreRecursiveCTE1000(b *testing.B) {
	d, ctx := benchDB(b)
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, `WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n < 1000) SELECT sum(n) FROM r`)
		if err != nil || drain(rows) != 1 {
			b.Fatal(err)
		}
	}
}

func BenchmarkCoreTriggeredInsert(b *testing.B) {
	d, ctx := benchDB(b)
	d.Exec(ctx, `CREATE TABLE a (id INTEGER PRIMARY KEY, v INTEGER)`)
	d.Exec(ctx, `CREATE TABLE lg (x INTEGER)`)
	d.Exec(ctx, `CREATE TRIGGER tg AFTER INSERT ON a BEGIN INSERT INTO lg VALUES (NEW.v); END`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.Exec(ctx, `INSERT INTO a VALUES (?, ?)`, int64(i+1), int64(i))
	}
}

func BenchmarkCorePrepareAndRun(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 1000)
	st, err := d.Prepare(ctx, `SELECT name FROM t WHERE id = ?`)
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := st.Query(ctx, int64(i%1000+1))
		if err != nil || drain(rows) != 1 {
			b.Fatal(err)
		}
	}
}

func BenchmarkCoreFTSMatch(b *testing.B) {
	d, ctx := benchDB(b)
	d.Exec(ctx, `CREATE VIRTUAL TABLE docs USING fts5(body)`)
	words := strings.Fields("alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu")
	tx, _ := d.Begin(ctx, TxOptions{})
	for i := 0; i < 2000; i++ {
		tx.Exec(ctx, `INSERT INTO docs(body) VALUES (?)`, words[i%12]+" "+words[(i/12)%12]+" "+words[(i*7)%12])
	}
	tx.Commit()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, `SELECT body FROM docs WHERE docs MATCH 'alpha AND beta'`)
		if err != nil {
			b.Fatal(err)
		}
		drain(rows)
	}
}

func BenchmarkCoreGeoContains(b *testing.B) {
	d, ctx := benchDB(b)
	const poly = `'{"type":"Polygon","coordinates":[[[84.0,27.0],[86.0,27.2],[86.4,28.4],[85.2,28.9],[84.1,28.1],[84.0,27.0]]]}'`
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, `SELECT geo_contains(`+poly+`, 27.8, 85.2)`)
		if err != nil || drain(rows) != 1 {
			b.Fatal(err)
		}
	}
}

func BenchmarkCoreGeoDistanceToPolygon(b *testing.B) {
	d, ctx := benchDB(b)
	const poly = `'{"type":"Polygon","coordinates":[[[84.0,27.0],[86.0,27.2],[86.4,28.4],[85.2,28.9],[84.1,28.1],[84.0,27.0]]]}'`
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, `SELECT geo_distance_to(`+poly+`, 30.0, 90.0, 'km')`)
		if err != nil || drain(rows) != 1 {
			b.Fatal(err)
		}
	}
}

func BenchmarkCoreFileCommit(b *testing.B) { // durable single-row commit on disk
	d, err := Open(b.TempDir(), Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer d.Close()
	ctx := context.Background()
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.Exec(ctx, `INSERT INTO t VALUES (?, ?)`, int64(i+1), int64(i))
	}
}

func BenchmarkCoreJoinPointFilter(b *testing.B) { // WHERE on one side of a 4k x 20k join
	d, err := Open(":memory:", Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer d.Close()
	ctx := context.Background()
	d.Exec(ctx, "CREATE TABLE c (id INTEGER PRIMARY KEY, name TEXT)")
	d.Exec(ctx, "CREATE TABLE o (id INTEGER PRIMARY KEY, cid INTEGER, amount INTEGER)")
	d.Exec(ctx, "CREATE INDEX o_cid ON o(cid)")
	tx, _ := d.Begin(ctx, TxOptions{})
	for i := 1; i <= 4000; i++ {
		tx.Exec(ctx, "INSERT INTO c VALUES (?, 'n')", i)
		for k := 0; k < 5; k++ {
			tx.Exec(ctx, "INSERT INTO o VALUES (?, ?, 7)", i*5+k, i)
		}
	}
	tx.Commit()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, "SELECT c.name, o.amount FROM c JOIN o ON o.cid = c.id WHERE c.id = ?", int64(1+i%4000))
		if err != nil {
			b.Fatal(err)
		}
		for _, ok := rows.Next(); ok; _, ok = rows.Next() {
		}
	}
}

// A columnar SQL table against a row table: the same aggregate over 200,000 rows.
func BenchmarkCoreColumnarSQL(b *testing.B) {
	d, err := Open(":memory:", Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer d.Close()
	ctx := context.Background()
	d.Exec(ctx, "CREATE VIRTUAL TABLE cf USING columnar(id INTEGER, cat INTEGER, amount REAL, region TEXT)")
	d.Exec(ctx, "CREATE TABLE rf (id INTEGER, cat INTEGER, amount REAL, region TEXT)")
	regions := []string{"eu", "us", "ap", "sa"}
	tx, _ := d.Begin(ctx, TxOptions{})
	for i := 0; i < 200000; i++ {
		for _, t := range []string{"cf", "rf"} {
			tx.Exec(ctx, "INSERT INTO "+t+" VALUES (?, ?, ?, ?)", i, i%10, float64(i%1000)/10, regions[i%4])
		}
	}
	tx.Commit()
	for _, q := range []struct{ name, sql string }{
		{"sum", "SELECT sum(amount), count(*) FROM %s"},
		{"group-by", "SELECT region, count(*), avg(amount) FROM %s WHERE cat < 5 GROUP BY region"},
		{"range", "SELECT count(*) FROM %s WHERE id BETWEEN 100000 AND 100500"},
	} {
		for _, t := range []string{"cf", "rf"} {
			b.Run(q.name+"/"+t, func(b *testing.B) {
				sql := fmt.Sprintf(q.sql, t)
				for i := 0; i < b.N; i++ {
					rows, err := d.Query(ctx, sql)
					if err != nil {
						b.Fatal(err)
					}
					for _, ok := rows.Next(); ok; _, ok = rows.Next() {
					}
				}
			})
		}
	}
}
