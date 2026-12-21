package columnar_test

import (
	"context"
	"math/rand"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
	. "github.com/oarkflow/cqlite/columnar"
)

// One million fact rows in the column store and in a cqlite row table.
func benchPair(b *testing.B, n int) (*Table, *cqlite.DB) {
	rnd := rand.New(rand.NewSource(1))
	rows := genRows(rnd, n)
	tb, _ := New(schema, Options{})
	tb.Append(rows...)
	tb.Flush()
	db, _ := cqlite.Open(":memory:", cqlite.Options{})
	b.Cleanup(func() { db.Close() })
	ctx := context.Background()
	db.Exec(ctx, `CREATE TABLE f (id INTEGER, cat INTEGER, amount REAL, region TEXT, flag INTEGER, note TEXT)`)
	tx, _ := db.Begin(ctx, cqlite.TxOptions{})
	for _, r := range rows {
		a := append([]any(nil), r...)
		if v, ok := a[4].(bool); ok {
			a[4] = map[bool]int64{true: 1, false: 0}[v]
		}
		tx.Exec(ctx, `INSERT INTO f VALUES (?,?,?,?,?,?)`, a...)
	}
	tx.Commit()
	return tb, db
}

func BenchmarkAnalytics(b *testing.B) {
	const n = 500000
	tb, db := benchPair(b, n)
	ctx := context.Background()
	b.Logf("%d rows: %d bytes encoded (%.1f B/row)", n, tb.Stats().EncodedBytes, float64(tb.Stats().EncodedBytes)/n)
	for _, q := range []struct{ name, sql string }{
		{"sum", `SELECT sum(amount), count(*) FROM f`},
		{"filter-sum", `SELECT sum(amount) FROM f WHERE region = 'eu' AND cat < 4`},
		{"group-by-text", `SELECT region, count(*), avg(amount) FROM f GROUP BY region`},
		{"group-by-two", `SELECT cat, region, sum(amount) FROM f GROUP BY cat, region`},
		{"range-prune", `SELECT count(*), max(amount) FROM f WHERE id BETWEEN 250000 AND 251000`},
	} {
		b.Run(q.name+"/columnar", func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				if _, err := tb.Query(q.sql); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(q.name+"/rowstore", func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				rows, err := db.Query(ctx, q.sql)
				if err != nil {
					b.Fatal(err)
				}
				for _, ok := rows.Next(); ok; _, ok = rows.Next() {
				}
			}
		})
	}
}

func BenchmarkAppend(b *testing.B) {
	rnd := rand.New(rand.NewSource(1))
	rows := genRows(rnd, 10000)
	tb, _ := New(schema, Options{})
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tb.Append(rows...)
	}
	b.ReportMetric(float64(b.N*len(rows))/b.Elapsed().Seconds(), "rows/s")
}
