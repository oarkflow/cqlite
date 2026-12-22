package cqlite

// Scale benchmarks: the same statements at 1k, 20k and 200k rows, so cost that
// grows with table size shows up as a rising B/op or ns/op down the sizes.
// A flat line is the goal for point reads and writes. Run with:
//
//	go test -run '^$' -bench BenchmarkScale -benchmem -benchtime=200x .

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

var scaleSizes = []int{1000, 20000, 200000}

func scaleBench(b *testing.B, fn func(b *testing.B, d *DB, ctx context.Context, n int)) {
	for _, n := range scaleSizes {
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			d, ctx := benchDB(b)
			scaleTable(b, d, n)
			// Build the runtime structures once, outside the timed region.
			if _, err := d.Query(ctx, `SELECT count(*) FROM t`); err != nil {
				b.Fatal(err)
			}
			if _, err := d.Exec(ctx, `UPDATE t SET amt = ? WHERE id = ?`, 0.0, int64(0)); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			fn(b, d, ctx, n)
		})
	}
}

func BenchmarkScaleUpdateByPK(b *testing.B) {
	scaleBench(b, func(b *testing.B, d *DB, ctx context.Context, n int) {
		for i := 0; i < b.N; i++ {
			if _, err := d.Exec(ctx, `UPDATE t SET amt = ? WHERE id = ?`, float64(i), int64(i%n)); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkScaleIncrementByPK(b *testing.B) {
	scaleBench(b, func(b *testing.B, d *DB, ctx context.Context, n int) {
		for i := 0; i < b.N; i++ {
			if _, err := d.Exec(ctx, `UPDATE t SET grp = grp + 1 WHERE id = ?`, int64(i%n)); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkScaleInsertAutocommit(b *testing.B) {
	scaleBench(b, func(b *testing.B, d *DB, ctx context.Context, n int) {
		for i := 0; i < b.N; i++ {
			if _, err := d.Exec(ctx, `INSERT INTO t VALUES (?,?,?,?,?)`, int64(n+i), int64(i%100), "x", 1.5, "note"); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkScalePointRead(b *testing.B) {
	scaleBench(b, func(b *testing.B, d *DB, ctx context.Context, n int) {
		for i := 0; i < b.N; i++ {
			rows, err := d.Query(ctx, `SELECT name FROM t WHERE id = ?`, int64(i%n))
			if err != nil {
				b.Fatal(err)
			}
			rows.Next()
		}
	})
}

func scaleScan(b *testing.B, d *DB, ctx context.Context, q string, args ...any) {
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, q, args...)
		if err != nil {
			b.Fatal(err)
		}
		for {
			if _, ok := rows.Next(); !ok {
				break
			}
		}
	}
}

// Filtered scans only pay for the rows that match.
func BenchmarkScaleFilteredScan(b *testing.B) {
	scaleBench(b, func(b *testing.B, d *DB, ctx context.Context, n int) {
		scaleScan(b, d, ctx, `SELECT id FROM t WHERE name LIKE '%99%'`)
	})
}

func BenchmarkScaleGroupBy(b *testing.B) {
	scaleBench(b, func(b *testing.B, d *DB, ctx context.Context, n int) {
		scaleScan(b, d, ctx, `SELECT grp, count(*), sum(amt) FROM t GROUP BY grp`)
	})
}

func BenchmarkScaleCountFiltered(b *testing.B) {
	scaleBench(b, func(b *testing.B, d *DB, ctx context.Context, n int) {
		scaleScan(b, d, ctx, `SELECT count(*) FROM t WHERE grp = 5`)
	})
}

// BenchmarkScaleLoadIndexed loads rows into a table with a low-cardinality
// index: posting lists must grow in place, not be rebuilt per insert.
func BenchmarkScaleLoadIndexed(b *testing.B) {
	for _, n := range []int{1000, 20000, 100000} {
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				d, ctx := benchDB(b)
				if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, grp INTEGER, name TEXT)`); err != nil {
					b.Fatal(err)
				}
				if _, err := d.Exec(ctx, `CREATE INDEX t_grp ON t(grp)`); err != nil {
					b.Fatal(err)
				}
				tx, _ := d.Begin(ctx, TxOptions{})
				for j := 0; j < n; j++ {
					if _, err := tx.Exec(ctx, `INSERT INTO t VALUES (?,?,?)`, int64(j), int64(j%10), "n"); err != nil {
						b.Fatal(err)
					}
				}
				if err := tx.Commit(); err != nil {
					b.Fatal(err)
				}
				if _, err := d.Query(ctx, `SELECT count(*) FROM t WHERE grp = 3`); err != nil {
					b.Fatal(err)
				}
				d.Close()
			}
		})
	}
}

// ORDER BY ... LIMIT keeps only the best k rows (a heap), not the table.
func BenchmarkScaleTopN(b *testing.B) {
	scaleBench(b, func(b *testing.B, d *DB, ctx context.Context, n int) {
		scaleScan(b, d, ctx, `SELECT id, name FROM t ORDER BY amt DESC LIMIT 10`)
	})
}

// BenchmarkScaleSmallTx is one BEGIN / UPDATE / INSERT / COMMIT. It still grows
// with the table (the transaction snapshot copies row headers on first write);
// it is here to track that remaining cost.
func BenchmarkScaleSmallTx(b *testing.B) {
	scaleBench(b, func(b *testing.B, d *DB, ctx context.Context, n int) {
		for i := 0; i < b.N; i++ {
			tx, err := d.Begin(ctx, TxOptions{})
			if err != nil {
				b.Fatal(err)
			}
			if _, err := tx.Exec(ctx, `UPDATE t SET amt = ? WHERE id = ?`, float64(i), int64(i%n)); err != nil {
				b.Fatal(err)
			}
			if _, err := tx.Exec(ctx, `INSERT INTO t VALUES (?,?,?,?,?)`, int64(n+i+1000000), int64(1), "x", 1.0, "n"); err != nil {
				b.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// Spilled tables: the same statements with the table four times the memory
// limit. Row memory stays near the limit however many rows there are.
func BenchmarkSpill(b *testing.B) {
	const n, limit = 200000, 8 << 20
	d, err := Open(filepath.Join(b.TempDir(), "spill.cq"), Options{MemoryLimit: limit, SyncPolicy: SyncOff})
	if err != nil {
		b.Fatal(err)
	}
	defer d.Close()
	ctx := context.Background()
	if _, err := d.Exec(ctx, `CREATE TABLE s (id INTEGER PRIMARY KEY, grp INTEGER, name TEXT, amt REAL)`); err != nil {
		b.Fatal(err)
	}
	pad := strings.Repeat("p", 100)
	for start := 0; start < n; start += 20000 {
		tx, _ := d.Begin(ctx, TxOptions{})
		for i := start; i < start+20000; i++ {
			if _, err := tx.Exec(ctx, `INSERT INTO s VALUES (?,?,?,?)`, int64(i), int64(i%50), fmt.Sprint("n", i, pad), float64(i)); err != nil {
				b.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
	}
	report := func(b *testing.B) {
		st := d.Stats()
		b.ReportMetric(float64(st.ResidentRowBytes)/1e6, "resident-MB")
		b.ReportMetric(float64(st.SpillBytes)/1e6, "spill-MB")
	}
	b.Run("point-read", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			rows, err := d.Query(ctx, `SELECT name FROM s WHERE id = ?`, int64((i*7919)%n))
			if err != nil {
				b.Fatal(err)
			}
			rows.Next()
		}
		report(b)
	})
	b.Run("update", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := d.Exec(ctx, `UPDATE s SET amt = ? WHERE id = ?`, float64(i), int64((i*7919)%n)); err != nil {
				b.Fatal(err)
			}
		}
		report(b)
	})
	b.Run("group-by", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			rows, err := d.Query(ctx, `SELECT grp, count(*), sum(amt) FROM s GROUP BY grp`)
			if err != nil {
				b.Fatal(err)
			}
			for {
				if _, ok := rows.Next(); !ok {
					break
				}
			}
		}
		report(b)
	})
}
