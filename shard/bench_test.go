package shard

import (
	"context"
	"fmt"
	"strings"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
)

// Benchmarks compare the router (in-process shards, so no network) with one
// database holding the same rows. The scatter cases show the gain from scanning
// shards in parallel; the point cases show what the router itself costs.

type benchEnv struct {
	r      *Router
	single *cqlite.DB
	ctx    context.Context
}

func benchSetup(b *testing.B, shards, customers, ordersPer int) *benchEnv {
	b.Helper()
	ctx := context.Background()
	r := newRouter(b, newLocals(b, shards))
	single, err := cqlite.Open(":memory:", cqlite.Options{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { single.Close() })
	for _, ddl := range []string{customersDDL, ordersDDL, regionsDDL} {
		if _, err := single.Exec(ctx, ddl); err != nil {
			b.Fatal(err)
		}
	}
	load := func(exec func(sql string, args ...any)) {
		exec(`INSERT INTO regions VALUES ('eu', 'Europe'), ('us', 'United States')`)
		for lo := 1; lo <= customers; lo += 500 {
			var vals []string
			var args []any
			for i := lo; i < lo+500 && i <= customers; i++ {
				vals = append(vals, "(?, ?, ?)")
				args = append(args, i, fmt.Sprint("c", i), []string{"eu", "us"}[i%2])
			}
			exec(`INSERT INTO customers VALUES `+strings.Join(vals, ", "), args...)
		}
		id := 0
		for lo := 1; lo <= customers; lo += 100 {
			var vals []string
			var args []any
			for c := lo; c < lo+100 && c <= customers; c++ {
				for k := 0; k < ordersPer; k++ {
					id++
					vals = append(vals, "(?, ?, ?, ?)")
					args = append(args, id, c, id%97, []string{"open", "paid", "void"}[id%3])
				}
			}
			exec(`INSERT INTO orders VALUES `+strings.Join(vals, ", "), args...)
		}
	}
	load(func(sql string, args ...any) {
		if _, err := r.Exec(ctx, sql, args...); err != nil {
			b.Fatal(err)
		}
	})
	load(func(sql string, args ...any) {
		if _, err := single.Exec(ctx, sql, args...); err != nil {
			b.Fatal(err)
		}
	})
	return &benchEnv{r: r, single: single, ctx: ctx}
}

func (e *benchEnv) runBoth(b *testing.B, sql string, args ...any) {
	run := func(name string, fn func() (*cqlite.Rows, error)) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				rows, err := fn()
				if err != nil {
					b.Fatal(err)
				}
				for _, ok := rows.Next(); ok; _, ok = rows.Next() {
				}
			}
		})
	}
	run("router", func() (*cqlite.Rows, error) { return e.r.Query(e.ctx, sql, args...) })
	run("single", func() (*cqlite.Rows, error) { return e.single.Query(e.ctx, sql, args...) })
}

func BenchmarkShardPointRead(b *testing.B) {
	e := benchSetup(b, 4, 4000, 5)
	e.runBoth(b, `SELECT name FROM customers WHERE id = ?`, int64(1234))
}

func BenchmarkShardPointJoin(b *testing.B) {
	e := benchSetup(b, 4, 4000, 5)
	e.runBoth(b, `SELECT c.name, o.amount FROM customers c JOIN orders o ON o.customer_id = c.id WHERE c.id = ? ORDER BY o.id`, int64(1234))
}

func BenchmarkShardScatterOrderLimit(b *testing.B) {
	e := benchSetup(b, 4, 4000, 5)
	e.runBoth(b, `SELECT id, amount FROM orders ORDER BY amount DESC, id LIMIT 20`)
}

func BenchmarkShardAggregateGroupBy(b *testing.B) {
	e := benchSetup(b, 4, 4000, 5)
	e.runBoth(b, `SELECT status, count(*), sum(amount), avg(amount) FROM orders GROUP BY status ORDER BY status`)
}

func BenchmarkShardColocatedJoinAggregate(b *testing.B) {
	e := benchSetup(b, 4, 4000, 5)
	e.runBoth(b, `SELECT c.region, count(*), sum(o.amount) FROM customers c JOIN orders o ON o.customer_id = c.id GROUP BY c.region ORDER BY 1`)
}

func BenchmarkShardGatherFallback(b *testing.B) {
	e := benchSetup(b, 4, 4000, 5)
	e.runBoth(b, `SELECT count(*) FROM customers WHERE id IN (SELECT customer_id FROM orders WHERE amount > 90)`)
}

// Scan scaling: the same aggregate over the same 100k rows with 1, 2, 4 and 8 shards.
func BenchmarkShardAggregateScaling(b *testing.B) {
	for _, n := range []int{1, 2, 4, 8} {
		b.Run(fmt.Sprintf("shards=%d", n), func(b *testing.B) {
			e := benchSetup(b, n, 10000, 10)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rows, err := e.r.Query(e.ctx, `SELECT status, count(*), sum(amount) FROM orders WHERE amount > 10 GROUP BY status`)
				if err != nil {
					b.Fatal(err)
				}
				for _, ok := rows.Next(); ok; _, ok = rows.Next() {
				}
			}
		})
	}
}

func BenchmarkShardPointWrite(b *testing.B) {
	e := benchSetup(b, 4, 2000, 1)
	b.Run("router", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if _, err := e.r.Exec(e.ctx, `UPDATE orders SET amount = amount + 1 WHERE customer_id = ?`, int64(1+i%2000)); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("single", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if _, err := e.single.Exec(e.ctx, `UPDATE orders SET amount = amount + 1 WHERE customer_id = ?`, int64(1+i%2000)); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// A write that spans shards pays for two-phase commit.
func BenchmarkShardTwoShardTransaction(b *testing.B) {
	e := benchSetup(b, 4, 2000, 1)
	// Pick two customers on different shards.
	a, c := int64(1), int64(2)
	for i := int64(2); ; i++ {
		x, _ := e.r.ShardFor("customers", a)
		y, _ := e.r.ShardFor("customers", i)
		if x != y {
			c = i
			break
		}
	}
	b.Run("two-phase", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			err := e.r.Atomic(e.ctx, func(tx *Tx) error {
				if err := tx.Exec(e.ctx, `UPDATE orders SET amount = amount - 1 WHERE customer_id = ?`, a); err != nil {
					return err
				}
				return tx.Exec(e.ctx, `UPDATE orders SET amount = amount + 1 WHERE customer_id = ?`, c)
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("one-shard", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			err := e.r.Atomic(e.ctx, func(tx *Tx) error {
				if err := tx.Exec(e.ctx, `UPDATE orders SET amount = amount - 1 WHERE customer_id = ?`, a); err != nil {
					return err
				}
				return tx.Exec(e.ctx, `UPDATE orders SET amount = amount + 1 WHERE customer_id = ?`, a)
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkShardBulkInsert(b *testing.B) {
	for _, n := range []int{1, 4} {
		b.Run(fmt.Sprintf("shards=%d", n), func(b *testing.B) {
			r := newRouter(b, newLocals(b, n))
			ctx := context.Background()
			id := 0
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var vals []string
				var args []any
				for k := 0; k < 100; k++ {
					id++
					vals = append(vals, "(?, ?, ?)")
					args = append(args, id, "n", "eu")
				}
				if _, err := r.Exec(ctx, `INSERT INTO customers VALUES `+strings.Join(vals, ", "), args...); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.N*100)/b.Elapsed().Seconds(), "rows/s")
		})
	}
}
