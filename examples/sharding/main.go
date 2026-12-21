// A database spread over several shards behind one SQL interface.
//
// Scenario: one machine's database is no longer enough. Here customers and
// their orders are split over three shards by customer id, so everything about
// one customer lives together; a small table of regions is copied to every shard.
// Statements are routed by key, queries over all shards are merged, a write
// that touches two shards is atomic, and a fourth shard is added while the data
// stays correct. Each result is checked against what one database would say.
//
// Shows:    shard.Router, CreateTable with a shard key and a reference table,
//
//	Explain (single-shard, scatter, aggregate, gather), atomic multi-shard
//	transactions (two-phase commit), AddShard rebalancing.
//
// Run:      go run ./examples/sharding
// Expect:   rows spread over the shards, "single shard" plans for key lookups,
//
//	merged counts and sums equal to the totals, a transfer that moves 40
//	between customers on different shards and a failed one that moves
//	nothing, then the same answers after a fourth shard takes its share.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"

	db "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/cluster"
	"github.com/oarkflow/cqlite/shard"
)

func check(ok bool, format string, args ...any) {
	if !ok {
		fmt.Fprintf(os.Stderr, "CHECK FAILED: "+format+"\n", args...)
		os.Exit(1)
	}
}

func must[T any](v T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return v
}

func newShard() (*cluster.Local, *db.DB) {
	d := must(db.Open(":memory:", db.Options{}))
	return must(cluster.NewLocal(d)), d
}

func scalar(ctx context.Context, r *shard.Router, sql string, args ...any) any {
	rows := must(r.Query(ctx, sql, args...))
	row, _ := rows.Next()
	return row[0]
}

func perShard(ctx context.Context, locals []*cluster.Local, table string) []int64 {
	var out []int64
	for _, l := range locals {
		rows := must(l.Query(ctx, "SELECT count(*) FROM "+table))
		row, _ := rows.Next()
		out = append(out, row[0].(int64))
	}
	return out
}

func main() {
	ctx := context.Background()
	var locals []*cluster.Local
	var backends []shard.Backend
	for i := 0; i < 3; i++ {
		l, _ := newShard()
		locals = append(locals, l)
		backends = append(backends, l)
	}
	r := must(shard.Open(ctx, shard.Config{Shards: backends, Buckets: 64}))

	// Placement is part of the table definition.
	must0 := func(err error) {
		if err != nil {
			log.Fatal(err)
		}
	}
	must0(r.CreateTable(ctx, `CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT NOT NULL, region TEXT)`, shard.TableSpec{Key: "id"}))
	must0(r.CreateTable(ctx, `CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER NOT NULL, amount INTEGER, status TEXT)`, shard.TableSpec{Key: "customer_id"}))
	must0(r.CreateTable(ctx, `CREATE TABLE regions (code TEXT PRIMARY KEY, label TEXT)`, shard.TableSpec{Reference: true}))

	must(r.Exec(ctx, `INSERT INTO regions VALUES ('eu', 'Europe'), ('us', 'United States')`))
	var cv, ov []string
	var ca, oa []any
	for i := 1; i <= 90; i++ {
		cv = append(cv, "(?, ?, ?)")
		ca = append(ca, i, fmt.Sprint("customer-", i), []string{"eu", "us"}[i%2])
	}
	for i := 1; i <= 360; i++ {
		ov = append(ov, "(?, ?, ?, ?)")
		oa = append(oa, i, 1+i%90, 100, []string{"open", "paid", "void"}[i%3])
	}
	must(r.Exec(ctx, `INSERT INTO customers VALUES `+strings.Join(cv, ", "), ca...))
	must(r.Exec(ctx, `INSERT INTO orders VALUES `+strings.Join(ov, ", "), oa...))

	// Rows can also come as one named parameter holding a slice of maps or structs
	// (INSERT ... VALUES :rows); the router splits them by shard key.
	extra := []map[string]any{}
	for i := 91; i <= 100; i++ {
		extra = append(extra, map[string]any{"id": i, "name": fmt.Sprint("customer-", i), "region": "eu"})
	}
	res := must(r.Exec(ctx, `INSERT INTO customers VALUES :rows`, map[string]any{"rows": extra}))
	check(res.RowsAffected == 10, "payload insert affected %d", res.RowsAffected)
	must(r.Exec(ctx, `DELETE FROM customers WHERE id > 90`))

	fmt.Println("customers per shard:", perShard(ctx, locals, "customers"))
	fmt.Println("orders per shard:   ", perShard(ctx, locals, "orders"))
	fmt.Println("regions per shard:  ", perShard(ctx, locals, "regions"), "(a reference table is on every shard)")

	fmt.Println("\nhow statements run:")
	for _, q := range []string{
		`SELECT name FROM customers WHERE id = 42`,
		`SELECT c.name, o.amount FROM customers c JOIN orders o ON o.customer_id = c.id WHERE c.id = 42`,
		`SELECT status, count(*), sum(amount) FROM orders GROUP BY status ORDER BY status`,
		`SELECT id FROM customers ORDER BY id DESC LIMIT 3`,
		`SELECT c.region, count(*) FROM customers c JOIN orders o ON o.customer_id = c.id GROUP BY c.region`,
		`SELECT count(*) FROM customers WHERE id IN (SELECT customer_id FROM orders WHERE amount > 50)`,
	} {
		how := must(r.Explain(q))
		fmt.Printf("  %-60.60s -> %s\n", strings.ReplaceAll(q, "\n", " "), how)
	}
	check(strings.HasPrefix(must(r.Explain(`SELECT name FROM customers WHERE id = 42`)), "single shard"), "key lookup is not single-shard")
	check(strings.HasPrefix(must(r.Explain(`SELECT status, count(*) FROM orders GROUP BY status`)), "aggregate over 3"), "group by is not merged")

	// Named parameters work through the router like anywhere else.
	named := must(r.Query(ctx, `SELECT name FROM customers WHERE id = :id`, map[string]any{"id": 42}))
	nrow, _ := named.Next()
	check(nrow != nil && nrow[0] == "customer-42", "named parameter lookup returned %v", nrow)
	fmt.Println("named parameter lookup:", nrow[0], "->", must(r.Explain(`SELECT name FROM customers WHERE id = :id`, map[string]any{"id": 42})))

	fmt.Println("\nmerged results:")
	n := scalar(ctx, r, `SELECT count(*) FROM orders`)
	sum := scalar(ctx, r, `SELECT sum(amount) FROM orders`)
	fmt.Println("  orders:", n, "total amount:", sum)
	check(n == int64(360) && sum == int64(36000), "merged aggregates are wrong: %v %v", n, sum)
	top := must(r.Query(ctx, `SELECT id FROM customers ORDER BY id DESC LIMIT 3`))
	var ids []any
	for row, ok := top.Next(); ok; row, ok = top.Next() {
		ids = append(ids, row[0])
	}
	fmt.Println("  top 3 customer ids (merged from every shard):", ids)
	check(fmt.Sprint(ids) == "[90 89 88]", "merged ORDER BY ... LIMIT is wrong: %v", ids)

	// Moving amount between customers that live on different shards is atomic.
	a, b := int64(1), int64(2)
	for i := int64(2); i < 90; i++ {
		x, _ := r.ShardFor("customers", a)
		y, _ := r.ShardFor("customers", i)
		if x != y {
			b = i
			break
		}
	}
	sa, _ := r.ShardFor("customers", a)
	sb, _ := r.ShardFor("customers", b)
	fmt.Printf("\ncustomer %d is on shard %d, customer %d on shard %d\n", a, sa, b, sb)
	balance := func(c int64) int64 {
		return scalar(ctx, r, `SELECT sum(amount) FROM orders WHERE customer_id = ?`, c).(int64)
	}
	// One order of each customer takes part (customer c's first order has this id).
	firstOrder := func(c int64) int64 {
		if c == 1 {
			return 90
		}
		return c - 1
	}
	beforeA, beforeB := balance(a), balance(b)
	must0(r.Atomic(ctx, func(tx *shard.Tx) error {
		if err := tx.Exec(ctx, `UPDATE orders SET amount = amount - 40 WHERE customer_id = ? AND id = ?`, a, firstOrder(a)); err != nil {
			return err
		}
		return tx.Exec(ctx, `UPDATE orders SET amount = amount + 40 WHERE customer_id = ? AND id = ?`, b, firstOrder(b))
	}))
	fmt.Printf("transfer committed on both shards: %d -> %d and %d -> %d\n", beforeA, balance(a), beforeB, balance(b))
	check(balance(a) == beforeA-40 && balance(b) == beforeB+40, "transfer did not apply on both shards")

	err := r.Atomic(ctx, func(tx *shard.Tx) error {
		if err := tx.Exec(ctx, `UPDATE orders SET amount = amount - 1000 WHERE customer_id = ? AND id = ?`, a, firstOrder(a)); err != nil {
			return err
		}
		return tx.Exec(ctx, `INSERT INTO customers VALUES (?, 'duplicate', 'eu')`, b) // already exists: fails on the other shard
	})
	fmt.Println("a transfer whose second half fails:", err != nil, "-> nothing moved:", balance(a) == beforeA-40)
	check(err != nil && balance(a) == beforeA-40, "failed transaction left a partial write")

	// Grow the cluster.
	before := fmt.Sprint(must(r.Query(ctx, `SELECT status, count(*), sum(amount) FROM orders GROUP BY status ORDER BY 1`)).Values)
	l4, _ := newShard()
	locals = append(locals, l4)
	moved := must(r.AddShard(ctx, l4))
	fmt.Printf("\nadded a fourth shard: %d rows moved\n", moved)
	fmt.Println("customers per shard:", perShard(ctx, locals, "customers"))
	after := fmt.Sprint(must(r.Query(ctx, `SELECT status, count(*), sum(amount) FROM orders GROUP BY status ORDER BY 1`)).Values)
	check(before == after, "answers changed after rebalancing:\n%s\n%s", before, after)
	check(perShard(ctx, locals, "customers")[3] > 0, "the new shard holds no customers")
	var total int64
	for _, c := range perShard(ctx, locals, "customers") {
		total += c
	}
	check(total == 90, "customers over shards = %d, want 90", total)
	fmt.Println("same answers after rebalancing:", after)
	fmt.Println("\nok")
}
