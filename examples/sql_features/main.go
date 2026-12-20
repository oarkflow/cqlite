// SQL features: a sales analytics tour.
//
// Scenario: an e-commerce team asks questions of its orders table. Each one is
// answered in a single SQL statement, using features people usually reach for
// a separate analytics tool to get: common table expressions, window functions
// (rank, running total, change from the previous row), JSON documents, a
// trigger that keeps an audit trail, an upsert that makes a daily counter
// idempotent, and full-text search over product descriptions.
//
// Shows:    WITH / CTEs, ROW_NUMBER, RANK, SUM() OVER, LAG, JSON functions,
//
//	triggers, INSERT ... ON CONFLICT DO UPDATE, FTS5.
//
// Run:      go run ./examples/sql_features
// Expect:   a ranked list of top customers, a running revenue total by day,
//
//	the audit trail written by the trigger, an upserted counter, and
//	the products that match a text search.
package main

import (
	"context"
	"fmt"
	"os"

	cqlite "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "sql_features:", err)
		os.Exit(1)
	}
}

func main() {
	ctx := context.Background()
	db, err := cqlite.Open(":memory:", cqlite.Options{})
	must(err)
	defer db.Close()

	for _, q := range []string{
		`CREATE TABLE orders (id INTEGER PRIMARY KEY, customer TEXT, day TEXT, amount REAL, details TEXT)`,
		`INSERT INTO orders VALUES
			(1, 'Ada',   '2026-03-01', 120.00, '{"region":"west","channel":"web"}'),
			(2, 'Grace', '2026-03-01',  80.50, '{"region":"east","channel":"app"}'),
			(3, 'Ada',   '2026-03-02', 310.25, '{"region":"west","channel":"web"}'),
			(4, 'Lin',   '2026-03-02',  42.00, '{"region":"north","channel":"web"}'),
			(5, 'Grace', '2026-03-03', 199.99, '{"region":"east","channel":"web"}'),
			(6, 'Ada',   '2026-03-03',  15.00, '{"region":"west","channel":"app"}')`,
		// A trigger writes an audit row for every order, with no application code.
		`CREATE TABLE order_audit (order_id INTEGER, note TEXT)`,
		`CREATE TRIGGER audit_big_orders AFTER INSERT ON orders WHEN NEW.amount >= 200
			BEGIN INSERT INTO order_audit VALUES (NEW.id, 'large order: review for fraud'); END`,
		`CREATE VIRTUAL TABLE products USING fts5(name, description)`,
		`INSERT INTO products VALUES
			('Trail Runner', 'lightweight waterproof running shoe for muddy trails'),
			('City Sneaker', 'everyday leather sneaker, easy to clean'),
			('Storm Shell',  'waterproof breathable jacket for wet weather')`,
		`CREATE TABLE daily_orders (day TEXT PRIMARY KEY, n INTEGER NOT NULL)`,
	} {
		_, err := db.Exec(ctx, q)
		must(err)
	}
	// The trigger only fires for inserts made after it exists.
	_, err = db.Exec(ctx, `INSERT INTO orders VALUES (7, 'Grace', '2026-03-04', 450.00, '{"region":"east","channel":"web"}')`)
	must(err)

	show := func(title, q string, args ...any) int {
		fmt.Println(title)
		rows, err := db.Query(ctx, q, args...)
		must(err)
		n := 0
		for row, ok := rows.Next(); ok; row, ok = rows.Next() {
			fmt.Println("  ", row)
			n++
		}
		if n == 0 {
			must(fmt.Errorf("%q returned no rows", title))
		}
		return n
	}

	show("1. Top customers by spend, with a rank (CTE + RANK):", `
		WITH spend AS (SELECT customer, sum(amount) AS total, count(*) AS orders FROM orders GROUP BY customer)
		SELECT customer, total, orders, RANK() OVER (ORDER BY total DESC) AS rank FROM spend ORDER BY rank`)

	show("2. Revenue per day with a running total and change vs the day before (window functions):", `
		WITH daily AS (SELECT day, sum(amount) AS revenue FROM orders GROUP BY day)
		SELECT day, revenue,
		       SUM(revenue) OVER (ORDER BY day) AS running_total,
		       revenue - LAG(revenue) OVER (ORDER BY day) AS change
		FROM daily ORDER BY day`)

	show("3. Each customer's largest order (ROW_NUMBER per partition):", `
		SELECT customer, id, amount FROM (
			SELECT customer, id, amount, ROW_NUMBER() OVER (PARTITION BY customer ORDER BY amount DESC) AS r FROM orders
		) WHERE r = 1 ORDER BY customer`)

	if n := show("4. Revenue by region and channel, read straight out of JSON (GROUP BY column positions):", `
		SELECT json_extract(details, '$.region') AS region, json_extract(details, '$.channel') AS channel, sum(amount)
		FROM orders GROUP BY 1, 2 ORDER BY 1, 2`); n != 5 {
		must(fmt.Errorf("expected 5 region/channel groups, got %d", n))
	}

	show("5. The audit trail the trigger wrote by itself:", `SELECT order_id, note FROM order_audit`)

	// An upsert makes "count this order" safe to run twice: the second run
	// updates the existing row instead of failing or double-inserting.
	for i := 0; i < 3; i++ {
		_, err = db.Exec(ctx, `INSERT INTO daily_orders VALUES ('2026-03-04', 1) ON CONFLICT(day) DO UPDATE SET n = n + 1`)
		must(err)
	}
	show("6. A counter maintained with an upsert (three increments, one row):", `SELECT day, n FROM daily_orders`)

	show("7. Full-text search: products mentioning 'waterproof':", `SELECT name FROM products WHERE products MATCH 'waterproof' ORDER BY name`)
}
