// Sales dashboard: incrementally maintained tables and scheduled jobs.
//
// Scenario: the dashboard shows revenue per customer and per day. Recomputing
// those aggregates over millions of orders on every page view is wasteful, so
// the numbers are kept as materialized views that update from the change log,
// and a scheduled job inside the database archives old orders overnight.
//
// Run:      go run ./examples/views_jobs
package main

import (
	"context"
	"fmt"
	"time"

	db "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func table(d *db.DB, q string) {
	rows, err := d.Query(context.Background(), q)
	must(err)
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		fmt.Println("   ", r)
	}
}

func main() {
	ctx := context.Background()
	d, err := db.Open(":memory:", db.Options{})
	must(err)
	defer d.Close()
	d.Exec(ctx, `CREATE TABLE orders (id INTEGER PRIMARY KEY, customer TEXT, day TEXT, total_cents INTEGER, status TEXT)`)
	d.Exec(ctx, `INSERT INTO orders VALUES
		(1,'acme','2026-03-02',10000,'completed'),
		(2,'acme','2026-03-02', 5000,'completed'),
		(3,'globex','2026-03-03',7000,'completed'),
		(4,'globex','2026-03-03',9900,'refunded')`)
	must(d.EnableChangeLog(ctx, "orders"))

	// 1. Revenue per customer, maintained incrementally: each new order touches
	// one group row instead of rescanning the table.
	must(d.CreateAggregateView(ctx, db.AggregateView{Name: "customer_revenue", Source: "orders", GroupBy: []string{"customer"},
		Where: "status = 'completed'", Aggregates: []db.AggSpec{{Func: "count", As: "orders"}, {Func: "sum", Column: "total_cents", As: "revenue_cents"}}}))
	d.Exec(ctx, `INSERT INTO orders VALUES (5,'globex','2026-03-04',3000,'completed')`)
	d.Exec(ctx, `UPDATE orders SET total_cents = 50000 WHERE id = 1`) // acme corrects an order
	d.Exec(ctx, `UPDATE orders SET status = 'refunded' WHERE id = 2`) // and refunds another: leaves the view
	n, _ := d.ApplyAggregateViews(ctx)
	fmt.Printf("customer_revenue after %d log entries:\n", n)
	table(d, `SELECT customer, orders, revenue_cents FROM customer_revenue ORDER BY customer`)

	// 2. Any query can be a materialized view; refresh applies only the difference.
	must(d.CreateMaterializedView(ctx, "daily_revenue",
		`SELECT day, count(*) AS orders, sum(total_cents) AS revenue_cents FROM orders WHERE status = 'completed' GROUP BY day`,
		db.MatViewOptions{Key: []string{"day"}}))
	d.Exec(ctx, `INSERT INTO orders VALUES (6,'initech','2026-03-04',2500,'completed')`)
	changed, _ := d.RefreshMaterializedView(ctx, "daily_revenue")
	fmt.Printf("\ndaily_revenue: the refresh changed %d row(s):\n", changed)
	table(d, `SELECT day, orders, revenue_cents FROM daily_revenue ORDER BY day`)

	// 3. Jobs live in the database and survive restarts. A fake clock stands in
	// for waiting a whole night.
	now := time.Date(2026, 3, 5, 1, 0, 0, 0, time.UTC)
	db.SetClock(func() time.Time { return now })
	defer db.SetClock(nil)
	d.Exec(ctx, `CREATE TABLE orders_archive (id INTEGER PRIMARY KEY, customer TEXT, day TEXT, total_cents INTEGER, status TEXT)`)
	must(d.ScheduleJob(ctx, "archive_refunded", 24*time.Hour,
		`INSERT OR IGNORE INTO orders_archive SELECT * FROM orders WHERE status = 'refunded'`))
	for night := 1; night <= 3; night++ {
		ran, _ := d.RunDueJobs(ctx) // a new job first fires one interval after it was scheduled
		fmt.Printf("\nnight %d: %d job(s) ran\n", night, ran)
		if night == 1 {
			d.Exec(ctx, `UPDATE orders SET status = 'refunded' WHERE id = 3`) // another refund arrives
		}
		now = now.Add(24*time.Hour + time.Minute)
	}
	fmt.Println("archive now holds:")
	table(d, `SELECT id, customer, total_cents FROM orders_archive ORDER BY id`)
	jobs, _ := d.Jobs(ctx)
	fmt.Printf("job %q has run %d times\n", jobs[0].Name, jobs[0].Runs)
}
