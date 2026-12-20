// Long-lived branches as environments: a sales demo, a QA/staging copy and a
// frozen month-end snapshot, all forked from the live database.
//
// Branches can expire: the demo and QA copies are given a lifetime, so forgotten
// environments clean themselves up instead of piling up on disk.
//
// Scenario: sales needs a demo that looks like production but contains no real
// customers; QA needs realistic data to rehearse next week's migration for days
// rather than minutes; finance needs the March numbers to stay put while live
// orders keep arriving. Each is a branch that lives on disk next to the
// database, survives restarts, is reopened by name, and is never merged back.
//
// Run:      go run ./examples/branch_environments
package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	db "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func one(d *db.DB, q string, args ...any) any {
	rows, err := d.Query(context.Background(), q, args...)
	must(err)
	r, _ := rows.Next()
	return r[0]
}

// realRows counts customers carrying a real address in the database file at path.
func realRows(path string) any {
	d, err := db.Open(path, db.Options{ReadOnly: true})
	must(err)
	defer d.Close()
	return one(d, `SELECT count(*) FROM customers WHERE email LIKE '%realcorp.example'`)
}

func main() {
	ctx := context.Background()
	// A controllable clock lets the example jump forward in time.
	now := time.Date(2026, 4, 1, 9, 0, 0, 0, time.UTC)
	db.SetClock(func() time.Time { return now })
	defer db.SetClock(nil)
	day := func(n int) { now = now.Add(time.Duration(n) * 24 * time.Hour) }
	date := func(t time.Time) string {
		if t.IsZero() {
			return "never"
		}
		return t.Format("2006-01-02")
	}

	dir, _ := os.MkdirTemp("", "cqlite-envs-*")
	defer os.RemoveAll(dir)
	livePath := filepath.Join(dir, "shop.cq")

	// ---- Production -------------------------------------------------------
	live, err := db.Open(livePath, db.Options{})
	must(err)
	live.Exec(ctx, `CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT, email TEXT, phone TEXT, card_token TEXT)`)
	live.Exec(ctx, `CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, placed TEXT, total_cents INTEGER)`)
	live.Exec(ctx, `INSERT INTO customers VALUES
		(1, 'Ada Lovelace', 'ada.lovelace@realcorp.example', '+44 20 7946 0001', 'tok_live_9f2a'),
		(2, 'Bob Stone',    'bob.stone@realcorp.example',    '+1 415 555 0102',  'tok_live_77c1'),
		(3, 'Cy Young',     'cy.young@realcorp.example',     '+1 212 555 0103',  'tok_live_a41e')`)
	live.Exec(ctx, `INSERT INTO orders VALUES
		(1, 1, '2026-03-04', 12000), (2, 2, '2026-03-11', 4500), (3, 1, '2026-03-28', 9900), (4, 3, '2026-03-30', 30000)`)

	// ---- 1. Month-end snapshot: finance's numbers must not move -----------
	_, err = live.CreateBranch(ctx, "close_2026_03")
	must(err)

	// ---- 2. Sales demo: same shape and volumes, nobody real ---------------
	demo, err := live.CreateBranchWithOptions(ctx, "sales_demo", db.BranchOptions{TTL: 30 * 24 * time.Hour}) // refreshed monthly
	must(err)
	for _, q := range []string{
		`UPDATE customers SET name = 'Demo Customer ' || id, email = 'customer' || id || '@demo.example', phone = '+00 000 000 ' || printf('%04d', id), card_token = NULL`,
		`INSERT INTO customers VALUES (100, 'Acme Demo Ltd', 'buyer@demo.example', '+00 000 000 0100', NULL)`, // a showcase account only the demo has
		`INSERT INTO orders VALUES (100, 100, '2026-03-31', 250000)`,
	} {
		_, err := demo.DB.Exec(ctx, q)
		must(err)
	}
	// Export a standalone, compacted file to hand out: the branch directory also
	// keeps the pre-scrub snapshot it needs for merging, which a demo never does.
	demoFile := filepath.Join(dir, "demo-for-sales.cq")
	_, err = demo.DB.Exec(ctx, `VACUUM INTO ?`, demoFile)
	must(err)

	// ---- 3. QA copy: rehearse next week's migration for as long as needed -
	qa, err := live.CreateBranchWithOptions(ctx, "qa_staging", db.BranchOptions{TTL: 14 * 24 * time.Hour}) // two sprints
	must(err)
	qa.DB.Exec(ctx, `ALTER TABLE orders ADD COLUMN currency TEXT DEFAULT 'USD'`)
	qa.DB.Exec(ctx, `CREATE INDEX orders_by_customer ON orders(customer_id, placed)`)

	// ---- Production keeps trading -----------------------------------------
	live.Exec(ctx, `INSERT INTO orders VALUES (5, 2, '2026-04-02', 7777)`)
	live.Exec(ctx, `UPDATE customers SET email = 'ada@newcorp.example' WHERE id = 1`)

	names, _ := live.Branches(ctx)
	fmt.Println("branches on disk:", names)

	// ---- "Restart": everything is closed and reopened by name -------------
	must(demo.DB.Close())
	must(qa.DB.Close())
	must(live.Close())
	live, err = db.Open(livePath, db.Options{})
	must(err)
	defer live.Close()

	closeBr, _ := live.OpenBranch(ctx, "close_2026_03")
	demo, _ = live.OpenBranch(ctx, "sales_demo")
	qa, _ = live.OpenBranch(ctx, "qa_staging")

	fmt.Println("\n1. month-end snapshot (March revenue must be stable):")
	q := `SELECT sum(total_cents) FROM orders WHERE placed < '2026-04-01'`
	fmt.Printf("   live now: %v cents   close_2026_03: %v cents   (live also has April orders: %v total)\n",
		one(live, q), one(closeBr.DB, `SELECT sum(total_cents) FROM orders`), one(live, `SELECT sum(total_cents) FROM orders`))

	fmt.Println("\n2. sales demo (scrubbed copy):")
	rows, _ := demo.DB.Query(ctx, `SELECT c.name, c.email, count(o.id), sum(o.total_cents) FROM customers c LEFT JOIN orders o ON o.customer_id = c.id GROUP BY c.id ORDER BY c.id`)
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		fmt.Printf("   %-16v %-28v orders=%v spend=%v\n", r[0], r[1], r[2], r[3])
	}
	fmt.Println("   customers with a real address: in the branch", one(demo.DB, `SELECT count(*) FROM customers WHERE email LIKE '%realcorp.example'`),
		"| in the exported file", realRows(demoFile),
		"| in the branch's merge base", realRows(filepath.Join(fmt.Sprint(one(live, `SELECT dir FROM _cq_branches WHERE name = 'sales_demo'`)), "base")))
	fmt.Println("   (the merge base keeps the pre-scrub snapshot, so hand out the export, never the branch directory)")
	fmt.Println("   live is untouched by the demo:", one(live, `SELECT email FROM customers WHERE id = 2`))

	fmt.Println("\n3. QA staging (migration applied, live unchanged):")
	fmt.Println("   staging has the currency column:", one(qa.DB, `SELECT count(*) FROM pragma_table_info('orders') WHERE name = 'currency'`) == int64(1),
		"| live has it:", one(live, `SELECT count(*) FROM pragma_table_info('orders') WHERE name = 'currency'`) == int64(1))
	fmt.Println("   staging does not see April's order:", one(qa.DB, `SELECT count(*) FROM orders WHERE id = 5`) == int64(0))

	// ---- Refreshing the demo: drop it and fork again ----------------------
	must(live.DropBranch(ctx, demo))
	fresh, _ := live.CreateBranchWithOptions(ctx, "sales_demo", db.BranchOptions{TTL: 30 * 24 * time.Hour})
	fmt.Println("\ndemo refreshed from today's live data; it starts unscrubbed again, so re-run the scrub:",
		strings.Contains(fmt.Sprint(one(fresh.DB, `SELECT email FROM customers WHERE id = 1`)), "newcorp"))

	// ---- Expiry ------------------------------------------------------------
	infos, _ := live.BranchInfos(ctx)
	fmt.Println("\nbranch lifetimes:")
	for _, b := range infos {
		fmt.Printf("   %-14s created %s, expires %s\n", b.Name, date(b.Created), date(b.Expires))
	}
	// Data inside a branch can age out too: a job stored in the demo deletes
	// orders from before 2026 every night, so the demo never shows stale history.
	fresh.DB.Exec(ctx, `INSERT INTO orders VALUES (900, 1, '2025-11-01', 100)`)
	must(fresh.DB.ScheduleJob(ctx, "purge_old_orders", 24*time.Hour, `DELETE FROM orders WHERE placed < '2026-01-01'`))
	before := one(fresh.DB, `SELECT count(*) FROM orders`)
	// Two weeks pass. QA's two sprints are over; the demo still has time, and
	// sales asks for more.
	day(15)
	must(qa.DB.Close())                                         // close handles before a branch expires: its files are deleted
	must(live.ExtendBranch(ctx, "sales_demo", 30*24*time.Hour)) // 30 days from today
	ran, _ := fresh.DB.RunDueJobs(ctx)
	fmt.Printf("\nday 15: the demo's purge job ran (%d job), orders %v -> %v\n", ran, before, one(fresh.DB, `SELECT count(*) FROM orders`))
	gone, _ := live.ExpireBranches(ctx) // what a janitor would do
	fmt.Printf("day 15: expired and deleted: %v; extended sales_demo to %s\n", gone, date(now.Add(30*24*time.Hour)))
	_, err = live.OpenBranch(ctx, "qa_staging")
	fmt.Println("        opening qa_staging again:", err)
	left, _ := live.Branches(ctx)
	fmt.Println("        branches left:", left, "(the live database and the month-end snapshot are untouched)")
	// In practice one background goroutine does the sweeping:
	//     go live.RunBranchJanitor(ctx, time.Hour)

	// Branch files live beside the database until dropped, so clean up this demo.
	for _, b := range []*db.Branch{closeBr, fresh} {
		must(live.DropBranch(ctx, b))
	}
}
