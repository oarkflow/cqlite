// Branches for an online store: rehearse a Black Friday sale, and rehearse a
// risky data migration, without touching the live catalog.
//
// Scenario: marketing wants a 25% sale on electronics plus new bundle SKUs and
// needs to see the revenue impact before it goes live. While they work, the
// catalog team keeps changing prices on main. A branch gives marketing a
// private, full copy; the diff shows exactly what the sale changes, and the
// three-way merge flags the one product both teams touched.
//
// Run:      go run ./examples/branching
package main

import (
	"context"
	"fmt"
	"sort"

	db "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func catalog(d *db.DB, label string) {
	rows, err := d.Query(context.Background(), `SELECT sku, name, price_cents FROM products ORDER BY sku`)
	must(err)
	fmt.Printf("%s\n", label)
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		fmt.Printf("   %-8v %-22v %6.2f\n", r[0], r[1], float64(r[2].(int64))/100)
	}
}

func main() {
	ctx := context.Background()
	d, err := db.Open(":memory:", db.Options{})
	must(err)
	defer d.Close()
	d.Exec(ctx, `CREATE TABLE products (sku TEXT PRIMARY KEY, name TEXT, category TEXT, price_cents INTEGER, stock INTEGER)`)
	d.Exec(ctx, `INSERT INTO products VALUES
		('TV-55',  '55" 4K Television',   'electronics', 59900, 40),
		('HP-NC',  'Noise-cancelling headphones', 'electronics', 29900, 120),
		('KB-MX',  'Mechanical keyboard', 'electronics', 12900, 300),
		('MUG-01', 'Ceramic mug',         'kitchen',      1200, 900)`)
	catalog(d, "live catalog:")

	// ---- Marketing forks the catalog --------------------------------------
	sale, err := d.CreateBranch(ctx, "black_friday")
	must(err)
	sale.DB.Exec(ctx, `UPDATE products SET price_cents = price_cents * 75 / 100 WHERE category = 'electronics'`)
	sale.DB.Exec(ctx, `INSERT INTO products VALUES ('BND-TV', 'TV + soundbar bundle', 'electronics', 74900, 15)`)

	// They can run any query on the branch to judge the sale.
	impact := func(d *db.DB) int64 {
		rows, _ := d.Query(ctx, `SELECT sum(price_cents * stock) FROM products WHERE category = 'electronics'`)
		r, _ := rows.Next()
		return r[0].(int64)
	}
	fmt.Printf("\nelectronics stock value: live %.0f, with sale %.0f\n", float64(impact(d))/100, float64(impact(sale.DB))/100)

	// ---- Meanwhile the catalog team keeps working on main -----------------
	d.Exec(ctx, `UPDATE products SET price_cents = 31900 WHERE sku = 'HP-NC'`)                // supplier raised the price: a real conflict
	d.Exec(ctx, `INSERT INTO products VALUES ('MUG-02', 'Travel mug', 'kitchen', 1800, 500)`) // unrelated: merges cleanly
	d.Exec(ctx, `UPDATE products SET stock = stock - 12 WHERE sku = 'TV-55'`)                 // a different column of a sale item: combines cleanly

	// ---- What exactly does the sale change? -------------------------------
	diff, _ := sale.Diff(ctx, nil)
	ins, upd, del := diff.Counts()
	fmt.Printf("\nthe sale changes %d rows and adds %d (%d deleted)\n", upd, ins, del)
	var keys []string
	for _, c := range diff.Changes {
		keys = append(keys, fmt.Sprintf("%s %s", c.Op, c.Key))
	}
	sort.Strings(keys)
	fmt.Println("  ", keys)

	// ---- Merge, carefully -------------------------------------------------
	// Merging compares column by column against the snapshot the branch started
	// from: TV-55 (stock changed on main, price on the branch) combines cleanly;
	// only HP-NC, where both sides changed the price, is a real conflict.
	strict, _ := sale.MergeRows(ctx, d, db.ConflictManual) // whole-row comparison, for tables with cross-column rules
	fmt.Printf("\nrow-level comparison would flag %d rows as conflicts\n", len(strict.Conflicts))
	res, _ := sale.Merge(ctx, d, db.ConflictManual)
	fmt.Printf("column-level merge: applied %d, %d conflict(s), so nothing was applied yet\n", res.Applied, len(res.Conflicts))
	for _, c := range res.Conflicts {
		fmt.Printf("  %s %s: live price %v, sale price %v (was %v)\n", c.Table, c.Key, c.Ours["price_cents"], c.Theirs["price_cents"], c.Base["price_cents"])
	}
	// The supplier's price wins for the conflicting product: keep live data
	// wherever both sides really disagreed. Everything else merges.
	res, _ = sale.Merge(ctx, d, db.ConflictOurs)
	fmt.Printf("merge keeping live values on conflict: applied %d rows\n\n", res.Applied)
	catalog(d, "live catalog after the sale goes live:")
	must(d.DropBranch(ctx, sale))

	// ---- Second use: rehearse a migration, then promote it ----------------
	// Adding a unique slug needs a backfill. Try it on a branch, check the
	// result, and only then apply it to the live catalog: the same schema
	// changes and the backfilled rows land together, or nothing does.
	fmt.Println("\nmigration rehearsal:")
	rehearsal, _ := d.CreateBranch(ctx, "migration_rehearsal")
	rehearsal.DB.Exec(ctx, `ALTER TABLE products ADD COLUMN slug TEXT`)
	rehearsal.DB.Exec(ctx, `UPDATE products SET slug = lower(replace(sku, '-', '_'))`)
	rehearsal.DB.Exec(ctx, `CREATE UNIQUE INDEX products_slug ON products(slug)`)
	rows, _ := rehearsal.DB.Query(ctx, `SELECT count(*), count(DISTINCT slug) FROM products WHERE slug IS NOT NULL`)
	r, _ := rows.Next()
	fmt.Printf("  backfilled %v rows, %v distinct slugs: unique, safe to run on live\n", r[0], r[1])
	sd, _ := rehearsal.Diff(ctx, nil)
	fmt.Println("  schema changes the branch carries:", sd.SchemaChanges)

	live := func() any {
		rows, _ := d.Query(ctx, `SELECT count(*) FROM pragma_table_info('products') WHERE name = 'slug'`)
		r, _ := rows.Next()
		return r[0] == int64(1)
	}
	fmt.Println("  live has the slug column before:", live())
	// Without ApplySchema a merge refuses, because the columns differ.
	_, err = rehearsal.Merge(ctx, d, db.ConflictManual)
	fmt.Println("  plain merge:", err != nil, "(columns differ, so it refuses rather than guess)")
	res, err = rehearsal.MergeWith(ctx, d, db.MergeOptions{ApplySchema: true})
	must(err)
	fmt.Println("  merge with ApplySchema applied:")
	for _, c := range res.SchemaApplied {
		fmt.Println("    -", c)
	}
	fmt.Println("  live has the slug column after:", live())
	rows, _ = d.Query(ctx, `SELECT sku, slug FROM products WHERE sku = 'TV-55'`)
	r, _ = rows.Next()
	fmt.Println("  a live row:", r)
	_, err = d.Exec(ctx, `INSERT INTO products VALUES ('X-1', 'dup', 'kitchen', 1, 1, 'tv_55')`)
	fmt.Println("  the new unique index is enforced on live:", err != nil)
	must(d.DropBranch(ctx, rehearsal))
}
