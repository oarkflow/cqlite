// Idempotent imports: a nightly supplier price feed.
//
// Scenario: a supplier sends the full product feed every night. The import must
// be safe to run twice (a retry after a crash must not duplicate or reset
// anything), must change only what actually changed, must remember when a
// product was first seen, must record every price change, and must mark
// products the supplier dropped from the feed as discontinued. All of that is
// one UNIQUE key and one upsert statement; no read-then-write code, so two
// importers running at once cannot race.
//
// Shows:    INSERT ... ON CONFLICT(key) DO UPDATE ... WHERE (only write real
//
//	changes), excluded.*, RowsAffected as "rows really changed",
//	DO NOTHING, INSERT OR REPLACE and how it differs, a trigger that
//	logs price changes, a staging table and INSERT ... SELECT.
//
// Run:      go run ./examples/upsert_import
// Expect:   night 1 inserts 5 products; the identical feed again changes 0
//
//	rows; night 3 changes 2 prices, adds 1 product and discontinues 1;
//	each step prints how many rows it really changed.
package main

import (
	"context"
	"fmt"
	"os"

	db "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "upsert_import:", err)
		os.Exit(1)
	}
}

func expect(got, want int64, what string) {
	if got != want {
		fmt.Fprintf(os.Stderr, "upsert_import: %s = %d, want %d\n", what, got, want)
		os.Exit(1)
	}
}

type line struct {
	sku, name string
	cents     int64
}

// importFeed loads a feed and applies it. It returns how many rows it really
// changed (inserted or updated), and how many it discontinued.
func importFeed(ctx context.Context, d *db.DB, night string, feed []line) (changed, discontinued int64) {
	tx, err := d.Begin(ctx, db.TxOptions{})
	must(err)
	// Stage the feed. A SKU that appears twice in one feed keeps its last line.
	_, err = tx.Exec(ctx, `DELETE FROM feed`)
	must(err)
	for _, l := range feed {
		_, err = tx.Exec(ctx, `INSERT OR REPLACE INTO feed VALUES (?, ?, ?)`, l.sku, l.name, l.cents)
		must(err)
	}
	// One statement applies the whole feed. The WHERE makes unchanged products
	// a no-op: nothing is written and they are not counted.
	res, err := tx.Exec(ctx, `
		INSERT INTO products(sku, name, price_cents, active, first_seen, last_seen)
		SELECT sku, name, price_cents, 1, ?1, ?1 FROM feed WHERE true
		ON CONFLICT(sku) DO UPDATE SET
			name = excluded.name, price_cents = excluded.price_cents,
			active = 1, last_seen = excluded.last_seen
		WHERE name IS NOT excluded.name OR price_cents IS NOT excluded.price_cents OR active = 0`, night)
	must(err)
	changed = res.RowsAffected
	// Anything the supplier no longer lists is discontinued, not deleted.
	res, err = tx.Exec(ctx, `UPDATE products SET active = 0 WHERE active = 1 AND sku NOT IN (SELECT sku FROM feed)`)
	must(err)
	discontinued = res.RowsAffected
	must(tx.Commit())
	return changed, discontinued
}

func main() {
	ctx := context.Background()
	d, err := db.Open(":memory:", db.Options{})
	must(err)
	defer d.Close()

	for _, q := range []string{
		`CREATE TABLE products (
			sku TEXT PRIMARY KEY, name TEXT NOT NULL, price_cents INTEGER NOT NULL,
			active INTEGER NOT NULL DEFAULT 1, first_seen TEXT, last_seen TEXT)`,
		`CREATE TABLE feed (sku TEXT PRIMARY KEY, name TEXT, price_cents INTEGER)`,
		`CREATE TABLE price_history (sku TEXT, old_cents INTEGER, new_cents INTEGER, at TEXT)`,
		// Every price change is logged by the database itself, whichever code made it.
		`CREATE TRIGGER log_price AFTER UPDATE OF price_cents ON products WHEN OLD.price_cents <> NEW.price_cents
			BEGIN INSERT INTO price_history VALUES (NEW.sku, OLD.price_cents, NEW.price_cents, NEW.last_seen); END`,
	} {
		_, err := d.Exec(ctx, q)
		must(err)
	}

	feed1 := []line{
		{"MUG-01", "Ceramic mug", 1200}, {"MUG-02", "Travel mug", 1800}, {"TEA-10", "Green tea 100g", 950},
		{"TEA-11", "Black tea 100g", 900}, {"POT-01", "Teapot", 3400},
	}
	c, x := importFeed(ctx, d, "2026-03-01", feed1)
	fmt.Printf("night 1 (2026-03-01): %d changed, %d discontinued\n", c, x)
	expect(c, 5, "night 1 changes")

	c, x = importFeed(ctx, d, "2026-03-02", feed1) // the same file again, e.g. a retry
	fmt.Printf("night 2 (same feed again): %d changed, %d discontinued   <- idempotent\n", c, x)
	expect(c, 0, "re-running an identical feed")

	feed3 := []line{
		{"MUG-01", "Ceramic mug", 1250},      // price up
		{"MUG-02", "Travel mug", 1800},       // unchanged
		{"TEA-10", "Green tea 100g", 900},    // price down
		{"TEA-11", "Black tea 100g", 900},    // unchanged
		{"KET-01", "Gooseneck kettle", 5200}, // new product
		// POT-01 is gone: discontinued.
		{"KET-01", "Gooseneck kettle", 4900}, // the supplier listed KET-01 twice; the last line wins
	}
	c, x = importFeed(ctx, d, "2026-03-03", feed3)
	fmt.Printf("night 3 (2026-03-03): %d changed (2 prices + 1 new), %d discontinued\n", c, x)
	expect(c, 3, "night 3 changes")
	expect(x, 1, "night 3 discontinued")

	fmt.Println("\nproducts:")
	rows, err := d.Query(ctx, `SELECT sku, price_cents, active, first_seen, last_seen FROM products ORDER BY sku`)
	must(err)
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		fmt.Printf("  %-7v %5v active=%v first seen %v, last seen %v\n", r[0], r[1], r[2], r[3], r[4])
	}
	fmt.Println("price history written by the trigger:")
	rows, err = d.Query(ctx, `SELECT sku, old_cents, new_cents, at FROM price_history ORDER BY at, sku`)
	must(err)
	n := int64(0)
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		fmt.Printf("  %v: %v -> %v on %v\n", r[0], r[1], r[2], r[3])
		n++
	}
	expect(n, 2, "price history rows (KET-01's price was never changed after it first appeared)")

	// The upsert kept first_seen. INSERT OR REPLACE deletes and re-inserts the
	// row, so any column it does not mention goes back to its default.
	_, err = d.Exec(ctx, `INSERT OR REPLACE INTO products(sku, name, price_cents) VALUES ('MUG-01', 'Ceramic mug', 1250)`)
	must(err)
	rows, err = d.Query(ctx, `SELECT first_seen FROM products WHERE sku = 'MUG-01'`)
	must(err)
	r, _ := rows.Next()
	fmt.Printf("\nafter INSERT OR REPLACE, MUG-01 first_seen = %v   <- history lost; prefer ON CONFLICT DO UPDATE\n", r[0])
	if r[0] != nil {
		must(fmt.Errorf("REPLACE should have reset first_seen, got %v", r[0]))
	}

	// DO NOTHING: add customers from a list, skipping the ones we already have.
	_, err = d.Exec(ctx, `CREATE TABLE subscribers (email TEXT PRIMARY KEY, source TEXT)`)
	must(err)
	added := int64(0)
	for _, l := range [][2]string{{"ada@example.test", "import"}, {"grace@example.test", "import"}, {"ada@example.test", "import"}} {
		res, err := d.Exec(ctx, `INSERT INTO subscribers VALUES (?, ?) ON CONFLICT(email) DO NOTHING`, l[0], l[1])
		must(err)
		added += res.RowsAffected
	}
	fmt.Printf("subscribers added from a list with one duplicate: %d (the duplicate was skipped, not an error)\n", added)
	expect(added, 2, "subscribers added")
}
