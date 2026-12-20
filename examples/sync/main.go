// Local-first sync for a field-service app.
//
// Scenario: technicians visit customers with a phone or a laptop and often
// have no signal. Each device has a full local database it can read and write
// offline; when a connection appears it syncs through the office server.
// Edits to different jobs merge, concurrent edits to the same job resolve to
// the latest writer, and a read replica feeds the office reporting screen.
//
// Run:      go run ./examples/sync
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

func jobs(d *db.DB, label string) {
	rows, _ := d.Query(context.Background(), `SELECT id, customer, status, notes FROM jobs ORDER BY id`)
	fmt.Printf("  %s\n", label)
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		fmt.Printf("     #%v %-10v %-11v %v\n", r[0], r[1], r[2], r[3])
	}
}

func open() *db.DB {
	d, err := db.Open(":memory:", db.Options{})
	must(err)
	ctx := context.Background()
	d.Exec(ctx, `CREATE TABLE jobs (id INTEGER PRIMARY KEY, customer TEXT, status TEXT, notes TEXT)`)
	must(d.EnableChangeLog(ctx, "jobs"))
	return d
}

func main() {
	ctx := context.Background()
	phone, laptop, server := open(), open(), open()
	defer phone.Close()
	defer laptop.Close()
	defer server.Close()

	now := time.Date(2026, 5, 4, 8, 0, 0, 0, time.UTC)
	db.SetClock(func() time.Time { return now })
	defer db.SetClock(nil)
	tick := func(d time.Duration) { now = now.Add(d) }

	syncAll := func() {
		for _, dev := range []struct {
			d    *db.DB
			name string
		}{{phone, "phone"}, {laptop, "laptop"}, {phone, "phone"}} {
			res, err := db.Sync(ctx, dev.d, server, dev.name, "server", db.SyncOptions{})
			must(err)
			fmt.Printf("  %-6s <-> server: applied %d, skipped %d\n", dev.name, res.Applied, res.Skipped)
		}
	}

	fmt.Println("08:00 dispatch creates a job at the office; the devices pick it up:")
	server.Exec(ctx, `INSERT INTO jobs VALUES (1, 'Initech', 'scheduled', 'boiler service')`)
	syncAll()
	jobs(phone, "phone sees:")

	fmt.Println("\n10:00 both technicians are in a basement with no signal:")
	tick(2 * time.Hour)
	phone.Exec(ctx, `UPDATE jobs SET status = 'in_progress' WHERE id = 1`)
	phone.Exec(ctx, `INSERT INTO jobs VALUES (2, 'Globex', 'scheduled', 'replace thermostat')`) // found on site
	tick(15 * time.Minute)
	laptop.Exec(ctx, `UPDATE jobs SET status = 'done', notes = 'boiler service; valve replaced' WHERE id = 1`)
	laptop.Exec(ctx, `INSERT INTO jobs VALUES (3, 'Umbrella', 'scheduled', 'annual inspection')`)
	jobs(phone, "phone (offline):")
	jobs(laptop, "laptop (offline):")

	fmt.Println("\n12:00 signal returns and the devices sync (last writer wins per row; inserts merge):")
	tick(2 * time.Hour)
	syncAll()
	jobs(phone, "phone:")
	jobs(laptop, "laptop:")
	jobs(server, "server:")

	fmt.Println("\nthe reporting screen reads from a replica that follows the server:")
	replica := open()
	defer replica.Close()
	res, _ := db.Replicate(ctx, server, replica, "reports", db.SyncOptions{})
	fmt.Printf("  replicated %d changes\n", res.Applied)
	jobs(replica, "replica:")
}
