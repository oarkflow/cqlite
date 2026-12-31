// Command bounded_memory is a support-ticket archive that has to run in a small
// container. 120,000 tickets sit in one database with indexes on customer,
// status and date. Opened normally the whole archive lives in memory; opened
// with Options.MemoryLimit, rows and index leaves spill to a file beside the
// database and come back on demand.
//
// It shows, and checks:
//   - the same five queries give identical answers with and without a limit,
//     and the limited run holds clearly less heap;
//   - the first query after open builds the indexes and persists them
//     (itree_*.cqx); later opens attach them instead of rebuilding;
//   - a damaged index file is ignored and repaired, never trusted;
//   - CQLITE_DISABLE_INDEX_SIDECAR=1 switches the persisted indexes off;
//   - a limit lowers the process GC target while the database is open and Close
//     restores it.
//
// Expect: identical answers on every line, a smaller heap with the limit, one
// index file, and "ok" at the end. Timings and sizes vary by machine.
//
// Run: go run ./examples/bounded_memory
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"time"

	db "github.com/oarkflow/cqlite"
)

const (
	tickets     = 120_000
	customers   = 2_000
	memoryLimit = 8 << 20 // the container's budget for table data
)

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func must(ok bool, format string, args ...any) {
	if !ok {
		log.Fatalf("unexpected result: "+format, args...)
	}
}

func main() {
	ctx := context.Background()
	debug.SetGCPercent(100) // a known starting point for the GC check below
	dir, err := os.MkdirTemp("", "ticket-archive")
	check(err)
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "archive") // a directory-mode database

	// 1. Load the archive the ordinary way.
	d, err := db.Open(path, db.Options{})
	check(err)
	load(ctx, d)
	check(d.Close())

	// 2. Open it with no limit: everything is resident.
	t0 := time.Now()
	d, err = db.Open(path, db.Options{})
	check(err)
	want := answers(ctx, d)
	fmt.Printf("no limit:   first answers in %-8s heap %3d MiB\n", time.Since(t0).Round(time.Millisecond), heapMiB())
	unlimited := heapMiB()
	check(d.Close())

	// 3. Open it inside the container's budget.
	t0 = time.Now()
	d, err = db.Open(path, db.Options{MemoryLimit: memoryLimit})
	check(err)
	during := debug.SetGCPercent(100) // reads the target the open database set
	got := answers(ctx, d)
	fmt.Printf("limit 8MiB: first answers in %-8s heap %3d MiB (builds the indexes)\n", time.Since(t0).Round(time.Millisecond), heapMiB())
	limited := heapMiB()
	must(got == want, "answers differ under a memory limit:\n%s\nvs\n%s", got, want)
	must(limited*4 < unlimited*3, "heap with a limit (%d MiB) is not clearly below the unlimited run (%d MiB)", limited, unlimited)
	must(during == 25, "GC target while a limited database is open = %d%%, want 25%%", during)
	check(d.Close())
	must(debug.SetGCPercent(100) == 100, "Close did not restore the GC target")
	fmt.Println("GC target: 25% while the limited database is open, restored by Close")

	// 4. The first query persisted the indexes; the next open attaches them.
	files, _ := filepath.Glob(filepath.Join(path, "itree_*.cqx"))
	must(len(files) == 1, "expected one persisted index file, found %d", len(files))
	info, err := os.Stat(files[0])
	check(err)
	fmt.Printf("persisted indexes: %s (%d KiB)\n", filepath.Base(files[0]), info.Size()>>10)

	t0 = time.Now()
	d, err = db.Open(path, db.Options{MemoryLimit: memoryLimit})
	check(err)
	must(answers(ctx, d) == want, "answers changed after reopening with persisted indexes")
	fmt.Printf("reopened:   first answers in %-8s heap %3d MiB (indexes attached, not rebuilt)\n", time.Since(t0).Round(time.Millisecond), heapMiB())
	check(d.Close())

	// 5. A damaged file is never trusted: flip one byte in the middle.
	raw, err := os.ReadFile(files[0])
	check(err)
	raw[len(raw)/2] ^= 0xff
	check(os.WriteFile(files[0], raw, 0o600))
	d, err = db.Open(path, db.Options{MemoryLimit: memoryLimit})
	check(err)
	must(answers(ctx, d) == want, "a damaged index file changed the answers")
	check(d.Close())
	repaired, err := os.ReadFile(files[0])
	check(err)
	must(string(repaired) != string(raw), "the damaged index file was not rewritten")
	fmt.Println("damaged index file: ignored, indexes rebuilt, file rewritten, same answers")

	// 6. The kill switch: indexes are rebuilt and no file is written.
	check(os.Remove(files[0]))
	os.Setenv("CQLITE_DISABLE_INDEX_SIDECAR", "1")
	d, err = db.Open(path, db.Options{MemoryLimit: memoryLimit})
	check(err)
	must(answers(ctx, d) == want, "answers changed with persisted indexes disabled")
	check(d.Close())
	os.Unsetenv("CQLITE_DISABLE_INDEX_SIDECAR")
	left, _ := filepath.Glob(filepath.Join(path, "itree_*.cqx"))
	must(len(left) == 0, "CQLITE_DISABLE_INDEX_SIDECAR=1 still wrote %d file(s)", len(left))
	fmt.Println("CQLITE_DISABLE_INDEX_SIDECAR=1: same answers, no index file written")

	// 7. Writes work on top of attached indexes.
	d, err = db.Open(path, db.Options{MemoryLimit: memoryLimit})
	check(err)
	_, err = d.Exec(ctx, `INSERT INTO tickets (id, ref, customer, status, opened, subject, body)
	                      VALUES (:id, :ref, :customer, 'open', :opened, 'late arrival', 'new ticket')`,
		map[string]any{"id": int64(tickets + 1), "ref": "TCK-NEW", "customer": int64(7), "opened": int64(2_000_000_000)})
	check(err)
	rows, err := d.Query(ctx, `SELECT id FROM tickets WHERE ref = :ref`, map[string]any{"ref": "TCK-NEW"})
	check(err)
	row, ok := rows.Next()
	must(ok && row[0] == int64(tickets+1), "the new ticket is not found through the unique index")
	_, err = d.Exec(ctx, `INSERT INTO tickets (id, ref, customer, status, opened, subject, body)
	                      VALUES (:id, :ref, 1, 'open', 1, 'dup', 'dup')`,
		map[string]any{"id": int64(tickets + 2), "ref": "TCK-NEW"})
	must(err != nil, "a duplicate ref was accepted")
	check(d.Close())
	fmt.Println("a new ticket is indexed, a duplicate ref is refused")

	fmt.Println("ok")
}

func load(ctx context.Context, d *db.DB) {
	for _, q := range []string{
		`CREATE TABLE tickets (
			id       INTEGER PRIMARY KEY,
			ref      TEXT NOT NULL UNIQUE,
			customer INTEGER NOT NULL,
			status   TEXT NOT NULL,
			opened   INTEGER NOT NULL,
			subject  TEXT NOT NULL,
			body     TEXT NOT NULL)`,
		`CREATE INDEX tickets_customer ON tickets (customer, opened)`,
		`CREATE INDEX tickets_status ON tickets (status, opened)`,
	} {
		_, err := d.Exec(ctx, q)
		check(err)
	}
	statuses := []string{"open", "pending", "solved", "closed"}
	body := strings.Repeat("The customer reports an issue with the order and asks for an update. ", 2)
	const batch = 10_000
	for start := 0; start < tickets; start += batch {
		tx, err := d.Begin(ctx, db.TxOptions{})
		check(err)
		for i := start; i < start+batch && i < tickets; i++ {
			_, err = tx.Exec(ctx, `INSERT INTO tickets VALUES (:id, :ref, :customer, :status, :opened, :subject, :body)`,
				map[string]any{
					"id": int64(i), "ref": fmt.Sprintf("TCK-%07d", i),
					"customer": int64(i % customers), "status": statuses[i%len(statuses)],
					"opened": int64(1_700_000_000 + i*37), "subject": fmt.Sprintf("Order %d", i), "body": body,
				})
			check(err)
		}
		check(tx.Commit())
	}
}

// answers runs the archive's everyday queries and renders every result.
func answers(ctx context.Context, d *db.DB) string {
	queries := []struct {
		sql  string
		args map[string]any
	}{
		{`SELECT id, subject FROM tickets WHERE customer = :c ORDER BY opened DESC LIMIT 5`, map[string]any{"c": int64(42)}},
		{`SELECT count(*) FROM tickets WHERE status = 'open'`, nil},
		{`SELECT count(*), min(opened), max(opened) FROM tickets WHERE opened BETWEEN :a AND :b`, map[string]any{"a": int64(1_700_100_000), "b": int64(1_700_200_000)}},
		{`SELECT id FROM tickets WHERE ref = :ref`, map[string]any{"ref": "TCK-0098765"}},
		{`SELECT status, count(*) FROM tickets GROUP BY status ORDER BY status`, nil},
	}
	var b strings.Builder
	for _, q := range queries {
		var rows *db.Rows
		var err error
		if q.args != nil {
			rows, err = d.Query(ctx, q.sql, q.args)
		} else {
			rows, err = d.Query(ctx, q.sql)
		}
		check(err)
		fmt.Fprintf(&b, "%s\n", q.sql)
		for row, ok := rows.Next(); ok; row, ok = rows.Next() {
			fmt.Fprintf(&b, "  %v\n", row)
		}
	}
	return b.String()
}

func heapMiB() int {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int(m.HeapAlloc >> 20)
}
