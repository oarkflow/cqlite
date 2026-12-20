// Migration: moving an existing SQLite application onto cQlite.
//
// Scenario: you have a production SQLite database (a bookshop's catalogue, say)
// and want to try cQlite without a rewrite or a risky export/import script.
// Point ImportSQLiteFile at the old file: tables, rows, indexes and views come
// across, then you query them with cQlite and can dump everything back out as
// portable SQL to keep a way back. The legacy file is generated with the
// sqlite3 command-line tool; if it is not installed the example says so and
// exits cleanly.
//
// Shows:    ImportSQLiteFile (reads a real SQLite 3 file), querying the imported
//
//	data, and exporting a portable SQL dump.
//
// Run:      go run ./examples/migration
// Expect:   "created legacy SQLite file", an aggregate over the imported books
//
//	per author, and the first lines of the SQL dump.
package main

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	db "github.com/oarkflow/cqlite"
)

func main() {
	ctx := context.Background()
	sqlite3, err := exec.LookPath("sqlite3")
	if err != nil {
		fmt.Println("sqlite3 CLI not found; install it to generate a legacy database for this demo.")
		return
	}
	dir, err := os.MkdirTemp("", "cqlite-migration")
	check(err)
	defer os.RemoveAll(dir)

	// 1. Build a legacy SQLite file (journal_mode=DELETE so it is self-contained).
	legacy := filepath.Join(dir, "legacy.sqlite")
	script := `
PRAGMA journal_mode=DELETE;
CREATE TABLE authors (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE books (
  id INTEGER PRIMARY KEY, author_id INTEGER REFERENCES authors(id),
  title TEXT, year INTEGER, price REAL);
CREATE INDEX idx_books_author ON books(author_id);
INSERT INTO authors VALUES (1,'Ursula Le Guin'),(2,'Octavia Butler');
INSERT INTO books VALUES
 (1,1,'The Dispossessed',1974,9.99),
 (2,1,'A Wizard of Earthsea',1968,7.50),
 (3,2,'Kindred',1979,8.25);
`
	cmd := exec.Command(sqlite3, legacy)
	cmd.Stdin = strings.NewReader(script)
	if out, err := cmd.CombinedOutput(); err != nil {
		log.Fatalf("sqlite3: %v\n%s", err, out)
	}
	fmt.Println("created legacy SQLite file")

	// 2. Import it into a fresh cQlite database.
	d, err := db.Open(filepath.Join(dir, "new.cq"), db.Options{})
	check(err)
	defer d.Close()
	check(d.ImportSQLiteFile(ctx, legacy))

	rows, err := d.Query(ctx, `
		SELECT a.name, count(*), round(avg(b.price),2)
		FROM authors a JOIN books b ON b.author_id = a.id
		GROUP BY a.id ORDER BY a.name`)
	check(err)
	fmt.Println("imported data, queried with cQlite:")
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		fmt.Printf("  %-16v books=%v avg_price=%v\n", r[0], r[1], r[2])
	}

	// 3. Export as portable SQL (round-trips into SQLite too).
	var buf bytes.Buffer
	check(d.ExportSQL(ctx, &buf))
	fmt.Printf("\nSQL dump: %d bytes, first lines:\n", buf.Len())
	for i, line := range strings.Split(buf.String(), "\n") {
		if i >= 4 {
			break
		}
		fmt.Println("  ", line)
	}
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
