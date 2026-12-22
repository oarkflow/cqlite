// Command cqlite-restore restores and checks a cQlite backup.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	cqlite "github.com/oarkflow/cqlite"
)

func main() {
	backup := flag.String("backup", "", "backup archive to restore")
	dest := flag.String("to", "", "new destination directory (must not already exist)")
	flag.Parse()
	if *backup == "" || *dest == "" {
		fmt.Fprintln(os.Stderr, "usage: cqlite-restore -backup <file.cqbak> -to <new-directory>")
		os.Exit(2)
	}
	ctx := context.Background()
	if err := cqlite.RestoreBackup(ctx, *backup, *dest); err != nil {
		fmt.Fprintln(os.Stderr, "restore:", err)
		os.Exit(1)
	}
	db, err := cqlite.Open(*dest, cqlite.Options{Passphrase: os.Getenv("CQLITE_PASSPHRASE")})
	if err != nil {
		fmt.Fprintln(os.Stderr, "open restored database:", err)
		os.Exit(1)
	}
	defer db.Close()
	rows, err := db.Query(ctx, `PRAGMA integrity_check`)
	if err != nil {
		fmt.Fprintln(os.Stderr, "integrity check:", err)
		os.Exit(1)
	}
	count := 0
	for row, ok := rows.Next(); ok; row, ok = rows.Next() {
		count++
		if len(row) == 0 || fmt.Sprint(row[0]) != "ok" {
			fmt.Fprintln(os.Stderr, "integrity check failed:", row)
			os.Exit(1)
		}
	}
	if count != 1 {
		fmt.Fprintf(os.Stderr, "integrity check returned %d rows, want exactly one 'ok' row\n", count)
		os.Exit(1)
	}
	fmt.Fprintf(os.Stdout, "restored %s to %s; integrity_check: ok\n", *backup, *dest)
}
