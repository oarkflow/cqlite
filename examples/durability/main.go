// Durability and disaster recovery: a drill you can run.
//
// Scenario: someone runs DELETE without a WHERE clause on a Friday afternoon.
// The database keeps a write-ahead log, takes verified backups, archives log
// segments, and can rewind to any committed transaction, so the data comes
// back. This walks through each safety net in order and ends with the
// maintenance commands you would run on a schedule.
//
// Shows:    Checkpoint and WAL truncation, verified Backup / RestoreBackup,
//
//	point-in-time recovery from archived WAL, SQL dump and load,
//	Analyze, Vacuum and IntegrityCheck.
//
// Run:      go run ./examples/durability
// Expect:   the WAL shrinks to zero after a checkpoint, the table is empty
//
//	after the "accident", and 100 rows (then 101 at the chosen point in
//	time) are recovered.
package main

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"

	db "github.com/oarkflow/cqlite"
)

func main() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "cqlite-durability")
	check(err)
	defer os.RemoveAll(dir)

	archive := filepath.Join(dir, "archive")
	d, err := db.Open(filepath.Join(dir, "app.cq"), db.Options{
		ArchiveDir:              archive, // WAL segments are kept here for PITR
		CheckpointIntervalBytes: 0,       // we checkpoint manually below
	})
	check(err)
	defer d.Close()

	exec(ctx, d, `CREATE TABLE ledger (id INTEGER PRIMARY KEY, memo TEXT, amount_cents INTEGER)`)
	exec(ctx, d, `CREATE INDEX idx_ledger_amount ON ledger(amount_cents)`)
	for i := 1; i <= 100; i++ {
		exec(ctx, d, `INSERT INTO ledger(memo, amount_cents) VALUES (?, ?)`, fmt.Sprintf("entry %d", i), i*100)
	}

	// --- Checkpoint: only changed rows are written as delta segments ------
	fmt.Println("== checkpoint ==")
	fmt.Println("WAL bytes before:", d.Stats().WALBytes)
	check(d.Checkpoint(ctx))
	fmt.Println("WAL bytes after: ", d.Stats().WALBytes, "(truncated)")

	// --- Verified online backup ------------------------------------------
	fmt.Println("\n== backup ==")
	backup := filepath.Join(dir, "base.cqb")
	check(d.Backup(ctx, backup))
	info, err := db.BackupInfo(backup)
	check(err)
	fmt.Printf("backup: tx=%d files=%d created=%s\n", info.AppliedTxID, len(info.Files), info.CreatedAt.Format("15:04:05"))
	baseTx := info.AppliedTxID

	// More work after the backup, then a "mistake".
	exec(ctx, d, `INSERT INTO ledger(memo, amount_cents) VALUES ('good write', 1)`)
	check(d.Checkpoint(ctx)) // archives the WAL segment
	goodTx := d.Stats().CheckpointedTx
	exec(ctx, d, `DELETE FROM ledger`) // oops
	check(d.Checkpoint(ctx))
	fmt.Println("rows after accidental delete:", scalar(ctx, d, `SELECT count(*) FROM ledger`))

	// --- Plain restore: back to the backup's state -----------------------
	fmt.Println("\n== restore ==")
	restored := filepath.Join(dir, "restored")
	check(db.RestoreBackup(ctx, backup, restored))
	r, err := db.Open(restored, db.Options{})
	check(err)
	fmt.Println("restored rows:", scalar(ctx, r, `SELECT count(*) FROM ledger`))
	check(r.Close())

	// --- Point-in-time restore: backup + archived WAL up to goodTx -------
	fmt.Println("\n== point-in-time recovery ==")
	pitr := filepath.Join(dir, "pitr")
	check(db.RestorePointInTime(ctx, backup, archive, pitr, goodTx, db.Options{}))
	p, err := db.Open(pitr, db.Options{})
	check(err)
	fmt.Printf("PITR to tx %d (base %d): rows=%v, last memo=%v\n", goodTx, baseTx,
		scalar(ctx, p, `SELECT count(*) FROM ledger`),
		scalar(ctx, p, `SELECT memo FROM ledger ORDER BY id DESC LIMIT 1`))
	check(p.Close())

	// --- SQL dump / load (portable, diffable) ----------------------------
	fmt.Println("\n== SQL dump ==")
	src, err := db.Open(":memory:", db.Options{})
	check(err)
	defer src.Close()
	exec(ctx, src, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`)
	exec(ctx, src, `INSERT INTO t VALUES (1,'one'),(2,'it''s two')`)
	var buf bytes.Buffer
	check(src.ExportSQL(ctx, &buf))
	fmt.Printf("dump is %d bytes\n", buf.Len())
	dst, err := db.Open(":memory:", db.Options{})
	check(err)
	defer dst.Close()
	check(dst.ImportSQL(ctx, &buf))
	fmt.Println("loaded rows:", scalar(ctx, dst, `SELECT count(*) FROM t`), "| quote preserved:", scalar(ctx, dst, `SELECT v FROM t WHERE id=2`))

	// --- Maintenance ------------------------------------------------------
	fmt.Println("\n== maintenance ==")
	check(d.Analyze(ctx))
	problems, err := d.IntegrityCheck(ctx, false)
	check(err)
	fmt.Println("integrity problems:", problems)
	check(d.Vacuum(ctx))
	size, err := d.DatabaseSize()
	check(err)
	fmt.Println("database size > 0:", size > 0)
	fmt.Println("PRAGMA integrity_check:", scalar(ctx, d, `PRAGMA integrity_check`))
	fmt.Printf("stats: tables=%d txs=%d\n", d.Stats().Tables, d.Stats().Transactions)
}

func exec(ctx context.Context, d *db.DB, q string, args ...any) {
	if _, err := d.Exec(ctx, q, args...); err != nil {
		log.Fatalf("%s: %v", q, err)
	}
}

func scalar(ctx context.Context, d *db.DB, q string) any {
	rows, err := d.Query(ctx, q)
	check(err)
	row, _ := rows.Next()
	return row[0]
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
