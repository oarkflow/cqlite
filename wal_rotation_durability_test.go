package cqlite

// Durability/equivalence tests for the write-amplification pass:
// WAL rotation by rename (instead of copying the segment), the
// NextRowID-only delta WAL section, and multi-handle WAL reopen after
// another handle checkpoints. Crash simulation follows crash_data_test.go:
// abandon the handle, force-close WAL/pager, never call Close (which
// would checkpoint).

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func walCrashAbandon(d *DB) {
	_ = d.wal.Close()
	_ = d.pager.Close()
}

func walQueryInt(t *testing.T, d *DB, query string, args ...any) int64 {
	t.Helper()
	rows, err := d.Query(context.Background(), query, args...)
	if err != nil {
		t.Fatal(err)
	}
	row, ok := rows.Next()
	if !ok {
		t.Fatalf("no row for %q", query)
	}
	v, isInt := row[0].(int64)
	if !isInt {
		t.Fatalf("%q = %#v, want int64", query, row[0])
	}
	return v
}

func walMustExec(t *testing.T, d *DB, query string, args ...any) {
	t.Helper()
	if _, err := d.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("%q: %v", query, err)
	}
}

// Checkpoint must retain the WAL segment by rename: db.wal.prev is the
// same file db.wal was, and db.wal starts empty.
func TestCheckpointRotatesWALByRename(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(dir, Options{SyncPolicy: SyncFull, DisableFileLock: true})
	if err != nil {
		t.Fatal(err)
	}
	walMustExec(t, d, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`)
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for i := int64(1); i <= 100; i++ {
		if _, err := tx.Exec(ctx, `INSERT INTO t VALUES (?, ?)`, i, i*2); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	walBefore, err := os.Stat(filepath.Join(dir, "db.wal"))
	if err != nil {
		t.Fatal(err)
	}
	if walBefore.Size() == 0 {
		t.Fatal("WAL empty before checkpoint")
	}
	if err := d.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	prev, err := os.Stat(filepath.Join(dir, "db.wal.prev"))
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(walBefore, prev) {
		t.Fatal("db.wal.prev is not the renamed db.wal (segment was copied)")
	}
	if prev.Size() <= walBefore.Size() {
		t.Fatalf("prev segment %d bytes, want WAL %d plus checkpoint page records", prev.Size(), walBefore.Size())
	}
	walAfter, err := os.Stat(filepath.Join(dir, "db.wal"))
	if err != nil {
		t.Fatal(err)
	}
	if walAfter.Size() != 0 {
		t.Fatalf("db.wal after checkpoint = %d bytes, want 0", walAfter.Size())
	}
	if got := walQueryInt(t, d, `SELECT count(*) FROM t`); got != 100 {
		t.Fatalf("count = %d, want 100", got)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d, err = Open(dir, Options{SyncPolicy: SyncFull, DisableFileLock: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if got := walQueryInt(t, d, `SELECT sum(v) FROM t`); got != 10100 {
		t.Fatalf("sum after reopen = %d, want 10100", got)
	}
}

// A second handle must not append into the retained segment after the
// first handle checkpoints and rotates the WAL: it detects the marker
// sequence change and reopens db.wal.
func TestCheckpointRotationMultiHandle(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	a, err := Open(dir, Options{SyncPolicy: SyncFull})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := Open(dir, Options{SyncPolicy: SyncFull})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	walMustExec(t, a, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`)
	walMustExec(t, a, `INSERT INTO t VALUES (1, 10)`)
	if got := walQueryInt(t, b, `SELECT v FROM t WHERE id = 1`); got != 10 {
		t.Fatalf("b sees v=%d, want 10", got)
	}
	if err := a.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	// b's WAL fd now points at db.wal.prev; its next commit must reopen.
	walMustExec(t, b, `INSERT INTO t VALUES (2, 20)`)
	if got := walQueryInt(t, a, `SELECT v FROM t WHERE id = 2`); got != 20 {
		t.Fatalf("a sees b's post-rotation commit v=%d, want 20", got)
	}
	if err := b.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	walMustExec(t, a, `INSERT INTO t VALUES (3, 30)`)
	if got := walQueryInt(t, b, `SELECT count(*) FROM t`); got != 3 {
		t.Fatalf("b count = %d, want 3", got)
	}
	c, err := Open(dir, Options{SyncPolicy: SyncFull})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if got := walQueryInt(t, c, `SELECT sum(v) FROM t`); got != 60 {
		t.Fatalf("fresh handle sum = %d, want 60", got)
	}
}

// Upsert + trigger commits travel as delta WAL records; a crash must
// recover them exactly, including NextRowID (carried by the small
// NextRowID section instead of a full catalog blob).
func TestCrashRecoveryUpsertTriggerDeltaWAL(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(dir, Options{SyncPolicy: SyncFull, DisableFileLock: true})
	if err != nil {
		t.Fatal(err)
	}
	walMustExec(t, d, `CREATE TABLE c (k INTEGER PRIMARY KEY, n INTEGER)`)
	walMustExec(t, d, `CREATE TABLE lg (x INTEGER)`)
	walMustExec(t, d, `CREATE TRIGGER tg AFTER UPDATE ON c BEGIN INSERT INTO lg VALUES (NEW.n); END`)
	for i := 0; i < 30; i++ {
		walMustExec(t, d, `INSERT INTO c VALUES (?, 1) ON CONFLICT(k) DO UPDATE SET n = n + 1`, int64(i%5))
	}
	walMustExec(t, d, `INSERT INTO c VALUES (100, 7) ON CONFLICT(k) DO UPDATE SET n = n + 1`)
	walMustExec(t, d, `DELETE FROM c WHERE k = 100`)
	walCrashAbandon(d)

	d, err = Open(dir, Options{SyncPolicy: SyncFull, DisableFileLock: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if got := walQueryInt(t, d, `SELECT sum(n) FROM c`); got != 30 {
		t.Fatalf("sum(n) after crash = %d, want 30", got)
	}
	if got := walQueryInt(t, d, `SELECT count(*) FROM lg`); got != 25 {
		t.Fatalf("trigger log rows after crash = %d, want 25", got)
	}
	// NextRowID advanced past 100 by the upsert and must not be reused
	// even though that row was deleted before the crash.
	walMustExec(t, d, `INSERT INTO c (n) VALUES (1)`)
	if got := walQueryInt(t, d, `SELECT max(k) FROM c`); got != 101 {
		t.Fatalf("auto rowid after crash = %d, want 101 (NextRowID not recovered)", got)
	}
}

// Delta records for a NextRowID-only catalog change must not carry the
// catalog JSON: per-upsert WAL growth stays small.
func TestDeltaWALUpsertRecordSize(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(dir, Options{SyncPolicy: SyncFull, DisableFileLock: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	walMustExec(t, d, `CREATE TABLE c (k INTEGER PRIMARY KEY, n INTEGER)`)
	walMustExec(t, d, `CREATE TABLE other_table_with_a_longer_name (a INTEGER, b TEXT, cc REAL)`)
	if err := d.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		walMustExec(t, d, `INSERT INTO c VALUES (?, 1) ON CONFLICT(k) DO UPDATE SET n = n + 1`, int64(i%5))
	}
	info, err := os.Stat(filepath.Join(dir, "db.wal"))
	if err != nil {
		t.Fatal(err)
	}
	per := info.Size() / 20
	if per > 160 {
		t.Fatalf("WAL growth per upsert = %d bytes, want <= 160 (catalog blob leaked into delta record)", per)
	}
}

// Committed data survives a crash in every synchronous mode (process
// crash; OFF/NORMAL make no power-loss promise), uncommitted does not.
func TestCrashRecoverySynchronousModes(t *testing.T) {
	for _, policy := range []SyncPolicy{SyncFull, SyncNormal, SyncOff} {
		t.Run(string(policy), func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			d, err := Open(dir, Options{SyncPolicy: policy, DisableFileLock: true})
			if err != nil {
				t.Fatal(err)
			}
			walMustExec(t, d, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`)
			walMustExec(t, d, `INSERT INTO t VALUES (1, 10)`)
			if err := d.Checkpoint(ctx); err != nil {
				t.Fatal(err)
			}
			walMustExec(t, d, `INSERT INTO t VALUES (2, 20)`)
			tx, err := d.Begin(ctx, TxOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, `INSERT INTO t VALUES (3, 30)`); err != nil {
				t.Fatal(err)
			}
			// Crash with the transaction uncommitted.
			walCrashAbandon(d)

			d, err = Open(dir, Options{SyncPolicy: policy, DisableFileLock: true})
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			if got := walQueryInt(t, d, `SELECT count(*) FROM t`); got != 2 {
				t.Fatalf("count after crash = %d, want 2 (uncommitted row leaked or committed lost)", got)
			}
			if got := walQueryInt(t, d, `SELECT sum(v) FROM t`); got != 30 {
				t.Fatalf("sum after crash = %d, want 30", got)
			}
		})
	}
}

// Destroying checkpoint pages after rotation still recovers from the
// retained previous segment plus the current WAL.
func TestCorruptCheckpointFallsBackToRetainedSegment(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(dir, Options{SyncPolicy: SyncFull, DisableFileLock: true})
	if err != nil {
		t.Fatal(err)
	}
	walMustExec(t, d, `CREATE TABLE cp (id INTEGER PRIMARY KEY, msg TEXT)`)
	for i := int64(1); i <= 10; i++ {
		walMustExec(t, d, `INSERT INTO cp VALUES (?, 'm')`, i)
	}
	if err := d.Close(); err != nil { // checkpoints and rotates
		t.Fatal(err)
	}
	d, err = Open(dir, Options{SyncPolicy: SyncFull, DisableFileLock: true})
	if err != nil {
		t.Fatal(err)
	}
	walMustExec(t, d, `INSERT INTO cp VALUES (11, 'survivor')`)
	walMustExec(t, d, `DELETE FROM cp WHERE id = 5`)
	for _, pattern := range []string{
		filepath.Join(dir, "db.pages"),
		filepath.Join(dir, "table_cp_*.pages"),
	} {
		matches, _ := filepath.Glob(pattern)
		for _, match := range matches {
			_ = os.Remove(match)
		}
	}
	walCrashAbandon(d)

	d, err = Open(dir, Options{SyncPolicy: SyncFull, DisableFileLock: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if got := walQueryInt(t, d, `SELECT count(*) FROM cp`); got != 10 {
		t.Fatalf("count after checkpoint loss = %d, want 10", got)
	}
	if got := walQueryInt(t, d, `SELECT count(*) FROM cp WHERE id = 5`); got != 0 {
		t.Fatalf("deleted id 5 survived checkpoint loss")
	}
	if got := walQueryInt(t, d, `SELECT count(*) FROM cp WHERE id = 11`); got != 1 {
		t.Fatalf("post-checkpoint insert lost after checkpoint loss")
	}
}

// A torn WAL tail after a rotation is truncated on recovery and the
// database keeps accepting commits.
func TestTornWALTailAfterRotation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(dir, Options{SyncPolicy: SyncFull, DisableFileLock: true})
	if err != nil {
		t.Fatal(err)
	}
	walMustExec(t, d, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`)
	walMustExec(t, d, `INSERT INTO t VALUES (1, 10)`)
	if err := d.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	walMustExec(t, d, `INSERT INTO t VALUES (2, 20)`)
	walCrashAbandon(d)

	f, err := os.OpenFile(filepath.Join(dir, "db.wal"), os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	var header [21]byte
	header[0] = 2 // RecordCommit, claiming ~1MB that never arrived
	header[9] = 0xff
	header[10] = 0xff
	header[11] = 0x0f
	if _, err := f.Write(header[:]); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	d, err = Open(dir, Options{SyncPolicy: SyncFull, DisableFileLock: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if got := walQueryInt(t, d, `SELECT sum(v) FROM t`); got != 30 {
		t.Fatalf("sum after torn tail = %d, want 30", got)
	}
	walMustExec(t, d, `INSERT INTO t VALUES (3, 30)`)
	if got := walQueryInt(t, d, `SELECT sum(v) FROM t`); got != 60 {
		t.Fatalf("sum after post-recovery insert = %d, want 60", got)
	}
}

// ArchiveDir retention hardlinks the rotated segment; later rotations
// must not disturb earlier archives.
func TestArchiveSegmentHardlink(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	archive := filepath.Join(dir, "archive")
	dbDir := filepath.Join(dir, "db")
	d, err := Open(dbDir, Options{SyncPolicy: SyncFull, DisableFileLock: true, ArchiveDir: archive})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	walMustExec(t, d, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`)
	walMustExec(t, d, `INSERT INTO t VALUES (1, 10)`)
	if err := d.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(archive)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("archive entries = %d, want 1", len(entries))
	}
	first := filepath.Join(archive, entries[0].Name())
	firstInfo, err := os.Stat(first)
	if err != nil {
		t.Fatal(err)
	}
	prevInfo, err := os.Stat(filepath.Join(dbDir, "db.wal.prev"))
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(firstInfo, prevInfo) {
		t.Fatal("archive segment is not a hardlink of db.wal.prev")
	}
	walMustExec(t, d, `INSERT INTO t VALUES (2, 20)`)
	if err := d.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(first)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() != firstInfo.Size() {
		t.Fatalf("first archive changed size %d -> %d after second rotation", firstInfo.Size(), after.Size())
	}
	if got := walQueryInt(t, d, `SELECT sum(v) FROM t`); got != 30 {
		t.Fatalf("sum = %d, want 30", got)
	}
}
