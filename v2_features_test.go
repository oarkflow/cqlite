package cqlite

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestEncryptionPassphraseRoundTrip(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(dir, Options{Passphrase: "correct horse"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `CREATE TABLE secrets (id INTEGER PRIMARY KEY, note TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `INSERT INTO secrets VALUES (1, 'launch codes')`); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	// Plaintext must not appear in storage files.
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err == nil && bytes.Contains(data, []byte("launch codes")) {
			t.Fatalf("plaintext leaked in %s", e.Name())
		}
	}
	if _, err := Open(dir, Options{Passphrase: "wrong"}); !errors.Is(err, ErrWrongKey) {
		t.Fatalf("wrong passphrase err = %v, want ErrWrongKey", err)
	}
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrWrongKey) {
		t.Fatalf("missing passphrase err = %v, want ErrWrongKey", err)
	}
	d, err = Open(dir, Options{Passphrase: "correct horse"})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	rows, err := d.Query(ctx, `SELECT note FROM secrets WHERE id = 1`)
	if err != nil {
		t.Fatal(err)
	}
	row, ok := rows.Next()
	if !ok || row[0] != "launch codes" {
		t.Fatalf("row = %v ok=%v", row, ok)
	}
	if !d.Stats().Encrypted {
		t.Fatal("Stats().Encrypted = false")
	}
}

func TestRekey(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(dir, Options{Passphrase: "old-pass"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `INSERT INTO t VALUES (1, 'x')`); err != nil {
		t.Fatal(err)
	}
	if err := d.Rekey(nil, "new-pass"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `INSERT INTO t VALUES (2, 'y')`); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{Passphrase: "old-pass"}); !errors.Is(err, ErrWrongKey) {
		t.Fatalf("old passphrase err = %v, want ErrWrongKey", err)
	}
	d, err = Open(dir, Options{Passphrase: "new-pass"})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	rows, err := d.Query(ctx, `SELECT count(*) FROM t`)
	if err != nil {
		t.Fatal(err)
	}
	row, _ := rows.Next()
	if row[0] != int64(2) {
		t.Fatalf("count = %v, want 2", row[0])
	}
}

func TestReadOnlyMode(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `INSERT INTO t VALUES (1)`); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	ro, err := Open(dir, Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	if _, err := ro.Exec(ctx, `INSERT INTO t VALUES (2)`); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("write err = %v, want ErrReadOnly", err)
	}
	rows, err := ro.Query(ctx, `SELECT count(*) FROM t`)
	if err != nil {
		t.Fatal(err)
	}
	row, _ := rows.Next()
	if row[0] != int64(1) {
		t.Fatalf("count = %v", row[0])
	}
	if _, err := Open(filepath.Join(dir, "missing"), Options{ReadOnly: true}); err == nil {
		t.Fatal("read-only open of missing database succeeded")
	}
}

func TestLimitsAndAuthorizer(t *testing.T) {
	ctx := context.Background()
	d, err := Open(t.TempDir(), Options{MaxSQLBytes: 64, MaxResultRows: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, payload TEXT)`); err != nil {
		t.Fatal(err)
	}
	long := `INSERT INTO t VALUES (1, '` + strings.Repeat("x", 100) + `')`
	if _, err := d.Exec(ctx, long); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("long SQL err = %v, want ErrLimitExceeded", err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := d.Exec(ctx, `INSERT INTO t VALUES (?, 'a')`, int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.Query(ctx, `SELECT id FROM t`); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("result limit err = %v, want ErrLimitExceeded", err)
	}

	guarded, err := Open(t.TempDir(), Options{Authorizer: RBACAuthorizer(Role{
		Name:   "reader",
		Grants: map[string][]Privilege{"t": {PrivilegeSelect}},
	})})
	if err != nil {
		t.Fatal(err)
	}
	defer guarded.Close()
	if _, err := guarded.Exec(ctx, `CREATE TABLE t (id INTEGER)`); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("ddl err = %v, want ErrUnauthorized", err)
	}
}

func TestPreparedAndQueryEach(t *testing.T) {
	ctx := context.Background()
	d, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	stmt, err := d.Prepare(ctx, `INSERT INTO t VALUES (?, ?)`)
	if err != nil {
		t.Fatal(err)
	}
	if stmt.NumInput() != 2 {
		t.Fatalf("NumInput = %d, want 2", stmt.NumInput())
	}
	for i := 1; i <= 3; i++ {
		if _, err := stmt.Exec(ctx, int64(i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := stmt.Exec(ctx, int64(4)); err == nil {
		t.Fatal("expected argument count error")
	}
	if _, err := d.Prepare(ctx, `SELEC oops FROM`); err == nil {
		t.Fatal("expected syntax error at Prepare")
	}
	count := 0
	err = d.QueryEach(ctx, `SELECT id FROM t ORDER BY id`, nil, func(row []any) error {
		count++
		return nil
	})
	if err != nil || count != 3 {
		t.Fatalf("QueryEach count=%d err=%v", count, err)
	}
}

func TestModernFunctions(t *testing.T) {
	ctx := context.Background()
	d, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	checks := []struct {
		sql  string
		want any
	}{
		{`SELECT decimal_add('0.1', '0.2')`, "0.3"},
		{`SELECT decimal_mul('1.5', '2.4')`, "3.6"},
		{`SELECT uuid_valid(uuid())`, int64(1)},
		{`SELECT mask_email('ada@example.com')`, "a***a@example.com"},
		{`SELECT vector_dims('[1,2,3]')`, int64(3)},
		{`SELECT sha256_hex('abc')`, "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"},
	}
	for _, c := range checks {
		rows, err := d.Query(ctx, c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		row, ok := rows.Next()
		if !ok || row[0] != c.want {
			t.Fatalf("%s = %v, want %v", c.sql, row[0], c.want)
		}
	}
	rows, err := d.Query(ctx, `SELECT vector_distance_cosine('[1,0]', '[1,0]'), haversine_m(27.7172, 85.3240, 28.2096, 83.9856)`)
	if err != nil {
		t.Fatal(err)
	}
	row, _ := rows.Next()
	if dist, _ := asFloat(row[0]); dist > 0.001 {
		t.Fatalf("cosine distance self = %v", row[0])
	}
	if meters, _ := asFloat(row[1]); meters < 130000 || meters > 150000 {
		t.Fatalf("Kathmandu-Pokhara meters = %v", row[1])
	}
	RegisterFunction("double_it", func(args []any) (any, error) {
		n, _ := asInt(args[0])
		return n * 2, nil
	})
	defer UnregisterFunction("double_it")
	rows, err = d.Query(ctx, `SELECT double_it(21)`)
	if err != nil {
		t.Fatal(err)
	}
	row, _ = rows.Next()
	if row[0] != int64(42) {
		t.Fatalf("double_it = %v", row[0])
	}
}

func TestVectorAndGeoIndexes(t *testing.T) {
	ctx := context.Background()
	d, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := d.Exec(ctx, `CREATE TABLE docs (id INTEGER PRIMARY KEY, emb TEXT, lat REAL, lon REAL)`); err != nil {
		t.Fatal(err)
	}
	seed := []struct {
		id     int64
		emb    string
		latlon [2]float64
	}{
		{1, "[1,0,0]", [2]float64{27.7172, 85.3240}}, // Kathmandu
		{2, "[0,1,0]", [2]float64{28.2096, 83.9856}}, // Pokhara
		{3, "[0,0,1]", [2]float64{27.7000, 85.3000}}, // near Kathmandu
	}
	for _, s := range seed {
		if _, err := d.Exec(ctx, `INSERT INTO docs VALUES (?, ?, ?, ?)`, s.id, s.emb, s.latlon[0], s.latlon[1]); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.BuildVectorIndex(ctx, "docs_emb", "docs", "emb", "cosine"); err != nil {
		t.Fatal(err)
	}
	hits, err := d.SearchVector("docs_emb", []float32{0.9, 0.1, 0}, 1)
	if err != nil || len(hits) != 1 || hits[0].RowID != 1 {
		t.Fatalf("vector hits = %+v err=%v", hits, err)
	}
	if err := d.BuildGeoIndex(ctx, "docs_geo", "docs", "lat", "lon"); err != nil {
		t.Fatal(err)
	}
	geoHits, err := d.SearchGeoNearest("docs_geo", 27.72, 85.32, 2)
	if err != nil || len(geoHits) != 2 || geoHits[1].RowID == 2 {
		t.Fatalf("geo hits = %+v err=%v", geoHits, err)
	}
}

func TestCDCAndAuditWiring(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	sub := d.SubscribeHandle(16)
	defer sub.Close()
	auditPath := filepath.Join(dir, "audit.log")
	logger, err := NewFileAuditLogger(auditPath)
	if err != nil {
		t.Fatal(err)
	}
	d.SetAuditLogger(logger)
	if _, err := d.Exec(ctx, `INSERT INTO t VALUES (1, 'a'), (2, 'b')`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `UPDATE t SET v = 'c' WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	var events []ChangeEvent
	deadline := time.After(2 * time.Second)
	for len(events) < 3 {
		select {
		case ev := <-sub.C:
			events = append(events, ev)
		case <-deadline:
			t.Fatalf("CDC events = %+v, want at least 3", events)
		}
	}
	if err := logger.Close(); err != nil {
		t.Fatal(err)
	}
	count, err := VerifyAuditLog(auditPath)
	if err != nil || count < 2 {
		t.Fatalf("audit count=%d err=%v", count, err)
	}
}

func TestIntegrityVacuumAnalyze(t *testing.T) {
	ctx := context.Background()
	d, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 10; i++ {
		if _, err := d.Exec(ctx, `INSERT INTO t VALUES (?, 'x')`, int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.Exec(ctx, `DELETE FROM t WHERE id > 5`); err != nil {
		t.Fatal(err)
	}
	if err := d.Analyze(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.Vacuum(ctx); err != nil {
		t.Fatal(err)
	}
	problems, err := d.IntegrityCheck(ctx, false)
	if err != nil || len(problems) != 0 {
		t.Fatalf("integrity problems=%v err=%v", problems, err)
	}
	rows, err := d.Query(ctx, `PRAGMA integrity_check`)
	if err != nil {
		t.Fatal(err)
	}
	row, _ := rows.Next()
	if row[0] != "ok" {
		t.Fatalf("integrity_check = %v", row[0])
	}
	rows, err = d.Query(ctx, `SELECT count(*) FROM t`)
	if err != nil {
		t.Fatal(err)
	}
	row, _ = rows.Next()
	if row[0] != int64(5) {
		t.Fatalf("count after vacuum = %v", row[0])
	}
}

func TestCompressionRoundTrip(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(dir, Options{Compression: CompressionFlate})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	big := strings.Repeat("compressible-", 500)
	if _, err := d.Exec(ctx, `INSERT INTO t VALUES (1, ?)`, big); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d, err = Open(dir, Options{Compression: CompressionFlate})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	rows, err := d.Query(ctx, `SELECT v FROM t WHERE id = 1`)
	if err != nil {
		t.Fatal(err)
	}
	row, _ := rows.Next()
	if row[0] != big {
		t.Fatal("compressed value mismatch")
	}
}

func TestDeltaWALStaysSmall(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(dir, Options{SyncPolicy: SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := d.Exec(ctx, `CREATE TABLE big (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 2000; i++ {
		if _, err := tx.Exec(ctx, `INSERT INTO big VALUES (?, ?)`, int64(i), strings.Repeat("payload", 10)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	before := d.Stats().WALBytes
	// A complex (non-simple-plan) update touching one row must not write
	// the whole database state to the WAL.
	if _, err := d.Exec(ctx, `UPDATE big SET v = v || '!' WHERE id IN (SELECT id FROM big WHERE id = 7)`); err != nil {
		t.Fatal(err)
	}
	grew := d.Stats().WALBytes - before
	if grew > 64*1024 {
		t.Fatalf("delta WAL grew by %d bytes for one-row update", grew)
	}
}

func TestSQLiteImport(t *testing.T) {
	if _, err := os.Stat("/usr/bin/sqlite3"); err != nil {
		t.Skip("sqlite3 CLI not available")
	}
	ctx := context.Background()
	srcPath := filepath.Join(t.TempDir(), "src.db")
	script := `CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, score REAL);
INSERT INTO users VALUES (1, 'Ada', 9.5), (2, 'Grace', 8.25);
CREATE INDEX users_name ON users(name);
CREATE TABLE notes (body TEXT);
INSERT INTO notes VALUES ('hello');`
	if err := runSQLite3(srcPath, script); err != nil {
		t.Fatal(err)
	}
	d, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if err := d.ImportSQLiteFile(ctx, srcPath); err != nil {
		t.Fatal(err)
	}
	rows, err := d.Query(ctx, `SELECT name, score FROM users WHERE id = 2`)
	if err != nil {
		t.Fatal(err)
	}
	row, ok := rows.Next()
	if !ok || row[0] != "Grace" {
		t.Fatalf("imported row = %v ok=%v", row, ok)
	}
	rows, err = d.Query(ctx, `SELECT body FROM notes`)
	if err != nil {
		t.Fatal(err)
	}
	row, _ = rows.Next()
	if row[0] != "hello" {
		t.Fatalf("notes = %v", row[0])
	}
}

func runSQLite3(path, script string) error {
	cmd := exec.Command("/usr/bin/sqlite3", path)
	cmd.Stdin = strings.NewReader(script)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return errors.New(string(out))
	}
	return nil
}

func TestPointInTimeRestore(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	archiveDir := filepath.Join(base, "archive")
	d, err := Open(filepath.Join(base, "db"), Options{ArchiveDir: archiveDir, SyncPolicy: SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `INSERT INTO t VALUES (1, 'one')`); err != nil {
		t.Fatal(err)
	}
	backupPath := filepath.Join(base, "backup.cqb")
	if err := d.Backup(ctx, backupPath); err != nil {
		t.Fatal(err)
	}
	backupTx := d.Stats().Transactions
	if _, err := d.Exec(ctx, `INSERT INTO t VALUES (2, 'two')`); err != nil {
		t.Fatal(err)
	}
	targetTx := d.Stats().Transactions
	if _, err := d.Exec(ctx, `INSERT INTO t VALUES (3, 'three')`); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if targetTx <= backupTx {
		t.Fatalf("target %d <= backup %d", targetTx, backupTx)
	}
	dest := filepath.Join(base, "restored")
	if err := RestorePointInTime(ctx, backupPath, archiveDir, dest, targetTx, Options{}); err != nil {
		t.Fatal(err)
	}
	restored, err := Open(dest, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	rows, err := restored.Query(ctx, `SELECT count(*) FROM t`)
	if err != nil {
		t.Fatal(err)
	}
	row, _ := rows.Next()
	if row[0] != int64(2) {
		t.Fatalf("PITR count = %v, want 2 (row 3 is past target)", row[0])
	}
}
