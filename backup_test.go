package cqlite

import (
	"archive/zip"
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func backupTestDB(t *testing.T) (*DB, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "db")
	db, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, stmt := range []string{
		`CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, score REAL, data BLOB, note TEXT)`,
		`CREATE INDEX idx_users_name ON users(name)`,
		`INSERT INTO users VALUES (1, 'alice', 9.5, X'DEADBEEF', 'it''s fine')`,
		`INSERT INTO users VALUES (2, 'bob; -- tricky', 7.0, X'', NULL)`,
		`INSERT INTO users VALUES (3, 'ünïcode ✓', -0.25, NULL, 'line1
line2')`,
	} {
		if _, err := db.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	return db, dir
}

func queryUsers(t *testing.T, db *DB) [][]any {
	t.Helper()
	rows, err := db.Query(context.Background(), `SELECT id, name, score, data, note FROM users ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	var out [][]any
	for {
		row, ok := rows.Next()
		if !ok {
			return out
		}
		out = append(out, append([]any(nil), row...))
	}
}

func TestBackupRestoreRoundTrip(t *testing.T) {
	ctx := context.Background()
	db, _ := backupTestDB(t)
	defer db.Close()
	want := queryUsers(t, db)
	if len(want) != 3 {
		t.Fatalf("setup rows = %d, want 3", len(want))
	}

	backupPath := filepath.Join(t.TempDir(), "backup.cqbak")
	if err := db.Backup(ctx, backupPath); err != nil {
		t.Fatal(err)
	}
	// Refuses to overwrite.
	if err := db.Backup(ctx, backupPath); err == nil {
		t.Fatal("second Backup to same path succeeded, want refusal")
	}

	manifest, err := BackupInfo(backupPath)
	if err != nil {
		t.Fatal(err)
	}
	if manifest.FormatVersion != BackupFormatVersion {
		t.Fatalf("format version = %d", manifest.FormatVersion)
	}
	if manifest.AppliedTxID == 0 {
		t.Fatal("manifest AppliedTxID is 0")
	}
	if len(manifest.Files) == 0 {
		t.Fatal("manifest lists no files")
	}
	for _, f := range manifest.Files {
		if f.Size < 0 || len(f.SHA256) != 64 {
			t.Fatalf("bad manifest entry %+v", f)
		}
		if f.Name == "db.lock" || f.Name == "db.write.lock" {
			t.Fatalf("lock file %q leaked into backup", f.Name)
		}
	}

	restoredPath := filepath.Join(t.TempDir(), "restored")
	if err := RestoreBackup(ctx, backupPath, restoredPath); err != nil {
		t.Fatal(err)
	}
	// Refuses to restore over an existing destination.
	if err := RestoreBackup(ctx, backupPath, restoredPath); err == nil {
		t.Fatal("RestoreBackup over existing dir succeeded, want refusal")
	}

	restored, err := Open(restoredPath, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	got := queryUsers(t, restored)
	if len(got) != len(want) {
		t.Fatalf("restored rows = %d, want %d (%v)", len(got), len(want), got)
	}
	for i := range want {
		for j := range want[i] {
			w, g := want[i][j], got[i][j]
			if wb, ok := w.([]byte); ok {
				gb, ok := g.([]byte)
				if !ok || !bytes.Equal(wb, gb) {
					t.Fatalf("row %d col %d blob = %v, want %v", i, j, g, w)
				}
				continue
			}
			if w != g {
				t.Fatalf("row %d col %d = %#v, want %#v", i, j, g, w)
			}
		}
	}
	// Restored database is writable.
	if _, err := restored.Exec(ctx, `INSERT INTO users VALUES (4, 'carol', 1.5, NULL, NULL)`); err != nil {
		t.Fatal(err)
	}
}

func TestRestoreRejectsTamperedBackup(t *testing.T) {
	ctx := context.Background()
	db, _ := backupTestDB(t)
	defer db.Close()
	backupPath := filepath.Join(t.TempDir(), "backup.cqbak")
	if err := db.Backup(ctx, backupPath); err != nil {
		t.Fatal(err)
	}

	// Rewrite the archive with one data file altered but the manifest kept:
	// the checksum must catch it and no destination may be left behind.
	zr, err := zip.OpenReader(backupPath)
	if err != nil {
		t.Fatal(err)
	}
	defer zr.Close()
	tamperedPath := filepath.Join(t.TempDir(), "tampered.cqbak")
	out, err := os.Create(tamperedPath)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(out)
	altered := false
	for _, f := range zr.File {
		rc, err := f.Open()
		if err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		if _, err := buf.ReadFrom(rc); err != nil {
			t.Fatal(err)
		}
		_ = rc.Close()
		data := buf.Bytes()
		if !altered && strings.HasPrefix(f.Name, backupDataPrefix) && len(data) > 0 {
			data[0] ^= 0xFF
			altered = true
		}
		w, err := zw.Create(f.Name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	if !altered {
		t.Fatal("no data entry found to tamper with")
	}

	dest := filepath.Join(t.TempDir(), "restored")
	if err := RestoreBackup(ctx, tamperedPath, dest); err == nil {
		t.Fatal("RestoreBackup of tampered backup succeeded")
	} else if !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("error = %v, want checksum mismatch", err)
	}
	if _, err := os.Lstat(dest); !os.IsNotExist(err) {
		t.Fatalf("failed restore left destination behind (stat err = %v)", err)
	}
}

func TestRestoreRejectsTraversalEntry(t *testing.T) {
	// Hand-craft a container whose manifest tries to escape the destination.
	dir := t.TempDir()
	evilPath := filepath.Join(dir, "evil.cqbak")
	out, err := os.Create(evilPath)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(out)
	manifest := `{"format_version":1,"created_at":"2026-01-01T00:00:00Z","applied_txid":1,` +
		`"files":[{"name":"../escape.txt","size":3,"sha256":"` +
		"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad" + `"}]}`
	for name, data := range map[string]string{
		backupManifestEntry:                manifest,
		backupDataPrefix + "../escape.txt": "abc",
	} {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(data)); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(dir, "restored")
	if err := RestoreBackup(context.Background(), evilPath, dest); err == nil {
		t.Fatal("RestoreBackup with traversal entry succeeded")
	}
	if _, err := os.Lstat(filepath.Join(dir, "escape.txt")); !os.IsNotExist(err) {
		t.Fatal("traversal entry escaped the destination")
	}
}

func TestExportImportRoundTrip(t *testing.T) {
	ctx := context.Background()
	db, _ := backupTestDB(t)
	defer db.Close()
	// A trigger proves export ordering (data before triggers) and that the
	// splitter keeps BEGIN ... END bodies whole.
	if _, err := db.Exec(ctx, `CREATE TABLE audit_log (msg TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `CREATE TRIGGER trg_users AFTER INSERT ON users BEGIN
		INSERT INTO audit_log VALUES ('added;' || NEW.name);
		INSERT INTO audit_log VALUES (CASE WHEN NEW.id > 100 THEN 'big' ELSE 'small' END);
	END`); err != nil {
		t.Fatal(err)
	}
	want := queryUsers(t, db)

	var dump bytes.Buffer
	if err := db.ExportSQL(ctx, &dump); err != nil {
		t.Fatal(err)
	}
	sql := dump.String()
	for _, needle := range []string{"BEGIN TRANSACTION;", "CREATE TABLE", "INSERT INTO", "CREATE INDEX", "CREATE TRIGGER", "COMMIT;"} {
		if !strings.Contains(sql, needle) {
			t.Fatalf("export missing %q:\n%s", needle, sql)
		}
	}
	if strings.Index(sql, "INSERT INTO") > strings.Index(sql, "CREATE TRIGGER") {
		t.Fatal("trigger exported before data; import would fire it during load")
	}

	fresh, err := Open(filepath.Join(t.TempDir(), "fresh"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	if err := fresh.ImportSQL(ctx, strings.NewReader(sql)); err != nil {
		t.Fatalf("ImportSQL: %v\ndump:\n%s", err, sql)
	}
	got := queryUsers(t, fresh)
	if len(got) != len(want) {
		t.Fatalf("imported rows = %d, want %d", len(got), len(want))
	}
	for i := range want {
		for j := range want[i] {
			w, g := want[i][j], got[i][j]
			if wb, ok := w.([]byte); ok {
				gb, ok := g.([]byte)
				if !ok || !bytes.Equal(wb, gb) {
					t.Fatalf("row %d col %d blob = %v, want %v", i, j, g, w)
				}
				continue
			}
			if w != g {
				t.Fatalf("row %d col %d = %#v, want %#v", i, j, g, w)
			}
		}
	}
	// Trigger survived the round trip and fires; it must not have fired
	// during import itself.
	rows, err := fresh.Query(ctx, `SELECT count(*) FROM audit_log`)
	if err != nil {
		t.Fatal(err)
	}
	row, _ := rows.Next()
	if row[0] != int64(0) {
		t.Fatalf("audit_log has %v rows after import, want 0", row[0])
	}
	if _, err := fresh.Exec(ctx, `INSERT INTO users VALUES (101, 'dave', 1.0, NULL, NULL)`); err != nil {
		t.Fatal(err)
	}
	rows, err = fresh.Query(ctx, `SELECT msg FROM audit_log ORDER BY rowid`)
	if err != nil {
		t.Fatal(err)
	}
	var msgs []string
	for {
		r, ok := rows.Next()
		if !ok {
			break
		}
		msgs = append(msgs, r[0].(string))
	}
	if len(msgs) != 2 || msgs[0] != "added;dave" || msgs[1] != "big" {
		t.Fatalf("trigger messages = %v", msgs)
	}
}

func TestImportSQLSplitterAndRollback(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "db"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	script := `
-- leading comment; with semicolon
CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);
/* block ; comment */
INSERT INTO t VALUES (1, 'a;b--c'), (2, 'it''s'), (3, 'quoted;ident');
INSERT INTO t VALUES (4, 'x'); -- trailing ; comment
`
	if err := db.ImportSQL(ctx, strings.NewReader(script)); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(ctx, `SELECT v FROM t ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	var vals []string
	for {
		r, ok := rows.Next()
		if !ok {
			break
		}
		s, ok := r[0].(string)
		if !ok {
			t.Fatalf("row %d value = %#v, want string", len(vals), r[0])
		}
		vals = append(vals, s)
	}
	want := []string{"a;b--c", "it's", "quoted;ident", "x"}
	if len(vals) != len(want) {
		t.Fatalf("vals = %v, want %v", vals, want)
	}
	for i := range want {
		if vals[i] != want[i] {
			t.Fatalf("vals[%d] = %q, want %q", i, vals[i], want[i])
		}
	}

	// A failing statement rolls the whole import back.
	bad := "INSERT INTO t VALUES (5, 'ok');\nINSERT INTO missing VALUES (1);\n"
	if err := db.ImportSQL(ctx, strings.NewReader(bad)); err == nil {
		t.Fatal("ImportSQL with bad statement succeeded")
	}
	rows, err = db.Query(ctx, `SELECT count(*) FROM t WHERE id = 5`)
	if err != nil {
		t.Fatal(err)
	}
	row, _ := rows.Next()
	if row[0] != int64(0) {
		t.Fatal("failed import was not rolled back")
	}
}
