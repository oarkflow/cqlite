package cqlite

import (
	"archive/zip"
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/wal"
)

// BackupFormatVersion is the current version of the backup container format
// produced by (*DB).Backup. A backup is a zip archive holding one
// "manifest.json" entry plus every storage file under a "data/" prefix.
const BackupFormatVersion = 1

const (
	backupManifestEntry = "manifest.json"
	backupDataPrefix    = "data/"
	// Bounds that keep a hostile or corrupt backup from exhausting memory or
	// disk during restore. They are far above any real cQlite storage tree.
	maxBackupFiles     = 100000
	maxBackupFileBytes = 1 << 40 // 1 TiB per file
	maxImportSQLBytes  = 512 << 20
)

// BackupFileEntry describes one storage file inside a backup container.
type BackupFileEntry struct {
	Name   string `json:"name"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// BackupManifest is the manifest stored inside a backup container. It is
// returned by BackupInfo and verified entry by entry during RestoreBackup.
type BackupManifest struct {
	FormatVersion int               `json:"format_version"`
	CreatedAt     time.Time         `json:"created_at"`
	AppliedTxID   uint64            `json:"applied_txid"`
	Files         []BackupFileEntry `json:"files"`
}

// Backup writes a consistent online backup of the database to destPath.
//
// The database is checkpointed first and the storage files are then copied
// while holding the writer gate, so the backup reflects exactly the state at
// the manifest's AppliedTxID even if other goroutines keep using the DB
// (writers block for the duration of the copy). destPath must not already
// exist. The backup is written to a temporary file in the destination
// directory, fsynced, and atomically linked into place.
func (d *DB) Backup(ctx context.Context, destPath string) error {
	if err := d.requireTrusted(ctx, "Backup"); err != nil {
		return err
	}
	if err := d.checkOpen(); err != nil {
		return err
	}
	if strings.TrimSpace(destPath) == "" {
		return errors.New("backup destination is required")
	}
	if _, err := os.Lstat(destPath); err == nil {
		return fmt.Errorf("backup destination already exists: %s", destPath)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	// Checkpoint first so the copy below is mostly checkpoint pages; the
	// locked section re-checkpoints only if a writer slipped in between.
	if err := d.Checkpoint(ctx); err != nil {
		return err
	}
	if err := d.acquireWriteGate(ctx); err != nil {
		return err
	}
	defer d.releaseWriteGate()
	if err := d.checkOpen(); err != nil {
		return err
	}
	if err := d.acquireWriteLock(ctx); err != nil {
		return err
	}
	defer releaseDatabaseWriteLock(d.lock)
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.refreshWALLocked(); err != nil {
		return err
	}
	if err := d.materializeAllLocked(); err != nil {
		return err
	}
	if d.applied != d.checkpointed {
		if err := d.writeCheckpointPages(d.state, d.applied); err != nil {
			return err
		}
	}
	files, err := collectStorageFiles(d.path)
	if err != nil {
		return err
	}
	manifest := BackupManifest{
		FormatVersion: BackupFormatVersion,
		CreatedAt:     time.Now().UTC(),
		AppliedTxID:   d.applied,
	}
	return writeBackupContainer(ctx, destPath, d.path, files, &manifest)
}

// materializeAllLocked forces lazy checkpoint rows and staged pending rows
// into memory so a checkpoint writes complete table pages. Caller holds d.mu.
func (d *DB) materializeAllLocked() error {
	for name, table := range d.state.Tables {
		if schema := d.state.Catalog.Tables[name]; schema != nil && table != nil {
			if err := table.materializeLazy(schema); err != nil {
				return err
			}
		}
	}
	d.state.materializePending()
	return nil
}

// collectStorageFiles lists regular files under root as slash-separated
// relative paths, excluding lock files and temporary files that must not be
// restored into a fresh database.
func collectStorageFiles(root string) ([]string, error) {
	var files []string
	err := filepath.WalkDir(root, func(p string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		if !entry.Type().IsRegular() {
			return nil // skip symlinks, devices, sockets
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		base := filepath.Base(rel)
		if base == "db.lock" || base == "db.write.lock" || strings.HasSuffix(base, ".tmp") {
			return nil
		}
		files = append(files, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(files)
	return files, nil
}

func writeBackupContainer(ctx context.Context, destPath, srcRoot string, files []string, manifest *BackupManifest) error {
	dir := filepath.Dir(destPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".cqlite-backup-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	zw := zip.NewWriter(tmp)
	for _, rel := range files {
		if err := ctx.Err(); err != nil {
			_ = tmp.Close()
			return err
		}
		entry, err := addBackupFile(ctx, zw, srcRoot, rel)
		if err != nil {
			_ = tmp.Close()
			return err
		}
		manifest.Files = append(manifest.Files, entry)
	}
	manifestJSON, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		_ = tmp.Close()
		return err
	}
	mw, err := zw.CreateHeader(&zip.FileHeader{Name: backupManifestEntry, Method: zip.Deflate})
	if err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := mw.Write(manifestJSON); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := zw.Close(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	// Link rather than rename so an existing destination is never clobbered,
	// even if it appeared after the initial check.
	if err := os.Link(tmpName, destPath); err != nil {
		if errors.Is(err, os.ErrExist) {
			return fmt.Errorf("backup destination already exists: %s", destPath)
		}
		// Filesystems without hard links: re-check, then rename.
		if _, statErr := os.Lstat(destPath); statErr == nil {
			return fmt.Errorf("backup destination already exists: %s", destPath)
		}
		if err := os.Rename(tmpName, destPath); err != nil {
			return err
		}
	}
	return syncDir(dir)
}

func addBackupFile(ctx context.Context, zw *zip.Writer, srcRoot, rel string) (BackupFileEntry, error) {
	f, err := os.Open(filepath.Join(srcRoot, filepath.FromSlash(rel)))
	if err != nil {
		return BackupFileEntry{}, err
	}
	defer f.Close()
	w, err := zw.CreateHeader(&zip.FileHeader{Name: backupDataPrefix + rel, Method: zip.Deflate})
	if err != nil {
		return BackupFileEntry{}, err
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(w, h), &ctxReader{ctx: ctx, r: f})
	if err != nil {
		return BackupFileEntry{}, err
	}
	return BackupFileEntry{Name: rel, Size: n, SHA256: hex.EncodeToString(h.Sum(nil))}, nil
}

// ctxReader aborts a copy when ctx is cancelled.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c *ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

// BackupInfo reads and validates the manifest of a backup container without
// extracting it.
func BackupInfo(backupPath string) (BackupManifest, error) {
	zr, err := zip.OpenReader(backupPath)
	if err != nil {
		return BackupManifest{}, err
	}
	defer zr.Close()
	return readBackupManifest(zr)
}

func readBackupManifest(zr *zip.ReadCloser) (BackupManifest, error) {
	var manifestFile *zip.File
	seen := make(map[string]bool, len(zr.File))
	for _, f := range zr.File {
		if seen[f.Name] {
			return BackupManifest{}, fmt.Errorf("backup contains duplicate entry %q", f.Name)
		}
		seen[f.Name] = true
		if f.Name == backupManifestEntry {
			manifestFile = f
		}
	}
	if manifestFile == nil {
		return BackupManifest{}, errors.New("backup manifest not found: not a cQlite backup")
	}
	rc, err := manifestFile.Open()
	if err != nil {
		return BackupManifest{}, err
	}
	data, err := io.ReadAll(io.LimitReader(rc, 64<<20))
	_ = rc.Close()
	if err != nil {
		return BackupManifest{}, err
	}
	var manifest BackupManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return BackupManifest{}, fmt.Errorf("invalid backup manifest: %w", err)
	}
	if manifest.FormatVersion != BackupFormatVersion {
		return BackupManifest{}, fmt.Errorf("unsupported backup format version %d", manifest.FormatVersion)
	}
	if len(manifest.Files) > maxBackupFiles {
		return BackupManifest{}, errors.New("backup manifest lists too many files")
	}
	names := make(map[string]bool, len(manifest.Files))
	for _, entry := range manifest.Files {
		if err := validateBackupEntryName(entry.Name); err != nil {
			return BackupManifest{}, err
		}
		if names[entry.Name] {
			return BackupManifest{}, fmt.Errorf("backup manifest lists %q twice", entry.Name)
		}
		names[entry.Name] = true
		if entry.Size < 0 || entry.Size > maxBackupFileBytes {
			return BackupManifest{}, fmt.Errorf("backup entry %q has invalid size %d", entry.Name, entry.Size)
		}
		if len(entry.SHA256) != sha256.Size*2 {
			return BackupManifest{}, fmt.Errorf("backup entry %q has invalid checksum", entry.Name)
		}
		if _, err := hex.DecodeString(entry.SHA256); err != nil {
			return BackupManifest{}, fmt.Errorf("backup entry %q has invalid checksum", entry.Name)
		}
	}
	// Every data entry in the archive must be listed in the manifest and
	// vice versa; anything else means the container was tampered with.
	for _, f := range zr.File {
		if f.Name == backupManifestEntry {
			continue
		}
		if !strings.HasPrefix(f.Name, backupDataPrefix) || !names[strings.TrimPrefix(f.Name, backupDataPrefix)] {
			return BackupManifest{}, fmt.Errorf("backup contains unlisted entry %q", f.Name)
		}
	}
	if len(zr.File)-1 != len(manifest.Files) {
		return BackupManifest{}, errors.New("backup entry count does not match manifest")
	}
	return manifest, nil
}

func validateBackupEntryName(name string) error {
	if name == "" || path.IsAbs(name) || strings.Contains(name, "\\") {
		return fmt.Errorf("invalid backup entry name %q", name)
	}
	clean := path.Clean(name)
	if clean != name || clean == "." || clean == ".." || strings.HasPrefix(clean, "../") {
		return fmt.Errorf("invalid backup entry name %q", name)
	}
	return nil
}

// RestoreBackup verifies a backup container against its manifest (size and
// SHA-256 of every file) and extracts it as a directory-storage database at
// destPath, which can then be opened with Open(destPath, ...). destPath must
// not already exist. Extraction happens in a temporary sibling directory and
// is renamed into place only after every checksum verifies, so a failed
// restore never leaves a partial database behind.
func RestoreBackup(ctx context.Context, backupPath, destPath string) error {
	if strings.TrimSpace(destPath) == "" {
		return errors.New("restore destination is required")
	}
	if _, err := os.Lstat(destPath); err == nil {
		return fmt.Errorf("restore destination already exists: %s", destPath)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	zr, err := zip.OpenReader(backupPath)
	if err != nil {
		return err
	}
	defer zr.Close()
	manifest, err := readBackupManifest(zr)
	if err != nil {
		return err
	}
	byName := make(map[string]*zip.File, len(zr.File))
	for _, f := range zr.File {
		byName[f.Name] = f
	}
	parent := filepath.Dir(destPath)
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return err
	}
	tmpDir, err := os.MkdirTemp(parent, ".cqlite-restore-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmpDir)
	if err := os.Chmod(tmpDir, 0o700); err != nil {
		return err
	}
	for _, entry := range manifest.Files {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := extractBackupEntry(ctx, byName[backupDataPrefix+entry.Name], entry, tmpDir); err != nil {
			return err
		}
	}
	if err := syncDir(tmpDir); err != nil {
		return err
	}
	if _, err := os.Lstat(destPath); err == nil {
		return fmt.Errorf("restore destination already exists: %s", destPath)
	}
	if err := os.Rename(tmpDir, destPath); err != nil {
		return err
	}
	return syncDir(parent)
}

func extractBackupEntry(ctx context.Context, f *zip.File, entry BackupFileEntry, destRoot string) error {
	if f == nil {
		return fmt.Errorf("backup entry %q missing from archive", entry.Name)
	}
	if f.FileInfo().IsDir() || f.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("backup entry %q is not a regular file", entry.Name)
	}
	target := filepath.Join(destRoot, filepath.FromSlash(entry.Name))
	// Defense in depth on top of validateBackupEntryName.
	if rel, err := filepath.Rel(destRoot, target); err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return fmt.Errorf("invalid backup entry name %q", entry.Name)
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
		return err
	}
	rc, err := f.Open()
	if err != nil {
		return err
	}
	defer rc.Close()
	out, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	h := sha256.New()
	// Read at most one byte past the manifest size so a lying header cannot
	// fill the disk before the checksum check runs.
	n, copyErr := io.Copy(io.MultiWriter(out, h), io.LimitReader(&ctxReader{ctx: ctx, r: rc}, entry.Size+1))
	if copyErr == nil && n != entry.Size {
		copyErr = fmt.Errorf("backup entry %q size mismatch: manifest %d, archive %d", entry.Name, entry.Size, n)
	}
	if copyErr == nil && hex.EncodeToString(h.Sum(nil)) != entry.SHA256 {
		copyErr = fmt.Errorf("backup entry %q checksum mismatch", entry.Name)
	}
	if copyErr == nil {
		copyErr = out.Sync()
	}
	if closeErr := out.Close(); copyErr == nil {
		copyErr = closeErr
	}
	return copyErr
}

// ---------------------------------------------------------------------------
// SQL export / import
// ---------------------------------------------------------------------------

// ExportSQL writes a logical dump of the database to w: schema DDL followed
// by INSERT statements, wrapped in a transaction. Indexes, views and
// triggers are emitted after the data so importing does not fire triggers or
// maintain indexes row by row. The dump can be replayed with ImportSQL (or
// any SQLite-compatible engine for the common subset).
func (d *DB) ExportSQL(ctx context.Context, w io.Writer) error {
	if err := d.checkOpen(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	snap, err := d.exportSnapshot()
	if err != nil {
		return err
	}
	bw := bufio.NewWriter(w)
	fmt.Fprintf(bw, "-- cQlite SQL export\n-- exported at %s\n", time.Now().UTC().Format(time.RFC3339))
	fmt.Fprintln(bw, "PRAGMA foreign_keys=OFF;")
	fmt.Fprintln(bw, "BEGIN TRANSACTION;")
	for _, stmt := range snap.tableDDL {
		fmt.Fprintln(bw, ensureSemicolon(stmt))
	}
	for _, ins := range snap.inserts {
		if err := ctx.Err(); err != nil {
			return err
		}
		fmt.Fprintln(bw, ins)
	}
	for _, stmt := range snap.lateDDL {
		fmt.Fprintln(bw, ensureSemicolon(stmt))
	}
	fmt.Fprintln(bw, "COMMIT;")
	return bw.Flush()
}

type exportData struct {
	tableDDL []string
	inserts  []string
	lateDDL  []string
}

// exportSnapshot deep-copies everything ExportSQL needs while holding d.mu,
// so the (potentially slow) write to w happens without blocking the database.
func (d *DB) exportSnapshot() (exportData, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.materializeAllLocked(); err != nil {
		return exportData{}, err
	}
	state := d.state
	shadow := make(map[string]bool)
	for _, vt := range state.Catalog.VirtualTables {
		for _, name := range vt.Shadows {
			shadow[catalog.Normalize(name)] = true
		}
	}
	var out exportData
	tableNames := make([]string, 0, len(state.Catalog.Tables))
	for name := range state.Catalog.Tables {
		if !shadow[catalog.Normalize(name)] {
			tableNames = append(tableNames, name)
		}
	}
	sort.Strings(tableNames)
	for _, name := range tableNames {
		table := state.Catalog.Tables[name]
		out.tableDDL = append(out.tableDDL, tableCreateSQL(table))
		inserts, err := tableInsertSQL(table, state.Tables[name])
		if err != nil {
			return exportData{}, err
		}
		out.inserts = append(out.inserts, inserts...)
		for _, idx := range table.Indexes {
			if strings.TrimSpace(idx.SQL) != "" {
				out.lateDDL = append(out.lateDDL, idx.SQL)
			}
		}
	}
	vtNames := make([]string, 0, len(state.Catalog.VirtualTables))
	for name := range state.Catalog.VirtualTables {
		vtNames = append(vtNames, name)
	}
	sort.Strings(vtNames)
	for _, name := range vtNames {
		vt := state.Catalog.VirtualTables[name]
		if strings.TrimSpace(vt.SQL) != "" {
			out.tableDDL = append(out.tableDDL, vt.SQL)
		}
		inserts, err := virtualTableInsertSQL(state, vt)
		if err != nil {
			return exportData{}, err
		}
		out.inserts = append(out.inserts, inserts...)
	}
	viewNames := make([]string, 0, len(state.Catalog.Views))
	for name := range state.Catalog.Views {
		viewNames = append(viewNames, name)
	}
	sort.Strings(viewNames)
	for _, name := range viewNames {
		view := state.Catalog.Views[name]
		if strings.TrimSpace(view.SQL) != "" {
			out.lateDDL = append(out.lateDDL, view.SQL)
		} else if strings.TrimSpace(view.SelectSQL) != "" {
			out.lateDDL = append(out.lateDDL, "CREATE VIEW "+quoteSQLIdent(view.Name)+" AS "+view.SelectSQL)
		}
	}
	triggerNames := make([]string, 0, len(state.Catalog.Triggers))
	for name := range state.Catalog.Triggers {
		triggerNames = append(triggerNames, name)
	}
	sort.Strings(triggerNames)
	for _, name := range triggerNames {
		if sql := state.Catalog.Triggers[name].SQL; strings.TrimSpace(sql) != "" {
			out.lateDDL = append(out.lateDDL, sql)
		}
	}
	return out, nil
}

func tableCreateSQL(table *catalog.Table) string {
	if strings.TrimSpace(table.SQL) != "" {
		return table.SQL
	}
	parts := make([]string, 0, len(table.Columns)+1)
	for _, col := range table.Columns {
		decl := strings.TrimSpace(col.DeclType)
		if decl == "" {
			decl = string(col.Type)
		}
		def := quoteSQLIdent(col.Name)
		if decl != "" {
			def += " " + decl
		}
		if col.PrimaryKey && len(table.PrimaryKeyColumns) <= 1 {
			def += " PRIMARY KEY"
		}
		if col.NotNull {
			def += " NOT NULL"
		}
		if col.Unique && !col.PrimaryKey {
			def += " UNIQUE"
		}
		if strings.TrimSpace(col.DefaultSQL) != "" {
			def += " DEFAULT " + col.DefaultSQL
		}
		if strings.TrimSpace(col.Collation) != "" && !strings.EqualFold(col.Collation, "BINARY") {
			def += " COLLATE " + col.Collation
		}
		if strings.TrimSpace(col.Check) != "" {
			def += " CHECK (" + col.Check + ")"
		}
		if col.References != nil && col.References.RefTable != "" {
			def += " REFERENCES " + quoteSQLIdent(col.References.RefTable)
			if len(col.References.RefColumns) > 0 {
				def += "(" + quoteSQLIdent(col.References.RefColumns[0]) + ")"
			}
		}
		parts = append(parts, def)
	}
	if len(table.PrimaryKeyColumns) > 1 {
		quoted := make([]string, len(table.PrimaryKeyColumns))
		for i, name := range table.PrimaryKeyColumns {
			quoted[i] = quoteSQLIdent(name)
		}
		parts = append(parts, "PRIMARY KEY ("+strings.Join(quoted, ", ")+")")
	}
	for _, check := range table.Checks {
		parts = append(parts, "CHECK ("+check+")")
	}
	sql := "CREATE TABLE " + quoteSQLIdent(table.Name) + " (" + strings.Join(parts, ", ") + ")"
	if table.Strict {
		sql += " STRICT"
	}
	return sql
}

func tableInsertSQL(table *catalog.Table, data *tableData) ([]string, error) {
	if data == nil || len(table.Columns) == 0 {
		return nil, nil
	}
	cols := make([]string, len(table.Columns))
	for i, col := range table.Columns {
		cols[i] = quoteSQLIdent(col.Name)
	}
	prefix := "INSERT INTO " + quoteSQLIdent(table.Name) + " (" + strings.Join(cols, ", ") + ") VALUES ("
	rows := liveRows(data)
	sort.Slice(rows, func(i, j int) bool { return rows[i].RowID < rows[j].RowID })
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		literals := make([]string, len(table.Columns))
		for i, col := range table.Columns {
			lit, err := sqlLiteral(rowColumnValue(table, row, i, col.Name))
			if err != nil {
				return nil, fmt.Errorf("export %s.%s: %w", table.Name, col.Name, err)
			}
			literals[i] = lit
		}
		out = append(out, prefix+strings.Join(literals, ", ")+");")
	}
	return out, nil
}

func virtualTableInsertSQL(state persistedState, vt *catalog.VirtualTable) ([]string, error) {
	inst, err := openVTab(&state, vt)
	if err != nil {
		return nil, nil // module unavailable in this build; DDL already exported
	}
	cols := inst.ColumnNames()
	if len(cols) == 0 {
		return nil, nil
	}
	quoted := make([]string, len(cols))
	for i, name := range cols {
		quoted[i] = quoteSQLIdent(name)
	}
	prefix := "INSERT INTO " + quoteSQLIdent(vt.Name) + " (" + strings.Join(quoted, ", ") + ") VALUES ("
	var out []string
	for _, rowid := range inst.RowIDs() {
		values, ok := inst.Row(rowid)
		if !ok {
			continue
		}
		literals := make([]string, len(cols))
		for i := range cols {
			var v any
			if i < len(values) {
				v = values[i]
			}
			lit, err := sqlLiteral(v)
			if err != nil {
				return nil, fmt.Errorf("export %s: %w", vt.Name, err)
			}
			literals[i] = lit
		}
		out = append(out, prefix+strings.Join(literals, ", ")+");")
	}
	return out, nil
}

// liveRows returns non-deleted rows from Rows plus staged Pending rows.
func liveRows(data *tableData) []rowVersion {
	if data == nil {
		return nil
	}
	byID := make(map[int64]rowVersion, data.Rows.Len())
	order := make([]int64, 0, data.Rows.Len())
	add := func(row rowVersion) {
		if _, exists := byID[row.RowID]; !exists {
			order = append(order, row.RowID)
		}
		byID[row.RowID] = row
	}
	for _, row := range data.Rows.All() {
		add(row)
	}
	for _, row := range data.Pending {
		add(row)
	}
	out := make([]rowVersion, 0, len(order))
	for _, id := range order {
		if row := byID[id]; row.Deleted == 0 {
			out = append(out, row)
		}
	}
	return out
}

func rowColumnValue(table *catalog.Table, row rowVersion, idx int, name string) any {
	if idx >= 0 && idx < len(row.Pos) {
		return row.Pos[idx]
	}
	if row.Values != nil {
		return row.Values[name]
	}
	return nil
}

func ensureSemicolon(stmt string) string {
	stmt = strings.TrimSpace(stmt)
	if stmt == "" || strings.HasSuffix(stmt, ";") {
		return stmt
	}
	return stmt + ";"
}

func quoteSQLIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// sqlLiteral renders a value as a SQL literal that round-trips through the
// parser with its storage class preserved.
func sqlLiteral(v any) (string, error) {
	switch value := v.(type) {
	case nil:
		return "NULL", nil
	case bool:
		if value {
			return "1", nil
		}
		return "0", nil
	case int:
		return strconv.FormatInt(int64(value), 10), nil
	case int8:
		return strconv.FormatInt(int64(value), 10), nil
	case int16:
		return strconv.FormatInt(int64(value), 10), nil
	case int32:
		return strconv.FormatInt(int64(value), 10), nil
	case int64:
		return strconv.FormatInt(value, 10), nil
	case uint:
		return strconv.FormatUint(uint64(value), 10), nil
	case uint8:
		return strconv.FormatUint(uint64(value), 10), nil
	case uint16:
		return strconv.FormatUint(uint64(value), 10), nil
	case uint32:
		return strconv.FormatUint(uint64(value), 10), nil
	case uint64:
		return strconv.FormatUint(value, 10), nil
	case float32:
		return floatLiteral(float64(value)), nil
	case float64:
		return floatLiteral(value), nil
	case string:
		if strings.ContainsRune(value, '\x00') || !utf8.ValidString(value) {
			return "CAST(X'" + hex.EncodeToString([]byte(value)) + "' AS TEXT)", nil
		}
		return "'" + strings.ReplaceAll(value, "'", "''") + "'", nil
	case []byte:
		return "X'" + hex.EncodeToString(value) + "'", nil
	case time.Time:
		return "'" + value.UTC().Format(time.RFC3339Nano) + "'", nil
	case json.Number:
		if _, err := value.Int64(); err == nil {
			return value.String(), nil
		}
		if f, err := value.Float64(); err == nil {
			return floatLiteral(f), nil
		}
		return "", fmt.Errorf("invalid numeric value %q", value.String())
	default:
		return "", fmt.Errorf("unsupported value type %T", v)
	}
}

func floatLiteral(f float64) string {
	switch {
	case math.IsNaN(f):
		return "NULL" // SQLite stores NaN as NULL
	case math.IsInf(f, 1):
		return "9.0e999"
	case math.IsInf(f, -1):
		return "-9.0e999"
	}
	s := strconv.FormatFloat(f, 'g', -1, 64)
	if !strings.ContainsAny(s, ".eE") {
		s += ".0"
	}
	return s
}

// ImportSQL executes a SQL dump (as produced by ExportSQL) against the
// database. Statements are split respecting quoted strings/identifiers,
// comments and CREATE TRIGGER ... BEGIN ... END bodies. Where possible the
// whole dump runs in a single transaction, so a failure leaves the database
// unchanged; transaction-control statements in the dump are skipped because
// ImportSQL provides its own. Dumps containing ATTACH/DETACH/VACUUM run
// statement by statement instead, since those cannot run inside a
// transaction.
func (d *DB) ImportSQL(ctx context.Context, r io.Reader) error {
	if err := d.checkOpen(); err != nil {
		return err
	}
	data, err := io.ReadAll(io.LimitReader(r, maxImportSQLBytes+1))
	if err != nil {
		return err
	}
	if len(data) > maxImportSQLBytes {
		return fmt.Errorf("SQL import exceeds %d bytes", maxImportSQLBytes)
	}
	statements := splitSQLStatements(string(data))
	var runnable []string
	needsAutocommit := false
	for _, stmt := range statements {
		keyword := firstSQLKeyword(stmt)
		switch keyword {
		case "BEGIN", "COMMIT", "END", "ROLLBACK":
			continue // ImportSQL manages the transaction itself
		case "ATTACH", "DETACH", "VACUUM":
			needsAutocommit = true
		}
		runnable = append(runnable, stmt)
	}
	if len(runnable) == 0 {
		return nil
	}
	if needsAutocommit {
		for _, stmt := range runnable {
			if _, err := d.Exec(ctx, stmt); err != nil {
				return fmt.Errorf("import statement %q: %w", truncateForError(stmt), err)
			}
		}
		return nil
	}
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		return err
	}
	for _, stmt := range runnable {
		if err := ctx.Err(); err != nil {
			_ = tx.Rollback()
			return err
		}
		if _, err := tx.Exec(ctx, stmt); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("import statement %q: %w", truncateForError(stmt), err)
		}
	}
	return tx.CommitContext(ctx)
}

func truncateForError(stmt string) string {
	stmt = strings.Join(strings.Fields(stmt), " ")
	if len(stmt) > 120 {
		return stmt[:120] + "..."
	}
	return stmt
}

func firstSQLKeyword(stmt string) string {
	stmt = strings.TrimSpace(stmt)
	end := 0
	for end < len(stmt) {
		c := stmt[end]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') {
			end++
			continue
		}
		break
	}
	return strings.ToUpper(stmt[:end])
}

// splitSQLStatements splits a SQL script on top-level semicolons. Semicolons
// inside string literals, quoted identifiers and comments do not split, and
// a CREATE TRIGGER statement is kept whole through its BEGIN ... END body
// (including nested CASE ... END). Comments are stripped.
func splitSQLStatements(script string) []string {
	var statements []string
	var cur bytes.Buffer
	var words []string // upper-case words of the current statement, in order
	trigger := false   // current statement is CREATE [TEMP] TRIGGER
	triggerBegan := false
	depth := 0 // BEGIN/CASE nesting inside a trigger body

	flush := func() {
		if stmt := strings.TrimSpace(cur.String()); stmt != "" {
			statements = append(statements, stmt)
		}
		cur.Reset()
		words = words[:0]
		trigger, triggerBegan, depth = false, false, 0
	}
	noteWord := func(word string) {
		words = append(words, word)
		if !trigger {
			// CREATE TRIGGER / CREATE TEMP TRIGGER / CREATE TEMPORARY TRIGGER
			if word == "TRIGGER" && len(words) >= 2 && words[0] == "CREATE" &&
				(len(words) == 2 || words[1] == "TEMP" || words[1] == "TEMPORARY") {
				trigger = true
			}
			return
		}
		switch word {
		case "BEGIN":
			triggerBegan = true
			depth++
		case "CASE":
			if triggerBegan {
				depth++
			}
		case "END":
			if triggerBegan && depth > 0 {
				depth--
			}
		}
	}

	i := 0
	for i < len(script) {
		c := script[i]
		switch {
		case c == '\'' || c == '"' || c == '`':
			// Quoted string/identifier; a doubled quote is an escape.
			j := i + 1
			for j < len(script) {
				if script[j] == c {
					if j+1 < len(script) && script[j+1] == c {
						j += 2
						continue
					}
					j++
					break
				}
				j++
			}
			cur.WriteString(script[i:j])
			i = j
		case c == '[':
			j := strings.IndexByte(script[i:], ']')
			if j < 0 {
				cur.WriteString(script[i:])
				i = len(script)
			} else {
				cur.WriteString(script[i : i+j+1])
				i += j + 1
			}
		case c == '-' && i+1 < len(script) && script[i+1] == '-':
			j := strings.IndexByte(script[i:], '\n')
			if j < 0 {
				i = len(script)
			} else {
				cur.WriteByte('\n')
				i += j + 1
			}
		case c == '/' && i+1 < len(script) && script[i+1] == '*':
			j := strings.Index(script[i+2:], "*/")
			if j < 0 {
				i = len(script)
			} else {
				cur.WriteByte(' ')
				i += j + 4
			}
		case c == ';':
			cur.WriteByte(c)
			i++
			if !trigger || (triggerBegan && depth == 0) {
				flush()
			}
		case isSQLWordByte(c):
			j := i
			for j < len(script) && isSQLWordByte(script[j]) {
				j++
			}
			word := script[i:j]
			cur.WriteString(word)
			// Only pure-letter words matter for keyword detection; this
			// keeps identifiers like end_date or begin2 from matching.
			if isAllLetters(word) {
				noteWord(strings.ToUpper(word))
			}
			i = j
		default:
			cur.WriteByte(c)
			i++
		}
	}
	flush()
	return statements
}

func isSQLWordByte(c byte) bool {
	return c == '_' || c == '$' ||
		(c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

func isAllLetters(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') {
			return false
		}
	}
	return len(s) > 0
}

// RestorePointInTime restores a backup to destPath and then replays
// archived WAL segments (Options.ArchiveDir) in order, stopping at
// targetTxID. Segments are the wal-<txid>.log files written at each
// checkpoint. Records past the target are filtered out. opts must carry
// the same encryption key/passphrase as the source database.
func RestorePointInTime(ctx context.Context, backupPath, archiveDir, destPath string, targetTxID uint64, opts Options) error {
	manifest, err := BackupInfo(backupPath)
	if err != nil {
		return err
	}
	if targetTxID < manifest.AppliedTxID {
		return fmt.Errorf("target txid %d is before backup txid %d", targetTxID, manifest.AppliedTxID)
	}
	if err := RestoreBackup(ctx, backupPath, destPath); err != nil {
		return err
	}
	// Resolve passphrase to the derived key so segment filtering can
	// decrypt archived records.
	if len(opts.EncryptionKey) == 0 && opts.Passphrase != "" {
		d, err := Open(destPath, opts)
		if err != nil {
			return err
		}
		opts.EncryptionKey = append([]byte(nil), d.key...)
		opts.Passphrase = ""
		if err := d.Close(); err != nil {
			return err
		}
	}
	entries, err := os.ReadDir(archiveDir)
	if err != nil {
		return err
	}
	var segments []string
	for _, e := range entries {
		name := e.Name()
		if strings.HasPrefix(name, "wal-") && strings.HasSuffix(name, ".log") {
			segments = append(segments, filepath.Join(archiveDir, name))
		}
	}
	sort.Strings(segments)
	applied := manifest.AppliedTxID
	for _, segment := range segments {
		if applied >= targetTxID {
			break
		}
		// Segment filenames carry the checkpoint txid they end at; a
		// segment already covered by the backup must not be replayed
		// (its DDL would reset tables the backup already contains).
		base := filepath.Base(segment)
		if segTx, err := strconv.ParseUint(strings.TrimSuffix(strings.TrimPrefix(base, "wal-"), ".log"), 10, 64); err == nil && segTx <= applied {
			continue
		}
		if err := applyArchiveSegment(destPath, segment, targetTxID, opts); err != nil {
			return err
		}
		d, err := Open(destPath, opts)
		if err != nil {
			return err
		}
		applied = d.Stats().Transactions
		if err := d.Close(); err != nil {
			return err
		}
	}
	if applied < targetTxID {
		return fmt.Errorf("archive segments only reach txid %d, target %d not reached", applied, targetTxID)
	}
	return nil
}

// applyArchiveSegment installs the records of one archived segment that
// fall in (current, target] as the destination WAL, replacing any WAL the
// backup carried. The next Open replays them.
func applyArchiveSegment(destPath, segment string, targetTxID uint64, opts Options) error {
	probe := &DB{opts: opts}
	if len(opts.EncryptionKey) == 32 {
		probe.key = opts.EncryptionKey
	}
	src, err := wal.OpenWithOptions(segment, probe.walOptions())
	if err != nil {
		return err
	}
	var records []wal.Record
	replayErr := src.Replay(func(rec wal.Record) error {
		if rec.TxID <= targetTxID {
			records = append(records, rec)
		}
		return nil
	})
	_ = src.Close()
	if replayErr != nil {
		return replayErr
	}
	if len(records) == 0 {
		return nil
	}
	walPath := filepath.Join(destPath, "db.wal")
	_ = os.Remove(walPath)
	_ = os.Remove(filepath.Join(destPath, "db.wal.prev"))
	_ = os.Remove(filepath.Join(destPath, "db.clean"))
	dst, err := wal.OpenWithOptions(walPath, probe.walOptions())
	if err != nil {
		return err
	}
	for _, rec := range records {
		if err := dst.Append(rec, false); err != nil {
			_ = dst.Close()
			return err
		}
	}
	return dst.Close()
}
