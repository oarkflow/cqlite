package cqlite

import (
	"archive/zip"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oarkflow/cqlite/internal/buffer"
	"github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/page"
	"github.com/oarkflow/cqlite/internal/pager"
	isql "github.com/oarkflow/cqlite/internal/sql"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
	"github.com/oarkflow/cqlite/internal/txn"
	"github.com/oarkflow/cqlite/internal/wal"
)

type DB struct {
	counters     connStats // changes(), total_changes(), last_insert_rowid()
	mu           sync.RWMutex
	writeGate    chan struct{}
	path         string
	singleFile   string
	lockPath     string
	cleanupPath  bool
	cleanupLocks bool
	opts         Options
	wal          *wal.Log
	pager        *pager.Pager
	lock         *databaseLock
	buffer       *buffer.Pool
	txmgr        *txn.Manager
	state        persistedState
	opened       time.Time
	closed       atomic.Bool
	explicitMu   sync.Mutex
	returningMu  sync.Mutex // serializes RETURNING capture (shared state slot)
	explicitTx   *Tx
	// savepointTx marks an explicitTx opened by SAVEPOINT: releasing the
	// outermost savepoint commits it.
	savepointTx bool
	hasAttached atomic.Bool
	// flags holds hot-path switches of the modern layer (query stats on,
	// policy enforcement overridden/on) so a statement checks one atomic word.
	flags atomic.Uint32
	// attached holds databases opened by ATTACH, keyed by schema name.
	attachedMu sync.RWMutex
	attached   map[string]*attachedDB
	// ephemeralRoot is the temporary directory backing a ":memory:" database.
	// Close removes the whole tree so nothing survives the connection.
	ephemeralRoot string
	applied       uint64
	checkpointed  uint64
	clean         bool
	walSize       int64 // protected by mu; bytes observed from the shared WAL
	// v2 additions
	key         []byte
	meta        *dbMeta
	tableGens   map[string]uint64
	data        *dataFile   // paged storage; nil until the first checkpoint
	compact     *compaction // a rewrite of data in progress
	oldData     []*dataFile
	paged       bool
	indexGens   map[string]uint64
	dirtyTables map[string]bool // nil means every table is dirty
	// dirtyRows tracks changed rowids since last checkpoint per table;
	// dirtyFull marks tables whose changed rows are unknown (full rewrite).
	// dirtyRows accumulates changed rowids as a slice (duplicates
	// included): appending is far cheaper than a map insert per row on
	// every commit, and segment checkpointing sorts/dedups once.
	dirtyRows map[string][]int64
	dirtyFull map[string]bool
	// tableSegs lists checkpoint segment generations per table, oldest
	// first; the last segment wins per rowid on load. prevTableSegs keeps
	// the previous checkpoint's segments alive for concurrent loaders.
	tableSegs     map[string][]uint64
	prevTableSegs map[string][]uint64
	// lastWriteSet is stashed by the WAL encoder / fast paths so
	// recordCommitLocked does not diff the whole state.
	lastWriteSet   map[string]map[int64]bool
	lastWriteSetTx uint64
	// clean-marker stat cache for refreshIfWALChanged.
	markerCached     bool
	markerDataCached []byte
	markerSize       int64
	markerMod        time.Time
	markerPath       string
	markerMu         sync.Mutex
	// markerSeqSeen is the clean-marker sequence this handle last wrote
	// or observed with a current WAL fd. A change seen in refresh means
	// another handle checkpointed (and may have rotated db.wal by
	// rename), so the WAL handle must be reopened before appending.
	markerSeqSeen   uint64
	markerSeqKnown  bool
	markerMap       atomic.Pointer[markerMapping]
	markerMapFailed bool
	nextGen         uint64
	stats           map[string]*TableStats
	plans           planCache
	mgr             *chunkMgr // spills row chunks when Options.MemoryLimit is set
	releaseGC       func()    // undoes the GC tightening taken with mgr
	commitLog       []commitWriteSet
}

type commitWriteSet struct {
	txid   uint64
	tables map[string]map[int64]bool // table -> rowids; nil rowid set = whole table
	// Single-table form (table != ""): the autocommit simple-plan path
	// records one table's rowids as a slice instead of two maps per
	// commit. rowIDs nil = whole table.
	table  string
	rowIDs []int64
}

type logicalRecord struct {
	SQL  string `json:"sql"`
	Args []any  `json:"args,omitempty"`
}

const simpleWALMagic byte = 0xA5
const txWALMagic byte = 0xA6
const txSimpleWALMagic byte = 0xA7
const stateWALMagic byte = 0xA8
const txSimpleInsertBatchWALMagic byte = 0xA9

type simpleWALRecord struct {
	plan simpleDMLPlan
	args []any
}

// Open opens a database at path. Two special names are recognised so that no
// filesystem entry is ever created for them:
//
//   - ":memory:" (and "file::memory:") is a database that lives only for the
//     lifetime of the returned *DB and is backed by a private temporary
//     directory that Close removes.
//   - "" is a private temporary database with the same lifetime.
//
// Any other path is a regular persistent database. Paths ending in ".cq" are
// stored as a single packed file; all others are directories.
func Open(path string, opts Options) (*DB, error) {
	if isMemoryDatabaseName(path) || path == "" {
		root, err := os.MkdirTemp("", "cqlite-ephemeral-*")
		if err != nil {
			return nil, err
		}
		db, err := openWithPath(filepath.Join(root, "mem.cq"), opts)
		if err != nil {
			_ = os.RemoveAll(root)
			return nil, err
		}
		db.ephemeralRoot = root
		return db, nil
	}
	return openWithPath(path, opts)
}

// isMemoryDatabaseName reports whether a path names a pure in-memory database.
func isMemoryDatabaseName(path string) bool {
	p := strings.ToLower(strings.TrimSpace(path))
	if p == ":memory:" {
		return true
	}
	if strings.HasPrefix(p, "file:") {
		p = strings.TrimPrefix(p, "file:")
		if i := strings.IndexAny(p, "?#"); i >= 0 {
			p = p[:i]
		}
		return p == ":memory:" || p == ""
	}
	return false
}

func openWithPath(path string, opts Options) (*DB, error) {
	var undoGC func()
	opened := false
	defer func() {
		if !opened && undoGC != nil {
			undoGC() // Open failed, so Close will never run
		}
	}()
	if err := validateOptions(&opts); err != nil {
		return nil, err
	}
	pageSizeSet := opts.PageSize != 0
	if opts.ReadOnly {
		if _, err := os.Stat(path); err != nil {
			return nil, fmt.Errorf("read-only open: %w", err)
		}
	}
	if opts.CheckpointIntervalBytes == 0 {
		opts.CheckpointIntervalBytes = 16 << 20
	}
	if opts.PageSize == 0 {
		opts.PageSize = page.DefaultSize
	}
	if opts.BufferPoolSize == 0 {
		opts.BufferPoolSize = 128
	}
	if opts.SyncPolicy == "" {
		opts.SyncPolicy = SyncFull
	}
	if opts.CacheSize == 0 {
		opts.CacheSize = opts.BufferPoolSize
	}
	if opts.JournalMode == "" {
		opts.JournalMode = "wal"
	}
	if opts.Synchronous == "" {
		opts.Synchronous = string(opts.SyncPolicy)
	}
	storagePath, lockPath, singleFile, cleanupPath, cleanupLocks, err := prepareDatabaseStorage(path)
	if err != nil {
		return nil, err
	}
	cleanup := func() {
		if cleanupPath {
			_ = os.RemoveAll(storagePath)
		}
		if cleanupLocks {
			_ = os.RemoveAll(lockPath)
		}
	}
	meta, key, err := loadOrCreateMeta(storagePath, &opts, pageSizeSet)
	if err != nil {
		cleanup()
		return nil, err
	}
	var lock *databaseLock
	if !opts.DisableFileLock && !opts.ReadOnly {
		var err error
		lock, err = acquireDatabaseLock(lockPath)
		if err != nil {
			cleanup()
			return nil, err
		}
	}
	probe := &DB{opts: opts, key: key}
	log, err := wal.OpenWithOptions(filepath.Join(storagePath, "db.wal"), probe.walOptions())
	if err != nil {
		_ = releaseDatabaseLock(lock)
		cleanup()
		return nil, err
	}
	metaPagerOpts := probe.pagerOptions()
	metaPagerOpts.CachePages = 0 // db.pages is rewritten by other handles; never cache it
	pg, err := pager.OpenWithOptions(filepath.Join(storagePath, "db.pages"), opts.PageSize, metaPagerOpts)
	if err != nil {
		_ = log.Close()
		_ = releaseDatabaseLock(lock)
		cleanup()
		return nil, err
	}
	d := &DB{
		writeGate:    make(chan struct{}, 1),
		path:         storagePath,
		markerPath:   filepath.Join(storagePath, "db.clean"),
		singleFile:   singleFile,
		lockPath:     lockPath,
		cleanupPath:  cleanupPath,
		cleanupLocks: cleanupLocks,
		opts:         opts,
		wal:          log,
		pager:        pg,
		lock:         lock,
		buffer:       buffer.New(opts.BufferPoolSize),
		txmgr:        txn.NewManager(),
		state:        newState(),
		opened:       time.Now(),
		key:          key,
		meta:         meta,
		tableGens:    make(map[string]uint64),
		indexGens:    make(map[string]uint64),
		dirtyTables:  make(map[string]bool),
		paged:        opts.PagedStorage || forcePaged,
	}
	d.writeGate <- struct{}{}
	if len(key) > 0 && !opts.ReadOnly {
		// Earlier versions saved index files unencrypted: remove them.
		if err := d.removeSidecars(); err != nil {
			_ = log.Close()
			_ = pg.Close()
			_ = releaseDatabaseLock(lock)
			cleanup()
			return nil, err
		}
	}
	if opts.MemoryLimit == 0 {
		opts.MemoryLimit = defaultMemoryLimit
	}
	// Paged storage reads rows and index leaves in as they are used, so without
	// a bound it would end up holding all that was ever touched.
	pagedCache := opts.MemoryLimit <= 0 && (d.paged || hasDataFile(storagePath))
	switch {
	case pagedCache && opts.MemoryLimit == 0:
		opts.MemoryLimit = pagedCacheBytes
	case pagedCache:
		// No bound, but changed chunks are still written out as they are made,
		// which the manager does.
		opts.MemoryLimit = math.MaxInt64 / 4
	}
	if opts.MemoryLimit > 0 {
		mgr, err := newChunkMgr(opts.MemoryLimit, storagePath)
		if err != nil {
			_ = log.Close()
			_ = pg.Close()
			_ = releaseDatabaseLock(lock)
			cleanup()
			return nil, err
		}
		if len(key) > 0 {
			if err := mgr.encryptSpill(); err != nil {
				_ = mgr.Close()
				_ = log.Close()
				_ = pg.Close()
				_ = releaseDatabaseLock(lock)
				cleanup()
				return nil, err
			}
		}
		d.mgr = mgr
		d.state.mgr = mgr
		// A bounded footprint also needs a tighter GC target: at the default
		// the heap peaks near twice its live size. Restored by Close. The paged
		// cache nobody asked for leaves the process's setting alone.
		if !pagedCache {
			d.releaseGC = mgr.tightenGC()
			undoGC = d.releaseGC
		}
	}
	// A handle may open while another process is committing. Remember the WAL
	// boundary before recovery so a commit that lands between the clean-marker
	// check and the end of replay cannot be mistaken for already-applied data.
	recoveryWALSize, err := d.wal.Size()
	if err != nil {
		_ = log.Close()
		_ = pg.Close()
		_ = releaseDatabaseLock(lock)
		cleanup()
		return nil, err
	}
	if err := d.loadSnapshot(); err != nil {
		if walHasRecords(filepath.Join(storagePath, "db.wal")) || walHasRecords(d.prevWALPath()) {
			_ = d.replayPhysicalPages()
			d.state = newState()
			d.applied = 0
			d.checkpointed = 0
			if loadErr := d.loadSnapshot(); loadErr != nil {
				// Checkpoint files are missing/corrupt beyond metadata
				// repair: rebuild from the retained WAL segments.
				d.state = newState()
				d.applied = 0
				d.checkpointed = 0
				if replayErr := d.replayRetainedSegments(); replayErr != nil {
					_ = log.Close()
					_ = pg.Close()
					_ = releaseDatabaseLock(lock)
					cleanup()
					return nil, replayErr
				}
				d.dirtyTables = nil
			}
		} else {
			_ = log.Close()
			_ = pg.Close()
			_ = releaseDatabaseLock(lock)
			cleanup()
			return nil, err
		}
	}
	if len(d.state.Catalog.Tables) == 0 && d.applied == 0 &&
		(walHasRecords(filepath.Join(storagePath, "db.wal")) || walHasRecords(d.prevWALPath())) {
		// Checkpoint metadata is gone but WAL segments survive: rebuild.
		if replayErr := d.replayRetainedSegments(); replayErr != nil {
			_ = log.Close()
			_ = pg.Close()
			_ = releaseDatabaseLock(lock)
			cleanup()
			return nil, replayErr
		}
		d.dirtyTables = nil
	} else if clean, err := d.hasCleanCheckpointMarker(); err != nil {
		_ = log.Close()
		_ = pg.Close()
		_ = releaseDatabaseLock(lock)
		cleanup()
		return nil, err
	} else if !clean {
		if err := d.replay(); err != nil {
			_ = log.Close()
			_ = pg.Close()
			_ = releaseDatabaseLock(lock)
			cleanup()
			return nil, err
		}
	} else {
		d.clean = true
	}
	if d.state.Pragmas.PageSize == 0 {
		d.state.Pragmas.PageSize = opts.PageSize
	}
	if d.state.Pragmas.CacheSize == 0 {
		d.state.Pragmas.CacheSize = opts.CacheSize
	}
	if d.state.Pragmas.JournalMode == "" {
		d.state.Pragmas.JournalMode = opts.JournalMode
	}
	// synchronous is a connection setting in SQLite. Apply the current open
	// options even when the checkpoint contains a value from an earlier handle.
	d.state.Pragmas.Synchronous = strings.ToLower(opts.Synchronous)
	// Replay captures and reads a fixed WAL size. If another writer appends after
	// that boundary, the next refresh sees the larger file and replays it.
	if d.walSize == 0 {
		d.walSize = recoveryWALSize
	}
	if d.applied != d.checkpointed {
		d.dirtyTables = nil
	}
	if _, seq, ok := d.cleanMarkerTxSeq(); ok {
		d.markerSeqSeen, d.markerSeqKnown = seq, true
	}
	opened = true
	return d, nil
}

func prepareDatabaseStorage(path string) (storagePath, lockPath, singleFile string, cleanupPath, cleanupLocks bool, err error) {
	if !isSingleFileDatabasePath(path) {
		if err := os.MkdirAll(path, 0o700); err != nil {
			return "", "", "", false, false, err
		}
		return path, path, "", false, false, nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return "", "", "", false, false, err
	}
	if info, err := os.Stat(path); err == nil && info.IsDir() {
		return "", "", "", false, false, fmt.Errorf("single-file database path is a directory: %s", path)
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", "", "", false, false, err
	}
	storagePath, err = os.MkdirTemp("", "cqlite-db-*")
	if err != nil {
		return "", "", "", false, false, err
	}
	if err := unpackDatabaseFile(path, storagePath); err != nil {
		_ = os.RemoveAll(storagePath)
		return "", "", "", false, false, err
	}
	lockPath = path + ".locks"
	if err := os.MkdirAll(lockPath, 0o700); err != nil {
		_ = os.RemoveAll(storagePath)
		return "", "", "", false, false, err
	}
	return storagePath, lockPath, path, true, true, nil
}

func isSingleFileDatabasePath(path string) bool {
	return strings.EqualFold(filepath.Ext(path), ".cq")
}

func unpackDatabaseFile(path, dest string) error {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Size() == 0 {
		return nil
	}
	zr, err := zip.OpenReader(path)
	if err != nil {
		return err
	}
	defer zr.Close()
	if len(zr.File) > 100000 {
		return fmt.Errorf("database archive has too many entries: %d", len(zr.File))
	}
	var totalUncompressed uint64
	for _, f := range zr.File {
		totalUncompressed += f.UncompressedSize64
		if f.UncompressedSize64 > 8<<30 || totalUncompressed > 16<<30 {
			return errors.New("database archive uncompressed size exceeds limit")
		}
		if f.CompressedSize64 > 0 && f.UncompressedSize64 > 1<<20 &&
			f.UncompressedSize64/f.CompressedSize64 > 1000 {
			return errors.New("database archive compression ratio exceeds limit")
		}
	}
	for _, f := range zr.File {
		name := filepath.Clean(f.Name)
		if name == "." || name == ".." || filepath.IsAbs(name) || strings.HasPrefix(name, ".."+string(os.PathSeparator)) {
			return fmt.Errorf("invalid database archive entry: %s", f.Name)
		}
		target := filepath.Join(dest, name)
		if f.FileInfo().IsDir() {
			if err := os.MkdirAll(target, 0o700); err != nil {
				return err
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
			return err
		}
		in, err := f.Open()
		if err != nil {
			return err
		}
		out, err := os.OpenFile(target, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
		if err != nil {
			_ = in.Close()
			return err
		}
		_, copyErr := io.Copy(out, io.LimitReader(in, 8<<30+1))
		closeErr := out.Close()
		inErr := in.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeErr != nil {
			return closeErr
		}
		if inErr != nil {
			return inErr
		}
	}
	return nil
}

func packDatabaseFile(src, path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmpFile, err := os.CreateTemp(filepath.Dir(path), ".cqlite-pack-*.tmp")
	if err != nil {
		return err
	}
	tmp := tmpFile.Name()
	out := tmpFile
	if err != nil {
		return err
	}
	zw := zip.NewWriter(out)
	walkErr := filepath.WalkDir(src, func(filePath string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(src, filePath)
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		header, err := zip.FileInfoHeader(info)
		if err != nil {
			return err
		}
		header.Name = filepath.ToSlash(rel)
		// Packed database archives should hash identically across read-only opens.
		header.Modified = time.Date(1980, time.January, 1, 0, 0, 0, 0, time.UTC)
		header.Method = zip.Deflate
		writer, err := zw.CreateHeader(header)
		if err != nil {
			return err
		}
		in, err := os.Open(filePath)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(writer, in)
		closeErr := in.Close()
		if copyErr != nil {
			return copyErr
		}
		return closeErr
	})
	closeZipErr := zw.Close()
	var syncErr error
	if closeZipErr == nil {
		syncErr = out.Sync()
	}
	closeFileErr := out.Close()
	if closeZipErr == nil {
		closeZipErr = syncErr
	}
	if walkErr != nil {
		_ = os.Remove(tmp)
		return walkErr
	}
	if closeZipErr != nil {
		_ = os.Remove(tmp)
		return closeZipErr
	}
	if closeFileErr != nil {
		_ = os.Remove(tmp)
		return closeFileErr
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func (d *DB) Begin(ctx context.Context, opts TxOptions) (*Tx, error) {
	if err := d.checkOpen(); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	if err := d.refreshIfWALChanged(ctx); err != nil {
		return nil, err
	}
	d.mu.Lock()
	var writes, base persistedState
	if !opts.ReadOnly && !d.opts.ReadOnly {
		// One full clone plus a lightweight read-only base for conflict
		// detection, instead of two full clones per Begin.
		writes, base = d.state.cloneWithBase()
	} else {
		writes = d.state.clone()
	}
	baseApplied := d.applied
	d.mu.Unlock()
	writes.trackWrites(true)
	writes.deferred = new([]deferredKey)
	return &Tx{db: d, tx: d.txmgr.Begin(opts.Isolation), writes: writes, base: base, baseApplied: baseApplied, readOnly: opts.ReadOnly || d.opts.ReadOnly}, nil
}

// acquireWriteLock waits for a cross-process writer to finish instead of
// surfacing a transient lock collision to callers. A positive BusyTimeout
// bounds the wait; the default is unlimited and remains cancellable through
// ctx. The local writer gate serializes writers within this process.
func (d *DB) acquireWriteLock(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	err := acquireDatabaseWriteLock(d.lock)
	if err == nil || !errors.Is(err, ErrDatabaseLocked) {
		return err
	}
	var deadline <-chan time.Time
	if d.opts.BusyTimeout > 0 {
		timer := time.NewTimer(d.opts.BusyTimeout)
		defer timer.Stop()
		deadline = timer.C
	}
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline:
			return err
		case <-ticker.C:
			if err := acquireDatabaseWriteLock(d.lock); err == nil || !errors.Is(err, ErrDatabaseLocked) {
				return err
			}
		}
	}
}

// acquireWriteGate serializes local writers without holding the state mutex
// while they wait for another handle or process to finish its commit.
func (d *DB) acquireWriteGate(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-d.writeGate:
		if err := ctx.Err(); err != nil {
			d.releaseWriteGate()
			return err
		}
		return nil
	}
}

func (d *DB) releaseWriteGate() { d.writeGate <- struct{}{} }

// SetAuthorizer installs (or clears, with nil) the statement authorizer.
func (d *DB) SetAuthorizer(a Authorizer) { d.opts.Authorizer = a }

// GetAuthorizer returns the installed statement authorizer (nil if none), so a
// layer that adds its own authorizer can chain to the existing one.
func (d *DB) GetAuthorizer() Authorizer { return d.opts.Authorizer }

func (d *DB) Exec(ctx context.Context, query string, args ...any) (Result, error) {
	if err := d.guardPolicies(ctx, query); err != nil {
		return Result{}, err
	}
	if stmts, err := d.scriptOf(query); err != nil {
		return Result{}, err
	} else if stmts != nil {
		return runScriptExec(ctx, d, stmts, args)
	}
	start := time.Now()
	kind, err := d.guardStatement(query, args)
	if err != nil {
		d.audit(kind, query, 0, err, start)
		return Result{}, err
	}
	ctx, cancel := d.withQueryTimeout(ctx)
	defer cancel()
	res, err := d.execGuarded(ctx, query, args...)
	if err == nil {
		// Readers copy d.state under d.mu, so publish conn under it too.
		d.mu.Lock()
		d.state.conn = &d.counters
		conn := d.state.conn
		d.mu.Unlock()
		conn.changes.Store(res.RowsAffected)
		conn.totalChanges.Add(res.RowsAffected)
		if res.LastInsertID != 0 {
			conn.lastInsertRow.Store(res.LastInsertID)
		}
		if kind == "ddl" {
			d.afterDDL(ctx, query)
		}
	}
	d.audit(kind, query, res.RowsAffected, err, start)
	return res, err
}

func (d *DB) execGuarded(ctx context.Context, query string, args ...any) (Result, error) {
	defer d.memSafepoint()
	if handled, err := d.execMaintenance(ctx, query); handled {
		return Result{}, err
	}
	if path, matched, err := parseVacuumInto(query, args); matched {
		if err != nil {
			return Result{}, err
		}
		return Result{}, d.vacuumInto(ctx, path)
	}
	if res, ok, err := d.execAttachStatement(ctx, query, args...); ok || err != nil {
		return res, err
	}
	ad, err := d.foreignTarget(query)
	if err != nil {
		return Result{}, err
	}
	if ad != nil {
		defer ad.mu.RUnlock()
		// The schema qualifier has already been routed; the target database
		// executes the statement as its own.
		return ad.db.execLocal(ctx, query, args...)
	}
	return d.execLocal(ctx, query, args...)
}

// execMaintenance handles VACUUM (no INTO), ANALYZE and REINDEX for real
// instead of the executor's historical no-ops.
func (d *DB) execMaintenance(ctx context.Context, query string) (bool, error) {
	q := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(query), ";"))
	switch {
	case strings.EqualFold(q, "VACUUM"):
		return true, d.Vacuum(ctx)
	case strings.EqualFold(q, "ANALYZE") || hasFoldPrefix(q, "ANALYZE "):
		return true, d.Analyze(ctx)
	case strings.EqualFold(q, "REINDEX") || hasFoldPrefix(q, "REINDEX "):
		if d.opts.ReadOnly {
			return true, ErrReadOnly
		}
		d.mu.Lock()
		d.dirtyTables = nil
		d.mu.Unlock()
		return true, d.Checkpoint(ctx)
	}
	return false, nil
}

func parseVacuumInto(query string, args []any) (string, bool, error) {
	q := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(query), ";"))
	if len(q) < len("VACUUM INTO") || !strings.EqualFold(q[:len("VACUUM INTO")], "VACUUM INTO") {
		return "", false, nil
	}
	rest := strings.TrimSpace(q[len("VACUUM INTO"):])
	if rest == "?" {
		if len(args) == 0 {
			return "", true, errors.New("VACUUM INTO requires a destination")
		}
		path, ok := args[0].(string)
		if !ok || strings.TrimSpace(path) == "" {
			return "", true, errors.New("VACUUM INTO destination must be a non-empty string")
		}
		return path, true, nil
	}
	if len(rest) < 2 || (rest[0] != '\'' && rest[0] != '"') || rest[len(rest)-1] != rest[0] {
		return "", true, errors.New("invalid VACUUM INTO destination")
	}
	quote := rest[0]
	path := strings.ReplaceAll(rest[1:len(rest)-1], string([]byte{quote, quote}), string(quote))
	if strings.TrimSpace(path) == "" {
		return "", true, errors.New("VACUUM INTO destination must be a non-empty string")
	}
	return path, true, nil
}

func (d *DB) vacuumInto(ctx context.Context, destination string) error {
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
	destination, err := filepath.Abs(destination)
	if err != nil {
		return err
	}
	if d.singleFile != "" {
		source, sourceErr := filepath.Abs(d.singleFile)
		if sourceErr != nil {
			return sourceErr
		}
		if source == destination {
			return errors.New("VACUUM INTO destination must differ from source database")
		}
	}
	if _, err := os.Stat(destination); err == nil {
		return errors.New("VACUUM INTO destination already exists")
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for name, table := range d.state.Tables {
		if schema := d.state.Catalog.Tables[name]; schema != nil {
			if err := table.materializeLazy(schema); err != nil {
				return err
			}
		}
	}
	d.state.materializePending()
	if err := d.writeCheckpointPages(d.state, d.applied); err != nil {
		return err
	}
	d.checkpointed = d.applied
	return packDatabaseFile(d.path, destination)
}

// execLocal runs a statement against this database without schema routing. It
// is used for statements already dispatched to an attached database, whose own
// qualifier must not be re-interpreted.
func (d *DB) execLocal(ctx context.Context, query string, args ...any) (Result, error) {
	if res, ok, err := d.execExplicitTransaction(ctx, query, args...); ok || err != nil {
		return res, err
	}
	if res, ok, err := d.execDirect(ctx, query, args...); ok || err != nil {
		return res, err
	}
	// An autocommit statement owns its transaction: nothing the caller saw
	// depends on the snapshot, so losing an optimistic conflict (another writer
	// committed in between, or changed the schema) is answered by running the
	// statement again on the fresh state instead of failing it.
	var res Result
	for attempt := 0; ; attempt++ {
		var err error
		res, err = d.execAutocommitOnce(ctx, query, attempt >= 3, args...)
		if err == nil {
			return res, nil
		}
		if !errors.Is(err, ErrConflict) || attempt >= 100 {
			return Result{}, err
		}
		select {
		case <-ctx.Done():
			return Result{}, ctx.Err()
		case <-time.After(time.Duration(attempt%8+1) * 100 * time.Microsecond):
		}
	}
}

// execAutocommitOnce runs one autocommit attempt. A starved statement
// (exclusive) keeps the write gate from begin to commit, so no local writer can
// commit in between and it cannot lose again to a stream of short writers.
func (d *DB) execAutocommitOnce(ctx context.Context, query string, exclusive bool, args ...any) (Result, error) {
	if exclusive {
		if err := d.acquireWriteGate(ctx); err != nil {
			return Result{}, err
		}
		defer d.releaseWriteGate()
	}
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		return Result{}, err
	}
	tx.gateHeld = exclusive
	res, err := tx.Exec(ctx, query, args...)
	if err != nil {
		_ = tx.Rollback()
		return Result{}, err
	}
	if err := tx.Commit(); err != nil {
		return Result{}, err
	}
	return res, nil
}

type txCommand struct {
	kind string
	name string
}

func classifyTxCommand(query string) (txCommand, bool) {
	q := strings.TrimSpace(strings.TrimSuffix(query, ";"))
	if q == "" {
		return txCommand{}, false
	}
	first, rest := nextSQLField(q)
	switch {
	case strings.EqualFold(first, "begin"):
		second, _ := nextSQLField(rest)
		if second == "" {
			return txCommand{kind: "begin"}, true
		}
		switch {
		case strings.EqualFold(second, "transaction"), strings.EqualFold(second, "deferred"),
			strings.EqualFold(second, "immediate"), strings.EqualFold(second, "exclusive"):
			return txCommand{kind: "begin"}, true
		default:
			return txCommand{}, false
		}
	case strings.EqualFold(first, "start"):
		second, _ := nextSQLField(rest)
		if strings.EqualFold(second, "transaction") {
			return txCommand{kind: "begin"}, true
		}
	case strings.EqualFold(first, "commit"), strings.EqualFold(first, "end"):
		return txCommand{kind: "commit"}, true
	case strings.EqualFold(first, "rollback"):
		second, rest := nextSQLField(rest)
		if strings.EqualFold(second, "to") {
			if savepoint, afterSavepoint := nextSQLField(rest); strings.EqualFold(savepoint, "savepoint") {
				rest = afterSavepoint
			}
			name, _ := lastSQLField(rest)
			return txCommand{kind: "rollback_to", name: cleanTxName(name)}, true
		}
		return txCommand{kind: "rollback"}, true
	case strings.EqualFold(first, "savepoint"):
		name, _ := nextSQLField(rest)
		if name != "" {
			return txCommand{kind: "savepoint", name: cleanTxName(name)}, true
		}
		return txCommand{kind: "savepoint"}, true
	case strings.EqualFold(first, "release"):
		name, rest := nextSQLField(rest)
		if strings.EqualFold(name, "savepoint") {
			name, _ = nextSQLField(rest)
		}
		if name != "" {
			return txCommand{kind: "release", name: cleanTxName(name)}, true
		}
		return txCommand{kind: "release"}, true
	}
	return txCommand{}, false
}

func nextSQLField(s string) (string, string) {
	s = strings.TrimLeft(s, " \t\n\r")
	if s == "" {
		return "", ""
	}
	i := 0
	for i < len(s) {
		switch s[i] {
		case ' ', '\t', '\n', '\r':
			return s[:i], s[i+1:]
		}
		i++
	}
	return s, ""
}

func lastSQLField(s string) (string, string) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", ""
	}
	end := len(s)
	for end > 0 {
		switch s[end-1] {
		case ' ', '\t', '\n', '\r':
			return s[end:], s[:end-1]
		}
		end--
	}
	return s, ""
}

func cleanTxName(name string) string {
	return strings.ToLower(strings.Trim(name, `"'[]`))
}

func (d *DB) execExplicitTransaction(ctx context.Context, query string, args ...any) (Result, bool, error) {
	cmd, isTxCommand := classifyTxCommand(query)
	if !isTxCommand {
		d.explicitMu.Lock()
		tx := d.explicitTx
		if tx == nil {
			d.explicitMu.Unlock()
			return Result{}, false, nil
		}
		defer d.explicitMu.Unlock()
		res, err := tx.Exec(ctx, query, args...)
		return res, true, err
	}
	if len(args) != 0 {
		return Result{}, true, errors.New("transaction control statements do not accept parameters")
	}
	d.explicitMu.Lock()
	defer d.explicitMu.Unlock()
	switch cmd.kind {
	case "begin":
		if d.explicitTx != nil {
			return Result{}, true, ErrTransactionActive
		}
		tx, err := d.Begin(ctx, TxOptions{})
		if err != nil {
			return Result{}, true, err
		}
		d.explicitTx, d.savepointTx = tx, false
		return Result{}, true, nil
	case "commit":
		if d.explicitTx == nil {
			return Result{}, true, errors.New("no active transaction")
		}
		tx := d.explicitTx
		if err := tx.Commit(); err != nil {
			return Result{}, true, err
		}
		d.explicitTx = nil
		return Result{}, true, nil
	case "rollback":
		if d.explicitTx == nil {
			return Result{}, true, errors.New("no active transaction")
		}
		err := d.explicitTx.Rollback()
		d.explicitTx = nil
		return Result{}, true, err
	case "savepoint", "rollback_to", "release":
		if d.explicitTx == nil {
			if cmd.kind != "savepoint" || cmd.name == "" {
				return Result{}, true, errors.New("no active transaction")
			}
			tx, err := d.Begin(ctx, TxOptions{})
			if err != nil {
				return Result{}, true, err
			}
			d.explicitTx, d.savepointTx = tx, true
		}
		res, err := d.explicitTx.execTransactionCommand(cmd)
		if err == nil && d.savepointTx && cmd.kind == "release" && len(d.explicitTx.savepoints) == 0 {
			if err = d.explicitTx.Commit(); err == nil {
				d.explicitTx, d.savepointTx = nil, false
			}
		}
		return res, true, err
	default:
		return Result{}, true, nil
	}
}

func (d *DB) execDirect(ctx context.Context, query string, args ...any) (Result, bool, error) {
	if err := d.checkOpen(); err != nil {
		return Result{}, true, err
	}
	select {
	case <-ctx.Done():
		return Result{}, true, ctx.Err()
	default:
	}
	if res, ok, err := d.execSimpleDirect(ctx, query, args...); ok || err != nil {
		return res, ok, err
	}
	type directExecution struct {
		result  Result
		handled bool
		err     error
	}
	parsed, parseErr := withQueryStatement(stripStrictOnly(query), func(stmt ast.Statement) (directExecution, error) {
		switch stmt.(type) {
		case *ast.InsertStmt, *ast.UpdateStmt, *ast.DeleteStmt:
		default:
			return directExecution{}, nil
		}
		if err := d.acquireWriteGate(ctx); err != nil {
			return directExecution{handled: true, err: err}, nil
		}
		defer d.releaseWriteGate()
		if err := d.checkOpen(); err != nil {
			return directExecution{handled: true, err: err}, nil
		}
		if err := d.acquireWriteLock(ctx); err != nil {
			return directExecution{handled: true, err: err}, nil
		}
		defer releaseDatabaseWriteLock(d.lock)
		d.mu.Lock()
		defer d.mu.Unlock()
		if err := d.refreshWALLocked(); err != nil {
			return directExecution{handled: true, err: err}, nil
		}
		next := d.applied + 1
		d.state.ensureRuntime()
		before := deepCloneState(d.state)
		d.state.NextTx = next
		res, fast, err := fastDirectDML(&d.state, stmt, args)
		if err != nil {
			d.state = before
			return directExecution{handled: true, err: err}, nil
		}
		if !fast {
			res, err = execute(ctx, &d.state, query, args...)
			if err != nil {
				d.state = before
				return directExecution{handled: true, err: err}, nil
			}
		}
		if err := d.markDirty(); err != nil {
			d.state = before
			return directExecution{handled: true, err: err}, nil
		}
		if err := d.appendLogicalDelta(next, &before, query, args); err != nil {
			d.state = before
			return directExecution{handled: true, err: err}, nil
		}
		d.applied = next
		d.recordCommitLocked(next, &before)
		if err := d.maybeCheckpointLocked(ctx); err != nil {
			return directExecution{handled: true, err: err}, nil
		}
		return directExecution{result: res, handled: true}, nil
	})
	if parseErr != nil {
		return Result{}, false, nil
	}
	return parsed.result, parsed.handled, parsed.err
}

func (d *DB) execSimpleDirect(ctx context.Context, query string, args ...any) (Result, bool, error) {
	if err := d.acquireWriteGate(ctx); err != nil {
		return Result{}, true, err
	}
	defer d.releaseWriteGate()
	if err := d.checkOpen(); err != nil {
		return Result{}, true, err
	}
	if err := d.acquireWriteLock(ctx); err != nil {
		return Result{}, true, err
	}
	defer releaseDatabaseWriteLock(d.lock)
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.refreshWALLocked(); err != nil {
		return Result{}, true, err
	}
	next := d.applied + 1
	d.state.ensureRuntime()
	plan, planOK := simplePlan(query)
	useFullRollback := planOK && plan.kind == 'd' && d.state.Pragmas.ForeignKeys
	var before persistedState
	if useFullRollback {
		before = d.state.clone()
	}
	rollback := newSimpleDirectRollback(&d.state)
	if planOK {
		rollback.snapshotTable(plan.table)
		if plan.kind != 'i' {
			rollback.snapshotAllTables()
		}
	}
	d.state.NextTx = next
	res, fast, err := fastSimpleDMLWithPlan(&d.state, query, args, rollback.recordRow, plan, planOK)
	if err != nil {
		if useFullRollback {
			d.state = before
		} else {
			rollback.restore()
		}
		rollback.release()
		return Result{}, true, err
	}
	if !fast {
		if useFullRollback {
			d.state = before
		} else {
			rollback.restore()
		}
		rollback.release()
		return Result{}, false, nil
	}
	if err := d.markDirty(); err != nil {
		if useFullRollback {
			d.state = before
		} else {
			rollback.restore()
		}
		rollback.release()
		return Result{}, true, err
	}
	var appendErr error
	if planOK {
		appendErr = d.appendLogicalPlan(next, nil, &d.state, plan, args)
	} else {
		appendErr = d.appendLogical(next, query, args)
	}
	if appendErr != nil {
		if useFullRollback {
			d.state = before
		} else {
			rollback.restore()
		}
		rollback.release()
		return Result{}, true, appendErr
	}
	// Exact write set from the rollback record: updated/deleted rows plus
	// rows appended to Rows/Pending by this statement.
	var changedIDs []int64
	if planOK {
		changedIDs = rollback.changedRowIDs(&d.state, plan.table)
	}
	d.applied = next
	if planOK {
		d.recordCommitTableLocked(next, plan.table, changedIDs)
		for _, change := range rollback.changes {
			if change.table != catalog.Normalize(plan.table) {
				d.applyWriteSetLocked(map[string]map[int64]bool{change.table: nil})
			}
		}
		d.emitSimpleChanges(next, plan.table, rollback, changedIDs)
	} else {
		d.markAllDirty()
	}
	rollback.release()
	if err := d.maybeCheckpointLocked(context.Background()); err != nil {
		return Result{}, true, err
	}
	return res, true, nil
}

type simpleDirectRollback struct {
	state   *persistedState
	nextTx  uint64
	tables  map[string]tableRollback
	changes []rowRollback
}

type tableRollback struct {
	exists       bool
	rowsLen      int
	pendingLen   int
	pendingRowID map[int64]struct{}
	pendingLast  int64
	pendingAsc   bool
	baseRows     int
	deferRuntime bool
	lazyRecords  []pager.Record
	lazyPath     string
	lazyPageSize int
	lazyCount    int
	nextRowID    int64
}

type rowRollback struct {
	table       string
	pos         int
	row         rowVersion
	columnIndex int
	columnName  string
	oldValue    any
}

var rollbackPool = sync.Pool{
	New: func() interface{} {
		return &simpleDirectRollback{
			tables: make(map[string]tableRollback),
		}
	},
}

func newSimpleDirectRollback(state *persistedState) *simpleDirectRollback {
	r := rollbackPool.Get().(*simpleDirectRollback)
	r.state = state
	r.nextTx = state.NextTx
	r.changes = r.changes[:0]
	for k := range r.tables {
		delete(r.tables, k)
	}
	return r
}

func (r *simpleDirectRollback) snapshotAllTables() {
	if r == nil || r.state == nil {
		return
	}
	for name := range r.state.Tables {
		r.snapshotTable(name)
	}
}

func (r *simpleDirectRollback) snapshotTable(name string) {
	if r == nil || r.state == nil {
		return
	}
	name = catalog.Normalize(name)
	if _, ok := r.tables[name]; ok {
		return
	}
	tbl := r.state.Catalog.Tables[name]
	data := r.state.Tables[name]
	snap := tableRollback{}
	if tbl != nil {
		snap.nextRowID = tbl.NextRowID
	}
	if data == nil {
		r.tables[name] = snap
		return
	}
	snap.exists = true
	snap.rowsLen = data.Rows.Len()
	snap.pendingLen = len(data.Pending)
	if len(data.pendingRowID) > 0 {
		snap.pendingRowID = make(map[int64]struct{}, len(data.pendingRowID))
		for rowid := range data.pendingRowID {
			snap.pendingRowID[rowid] = struct{}{}
		}
	}
	snap.pendingLast = data.pendingLast
	snap.pendingAsc = data.pendingAsc
	snap.baseRows = data.baseRows
	snap.deferRuntime = data.deferRuntime
	if len(data.lazyRecords) > 0 {
		snap.lazyRecords = append([]pager.Record(nil), data.lazyRecords...)
	}
	snap.lazyPath = data.lazyPath
	snap.lazyPageSize = data.lazyPageSize
	snap.lazyCount = data.lazyCount
	r.tables[name] = snap
}

func (r *simpleDirectRollback) recordRow(table string, data *tableData, pos int, columnIndex int, columnName string, oldValue any) {
	if r == nil || data == nil || pos < 0 || pos >= data.Rows.Len() {
		return
	}
	table = catalog.Normalize(table)
	r.snapshotTable(table)
	row := data.Rows.At(pos)
	r.changes = append(r.changes, rowRollback{
		table:       table,
		pos:         pos,
		row:         row,
		columnIndex: columnIndex,
		columnName:  columnName,
		oldValue:    oldValue,
	})
}

func (r *simpleDirectRollback) restore() {
	if r == nil || r.state == nil {
		return
	}
	r.state.NextTx = r.nextTx
	changed := make(map[string]bool, len(r.changes))
	for _, c := range r.changes {
		changed[c.table] = true
	}
	for name, snap := range r.tables {
		tbl := r.state.Catalog.Tables[name]
		if tbl != nil {
			tbl.NextRowID = snap.nextRowID
		}
		if !snap.exists {
			delete(r.state.Tables, name)
			continue
		}
		data := r.state.Tables[name]
		if data == nil {
			data = &tableData{}
			r.state.Tables[name] = data
		}
		if !changed[name] && data.Rows.Len() == snap.rowsLen && len(data.Pending) == snap.pendingLen {
			// Declined before touching this table: its rows and runtime
			// structures are as they were, so leave them alone.
			continue
		}
		if data.Rows.Len() > snap.rowsLen {
			data.Rows.Truncate(snap.rowsLen)
		}
		if len(data.Pending) > snap.pendingLen {
			data.Pending = data.Pending[:snap.pendingLen]
		} else {
			data.Pending = nil
		}
		data.pendingRowID = snap.pendingRowID
		data.pendingLast = snap.pendingLast
		data.pendingAsc = snap.pendingAsc
		data.baseRows = snap.baseRows
		data.deferRuntime = snap.deferRuntime
		data.lazyRecords = snap.lazyRecords
		data.lazyPath = snap.lazyPath
		data.lazyPageSize = snap.lazyPageSize
		data.lazyCount = snap.lazyCount
		data.rowids = nil
		data.indexes = nil
		data.deferRuntime = true
	}
	for i := len(r.changes) - 1; i >= 0; i-- {
		change := r.changes[i]
		data := r.state.Tables[change.table]
		if data == nil || change.pos < 0 || change.pos >= data.Rows.Len() {
			continue
		}
		if change.columnIndex >= 0 {
			row := data.Rows.Ref(change.pos)
			if change.columnIndex < len(row.Pos) {
				row.Pos[change.columnIndex] = change.oldValue
			}
			if row.Values != nil {
				row.Values[change.columnName] = change.oldValue
			}
		} else {
			data.Rows.Set(change.pos, change.row)
		}
		data.rowids = nil
		data.indexes = nil
		data.deferRuntime = true
	}
}

// changedRowIDs returns the rowids this statement changed in table:
// recorded row mutations plus appended Rows/Pending entries. The result
// is a slice (duplicates possible when a row was mutated repeatedly;
// consumers treat it as a set) capped just past commitLogRowCap, where
// conflict detection falls back to whole-table anyway.
func (r *simpleDirectRollback) changedRowIDs(state *persistedState, table string) []int64 {
	name := catalog.Normalize(table)
	var ids []int64
	add := func(id int64) bool {
		ids = append(ids, id)
		return len(ids) <= commitLogRowCap
	}
	for _, change := range r.changes {
		if change.table == name && !add(change.row.RowID) {
			return ids
		}
	}
	data := state.Tables[name]
	snap, ok := r.tables[name]
	if data == nil || !ok {
		if ids == nil {
			ids = []int64{} // empty, not whole-table (nil)
		}
		return ids
	}
	if snap.exists {
		for i := min(snap.rowsLen, data.Rows.Len()); i < data.Rows.Len(); i++ {
			if !add(data.Rows.Ref(i).RowID) {
				return ids
			}
		}
		for _, row := range data.Pending[min(snap.pendingLen, len(data.Pending)):] {
			if !add(row.RowID) {
				return ids
			}
		}
	} else {
		for _, row := range data.Rows.All() {
			if !add(row.RowID) {
				return ids
			}
		}
		for _, row := range data.Pending {
			if !add(row.RowID) {
				return ids
			}
		}
	}
	if ids == nil {
		ids = []int64{} // empty, not whole-table (nil)
	}
	return ids
}

func (r *simpleDirectRollback) release() {
	if r == nil {
		return
	}
	r.state = nil
	r.changes = r.changes[:0]
	for k := range r.tables {
		delete(r.tables, k)
	}
	rollbackPool.Put(r)
}

func (d *DB) appendLogical(txid uint64, query string, args []any) error {
	return d.appendLogicalState(txid, nil, &d.state, query, args)
}

func (d *DB) appendLogicalDelta(txid uint64, before *persistedState, query string, args []any) error {
	return d.appendLogicalState(txid, before, &d.state, query, args)
}

func (d *DB) appendWALRecord(rec wal.Record) error {
	return d.appendWALRecordSync(rec, d.walSyncEnabled())
}

// appendWALRecordSync appends with an explicit fsync choice. Callers that
// batch several records whose durability is covered by a later fsync of
// the same file (checkpoint page records, synced by WAL rotation) pass
// false; commit records always use walSyncEnabled so synchronous=FULL
// keeps its per-commit fsync.
func (d *DB) appendWALRecordSync(rec wal.Record, sync bool) error {
	n, err := d.wal.AppendSized(rec, sync)
	d.walSize += n
	return err
}

// markTableDirty records that a table needs rewriting at next checkpoint.
func (d *DB) markTableDirty(name string) {
	if d.dirtyTables == nil {
		return
	}
	d.dirtyTables[catalog.Normalize(name)] = true
}

func (d *DB) markAllDirty() { d.dirtyTables = nil }

// applyWriteSetLocked folds a commit write set into checkpoint dirty
// tracking: known rowids accumulate for segment checkpointing, a nil set
// marks the table for full rewrite.
func (d *DB) applyWriteSetLocked(tables map[string]map[int64]bool) {
	for name, ids := range tables {
		name = catalog.Normalize(name)
		d.markTableDirty(name)
		if ids == nil {
			if d.dirtyFull == nil {
				d.dirtyFull = make(map[string]bool)
			}
			d.dirtyFull[name] = true
			continue
		}
		if d.dirtyFull[name] {
			continue
		}
		if d.dirtyRows == nil {
			d.dirtyRows = make(map[string][]int64)
		}
		set := d.dirtyRows[name]
		for id := range ids {
			set = append(set, id)
		}
		d.dirtyRows[name] = set
		if len(set) > dirtyRowCap {
			if d.dirtyFull == nil {
				d.dirtyFull = make(map[string]bool)
			}
			d.dirtyFull[name] = true
			delete(d.dirtyRows, name)
		}
	}
}

// commitLogRowCap bounds the rowids a retained commit-log entry lists per
// table. A bulk commit past it is logged as "whole table changed" (nil), which
// conflict detection treats conservatively, instead of pinning a set the size
// of the load in memory for the next 512 commits.
const commitLogRowCap = 4096

// dirtyRowCap bounds the rowids tracked per table between checkpoints; past it
// the table is rewritten whole at the next checkpoint.
const dirtyRowCap = 1 << 18

func (d *DB) appendCommitLogLocked(ws commitWriteSet) {
	if len(ws.rowIDs) > commitLogRowCap {
		ws.rowIDs = nil // whole table, conservatively
	}
	for name, ids := range ws.tables {
		if len(ids) > commitLogRowCap {
			compact := make(map[string]map[int64]bool, len(ws.tables))
			for n, set := range ws.tables {
				if len(set) > commitLogRowCap {
					set = nil
				}
				compact[n] = set
			}
			ws.tables = compact
			_ = name
			break
		}
	}
	d.commitLog = append(d.commitLog, ws)
	if len(d.commitLog) > 1024 {
		d.commitLog = append([]commitWriteSet(nil), d.commitLog[len(d.commitLog)-512:]...)
	}
}

// recordCommitLocked remembers a commit's write set for conflict detection
// and emits CDC events. When the WAL encoder or fast path stashed the
// write set for this txid, no state diff is needed; otherwise it diffs
// against before (which may be nil).
func (d *DB) recordCommitLocked(txid uint64, before *persistedState) {
	d.state.conn = &d.counters
	if d.lastWriteSetTx == txid && d.lastWriteSet != nil {
		tables := d.lastWriteSet
		d.lastWriteSet, d.lastWriteSetTx = nil, 0
		d.applyWriteSetLocked(tables)
		d.appendCommitLogLocked(commitWriteSet{txid: txid, tables: tables})
		if before != nil {
			d.emitChanges(*before, d.state, txid)
		}
		return
	}
	ws := commitWriteSet{txid: txid, tables: make(map[string]map[int64]bool)}
	if before != nil {
		for name, afterData := range d.state.Tables {
			beforeData := before.Tables[name]
			upserts, deletes := diffRowStores(storeOf(beforeData), storeOf(afterData))
			if len(upserts) > 0 || len(deletes) > 0 {
				changed := make(map[int64]bool, len(upserts)+len(deletes))
				for _, r := range upserts {
					changed[r.RowID] = true
				}
				for _, id := range deletes {
					changed[id] = true
				}
				ws.tables[name] = changed
			}
		}
		for name := range before.Tables {
			if _, ok := d.state.Tables[name]; !ok {
				ws.tables[name] = nil
			}
		}
		d.emitChanges(*before, d.state, txid)
	}
	d.applyWriteSetLocked(ws.tables)
	d.appendCommitLogLocked(ws)
}

// recordCommitTableLocked is recordCommitLocked for the fast simple-plan
// path, with the exact changed rowids when known (ids nil = whole table).
func (d *DB) recordCommitTableLocked(txid uint64, table string, ids []int64) {
	name := catalog.Normalize(table)
	d.applyWriteSetSliceLocked(name, ids)
	d.appendCommitLogLocked(commitWriteSet{txid: txid, table: name, rowIDs: ids})
}

// applyWriteSetSliceLocked is applyWriteSetLocked for one table's rowid
// slice (nil = whole table).
func (d *DB) applyWriteSetSliceLocked(name string, ids []int64) {
	d.markTableDirty(name)
	if ids == nil {
		if d.dirtyFull == nil {
			d.dirtyFull = make(map[string]bool)
		}
		d.dirtyFull[name] = true
		return
	}
	if d.dirtyFull[name] || len(ids) == 0 {
		return
	}
	if d.dirtyRows == nil {
		d.dirtyRows = make(map[string][]int64)
	}
	set := append(d.dirtyRows[name], ids...)
	if len(set) > dirtyRowCap {
		if d.dirtyFull == nil {
			d.dirtyFull = make(map[string]bool)
		}
		d.dirtyFull[name] = true
		delete(d.dirtyRows, name)
		return
	}
	d.dirtyRows[name] = set
}

// checkWriteConflicts implements first-committer-wins snapshot isolation.
//
// A transaction works on a snapshot. If other transactions committed since it
// began, it may still commit as long as they touched different rows; but if one
// of them changed or deleted a row this transaction also changed or deleted, the
// transaction's decision was based on data that is no longer true (a "take 3
// units if at least 3 are left" that read 5 when another buyer has since taken
// 4) and committing it would silently overwrite the other change. That is
// ErrConflict, and the caller retries on fresh data.
//
// A newly inserted row conflicts only when another commit used the same rowid.
// That is what happens when both took the next automatic id from the same
// snapshot, and it matters: committing replays the transaction's statements on
// the latest state, which would renumber the row, while any row the transaction
// wrote that refers to the generated id (an order's items) would keep the old
// number and end up pointing at someone else's order. Inserts that do not
// collide, including ones that name their own ids, never conflict.
func (d *DB) checkWriteConflicts(tx *Tx) error {
	if d.applied == tx.baseApplied {
		return nil
	}
	if tx.writes.Pragmas.SchemaVer != d.state.Pragmas.SchemaVer {
		return ErrConflict
	}
	// Serializable: a transaction that writes commits only if it is still the
	// next one in line, i.e. nothing else committed since it began. Anything it
	// read is then still true, which rules out write skew (two transactions each
	// checking a rule on rows the other changes). It is stricter than needed (a
	// commit to an unrelated table also conflicts) but never wrong.
	if tx.tx != nil && tx.tx.Isolation == txn.SerializableIsolation {
		return ErrConflict
	}
	mine := writtenRows(tx.base, tx.writes)
	if len(mine) == 0 {
		return nil
	}
	theirs := d.rowsChangedSince(tx)
	for table, rows := range mine {
		other, touched := theirs[table]
		if !touched {
			continue
		}
		if other == nil { // the whole table changed (dropped, rewritten)
			return ErrConflict
		}
		for id := range rows {
			if other[id] {
				return ErrConflict
			}
		}
	}
	return nil
}

// trackWrites starts, or stops and discards, the recording of written rows.
func (s *persistedState) trackWrites(on bool) {
	for _, data := range s.Tables {
		if data != nil {
			data.Rows.track, data.Rows.written = on, nil
		}
	}
}

// writtenRows is changedRows plus the rows written without changing.
func writtenRows(base, after persistedState) map[string]map[int64]bool {
	out := changedRows(base, after)
	for name, data := range after.Tables {
		if data == nil || len(data.Rows.written) == 0 {
			continue
		}
		if out == nil {
			out = map[string]map[int64]bool{}
		}
		if out[name] == nil {
			out[name] = make(map[int64]bool, len(data.Rows.written))
		}
		for _, id := range data.Rows.written {
			out[name][id] = true
		}
	}
	return out
}

// writesOutside reports whether s wrote an existing row not listed in allowed.
func writesOutside(s persistedState, allowed map[string]map[int64]bool) bool {
	for name, data := range s.Tables {
		if data == nil {
			continue
		}
		for _, id := range data.Rows.written {
			if !allowed[name][id] {
				return true
			}
		}
	}
	return false
}

// changedRows returns, per table, the rowids that after changed relative to
// base: rows that existed and were modified or deleted, and rows that are new.
func changedRows(base, after persistedState) map[string]map[int64]bool {
	var out map[string]map[int64]bool
	for name, afterData := range after.Tables {
		baseData := base.Tables[name]
		if baseData == nil || afterData == nil {
			continue
		}
		upserts, deletes := diffTableData(baseData, afterData)
		if len(upserts) == 0 && len(deletes) == 0 {
			continue
		}
		changed := make(map[int64]bool, len(upserts)+len(deletes))
		for _, id := range deletes {
			changed[id] = true
		}
		for _, r := range upserts {
			changed[r.RowID] = true
		}
		if len(changed) > 0 {
			if out == nil {
				out = map[string]map[int64]bool{}
			}
			out[name] = changed
		}
	}
	return out
}

// rowsChangedSince returns, per table, the rowids changed by commits made after
// tx began. It reads the commit log when that covers every intervening commit
// and otherwise compares the current state with the transaction's snapshot.
func (d *DB) rowsChangedSince(tx *Tx) map[string]map[int64]bool {
	want := d.applied - tx.baseApplied
	covered := uint64(0)
	out := map[string]map[int64]bool{}
	for _, ws := range d.commitLog {
		if ws.txid <= tx.baseApplied || ws.txid > d.applied {
			continue
		}
		covered++
		if ws.table != "" {
			if ws.rowIDs == nil {
				out[ws.table] = nil
			} else if cur, seen := out[ws.table]; !seen || cur != nil {
				if out[ws.table] == nil {
					out[ws.table] = map[int64]bool{}
				}
				for _, id := range ws.rowIDs {
					out[ws.table][id] = true
				}
			}
		}
		for table, rows := range ws.tables {
			if rows == nil {
				out[table] = nil
				continue
			}
			if cur, seen := out[table]; seen && cur == nil {
				continue
			}
			if out[table] == nil {
				out[table] = map[int64]bool{}
			}
			for id := range rows {
				out[table][id] = true
			}
		}
	}
	if covered == want {
		return out
	}
	// The log is bounded and does not record every kind of commit: compare.
	out = map[string]map[int64]bool{}
	for name, cur := range d.state.Tables {
		baseData := tx.base.Tables[name]
		if cur == nil {
			continue
		}
		if baseData == nil {
			out[name] = nil
			continue
		}
		upserts, deletes := diffTableData(baseData, cur)
		if len(upserts)+len(deletes) == 0 {
			continue
		}
		set := make(map[int64]bool, len(upserts)+len(deletes))
		for _, r := range upserts {
			set[r.RowID] = true
		}
		for _, id := range deletes {
			set[id] = true
		}
		out[name] = set
	}
	return out
}

// syncOff reports synchronous=OFF: no fsync anywhere, including
// checkpoint segment/marker writes.
func (d *DB) syncOff() bool {
	if d.opts.SyncPolicy == SyncOff {
		return true
	}
	level := strings.ToUpper(strings.TrimSpace(d.state.Pragmas.Synchronous))
	return level == "OFF" || level == "0"
}

func (d *DB) walSyncEnabled() bool {
	level := strings.ToUpper(strings.TrimSpace(d.state.Pragmas.Synchronous))
	if level == "" {
		level = strings.ToUpper(strings.TrimSpace(d.opts.Synchronous))
	}
	switch level {
	case "OFF", "0", "NORMAL", "1":
		return false
	case "FULL", "2", "EXTRA", "3":
		return true
	default:
		return d.opts.SyncPolicy == SyncFull
	}
}

func (d *DB) appendLogicalState(txid uint64, before, state *persistedState, query string, args []any) error {
	if plan, ok := simplePlan(query); ok {
		return d.appendLogicalPlan(txid, before, state, plan, args)
	}
	if before != nil {
		data, changes, err := encodeDeltaWALChanges(before, state)
		if err != nil {
			return err
		}
		d.lastWriteSet, d.lastWriteSetTx = changes, txid
		return d.appendWALRecord(wal.Record{Type: wal.RecordCommit, TxID: txid, Data: data})
	}
	data, err := encodeStateWAL(state)
	if err != nil {
		return err
	}
	return d.appendWALRecord(wal.Record{Type: wal.RecordCommit, TxID: txid, Data: data})
}

func (d *DB) appendLogicalPlan(txid uint64, before, state *persistedState, plan simpleDMLPlan, args []any) error {
	if bp, ok := encodeSimpleWALPlan(plan, args); ok {
		err := d.appendWALRecord(wal.Record{Type: wal.RecordCommit, TxID: txid, Data: *bp})
		releaseWALBuf(bp)
		return err
	}
	if before != nil {
		data, changes, err := encodeDeltaWALChanges(before, state)
		if err != nil {
			return err
		}
		d.lastWriteSet, d.lastWriteSetTx = changes, txid
		return d.appendWALRecord(wal.Record{Type: wal.RecordCommit, TxID: txid, Data: data})
	}
	data, err := encodeStateWAL(state)
	if err != nil {
		return err
	}
	return d.appendWALRecord(wal.Record{Type: wal.RecordCommit, TxID: txid, Data: data})
}

func encodeStateWAL(s *persistedState) ([]byte, error) {
	if s == nil {
		return nil, errors.New("missing state")
	}
	s.materializePending()
	out := []byte{stateWALMagic}
	catalogData, err := json.Marshal(s.Catalog)
	if err != nil {
		return nil, err
	}
	out = appendBytes32(out, catalogData)
	out = binary.LittleEndian.AppendUint64(out, s.NextTx)
	pragmaData, err := json.Marshal(s.Pragmas)
	if err != nil {
		return nil, err
	}
	out = appendBytes32(out, pragmaData)
	tableNames := make([]string, 0, len(s.Tables))
	for name, data := range s.Tables {
		if data != nil && s.Catalog.Tables[name] != nil {
			tableNames = append(tableNames, name)
		}
	}
	if uint64(len(tableNames)) > uint64(math.MaxUint32) {
		return nil, errors.New("too many tables for state WAL")
	}
	out = binary.LittleEndian.AppendUint32(out, uint32(len(tableNames)))
	for _, name := range tableNames {
		data := s.Tables[name]
		table := s.Catalog.Tables[name]
		if err := data.materializeLazy(table); err != nil {
			return nil, err
		}
		var ok bool
		out, ok = appendString16OK(out, name)
		if !ok {
			return nil, errors.New("table name too long for state WAL")
		}
		if uint64(data.Rows.Len()) > uint64(math.MaxUint32) {
			return nil, errors.New("too many rows for state WAL")
		}
		out = binary.LittleEndian.AppendUint32(out, uint32(data.Rows.Len()))
		for _, row := range data.Rows.All() {
			rowData, err := encodeRowVersion(table, row)
			if err != nil {
				return nil, err
			}
			out = appendBytes32(out, rowData)
		}
	}
	return out, nil
}

func decodeStateWAL(data []byte) (persistedState, bool, error) {
	if len(data) == 0 || data[0] != stateWALMagic {
		return persistedState{}, false, nil
	}
	data = data[1:]
	var catalogData []byte
	var err error
	catalogData, data, err = readBytes32(data)
	if err != nil {
		return persistedState{}, true, err
	}
	state := newState()
	if err := json.Unmarshal(catalogData, &state.Catalog); err != nil {
		return persistedState{}, true, err
	}
	if len(data) < 8 {
		return persistedState{}, true, errors.New("truncated state WAL next tx")
	}
	state.NextTx = binary.LittleEndian.Uint64(data[:8])
	data = data[8:]
	var pragmaData []byte
	pragmaData, data, err = readBytes32(data)
	if err != nil {
		return persistedState{}, true, err
	}
	if err := json.Unmarshal(pragmaData, &state.Pragmas); err != nil {
		return persistedState{}, true, err
	}
	if len(data) < 4 {
		return persistedState{}, true, errors.New("truncated state WAL table count")
	}
	n := int(binary.LittleEndian.Uint32(data[:4]))
	data = data[4:]
	state.Tables = make(map[string]*tableData, n)
	for i := 0; i < n; i++ {
		name, rest, err := readString16(data)
		if err != nil {
			return persistedState{}, true, err
		}
		data = rest
		if len(data) < 4 {
			return persistedState{}, true, errors.New("truncated state WAL row count")
		}
		rows := int(binary.LittleEndian.Uint32(data[:4]))
		data = data[4:]
		table := state.Catalog.Tables[name]
		if table == nil {
			return persistedState{}, true, fmt.Errorf("state WAL references unknown table: %s", name)
		}
		td := &tableData{}
		for j := 0; j < rows; j++ {
			var rowData []byte
			rowData, data, err = readBytes32(data)
			if err != nil {
				return persistedState{}, true, err
			}
			row, err := decodeRowVersionLazy(table, rowData)
			if err != nil {
				return persistedState{}, true, err
			}
			td.Rows.Append(row)
		}
		state.Tables[name] = td
	}
	if len(data) != 0 {
		return persistedState{}, true, errors.New("trailing state WAL bytes")
	}
	return state, true, nil
}

var walBufPool = sync.Pool{
	New: func() interface{} {
		b := make([]byte, 0, 128)
		return &b
	},
}

func encodeSimpleWAL(query string, args []any) ([]byte, bool) {
	plan, ok := simplePlan(query)
	if !ok || plan.params != len(args) || len(args) > math.MaxUint16 {
		return nil, false
	}
	bp, ok := encodeSimpleWALPlan(plan, args)
	if !ok {
		return nil, false
	}
	defer releaseWALBuf(bp)
	return append([]byte(nil), (*bp)...), true
}

// encodeSimpleWALPlan encodes into a pooled buffer and returns the pool
// entry itself: returning the slice and later pooling &slice made the
// caller's local escape to the heap on every commit.
func encodeSimpleWALPlan(plan simpleDMLPlan, args []any) (*[]byte, bool) {
	bp := walBufPool.Get().(*[]byte)
	*bp = (*bp)[:0]
	data, ok := appendSimpleWALPlan(*bp, plan, args)
	if !ok {
		walBufPool.Put(bp)
		return nil, false
	}
	// append may have grown the backing array. Keep the actual encoded slice
	// attached to its pool entry so releaseWALBuf can recycle it.
	*bp = data
	return bp, true
}

func releaseWALBuf(data *[]byte) {
	if data == nil {
		return
	}
	if cap(*data) <= 64<<10 {
		*data = (*data)[:0]
		walBufPool.Put(data)
	}
}

func appendSimpleWALPlan(data []byte, plan simpleDMLPlan, args []any) ([]byte, bool) {
	data = append(data, simpleWALMagic, plan.kind)
	var ok bool
	data, ok = appendString16OK(data, plan.table)
	if !ok {
		return nil, false
	}
	if plan.kind == 'd' {
		data, ok = appendString16OK(data, plan.where)
		if !ok {
			return nil, false
		}
	}
	if plan.kind == 'u' || plan.kind == 'S' {
		data, ok = appendString16OK(data, plan.col)
		if !ok {
			return nil, false
		}
		data, ok = appendString16OK(data, plan.where)
		if !ok {
			return nil, false
		}
		data = binary.LittleEndian.AppendUint64(data, uint64(plan.inc))
	}
	data = binary.LittleEndian.AppendUint16(data, uint16(len(args)))
	for _, arg := range args {
		var ok bool
		data, ok = appendWALValue(data, arg)
		if !ok {
			return nil, false
		}
	}
	return data, true
}

func decodeSimpleWALRecord(data []byte) (simpleWALRecord, bool, error) {
	if len(data) < 2 || data[0] != simpleWALMagic {
		return simpleWALRecord{}, false, nil
	}
	kind := data[1]
	rest := data[2:]
	table, rest, err := readString16(rest)
	if err != nil {
		return simpleWALRecord{}, true, err
	}
	plan := simpleDMLPlan{kind: kind, table: table}
	switch kind {
	case 'i':
	case 'd':
		plan.where, rest, err = readString16(rest)
		if err != nil {
			return simpleWALRecord{}, true, err
		}
	case 'u', 'S':
		plan.col, rest, err = readString16(rest)
		if err != nil {
			return simpleWALRecord{}, true, err
		}
		plan.where, rest, err = readString16(rest)
		if err != nil {
			return simpleWALRecord{}, true, err
		}
		if len(rest) < 8 {
			return simpleWALRecord{}, true, errors.New("truncated simple WAL update increment")
		}
		plan.inc = int64(binary.LittleEndian.Uint64(rest[:8]))
		rest = rest[8:]
	default:
		return simpleWALRecord{}, true, errors.New("unknown simple WAL record")
	}
	if len(rest) < 2 {
		return simpleWALRecord{}, true, errors.New("truncated simple WAL argument count")
	}
	n := int(binary.LittleEndian.Uint16(rest[:2]))
	rest = rest[2:]
	args := make([]any, 0, n)
	for i := 0; i < n; i++ {
		var v any
		v, rest, err = readWALValue(rest)
		if err != nil {
			return simpleWALRecord{}, true, err
		}
		args = append(args, v)
	}
	if len(rest) != 0 {
		return simpleWALRecord{}, true, errors.New("trailing simple WAL bytes")
	}
	plan.params = len(args)
	return simpleWALRecord{plan: plan, args: args}, true, nil
}

func applySimpleWALRecord(s *persistedState, rec simpleWALRecord) error {
	var (
		res  Result
		fast bool
		err  error
	)
	switch rec.plan.kind {
	case 'i':
		res, fast, err = fastInsertValues(s, rec.plan.table, rec.args)
	case 'u':
		s.ensureRuntime()
		res, fast, err = fastIncrementUpdate(s, simpleIncrementUpdate{
			table: rec.plan.table,
			col:   rec.plan.col,
			where: rec.plan.where,
			inc:   rec.plan.inc,
		}, rec.args, nil)
	case 'S':
		s.ensureRuntime()
		res, fast, err = fastIncrementUpdate(s, simpleIncrementUpdate{
			table: rec.plan.table,
			col:   rec.plan.col,
			where: rec.plan.where,
			set:   true,
		}, rec.args, nil)
	case 'd':
		s.ensureRuntime()
		res, fast, err = fastDeleteWhere(s, rec.plan.table, rec.plan.where, rec.args, nil)
	default:
		return errors.New("unknown simple WAL mutation")
	}
	_ = res
	if err != nil {
		return err
	}
	if !fast {
		if rec.plan.kind == 'S' {
			query := fmt.Sprintf("UPDATE %s SET %s = ? WHERE %s = ?",
				quoteWALIdentifier(rec.plan.table), quoteWALIdentifier(rec.plan.col), quoteWALIdentifier(rec.plan.where))
			if _, err := execute(context.Background(), s, query, rec.args...); err != nil {
				return fmt.Errorf("replay update for %s: %w", rec.plan.table, err)
			}
			return nil
		}
		if rec.plan.kind == 'u' {
			if table, ok := s.Catalog.Table(rec.plan.table); ok && integerPrimaryKeyColumn(table) == rec.plan.where {
				query := fmt.Sprintf("UPDATE %s SET %s = %s + %d WHERE %s = ?",
					quoteWALIdentifier(rec.plan.table), quoteWALIdentifier(rec.plan.col),
					quoteWALIdentifier(rec.plan.col), rec.plan.inc, quoteWALIdentifier(rec.plan.where))
				if _, err := execute(context.Background(), s, query, rec.args...); err != nil {
					return fmt.Errorf("replay primary-key update for %s: %w", rec.plan.table, err)
				}
				return nil
			}
		}
		return fmt.Errorf("could not replay simple WAL mutation (kind %q, table %q, %d arguments)", rec.plan.kind, rec.plan.table, len(rec.args))
	}
	return nil
}

func quoteWALIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func appendBytes32(dst []byte, data []byte) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(data)))
	return append(dst, data...)
}

func readBytes32(data []byte) ([]byte, []byte, error) {
	if len(data) < 4 {
		return nil, nil, errors.New("truncated length-prefixed payload")
	}
	n := int(binary.LittleEndian.Uint32(data[:4]))
	data = data[4:]
	if len(data) < n {
		return nil, nil, errors.New("truncated length-prefixed payload bytes")
	}
	return data[:n], data[n:], nil
}

func appendString16OK(dst []byte, s string) ([]byte, bool) {
	if len(s) > math.MaxUint16 {
		return nil, false
	}
	dst = binary.LittleEndian.AppendUint16(dst, uint16(len(s)))
	return append(dst, s...), true
}

func readString16(data []byte) (string, []byte, error) {
	if len(data) < 2 {
		return "", nil, errors.New("truncated simple WAL string")
	}
	n := int(binary.LittleEndian.Uint16(data[:2]))
	data = data[2:]
	if len(data) < n {
		return "", nil, errors.New("truncated simple WAL string payload")
	}
	return string(data[:n]), data[n:], nil
}

func appendWALValue(dst []byte, v any) ([]byte, bool) {
	switch x := v.(type) {
	case nil:
		return append(dst, 0), true
	case int:
		dst = append(dst, 1)
		return binary.LittleEndian.AppendUint64(dst, uint64(int64(x))), true
	case int64:
		dst = append(dst, 1)
		return binary.LittleEndian.AppendUint64(dst, uint64(x)), true
	case float64:
		dst = append(dst, 2)
		return binary.LittleEndian.AppendUint64(dst, math.Float64bits(x)), true
	case string:
		if uint64(len(x)) > uint64(math.MaxUint32) {
			return nil, false
		}
		dst = append(dst, 3)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(x)))
		return append(dst, x...), true
	case []byte:
		if x == nil {
			return append(dst, 0), true
		}
		if uint64(len(x)) > uint64(math.MaxUint32) {
			return nil, false
		}
		dst = append(dst, 4)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(x)))
		return append(dst, x...), true
	case bool:
		dst = append(dst, 5)
		if x {
			return append(dst, 1), true
		}
		return append(dst, 0), true
	default:
		return nil, false
	}
}

func encodeTxWAL(tx *Tx, before *persistedState) ([]byte, map[string]map[int64]bool, error) {
	if len(tx.ops) == 0 && len(tx.pendingInserts) > 0 {
		if data, ok := encodePendingInsertTransactionWAL(tx); ok {
			return data, pendingWriteSet(tx), nil
		}
	}
	tx.flushPendingInsertLogs()
	if data, ok := encodeSimpleTransactionWAL(tx.ops); ok {
		return data, nil, nil
	}
	if before != nil {
		return encodeDeltaWALChanges(before, &tx.writes)
	}
	data, err := encodeStateWAL(&tx.writes)
	return data, nil, err
}

// pendingWriteSet is the exact write set of a pending-inserts-only tx.
func pendingWriteSet(tx *Tx) map[string]map[int64]bool {
	ws := make(map[string]map[int64]bool)
	for name, data := range tx.writes.Tables {
		if data == nil || len(data.Pending) == 0 {
			continue
		}
		ids := make(map[int64]bool, len(data.Pending))
		for _, row := range data.Pending {
			ids[row.RowID] = true
		}
		ws[name] = ids
	}
	return ws
}

func encodePendingInsertTransactionWAL(tx *Tx) ([]byte, bool) {
	count := 0
	for _, run := range tx.pendingInserts {
		count += run.count
	}
	if count == 0 || uint64(count) > math.MaxUint32 {
		return nil, false
	}
	if len(tx.pendingInserts) > math.MaxUint16 {
		return nil, false
	}
	// Reserve the encoded size once. Without this pass, a large transaction
	// repeatedly grows and recopies the WAL buffer while holding the writer
	// lock. Values in Pending are already normalized SQLite storage classes.
	capacity := 1 + 4 + 2
	maxInt := int(^uint(0) >> 1)
	addCapacity := func(size int) bool {
		if size < 0 || size > maxInt-capacity {
			return false
		}
		capacity += size
		return true
	}
	for _, run := range tx.pendingInserts {
		if run.table == "" || len(run.table) > math.MaxUint16 || run.count < 0 {
			return nil, false
		}
		table := tx.writes.Catalog.Tables[run.table]
		data := tx.writes.Tables[run.table]
		if table == nil || data == nil || run.index < 0 || run.count <= 0 || run.index+run.count > len(data.Pending) {
			return nil, false
		}
		if !addCapacity(2 + len(run.table) + 2 + 4) {
			return nil, false
		}
		for i := run.index; i < run.index+run.count; i++ {
			values := (&data.Pending[i]).positionedValues()
			if len(values) != len(table.Columns) {
				return nil, false
			}
			for _, value := range values {
				size, ok := walValueSize(value)
				if !ok || !addCapacity(size) {
					return nil, false
				}
			}
		}
	}
	out := make([]byte, 0, capacity)
	out = append(out, txSimpleInsertBatchWALMagic)
	out = binary.LittleEndian.AppendUint32(out, uint32(count))
	out = binary.LittleEndian.AppendUint16(out, uint16(len(tx.pendingInserts)))
	for _, run := range tx.pendingInserts {
		table := tx.writes.Catalog.Tables[run.table]
		data := tx.writes.Tables[run.table]
		if table == nil || data == nil || run.index < 0 || run.count <= 0 || run.index+run.count > len(data.Pending) || len(table.Columns) > math.MaxUint16 {
			return nil, false
		}
		var ok bool
		out, ok = appendString16OK(out, table.Name)
		if !ok {
			return nil, false
		}
		out = binary.LittleEndian.AppendUint16(out, uint16(len(table.Columns)))
		out = binary.LittleEndian.AppendUint32(out, uint32(run.count))
		for i := run.index; i < run.index+run.count; i++ {
			values := (&data.Pending[i]).positionedValues()
			if len(values) != len(table.Columns) {
				return nil, false
			}
			for _, value := range values {
				out, ok = appendWALValue(out, value)
				if !ok {
					return nil, false
				}
			}
		}
	}
	return out, true
}

func walValueSize(value any) (int, bool) {
	switch v := value.(type) {
	case nil:
		return 1, true
	case int, int64, float64:
		return 9, true
	case bool:
		return 2, true
	case string:
		if uint64(len(v)) > math.MaxUint32 {
			return 0, false
		}
		return 5 + len(v), true
	case []byte:
		if v == nil {
			return 1, true
		}
		if uint64(len(v)) > math.MaxUint32 {
			return 0, false
		}
		return 5 + len(v), true
	default:
		return 0, false
	}
}

func encodeSimpleTransactionWAL(ops []logicalRecord) ([]byte, bool) {
	if len(ops) == 0 || uint64(len(ops)) > uint64(math.MaxUint32) {
		return nil, false
	}
	out := []byte{txSimpleWALMagic}
	out = binary.LittleEndian.AppendUint32(out, uint32(len(ops)))
	for _, op := range ops {
		plan, planOK := simplePlan(op.SQL)
		if !planOK || plan.params != len(op.Args) {
			return nil, false
		}
		lengthAt := len(out)
		out = binary.LittleEndian.AppendUint32(out, 0)
		start := len(out)
		var ok bool
		out, ok = appendSimpleWALPlan(out, plan, op.Args)
		if !ok || uint64(len(out)-start) > uint64(math.MaxUint32) {
			return nil, false
		}
		binary.LittleEndian.PutUint32(out[lengthAt:lengthAt+4], uint32(len(out)-start))
	}
	return out, true
}

func decodeSimpleTransactionWAL(data []byte) ([]simpleWALRecord, bool, error) {
	if len(data) > 0 && data[0] == txSimpleInsertBatchWALMagic {
		return decodeSimpleInsertBatchTransactionWAL(data[1:])
	}
	if len(data) == 0 || data[0] != txSimpleWALMagic {
		return nil, false, nil
	}
	data = data[1:]
	if len(data) < 4 {
		return nil, true, errors.New("truncated simple transaction WAL count")
	}
	n64 := uint64(binary.LittleEndian.Uint32(data[:4]))
	data = data[4:]
	if n64 > uint64(len(data))/4 {
		return nil, true, errors.New("invalid simple transaction WAL count")
	}
	n := int(n64)
	records := make([]simpleWALRecord, 0, n)
	for i := 0; i < n; i++ {
		if len(data) < 4 {
			return nil, true, errors.New("truncated simple transaction WAL record length")
		}
		size64 := uint64(binary.LittleEndian.Uint32(data[:4]))
		data = data[4:]
		if size64 > uint64(len(data)) {
			return nil, true, errors.New("truncated simple transaction WAL record")
		}
		size := int(size64)
		rec, ok, err := decodeSimpleWALRecord(data[:size])
		if err != nil {
			return nil, true, err
		}
		if !ok {
			return nil, true, errors.New("invalid simple transaction WAL record")
		}
		records = append(records, rec)
		data = data[size:]
	}
	if len(data) != 0 {
		return nil, true, errors.New("trailing simple transaction WAL bytes")
	}
	return records, true, nil
}

func decodeSimpleInsertBatchTransactionWAL(data []byte) ([]simpleWALRecord, bool, error) {
	if len(data) < 6 {
		return nil, true, errors.New("truncated simple insert batch WAL header")
	}
	total64 := uint64(binary.LittleEndian.Uint32(data[:4]))
	runs64 := uint64(binary.LittleEndian.Uint16(data[4:6]))
	data = data[6:]
	if total64 == 0 || runs64 == 0 || runs64 > total64 || total64 > uint64(len(data)) {
		return nil, true, errors.New("invalid simple insert batch WAL counts")
	}
	total, runs := int(total64), int(runs64)
	records := make([]simpleWALRecord, 0, total)
	for runIndex := 0; runIndex < runs; runIndex++ {
		table, rest, err := readString16(data)
		if err != nil {
			return nil, true, err
		}
		data = rest
		if len(data) < 6 {
			return nil, true, errors.New("truncated simple insert batch WAL run")
		}
		columns := int(binary.LittleEndian.Uint16(data[:2]))
		rows64 := uint64(binary.LittleEndian.Uint32(data[2:6]))
		data = data[6:]
		if columns == 0 || rows64 == 0 || rows64 > uint64(total-len(records)) {
			return nil, true, errors.New("invalid simple insert batch WAL run counts")
		}
		rows := int(rows64)
		plan := simpleDMLPlan{kind: 'i', table: table, params: columns}
		for rowIndex := 0; rowIndex < rows; rowIndex++ {
			args := make([]any, 0, columns)
			for columnIndex := 0; columnIndex < columns; columnIndex++ {
				value, remaining, err := readWALValue(data)
				if err != nil {
					return nil, true, err
				}
				args = append(args, value)
				data = remaining
			}
			records = append(records, simpleWALRecord{plan: plan, args: args})
		}
	}
	if len(records) != total || len(data) != 0 {
		return nil, true, errors.New("invalid simple insert batch WAL payload")
	}
	return records, true, nil
}

func decodeTransactionWAL(data []byte) ([]logicalRecord, bool, error) {
	if len(data) == 0 || data[0] != txWALMagic {
		return nil, false, nil
	}
	var ops []logicalRecord
	if err := json.Unmarshal(data[1:], &ops); err != nil {
		return nil, true, err
	}
	return ops, true, nil
}

func readWALValue(data []byte) (any, []byte, error) {
	if len(data) < 1 {
		return nil, nil, errors.New("truncated simple WAL value")
	}
	typ := data[0]
	data = data[1:]
	switch typ {
	case 0:
		return nil, data, nil
	case 1:
		if len(data) < 8 {
			return nil, nil, errors.New("truncated integer WAL value")
		}
		return int64(binary.LittleEndian.Uint64(data[:8])), data[8:], nil
	case 2:
		if len(data) < 8 {
			return nil, nil, errors.New("truncated real WAL value")
		}
		return math.Float64frombits(binary.LittleEndian.Uint64(data[:8])), data[8:], nil
	case 3:
		if len(data) < 4 {
			return nil, nil, errors.New("truncated text WAL value")
		}
		n := int(binary.LittleEndian.Uint32(data[:4]))
		data = data[4:]
		if len(data) < n {
			return nil, nil, errors.New("truncated text WAL payload")
		}
		return string(data[:n]), data[n:], nil
	case 4:
		if len(data) < 4 {
			return nil, nil, errors.New("truncated blob WAL value")
		}
		n := int(binary.LittleEndian.Uint32(data[:4]))
		data = data[4:]
		if len(data) < n {
			return nil, nil, errors.New("truncated blob WAL payload")
		}
		v := cloneSQLiteBlob(data[:n])
		return v, data[n:], nil
	case 5:
		if len(data) < 1 {
			return nil, nil, errors.New("truncated bool WAL value")
		}
		return data[0] != 0, data[1:], nil
	default:
		return nil, nil, errors.New("unknown simple WAL value type")
	}
}

func stripStrictOnly(query string) string {
	q, _ := stripSQLiteStrict(query)
	return q
}

func walHasRecords(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.Size() >= 21
}

func writeFileSynced(path string, data []byte, perm os.FileMode) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, perm)
	if err != nil {
		return err
	}
	if n, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	} else if n != len(data) {
		_ = f.Close()
		return io.ErrShortWrite
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func syncDir(path string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func (d *DB) Query(ctx context.Context, query string, args ...any) (*Rows, error) {
	if err := d.guardPolicies(ctx, query); err != nil {
		return nil, err
	}
	if stmts, err := d.scriptOf(query); err != nil {
		return nil, err
	} else if stmts != nil {
		return runScriptQuery(ctx, d, stmts, args)
	}
	start := time.Now()
	kind, err := d.guardStatement(query, args)
	if err != nil {
		d.audit(kind, query, 0, err, start)
		return nil, err
	}
	ctx, cancel := d.withQueryTimeout(ctx)
	defer cancel()
	if isReturningWrite(query) {
		// INSERT/UPDATE/DELETE ... RETURNING through Query: run the write
		// through the normal commit path and hand back captured rows.
		// Capture lives in a shared state slot, so serialize the whole
		// capture+exec+read; concurrent RETURNING writes must not
		// hand each other's rows to the wrong caller.
		d.returningMu.Lock()
		defer d.returningMu.Unlock()
		d.mu.Lock()
		d.state.returning = &returningCapture{}
		capture := d.state.returning
		d.mu.Unlock()
		if _, err := d.execGuarded(ctx, query, args...); err != nil {
			d.audit(kind, query, 0, err, start)
			return nil, err
		}
		rows := isql.NewRows(capture.cols, capture.rows)
		d.audit(kind, query, int64(len(capture.rows)), nil, start)
		return rows, nil
	}
	if rows, handled, err := d.queryMaintenancePragma(ctx, query); handled {
		d.audit(kind, query, 0, err, start)
		return rows, err
	}
	rows, err := d.queryGuarded(ctx, query, args...)
	if err == nil {
		rows, err = d.enforceResultLimit(rows)
	}
	d.audit(kind, query, 0, err, start)
	return rows, err
}

// queryMaintenancePragma answers integrity/wal pragmas from live engine
// state instead of the executor's shallow implementations.
func (d *DB) queryMaintenancePragma(ctx context.Context, query string) (*Rows, bool, error) {
	trimmed := strings.TrimSpace(query)
	if len(trimmed) < 6 || !strings.EqualFold(trimmed[:6], "pragma") {
		return nil, false, nil
	}
	q := strings.TrimSpace(strings.TrimSuffix(trimmed, ";"))
	switch {
	case strings.EqualFold(q, "pragma integrity_check"), strings.EqualFold(q, "pragma quick_check"):
		problems, err := d.IntegrityCheck(ctx, strings.EqualFold(q, "pragma quick_check"))
		if err != nil {
			return nil, true, err
		}
		if len(problems) == 0 {
			return isql.NewRows([]string{"integrity_check"}, [][]any{{"ok"}}), true, nil
		}
		out := make([][]any, len(problems))
		for i, p := range problems {
			out[i] = []any{p}
		}
		return isql.NewRows([]string{"integrity_check"}, out), true, nil
	case strings.EqualFold(q, "pragma foreign_key_check"):
		d.mu.RLock()
		problems, err := d.foreignKeyCheckLocked()
		d.mu.RUnlock()
		if err != nil {
			return nil, true, err
		}
		out := make([][]any, len(problems))
		for i, p := range problems {
			out[i] = []any{p}
		}
		return isql.NewRows([]string{"foreign_key_check"}, out), true, nil
	case strings.EqualFold(q, "pragma wal_checkpoint"), strings.EqualFold(q, "pragma wal_checkpoint(truncate)"), strings.EqualFold(q, "pragma wal_checkpoint(full)"), strings.EqualFold(q, "pragma wal_checkpoint(passive)"), strings.EqualFold(q, "pragma wal_checkpoint(restart)"):
		txid, err := d.WALCheckpoint(ctx)
		if err != nil {
			return nil, true, err
		}
		return isql.NewRows([]string{"busy", "log", "checkpointed"}, [][]any{{int64(0), int64(txid), int64(txid)}}), true, nil
	case strings.EqualFold(q, "pragma optimize"):
		if err := d.Analyze(ctx); err != nil {
			return nil, true, err
		}
		return isql.NewRows([]string{"optimize"}, nil), true, nil
	case strings.EqualFold(q, "pragma shrink_memory"):
		d.plans.mu.Lock()
		d.plans.m = nil
		d.plans.mu.Unlock()
		return isql.NewRows([]string{"shrink_memory"}, nil), true, nil
	}
	return nil, false, nil
}

func (d *DB) queryGuarded(ctx context.Context, query string, args ...any) (*Rows, error) {
	defer d.memSafepoint()
	if d.hasAttached.Load() {
		if stmt, release, err := parseOneUnpooled(query); err == nil {
			defer release()
			if selectStmt, ok := stmt.(*ast.SelectStmt); ok {
				schemas := selectSchemaNames(selectStmt)
				if len(schemas) > 1 {
					return d.queryAttachedSelect(ctx, query, args, schemas)
				}
			}
		}
	}
	ad, ferr := d.foreignTarget(query)
	if ferr != nil {
		return nil, ferr
	}
	if ad != nil {
		defer ad.mu.RUnlock()
		return ad.db.queryLocal(ctx, query, args...)
	}
	return d.queryLocal(ctx, query, args...)
}

// queryAttachedSelect evaluates a read-only SELECT over stable per-database
// snapshots. Each table is copied into an ephemeral schema-qualified catalog,
// so identically named tables in different files cannot alias accidentally.
func (d *DB) queryAttachedSelect(ctx context.Context, query string, args []any, schemas []string) (*Rows, error) {
	if err := d.checkOpen(); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	if err := d.refreshIfWALChanged(ctx); err != nil {
		return nil, err
	}
	mainState := d.snapshotForRead()
	view := newState()
	view.compositeRead = true
	addCompositeSchema(&view, "main", mainState, true)

	// Keep each attachment alive through snapshot creation. Detach removes the
	// name first, then waits on this read lock before closing its handle.
	d.attachedMu.RLock()
	attached := make(map[string]*attachedDB, len(schemas))
	for _, schema := range schemas {
		if schema == "main" {
			continue
		}
		ad := d.attached[schema]
		if ad == nil {
			d.attachedMu.RUnlock()
			return nil, fmt.Errorf("no such database: %s", schema)
		}
		ad.mu.RLock()
		attached[schema] = ad
	}
	d.attachedMu.RUnlock()
	defer func() {
		for _, ad := range attached {
			ad.mu.RUnlock()
		}
	}()
	for _, schema := range schemas {
		if schema == "main" {
			continue
		}
		ad := attached[schema]
		if err := ad.db.refreshIfWALChanged(ctx); err != nil {
			return nil, err
		}
		addCompositeSchema(&view, schema, ad.db.snapshotForRead(), false)
	}
	rows, err := queryRows(ctx, &view, query, args...)
	if err != nil {
		return nil, d.rewriteMissingQualifiedTableError(query, err)
	}
	return rows, nil
}

func (d *DB) snapshotForRead() persistedState {
	d.mu.Lock()
	s := d.state.clone()
	d.mu.Unlock()
	return s
}

// queryLocal runs a query against this database without schema routing.
func (d *DB) queryLocal(ctx context.Context, query string, args ...any) (*Rows, error) {

	if rows, ok, err := d.queryDatabaseList(query); ok {
		return rows, err
	}
	if err := d.checkOpen(); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	d.explicitMu.Lock()
	if tx := d.explicitTx; tx != nil {
		defer d.explicitMu.Unlock()
		return tx.Query(ctx, query, args...)
	}
	d.explicitMu.Unlock()
	if err := d.refreshIfWALChanged(ctx); err != nil {
		return nil, err
	}
	for {
		d.mu.RLock()
		if !d.state.hasDeferredRuntime() || canQueryDeferredSimplePoint(&d.state, query, args) {
			break
		}
		d.mu.RUnlock()
		d.mu.Lock()
		d.state.ensureRuntime()
		d.mu.Unlock()
	}
	defer d.mu.RUnlock()
	stateView := d.state
	stateView.ctes = nil
	rows, err := queryRows(ctx, &stateView, query, args...)
	if err != nil {
		return nil, d.rewriteMissingQualifiedTableError(query, err)
	}
	return rows, nil
}

func (d *DB) rewriteMissingQualifiedTableError(query string, err error) error {
	if err == nil || !strings.HasPrefix(err.Error(), "table does not exist: ") {
		return err
	}
	schema, ok := statementSchemaOfQuery(query)
	if !ok || isReservedSchema(schema) {
		return err
	}
	if target := statementTargetName(query); target != "" {
		return fmt.Errorf("no such table: %s", target)
	}
	return err
}

// refreshIfWALChanged detects commits from another handle or process. A reader
// keeps its last committed snapshot while another writer owns the lock; replay
// runs once the writer is idle, so reads never fail just because a commit is in
// progress.
func (d *DB) refreshIfWALChanged(ctx context.Context) error {
	d.mu.RLock()
	size, err := d.wal.Size()
	stale := err == nil && size != d.walSize
	if markerTx, seq, ok := d.cleanMarkerTxSeq(); ok && (markerTx > d.checkpointed || !d.markerSeqKnown || seq != d.markerSeqSeen) {
		stale = true
	}
	d.mu.RUnlock()
	if err != nil || !stale {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	size, err = d.wal.Size()
	if err != nil {
		return nil
	}
	if size == d.walSize {
		if markerTx, seq, ok := d.cleanMarkerTxSeq(); !ok || markerTx <= d.checkpointed && d.markerSeqKnown && seq == d.markerSeqSeen {
			return nil
		}
	}
	if err := acquireDatabaseWriteLock(d.lock); err != nil {
		if errors.Is(err, ErrDatabaseLocked) {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
				return nil
			}
		}
		return err
	}
	defer releaseDatabaseWriteLock(d.lock)
	return d.refreshWALLocked()
}

// reopenWALLocked swaps the WAL handle for a fresh open of db.wal. The
// caller holds d.mu (and the writer lock in commit paths).
func (d *DB) reopenWALLocked() error {
	log, err := wal.OpenWithOptions(filepath.Join(d.path, "db.wal"), d.walOptions())
	if err != nil {
		return err
	}
	old := d.wal
	d.wal = log
	d.walSize = -1 // force the size comparison below to replay/refresh
	if old != nil {
		_ = old.Close()
	}
	return nil
}

func (d *DB) refreshWALLocked() error {
	markerTx, seq, markerOK := d.cleanMarkerTxSeq()
	rotated := false
	if markerOK {
		if !d.markerSeqKnown || seq != d.markerSeqSeen {
			// Another handle wrote the marker since this handle last
			// looked: it may have checkpointed and rotated db.wal by
			// rename, leaving this handle's fd on the retained
			// db.wal.prev inode. Reopen before trusting size or
			// appending. This runs under the writer lock in every
			// commit path, so no append can slip onto the old inode
			// after the rotation's marker write.
			old := d.wal
			info, statErr := old.Stat()
			if err := d.reopenWALLocked(); err != nil {
				return err
			}
			// A different file means another handle checkpointed: records
			// this handle has not applied are in the checkpoint, not in the
			// log. The marker may no longer say so, if they have committed
			// again since.
			now, err := d.wal.Stat()
			if err != nil {
				return err
			}
			rotated = statErr == nil && !os.SameFile(info, now)
			d.clean = markerTx != 0
		}
		d.markerSeqSeen, d.markerSeqKnown = seq, true
	}
	size, err := d.wal.Size()
	if err != nil {
		return err
	}
	if rotated || markerOK && markerTx > d.checkpointed {
		if err := d.loadSnapshot(); err != nil {
			return err
		}
		d.walSize = 0
	} else if size < d.walSize {
		if err := d.loadSnapshot(); err != nil {
			return err
		}
		d.walSize = 0
	}
	if size == d.walSize && !d.wal.HasIncompleteTail() {
		return nil
	}
	before := d.applied
	if err := d.replayWithRepair(); err != nil {
		return err
	}
	if d.applied != before {
		// Another handle's commits: this handle does not know which rows
		// they changed, so its next checkpoint rewrites every table.
		d.markAllDirty()
	}
	return nil
}

// queryDatabaseList answers PRAGMA database_list, which must see the
// connection's attached schemas rather than a single database's state.
func (d *DB) queryDatabaseList(query string) (*Rows, bool, error) {
	q := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(query), ";"))
	if !strings.EqualFold(q, "pragma database_list") {
		return nil, false, nil
	}
	var out [][]any
	for _, e := range d.databaseList() {
		out = append(out, []any{int64(len(out)), e[0], e[1]})
	}
	return isql.NewRows([]string{"seq", "name", "file"}, out), true, nil
}

// foreignTarget reports the attached database a query targets, or nil when the
// query belongs to this database. A statement naming a schema that is not
// attached is an error rather than a fallback to main, so a detached schema can
// never silently read another database's table of the same name.
func (d *DB) foreignTarget(query string) (*attachedDB, error) {
	if !d.hasAttached.Load() {
		return nil, nil
	}
	q := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(query), ";"))
	if q == "" {
		return nil, nil
	}
	// Most statements use unqualified names. Avoid allocating a parser arena
	// just to discover that there is no schema qualifier to route.
	if !strings.ContainsRune(q, '.') {
		return nil, nil
	}
	stmt, releaseStmt, parseErr := parseOneUnpooled(q)
	defer releaseStmt()
	if parseErr == nil && statementHasMultipleSchemas(stmt) {
		return nil, errors.New("cross-database statements spanning attached schemas are not supported")
	}
	schema, ok := statementSchemaOfQuery(q)
	if !ok {
		return nil, nil
	}
	if isReservedSchema(schema) {
		return nil, nil
	}
	d.attachedMu.RLock()
	ad := d.attached[catalog.Normalize(schema)]
	if ad != nil {
		ad.mu.RLock()
	}
	d.attachedMu.RUnlock()
	if ad == nil {
		// SQLite reports a detached schema as a missing table, not a missing
		// database, so match its wording.
		if target := statementTargetName(query); target != "" {
			return nil, fmt.Errorf("no such table: %s", target)
		}
		return nil, fmt.Errorf("no such database: %s", schema)
	}
	return ad, nil
}

// closeWAL closes the WAL under mu: refreshIfWALChanged reads the WAL
// size under mu.RLock, so closing outside mu raced a concurrent reader
// (e.g. a Consume loop still polling while the handle closes).
func (d *DB) closeWAL() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.wal.Close()
}

func (d *DB) dropTables() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.state.Tables = map[string]*tableData{}
}

func (d *DB) Close() error {
	if d.closed.Swap(true) {
		return nil
	}
	// Runs last: statements and handles that outlive Close must not keep the
	// tables in memory.
	defer d.dropTables()
	defer d.unmapMarker()
	defer d.closeDataFiles()
	defer d.mgr.Close() // after the final checkpoint has read every chunk
	defer func() {
		if d.releaseGC != nil {
			d.releaseGC()
		}
	}()
	defer extIndexes.Delete(d) // drop in-memory vector/geo/GeoJSON indexes with the handle
	if err := d.acquireWriteGate(context.Background()); err != nil {
		return err
	}
	defer d.releaseWriteGate()
	if err := d.acquireWriteLock(context.Background()); err != nil {
		_ = d.closeWAL()
		_ = d.pager.Close()
		_ = releaseDatabaseLock(d.lock)
		return err
	}
	d.attachedMu.Lock()
	attached := d.attached
	d.attached = nil
	d.hasAttached.Store(false)
	d.attachedMu.Unlock()
	for _, ad := range attached {
		ad.mu.Lock()
		_ = ad.db.Close()
		ad.mu.Unlock()
	}
	d.explicitMu.Lock()
	if d.explicitTx != nil {
		_ = d.explicitTx.Rollback()
		d.explicitTx = nil
	}
	d.explicitMu.Unlock()
	d.mu.Lock()
	if d.opts.ReadOnly {
		d.mu.Unlock()
		err := d.closeWAL()
		if perr := d.pager.Close(); err == nil {
			err = perr
		}
		if lerr := releaseDatabaseLock(d.lock); err == nil {
			err = lerr
		}
		if d.cleanupPath {
			_ = os.RemoveAll(d.path)
		}
		if d.cleanupLocks {
			_ = os.RemoveAll(d.lockPath)
		}
		if d.ephemeralRoot != "" {
			_ = os.RemoveAll(d.ephemeralRoot)
		}
		return err
	}
	if d.applied != d.checkpointed {
		// Another process may have committed since this handle's last write.
		// Refresh under the writer lock before checkpointing, or this stale
		// snapshot could replace a newer clean-checkpoint marker.
		if err := d.refreshWALLocked(); err != nil {
			_ = releaseDatabaseWriteLock(d.lock)
			d.mu.Unlock()
			_ = d.closeWAL()
			_ = d.pager.Close()
			_ = releaseDatabaseLock(d.lock)
			return err
		}
		// Rows staged into Pending by the fast insert paths have to be
		// materialised before they can be written out as table pages.
		d.state.materializePending()
		if d.applied == d.checkpointed && d.dirtyTables != nil && len(d.dirtyTables) == 0 {
			_ = releaseDatabaseWriteLock(d.lock)
			d.mu.Unlock()
			err := d.closeWAL()
			if perr := d.pager.Close(); err == nil {
				err = perr
			}
			if d.singleFile != "" {
				if perr := packDatabaseFile(d.path, d.singleFile); err == nil {
					err = perr
				}
			}
			if lerr := releaseDatabaseLock(d.lock); err == nil {
				err = lerr
			}
			if d.cleanupPath {
				_ = os.RemoveAll(d.path)
			}
			if d.cleanupLocks {
				_ = os.RemoveAll(d.lockPath)
			}
			if d.ephemeralRoot != "" {
				_ = os.RemoveAll(d.ephemeralRoot)
			}
			return err
		}
		if err := d.writeCheckpointPages(d.state, d.applied); err != nil {
			_ = releaseDatabaseWriteLock(d.lock)
			d.mu.Unlock()
			_ = d.closeWAL()
			_ = d.pager.Close()
			_ = releaseDatabaseLock(d.lock)
			return err
		}
		_ = releaseDatabaseWriteLock(d.lock)
	}
	d.mu.Unlock()
	err := d.closeWAL()
	if perr := d.pager.Close(); err == nil {
		err = perr
	}
	if d.singleFile != "" {
		if perr := packDatabaseFile(d.path, d.singleFile); err == nil {
			err = perr
		}
	}
	if lerr := releaseDatabaseLock(d.lock); err == nil {
		err = lerr
	}
	if d.cleanupPath {
		if rerr := os.RemoveAll(d.path); err == nil {
			err = rerr
		}
	}
	if d.cleanupLocks {
		if rerr := os.RemoveAll(d.lockPath); err == nil {
			err = rerr
		}
	}
	if d.ephemeralRoot != "" {
		if rerr := os.RemoveAll(d.ephemeralRoot); err == nil {
			err = rerr
		}
	}
	return err
}

func (d *DB) Stats() Stats {
	d.mu.RLock()
	defer d.mu.RUnlock()
	var rows int64
	for _, data := range d.state.Tables {
		if data == nil {
			continue
		}
		if data.deferRuntime && data.Rows.Len() == 0 {
			rows += int64(data.baseRows)
			continue
		}
		for _, r := range data.Rows.All() {
			if r.Deleted == 0 {
				rows++
			}
		}
	}
	walBytes, _ := d.wal.Size()
	var resident, spilled int64
	if d.mgr != nil {
		resident, spilled = d.mgr.Resident(), d.mgr.SpillBytes()
	}
	return Stats{
		ResidentRowBytes: resident, SpillBytes: spilled,
		Tables: len(d.state.Catalog.Tables), Transactions: d.applied, OpenedAt: d.opened,
		CheckpointedTx: d.checkpointed, WALBytes: walBytes,
		PageSize: d.opts.PageSize, CachePages: d.opts.CacheSize,
		Rows: rows, Encrypted: len(d.key) > 0, ReadOnly: d.opts.ReadOnly,
	}
}

func (d *DB) loadSnapshot() error {
	data, err := d.pager.ReadBlob()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			data, err = os.ReadFile(filepath.Join(d.path, "db.wal.snapshot"))
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					return nil
				}
				return err
			}
			if err := d.pager.WriteBlob(data); err != nil {
				return err
			}
			_ = os.Remove(filepath.Join(d.path, "db.wal.snapshot"))
			return json.Unmarshal(data, &d.state)
		}
		return err
	}
	var meta checkpointMeta
	if err := json.Unmarshal(data, &meta); err == nil && meta.Catalog.Tables != nil {
		d.state.Catalog = meta.Catalog
		d.state.NextTx = meta.NextTx
		d.state.Pragmas = meta.Pragmas
		d.applied = meta.Applied
		d.checkpointed = meta.Applied
		d.state.Tables = make(map[string]*tableData)
		d.tableGens = make(map[string]uint64)
		d.indexGens = make(map[string]uint64)
		d.tableSegs = cloneSegs(meta.TableSegments)
		if d.tableSegs == nil {
			d.tableSegs = make(map[string][]uint64)
		}
		d.prevTableSegs = cloneSegs(meta.PrevTableSegments)
		d.stats = meta.Stats
		if meta.DataFile != "" {
			d.paged = true
			if err := d.useDataFile(meta.DataFile, meta.DataBase); err != nil {
				return err
			}
		}
		for name, schema := range d.state.Catalog.Tables {
			if at, ok := meta.DataTables[name]; ok {
				td, err := d.openTable(schema, at)
				if err != nil {
					return fmt.Errorf("open table %s: %w", name, err)
				}
				d.state.Tables[name] = td
				continue
			}
			gen := meta.Generation
			if g, ok := meta.TableGenerations[name]; ok {
				gen = g
			}
			d.tableGens[name] = gen
			segs := d.tableSegs[name]
			if len(segs) == 0 && gen != 0 {
				segs = []uint64{gen}
				d.tableSegs[name] = segs
			}
			for _, seg := range segs {
				if seg >= d.nextGen {
					d.nextGen = seg + 1
				}
			}
			if gen >= d.nextGen {
				d.nextGen = gen + 1
			}
			td, err := d.loadTableSegments(name, schema, segs)
			if err != nil {
				return err
			}
			td.Rows.mgr = d.mgr
			d.state.Tables[name] = td
			for _, idx := range schema.Indexes {
				igen := meta.Generation
				if g, ok := meta.IndexGenerations[name+"\x00"+idx.Name]; ok {
					igen = g
				}
				d.indexGens[name+"\x00"+idx.Name] = igen
			}
			if err := d.verifyIndexPages(name, schema, gen); err != nil {
				return err
			}
		}
		d.state.deferRuntime()
		return nil
	}
	if err := json.Unmarshal(data, &d.state); err != nil {
		return err
	}
	d.state.rebuildRuntime()
	return nil
}

func (d *DB) replayPhysicalPages() error {
	apply := func(rec wal.Record) error {
		if rec.Type != wal.RecordPage {
			return nil
		}
		frame, err := wal.DecodePageRecord(rec.Data)
		if err != nil {
			return err
		}
		pg, err := page.Decode(frame.Data)
		if err != nil {
			return err
		}
		if uint64(pg.ID) != frame.PageID {
			return fmt.Errorf("page WAL id mismatch: frame=%d page=%d", frame.PageID, pg.ID)
		}
		return d.pager.Write(pg)
	}
	if walHasRecords(d.prevWALPath()) {
		prev, err := wal.OpenWithOptions(d.prevWALPath(), d.walOptions())
		if err == nil {
			_ = prev.Replay(apply)
			_ = prev.Close()
		}
	}
	return d.wal.Replay(apply)
}

// replayRetainedSegments replays db.wal.prev then db.wal from the current
// (empty) state. Used only when checkpoint files are unusable.
func (d *DB) replayRetainedSegments() error {
	if walHasRecords(d.prevWALPath()) {
		prev, err := wal.OpenWithOptions(d.prevWALPath(), d.walOptions())
		if err != nil {
			return err
		}
		err = d.replayFrom(prev, false)
		_ = prev.Close()
		if err != nil {
			return err
		}
	}
	return d.replayWAL(true)
}

func (d *DB) replay() error {
	return d.replayWAL(false)
}

func (d *DB) replayWithRepair() error { return d.replayWAL(true) }

func (d *DB) replayWAL(repair bool) error {
	return d.replayFrom(d.wal, repair)
}

func (d *DB) replayFrom(log *wal.Log, repair bool) error {
	apply := func(rec wal.Record) error {
		if rec.Type == wal.RecordSnapshot {
			var s persistedState
			if err := json.Unmarshal(rec.Data, &s); err != nil {
				return err
			}
			if rec.TxID >= d.applied {
				d.state = s
				d.state.rebuildRuntime()
				d.applied = rec.TxID
			}
			return nil
		}
		if rec.Type == wal.RecordCommit && rec.TxID > d.applied {
			if records, ok, err := decodeSimpleTransactionWAL(rec.Data); err != nil {
				return err
			} else if ok {
				d.state.NextTx = rec.TxID
				for _, simple := range records {
					if err := applySimpleWALRecord(&d.state, simple); err != nil {
						return err
					}
				}
				d.state.materializePending()
				d.applied = rec.TxID
				return nil
			}
			if isDeltaWAL(rec.Data) {
				if err := applyDeltaWAL(&d.state, rec.Data); err != nil {
					return err
				}
				d.applied = rec.TxID
				return nil
			}
			if state, ok, err := decodeStateWAL(rec.Data); err != nil {
				return err
			} else if ok {
				d.state = state
				d.state.rebuildRuntime()
				d.applied = rec.TxID
				return nil
			}
			if ops, ok, err := decodeTransactionWAL(rec.Data); err != nil {
				return err
			} else if ok {
				d.state.NextTx = rec.TxID
				for _, op := range ops {
					if _, err := execute(context.Background(), &d.state, op.SQL, op.Args...); err != nil {
						return err
					}
				}
				d.state.rebuildRuntime()
				d.applied = rec.TxID
				return nil
			}
			if simple, ok, err := decodeSimpleWALRecord(rec.Data); err != nil {
				return err
			} else if ok {
				d.state.NextTx = rec.TxID
				if err := applySimpleWALRecord(&d.state, simple); err != nil {
					return err
				}
				d.state.materializePending()
				d.applied = rec.TxID
				return nil
			}
			var logical logicalRecord
			if err := json.Unmarshal(rec.Data, &logical); err != nil {
				return err
			}
			d.state.NextTx = rec.TxID
			if _, err := execute(context.Background(), &d.state, logical.SQL, logical.Args...); err != nil {
				return err
			}
			d.state.rebuildRuntime()
			d.applied = rec.TxID
		}
		return nil
	}
	var replayErr error
	if repair {
		replayErr = log.ReplayAndRepair(apply)
	} else {
		replayErr = log.Replay(apply)
	}
	if replayErr != nil {
		return replayErr
	}
	if log == d.wal {
		d.walSize = d.wal.ReplaySize()
	}
	return nil
}

func (d *DB) commit(ctx context.Context, tx *Tx) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	if !tx.gateHeld {
		if err := d.acquireWriteGate(ctx); err != nil {
			return err
		}
		defer d.releaseWriteGate()
	}
	if err := d.checkOpen(); err != nil {
		return err
	}
	if err := d.acquireWriteLock(ctx); err != nil {
		return err
	}
	defer releaseDatabaseWriteLock(d.lock)
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.checkOpen(); err != nil {
		return err
	}
	if len(tx.ops) == 0 && len(tx.pendingInserts) == 0 {
		return nil
	}
	if err := d.refreshWALLocked(); err != nil {
		return err
	}
	if err := d.checkWriteConflicts(tx); err != nil {
		return err
	}
	next := d.applied + 1
	pendingOnly, err := d.validatePendingOnly(tx, d.applied != tx.baseApplied)
	if err != nil {
		return err
	}
	if tx.directMutated && d.applied != tx.baseApplied {
		// Direct writes are not in ops, so replaying ops onto the latest
		// state would silently drop them. Conflict; the caller retries
		// the whole unit of work against fresh data.
		return ErrConflict
	}
	if !pendingOnly && d.applied != tx.baseApplied {
		// Transactions execute against a snapshot. Replay intervening commits
		// under the writer lock, then apply this transaction to the latest state
		// so a stale snapshot cannot erase another writer's changes.
		latest := d.state.clone()
		latest.trackWrites(true)
		// As Tx.Exec does: statements expect the runtime structures.
		latest.ensureRuntime()
		for _, op := range tx.ops {
			if _, err := execute(context.Background(), &latest, op.SQL, op.Args...); err != nil {
				return err
			}
		}
		// Replayed on newer data, a statement can reach rows it never saw.
		// Committing that would change rows the caller did not decide on.
		if writesOutside(latest, writtenRows(tx.base, tx.writes)) {
			return ErrConflict
		}
		tx.writes = latest
	}
	tx.writes.NextTx = next
	// Pending-only commits with a known write set and no CDC subscribers
	// need no before snapshot at all: cloning state per commit is O(table).
	var before persistedState
	var beforePtr *persistedState
	if !pendingOnly || d.hasSubscribers() {
		// Read-only diff snapshot: the live state is not mutated until
		// the commit applies, under this same lock, so sharing the
		// catalog/chunks is safe and avoids a full clone per commit.
		before = d.state.snapshotForDiff()
		beforePtr = &before
	}
	data, writeSet, err := encodeTxWAL(tx, beforePtr)
	if err != nil {
		return err
	}
	if writeSet != nil {
		d.lastWriteSet, d.lastWriteSetTx = writeSet, next
	}
	if err := d.markDirty(); err != nil {
		return err
	}
	if err := d.appendWALRecord(wal.Record{Type: wal.RecordCommit, TxID: next, Data: data}); err != nil {
		return err
	}
	if pendingOnly {
		if err := d.applyPendingOnly(tx, next); err != nil {
			return err
		}
		d.applied = next
		d.recordCommitLocked(next, beforePtr)
		if err := d.maybeCheckpointLocked(context.Background()); err != nil {
			return err
		}
		return nil
	}
	tx.writes.materializePending()
	tx.writes.trackWrites(false)
	tx.writes.deferred = nil // autocommit statements on this state check at once
	d.state = tx.writes
	d.applied = next
	d.recordCommitLocked(next, beforePtr)
	if err := d.maybeCheckpointLocked(context.Background()); err != nil {
		return err
	}
	return nil
}

func (d *DB) validatePendingOnly(tx *Tx, revalidateConflicts bool) (bool, error) {
	// Pending-only commits are encoded as a batch of physical table inserts.
	// Statements logged in tx.ops may have side effects outside those pending
	// rows (virtual tables, triggers, and other SQL paths), so they must use the
	// normal transaction commit path even when their shadow rows are pending.
	if len(tx.ops) != 0 {
		return false, nil
	}
	if tx.writes.Pragmas.SchemaVer != d.state.Pragmas.SchemaVer || len(tx.writes.Catalog.Tables) != len(d.state.Catalog.Tables) {
		return false, nil
	}
	hasPending := false
	for name, data := range tx.writes.Tables {
		if data == nil {
			continue
		}
		if !data.deferRuntime || data.Rows.Modified() || data.Rows.Len() != data.baseRows {
			return false, nil
		}
		if len(data.Pending) > 0 {
			hasPending = true
		}
		if _, ok := d.state.Tables[name]; !ok {
			return false, nil
		}
		if _, ok := d.state.Catalog.Tables[name]; !ok {
			return false, nil
		}
	}
	if !hasPending {
		return false, nil
	}
	if revalidateConflicts {
		for name, data := range tx.writes.Tables {
			if len(data.Pending) == 0 {
				continue
			}
			liveData := d.state.Tables[name]
			liveTable := d.state.Catalog.Tables[name]
			if liveData == nil || liveTable == nil {
				return false, nil
			}
			for _, row := range data.Pending {
				if canStorePositionally(liveTable) {
					if err := validateIntegerPrimaryKeyFast(liveTable, liveData, row.RowID, integerPrimaryKeyColumn(liveTable)); err != nil {
						return false, err
					}
				} else {
					if err := validateInsertFast(&d.state, liveTable, liveData, rowValuesOf(liveTable, row), row.RowID); err != nil {
						return false, err
					}
				}
			}
		}
	}
	return true, nil
}

func (d *DB) applyPendingOnly(tx *Tx, next uint64) error {
	d.state.NextTx = next
	d.state.Pragmas = tx.writes.Pragmas
	for name, data := range tx.writes.Tables {
		if len(data.Pending) == 0 {
			continue
		}
		liveData := d.state.Tables[name]
		liveTable := d.state.Catalog.Tables[name]
		txTable := tx.writes.Catalog.Tables[name]
		// Checkpointed tables load lazily. Appending directly to Rows while
		// leaving lazyRecords intact makes reads continue to see only the old
		// checkpoint, and a later materialization can overwrite the insert.
		if liveData.deferRuntime {
			if err := liveData.materializeLazy(liveTable); err != nil {
				return err
			}
			liveData.rebuildRuntime(liveTable)
		}
		if len(liveTable.Indexes) == 0 && !liveData.deferRuntime && liveData.rowids != nil && liveData.indexes != nil {
			start := liveData.Rows.Len()
			liveData.Rows.AppendSlice(data.Pending)
			liveData.pendingCapHint = len(data.Pending)
			if liveData.pendingCapHint > 256 {
				liveData.pendingCapHint = 256
			}
			for i := range data.Pending {
				liveData.Rows.Mut(start + i).Created = next
			}
			if !liveData.appendDenseRowIDs(start, len(data.Pending), func(i int) int64 { return liveData.Rows.Ref(start + i).RowID }) {
				if liveData.rowidsDense {
					liveData.undenseRowIDs(start)
				}
				// The B-tree retains inserted byte slices; share one backing buffer
				// across this batch instead of allocating a key and value per row.
				indexBytes := make([]byte, len(data.Pending)*16)
				liveData.rowids.PutManyOwnedFunc(len(data.Pending), func(i int) ([]byte, []byte) {
					pos := start + i
					rowID := liveData.Rows.Ref(pos).RowID
					base := i * 16
					key := indexBytes[base : base+8]
					value := indexBytes[base+8 : base+16]
					binary.BigEndian.PutUint64(key, uint64(rowID)^(uint64(1)<<63))
					binary.LittleEndian.PutUint64(value, uint64(pos))
					return key, value
				})
			}
			liveTable.NextRowID = txTable.NextRowID
			continue
		}
		for _, row := range data.Pending {
			row.Created = next
			liveData.Rows.Append(row)
			liveData.addRuntime(liveTable, liveData.Rows.Len()-1)
		}
		liveTable.NextRowID = txTable.NextRowID
	}
	return nil
}

// reserveRowsForAppend grows the live table's row slice geometrically before
// applying a committed insert batch. Transaction snapshots cap their own slice
// at the snapshot length, so the live table can safely use this extra capacity
// without exposing appended rows to older snapshots.
func reserveRowsForAppend(rows []rowVersion, appendCount int) []rowVersion {
	need := len(rows) + appendCount
	if need <= cap(rows) {
		return rows
	}
	capacity := cap(rows) * 2
	if capacity < need {
		capacity = need
	}
	if capacity < 8 {
		capacity = 8
	}
	grown := make([]rowVersion, len(rows), capacity)
	copy(grown, rows)
	return grown
}

func (d *DB) Checkpoint(ctx context.Context) error {
	if err := d.checkOpen(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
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
	return d.checkpointLocked(ctx)
}

func (d *DB) maybeCheckpointLocked(ctx context.Context) error {
	d.writeBackLocked()
	if d.applied == d.checkpointed {
		return nil
	}
	if d.opts.CheckpointIntervalTx > 0 && d.applied-d.checkpointed >= d.opts.CheckpointIntervalTx {
		return d.checkpointLocked(ctx)
	}
	if d.opts.CheckpointIntervalBytes > 0 && d.walSize >= d.opts.CheckpointIntervalBytes {
		// Segment checkpointing costs O(changed rows), so checkpointing
		// at the WAL threshold no longer rewrites whole tables.
		return d.checkpointLocked(ctx)
	}
	return nil
}

func (d *DB) checkpointLocked(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	if d.applied == d.checkpointed && d.dirtyTables != nil && len(d.dirtyTables) == 0 {
		return nil
	}
	d.state.materializePending()
	return d.writeCheckpointPages(d.state, d.applied)
}

func (d *DB) writeCheckpointPages(state persistedState, applied uint64) error {
	// Incremental checkpoint: dirty tables with a known changed-row set
	// write only those rows as a new segment; other dirty tables are
	// rewritten whole (compaction). dirtyTables == nil means a full
	// rewrite (vacuum/rekey/reindex/first checkpoint).
	gen := uint64(time.Now().UnixNano())
	if d.nextGen > gen {
		gen = d.nextGen
	}
	if gen <= applied {
		gen = applied + 1
	}
	d.nextGen = gen + 1
	if d.tableGens == nil {
		d.tableGens = make(map[string]uint64)
	}
	if d.indexGens == nil {
		d.indexGens = make(map[string]uint64)
	}
	if d.tableSegs == nil {
		d.tableSegs = make(map[string][]uint64)
	}
	// Previous segment set stays on disk for concurrent loaders.
	d.prevTableSegs = cloneSegs(d.tableSegs)
	var dataName string
	var dataBase int64
	var dataTables map[string]dataRef
	if d.paged {
		var err error
		if dataName, dataBase, dataTables, err = d.persistTables(state, gen); err != nil {
			return err
		}
		clear(d.tableGens)
		clear(d.tableSegs)
	}
	for name, table := range state.Tables {
		if d.paged {
			break
		}
		_, hasGen := d.tableGens[name]
		dirty := d.dirtyTables == nil || d.dirtyTables[catalog.Normalize(name)] || !hasGen
		if !dirty {
			continue
		}
		if table != nil && (len(table.lazyRecords) > 0 || table.lazyPath != "") {
			if err := table.materializeLazy(state.Catalog.Tables[name]); err != nil {
				return err
			}
		}
		schema := state.Catalog.Tables[name]
		if d.segmentCheckpointOK(name, table) {
			ids := d.dirtyRows[catalog.Normalize(name)]
			if err := d.writeTableSegment(name, schema, table, ids, gen); err != nil {
				return err
			}
			d.tableSegs[name] = append(d.tableSegs[name], gen)
			d.tableGens[name] = gen
			continue
		}
		if err := d.writeTablePages(name, schema, table, gen); err != nil {
			return err
		}
		if err := d.writeIndexPages(name, schema, table, gen); err != nil {
			return err
		}
		d.tableSegs[name] = []uint64{gen}
		d.tableGens[name] = gen
		if schema != nil {
			for _, idx := range schema.Indexes {
				d.indexGens[name+"\x00"+idx.Name] = gen
			}
		}
	}
	for name := range d.tableGens {
		if _, ok := state.Catalog.Tables[name]; !ok {
			delete(d.tableGens, name)
			delete(d.tableSegs, name)
		}
	}
	meta := checkpointMeta{
		Catalog:           state.Catalog,
		NextTx:            state.NextTx,
		Pragmas:           state.Pragmas,
		Applied:           applied,
		Generation:        gen,
		TableGenerations:  d.tableGens,
		IndexGenerations:  d.indexGens,
		TableSegments:     d.tableSegs,
		PrevTableSegments: d.prevTableSegs,
		Stats:             d.stats,
		DataFile:          dataName,
		DataBase:          dataBase,
		DataTables:        dataTables,
	}
	data, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	if err := d.pager.WriteBlob(data); err != nil {
		return err
	}
	if err := d.pager.Sync(); err != nil {
		return err
	}
	if err := d.appendPhysicalPagerWAL(applied); err != nil {
		return err
	}
	d.checkpointed = applied
	if d.paged {
		if err := d.removeStaleDataFiles(); err != nil {
			return err
		}
	}
	if err := d.cleanupCheckpointGenerations(state, gen); err != nil {
		return err
	}
	// Rotate the WAL into the retained previous segment by rename, then
	// write the clean marker once, against the fresh empty WAL. The old
	// sequence copied the whole WAL to db.wal.prev (a second full write
	// of every checkpointed byte, plus fsync), truncated it in place,
	// and wrote+fsynced the marker twice. A crash before the marker
	// leaves it dirty/stale, so recovery replays the (empty or intact)
	// WAL over the already-synced checkpoint and skips records at or
	// below the checkpointed tx: same outcome, one marker write.
	rotated, err := d.rotateWALSegment()
	if err != nil {
		return err
	}
	if d.opts.ArchiveDir != "" && rotated {
		if err := d.archiveWALSegment(applied); err != nil {
			return err
		}
	}
	d.walSize = 0
	d.dirtyTables = make(map[string]bool)
	d.dirtyRows = nil
	d.dirtyFull = nil
	return d.writeCleanCheckpointMarker(applied)
}

// rotateWALSegment retains the current WAL as the previous segment
// (db.wal.prev) so a checkpoint whose files are lost/corrupt can still
// be recovered by replaying prev+current, without unbounded WAL growth.
// It renames db.wal to db.wal.prev and opens a fresh db.wal instead of
// copying every byte: the segment content and its durability are the
// same (the file is fsynced first unless synchronous=OFF, matching the
// old copy's fsync, which is also what makes the batched checkpoint
// page records durable), but checkpoint write amplification drops by
// one full WAL write.
//
// Crash windows, with the checkpoint meta/segments already synced:
//   - before the rename: db.wal intact; recovery replays it over the
//     checkpoint and skips checkpointed records.
//   - after the rename, before the new db.wal exists: db.wal.prev holds
//     the segment; open recreates db.wal and the stale/dirty marker
//     makes recovery replay the empty WAL over the checkpoint. The
//     corrupt-checkpoint fallback replays prev+current as before.
//   - the rename atomically replaces the older prev segment, so there
//     is never a partially written prev.
//
// Other handles/processes hold an fd on the renamed inode; they detect
// the checkpoint via the clean-marker sequence in refreshWALLocked and
// reopen db.wal under the writer lock before appending, so no commit
// can land in the retained segment.
func (d *DB) rotateWALSegment() (bool, error) {
	size, err := d.wal.Size()
	if err != nil {
		return false, err
	}
	if size == 0 {
		return false, nil // keep the older retained segment
	}
	if !d.syncOff() {
		if err := d.wal.Sync(); err != nil {
			return false, err
		}
	}
	walPath := filepath.Join(d.path, "db.wal")
	_ = d.wal.Close()
	if err := os.Rename(walPath, d.prevWALPath()); err != nil {
		// Restore a usable handle on the un-rotated WAL.
		if log, openErr := wal.OpenWithOptions(walPath, d.walOptions()); openErr == nil {
			d.wal = log
		}
		return false, err
	}
	log, err := wal.OpenWithOptions(walPath, d.walOptions())
	if err != nil {
		// Try to put the segment back so the database stays usable;
		// if that also fails, reopening from disk still recovers
		// (checkpoint + db.wal.prev are durable).
		if renameErr := os.Rename(d.prevWALPath(), walPath); renameErr == nil {
			if log2, openErr := wal.OpenWithOptions(walPath, d.walOptions()); openErr == nil {
				d.wal = log2
			}
		}
		return false, err
	}
	d.wal = log
	if err := syncDir(d.path); err != nil {
		return true, err
	}
	return true, nil
}

// copyFileSynced stream-copies src to dst (kernel copy_file_range when
// available) and fsyncs dst, without loading the file into memory.
func copyFileSynced(src, dst string, sync bool) (int64, error) {
	in, err := os.Open(src)
	if err != nil {
		return 0, err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return 0, err
	}
	n, err := io.Copy(out, in)
	if err != nil {
		_ = out.Close()
		return n, err
	}
	if sync {
		if err := out.Sync(); err != nil {
			_ = out.Close()
			return n, err
		}
	}
	return n, out.Close()
}

func (d *DB) prevWALPath() string { return filepath.Join(d.path, "db.wal.prev") }

// archiveWALSegment retains the just-rotated previous segment in
// ArchiveDir for PITR. It hardlinks db.wal.prev when possible (the next
// rotation replaces the prev name, leaving the archive inode intact),
// falling back to a synced copy across filesystems.
func (d *DB) archiveWALSegment(applied uint64) error {
	if err := os.MkdirAll(d.opts.ArchiveDir, 0o700); err != nil {
		return err
	}
	name := fmt.Sprintf("wal-%020d.log", applied)
	dst := filepath.Join(d.opts.ArchiveDir, name)
	_ = os.Remove(dst)
	if err := os.Link(d.prevWALPath(), dst); err == nil {
		if !d.syncOff() {
			return syncDir(d.opts.ArchiveDir)
		}
		return nil
	}
	n, err := copyFileSynced(d.prevWALPath(), dst, !d.syncOff())
	if err != nil {
		return err
	}
	if n == 0 {
		_ = os.Remove(dst)
	}
	return nil
}

func (d *DB) appendPhysicalPagerWAL(txid uint64) error {
	raw, err := os.ReadFile(filepath.Join(d.path, "db.pages"))
	if err != nil {
		return err
	}
	if len(raw)%d.opts.PageSize != 0 {
		return fmt.Errorf("pager file size %d is not page aligned", len(raw))
	}
	for off := 0; off < len(raw); off += d.opts.PageSize {
		pg, err := page.Decode(raw[off : off+d.opts.PageSize])
		if err != nil {
			return err
		}
		frame := wal.PageRecord{
			PageID: uint64(pg.ID),
			LSN:    pg.LSN,
			Data:   raw[off : off+d.opts.PageSize],
		}
		// No per-record fsync: these records are a redundant copy of
		// the pager blob that was just synced, and WAL rotation fsyncs
		// the whole segment before retaining it (unless synchronous=
		// OFF, where nothing fsyncs). A crash in between can tear this
		// tail, which replay truncates; the commit records before it
		// keep whatever durability their own synchronous mode gave
		// them, and the checkpoint itself is already durable.
		if err := d.appendWALRecordSync(wal.Record{Type: wal.RecordPage, TxID: txid, Data: wal.EncodePageRecord(frame)}, false); err != nil {
			return err
		}
	}
	return nil
}

func (d *DB) tablePagerFor(name string, generation uint64) (*pager.Pager, error) {
	return pager.OpenWithOptions(d.tablePagerPath(name, generation), d.opts.PageSize, d.pagerOptions())
}

func (d *DB) tablePagerPath(name string, generation uint64) string {
	if generation == 0 {
		return filepath.Join(d.path, "table_"+safeName(name)+".pages")
	}
	return filepath.Join(d.path, "table_"+safeName(name)+"_"+strconv.FormatUint(generation, 10)+".pages")
}

func (d *DB) indexPagerFor(table, index string, generation uint64) (*pager.Pager, error) {
	return pager.OpenWithOptions(d.indexPagerPath(table, index, generation), d.opts.PageSize, d.pagerOptions())
}

func (d *DB) indexPagerPath(table, index string, generation uint64) string {
	base := "index_" + safeName(table) + "_" + safeName(index)
	if generation != 0 {
		base += "_" + strconv.FormatUint(generation, 10)
	}
	return filepath.Join(d.path, base+".pages")
}

func (d *DB) writeTablePages(name string, schema *catalog.Table, table *tableData, generation uint64) error {
	pg, err := d.tablePagerFor(name, generation)
	if err != nil {
		return err
	}
	defer pg.Close()
	w, err := pg.NewRecordWriter()
	if err != nil {
		return err
	}
	if table != nil {
		for _, row := range table.Rows.All() {
			if row.Deleted != 0 {
				continue
			}
			data, err := encodeRowVersion(schema, row)
			if err != nil {
				_ = w.Close()
				return err
			}
			if err := w.Write(pager.Record{Key: row.RowID, Values: data}); err != nil {
				_ = w.Close()
				return err
			}
		}
	}
	return w.Close()
}

func (d *DB) loadTablePages(name string, schema *catalog.Table, generation uint64) (*tableData, error) {
	return d.loadTablePagesWithOptions(name, schema, generation, true)
}

func (d *DB) loadTablePagesLazy(name string, schema *catalog.Table, generation uint64) (*tableData, error) {
	return d.loadTablePagesWithOptions(name, schema, generation, false)
}

func (d *DB) loadTablePagesWithOptions(name string, schema *catalog.Table, generation uint64, includeValues bool) (*tableData, error) {
	pg, err := d.tablePagerFor(name, generation)
	if err != nil {
		return nil, err
	}
	defer pg.Close()
	data, err := pg.ReadBlob()
	if err != nil {
		if !includeValues && (d.mgr != nil || walHasRecords(filepath.Join(d.path, "db.wal"))) {
			if d.mgr != nil {
				// Not read into memory, but still checked now: a damaged
				// table must fail the open, not a later query.
				verr := pg.VerifyPages()
				if verr != nil && !errors.Is(verr, os.ErrNotExist) {
					return nil, fmt.Errorf("reading table pages for %s generation %d: %w", name, generation, verr)
				}
			}
			count, countErr := pg.ReadRecordCount()
			if countErr != nil {
				if errors.Is(err, os.ErrNotExist) {
					if generation != 0 {
						return nil, fmt.Errorf("missing checkpoint table pages for %s generation %d", name, generation)
					}
					return &tableData{}, nil
				}
				return nil, countErr
			}
			return &tableData{
				deferRuntime: true,
				baseRows:     count,
				lazyPath:     d.tablePagerPath(name, generation),
				lazyPageSize: d.opts.PageSize,
				lazyOpts:     d.pagerOptions(),
				lazyCount:    count,
			}, nil
		}
		records, rerr := pg.ReadRecords()
		if rerr != nil {
			// A pages file that exists but cannot be decoded is corruption,
			// not a missing checkpoint; report the real cause.
			if _, statErr := os.Stat(d.tablePagerPath(name, generation)); statErr == nil {
				return nil, fmt.Errorf("reading table pages for %s generation %d: %w", name, generation, rerr)
			}
			if errors.Is(err, os.ErrNotExist) {
				if generation != 0 {
					return nil, fmt.Errorf("missing checkpoint table pages for %s generation %d", name, generation)
				}
				return &tableData{}, nil
			}
			return nil, err
		}
		if !includeValues {
			return &tableData{lazyRecords: records, deferRuntime: true, baseRows: len(records)}, nil
		}
		table := &tableData{}
		for _, rec := range records {
			var row rowVersion
			row, err = decodeRowVersionLazy(schema, rec.Values)
			if err != nil {
				return nil, err
			}
			table.Rows.Append(row)
		}
		return table, nil
	}
	var table tableData
	if err := json.Unmarshal(data, &table); err != nil {
		return nil, err
	}
	return &table, nil
}

func (d *DB) writeIndexPages(name string, table *catalog.Table, data *tableData, generation uint64) error {
	if table == nil {
		return nil
	}
	for _, idx := range table.Indexes {
		pg, err := d.indexPagerFor(name, idx.Name, generation)
		if err != nil {
			return err
		}
		w, err := pg.NewRecordWriter()
		if err != nil {
			_ = pg.Close()
			return err
		}
		for _, row := range data.Rows.All() {
			if row.Deleted != 0 {
				continue
			}
			payload, err := encodeIndexRecord(row.RowID, indexKeyRow(idx, table, row))
			if err == nil {
				err = w.Write(pager.Record{Key: row.RowID, Values: payload})
			}
			if err != nil {
				_ = w.Close()
				_ = pg.Close()
				return err
			}
		}
		if err := w.Close(); err != nil {
			_ = pg.Close()
			return err
		}
		if err := pg.Sync(); err != nil {
			_ = pg.Close()
			return err
		}
		if err := pg.Close(); err != nil {
			return err
		}
	}
	return nil
}

func (d *DB) verifyIndexPages(name string, table *catalog.Table, generation uint64) error {
	if table == nil {
		return nil
	}
	for _, idx := range table.Indexes {
		path := d.indexPagerPath(name, idx.Name, generation)
		info, err := os.Stat(path)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return err
		}
		if info.Size() == 0 {
			continue
		}
		pg, err := pager.OpenWithOptions(path, d.opts.PageSize, d.pagerOptions())
		if err != nil {
			return err
		}
		// Stream: holding every record of a large index in memory just to
		// validate it made open time and peak memory grow with table size.
		readErr := pg.EachRecord(func(rec pager.Record) error {
			_, err := decodeIndexRecord(rec.Values)
			return err
		})
		closeErr := pg.Close()
		if readErr != nil {
			return readErr
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return nil
}

func (d *DB) cleanupCheckpointGenerations(state persistedState, keep uint64) error {
	for name, table := range state.Catalog.Tables {
		keepFiles := make(map[string]bool)
		for _, gen := range d.tableSegs[name] {
			keepFiles[d.tablePagerPath(name, gen)] = true
		}
		for _, gen := range d.prevTableSegs[name] {
			keepFiles[d.tablePagerPath(name, gen)] = true
		}
		if len(keepFiles) == 0 {
			tableGen := d.tableGens[name]
			if tableGen == 0 {
				tableGen = keep
			}
			keepFiles[d.tablePagerPath(name, tableGen)] = true
		}
		if err := removeUnkeptGenerationFiles(filepath.Join(d.path, "table_"+safeName(name)+"_*.pages"), keepFiles); err != nil {
			return err
		}
		if segs := d.tableSegs[name]; len(segs) > 0 {
			if err := removeOldGenerationFiles(filepath.Join(d.path, "itree_"+safeName(name)+"_*.cqx"), d.indexSidecarPath(name, segs)); err != nil {
				return err
			}
		}
		for _, idx := range table.Indexes {
			idxGen := d.indexGens[name+"\x00"+idx.Name]
			if idxGen == 0 {
				idxGen = keep
			}
			if err := removeOldGenerationFiles(filepath.Join(d.path, "index_"+safeName(name)+"_"+safeName(idx.Name)+"_*.pages"), d.indexPagerPath(name, idx.Name, idxGen)); err != nil {
				return err
			}
		}
	}
	return d.sweepSidecars(state.Catalog.Tables)
}

func removeUnkeptGenerationFiles(pattern string, keep map[string]bool) error {
	matches, err := filepath.Glob(pattern)
	if err != nil {
		return err
	}
	for _, match := range matches {
		if keep[match] {
			continue
		}
		if err := os.Remove(match); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		_ = os.Remove(match + ".free")
	}
	return nil
}

func removeOldGenerationFiles(pattern, keep string) error {
	matches, err := filepath.Glob(pattern)
	if err != nil {
		return err
	}
	// Keep the current generation plus the newest other generation: a
	// concurrent handle may still be loading the previous checkpoint's
	// files, and deleting them mid-load breaks its open/refresh.
	var others []string
	for _, match := range matches {
		if match != keep {
			others = append(others, match)
		}
	}
	sort.Strings(others)
	if len(others) > 0 {
		others = others[:len(others)-1]
	}
	for _, match := range others {
		if err := os.Remove(match); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		_ = os.Remove(match + ".free")
	}
	return nil
}

func indexKey(idx catalog.Index, values map[string]any) []any {
	return indexKeyFrom(idx, func(col string) any { return values[col] })
}

func indexKeyRow(idx catalog.Index, table *catalog.Table, row rowVersion) []any {
	return indexKeyFrom(idx, func(col string) any { return row.value(table, col) })
}

func indexKeyFrom(idx catalog.Index, value func(string) any) []any {
	if len(idx.Columns) == 0 {
		return nil
	}
	key := make([]any, 0, len(idx.Columns))
	for _, col := range idx.Columns {
		key = append(key, value(col))
	}
	return key
}

func safeName(name string) string {
	var b strings.Builder
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "table"
	}
	return b.String()
}

func (d *DB) checkOpen() error {
	if d.closed.Load() {
		return ErrClosed
	}
	return nil
}

type Tx struct {
	db             *DB
	tx             *txn.Tx
	writes         persistedState
	base           persistedState // the snapshot the transaction started from, for conflict detection
	baseApplied    uint64
	gateHeld       bool // the caller holds the write gate across begin..commit
	savepoints     []savepoint
	ops            []logicalRecord
	pendingInserts []pendingInsertRun
	argChunks      [][]any
	argUsed        int
	closed         bool
	readOnly       bool
	// directMutated records that internal code wrote tx.writes directly
	// (see markDirect) instead of through statements in ops. Such a
	// transaction cannot be replayed onto a newer state, so commit
	// conflicts instead and the caller retries on fresh data.
	directMutated bool
}

// restart discards everything the transaction did and takes a new snapshot.
// The exclusive lock is needed because cloning marks the source as shared.
func (t *Tx) restart() {
	t.db.mu.Lock()
	t.writes, t.base = t.db.state.cloneWithBase()
	t.baseApplied = t.db.applied
	t.db.mu.Unlock()
	t.writes.trackWrites(true)
	t.savepoints = nil
	t.ops = nil
	t.pendingInserts = nil
	t.directMutated = false
}

type savepoint struct {
	name           string
	state          persistedState
	ops            int
	pendingInserts int
	pendingLast    int
}

type pendingInsertRun struct {
	table string
	index int
	count int
}

// directMarkerSQL is logged in Tx.ops when internal code mutates
// tx.writes directly. It is not a simple-plan statement, so the commit
// encodes a delta WAL (the exact row diff) instead of a statement log
// that would not contain the direct writes, and its presence keeps the
// commit from taking the empty-transaction shortcut.
const directMarkerSQL = "--cqlite-direct-mutation"

// markDirect records that the caller is about to write t.writes directly
// (positioned rows, no SQL executor) under a gate that proves the writes
// equivalent to the statements they replace: no triggers, constraints or
// foreign keys the executor would have enforced beyond what the caller
// checks itself. Commit then diffs the state for the WAL and CDC exactly
// as for statement writes, and conflicts (instead of replaying ops) if
// another writer committed since Begin.
func (t *Tx) markDirect() {
	if t.directMutated {
		return
	}
	t.directMutated = true
	t.flushPendingInsertLogs()
	t.ops = append(t.ops, logicalRecord{SQL: directMarkerSQL})
}

// directAllowed reports whether internal direct writes may bypass the
// statement path on this handle. Anything that observes or rewrites
// statements — an authorizer, an audit logger, policy enforcement, an
// explicit SQL transaction the statement would have joined, a read-only
// handle — keeps the SQL path, so direct writes are never observable as
// a missing statement.
func (d *DB) directAllowed() bool {
	if d.opts.ReadOnly || d.opts.Authorizer != nil || d.auditLogger() != nil || d.enforcing() {
		return false
	}
	d.explicitMu.Lock()
	tx := d.explicitTx
	d.explicitMu.Unlock()
	return tx == nil
}

// mutateDirect runs fn as one autocommit write transaction directly on
// the live state, with the same locking, WAL, checkpoint and CDC
// bookkeeping as execDirect: the write gate and cross-process writer
// lock serialize it against every other writer (so check-and-write
// inside fn is an atomic compare-and-set), the state is refreshed from
// the WAL first, and a clone taken beforehand is both the rollback
// image and the delta-WAL/CDC diff base. fn returns changed=false (or
// an error) to leave the database untouched; it must not retain
// references into the state. Callers gate on directAllowed and on the
// target schema being exactly the shape fn writes.
func (d *DB) mutateDirect(ctx context.Context, fn func(s *persistedState) (bool, error)) (bool, error) {
	if err := d.acquireWriteGate(ctx); err != nil {
		return false, err
	}
	defer d.releaseWriteGate()
	if err := d.checkOpen(); err != nil {
		return false, err
	}
	if err := d.acquireWriteLock(ctx); err != nil {
		return false, err
	}
	defer releaseDatabaseWriteLock(d.lock)
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.refreshWALLocked(); err != nil {
		return false, err
	}
	next := d.applied + 1
	d.state.ensureRuntime()
	before := deepCloneState(d.state)
	d.state.NextTx = next
	changed, err := fn(&d.state)
	if err != nil || !changed {
		d.state = before
		return false, err
	}
	if err := d.markDirty(); err != nil {
		d.state = before
		return false, err
	}
	if err := d.appendLogicalDelta(next, &before, "", nil); err != nil {
		d.state = before
		return false, err
	}
	d.applied = next
	d.recordCommitLocked(next, &before)
	if err := d.maybeCheckpointLocked(ctx); err != nil {
		return true, err
	}
	return true, nil
}

func (t *Tx) Exec(ctx context.Context, query string, args ...any) (Result, error) {
	if err := t.db.guardPolicies(ctx, query); err != nil {
		return Result{}, err
	}
	if err := t.check(); err != nil {
		return Result{}, err
	}
	if stmts, err := t.db.scriptOf(query); err != nil {
		return Result{}, err
	} else if stmts != nil {
		return runScriptExec(ctx, t, stmts, args)
	}
	if t.readOnly && isWriteKind(statementKind(query)) {
		return Result{}, ErrReadOnly
	}
	if _, err := t.db.guardStatement(query, args); err != nil {
		return Result{}, err
	}
	if ok, err := t.execTransactionControl(query); ok || err != nil {
		return Result{}, err
	}
	plan, planOK := simplePlan(query)
	if planOK && plan.kind != 'i' {
		t.writes.ensureRuntime()
	}
	res, fast, fastErr := fastSimpleDMLWithPlan(&t.writes, query, args, nil, plan, planOK)
	if fast || fastErr != nil {
		if fastErr == nil {
			t.logOpWithPlan(query, args, plan, planOK)
		}
		return res, fastErr
	}
	// A statement that takes the full path may fold staged rows into the
	// table, so log them first.
	t.flushPendingInsertLogs()
	type directResult struct {
		result Result
		fast   bool
		err    error
	}
	direct, parseErr := withQueryStatement(stripStrictOnly(query), func(stmt ast.Statement) (directResult, error) {
		_, insert := stmt.(*ast.InsertStmt)
		// The insert pending-row WAL path is safe only for positional inserts
		// recognized by simplePlan. General INSERT syntax (for example an
		// explicit column list) must first materialize a lazily loaded table so
		// the state snapshot also contains its checkpointed rows.
		if !insert || !planOK {
			t.writes.ensureRuntime()
		}
		res, fast, err := fastDirectDML(&t.writes, stmt, args)
		return directResult{res, fast, err}, nil
	})
	if parseErr == nil && (direct.fast || direct.err != nil) {
		if direct.err == nil {
			t.logOp(query, args)
		}
		return direct.result, direct.err
	}
	res, err := execute(ctx, &t.writes, query, args...)
	if err == nil {
		t.logOp(query, args)
		t.afterDDL(ctx, query)
	}
	return res, err
}

func (t *Tx) logOp(query string, args []any) {
	plan, planOK := simplePlan(query)
	t.logOpWithPlan(query, args, plan, planOK)
}

func (t *Tx) logOpWithPlan(query string, args []any, plan simpleDMLPlan, planOK bool) {
	if ref, ok := t.pendingInsertRef(plan, planOK, len(args)); ok && len(t.ops) == 0 {
		if n := len(t.pendingInserts); n > 0 && t.pendingInserts[n-1].table == ref.table && t.pendingInserts[n-1].index+t.pendingInserts[n-1].count == ref.index {
			t.pendingInserts[n-1].count++
		} else {
			t.pendingInserts = append(t.pendingInserts, pendingInsertRun{table: ref.table, index: ref.index, count: 1})
		}
		return
	}
	t.flushPendingInsertLogs()
	copied := t.copyLogArgs(args)
	t.ops = append(t.ops, logicalRecord{SQL: query, Args: copied})
}

func (t *Tx) copyLogArgs(args []any) []any {
	if len(args) == 0 {
		return nil
	}
	if len(t.argChunks) == 0 || len(t.argChunks[len(t.argChunks)-1])-t.argUsed < len(args) {
		// Grow geometrically: a fixed 8192-entry first chunk cost
		// 128 KiB on every small transaction that logged one
		// statement (cluster apply: insert + applied-index upsert),
		// while bulk loads still reach the 8192 cap in a few chunks.
		capacity := 16 << min(len(t.argChunks), 9)
		if len(args) > capacity {
			capacity = len(args)
		}
		t.argChunks = append(t.argChunks, make([]any, capacity))
		t.argUsed = 0
	}
	chunk := t.argChunks[len(t.argChunks)-1]
	end := t.argUsed + len(args)
	copied := chunk[t.argUsed:end:end]
	copy(copied, args)
	t.argUsed = end
	return copied
}

func (t *Tx) pendingInsertRef(plan simpleDMLPlan, planOK bool, argCount int) (pendingInsertRun, bool) {
	if !planOK || plan.kind != 'i' || plan.params != argCount {
		return pendingInsertRun{}, false
	}
	table, ok := t.writes.Catalog.Table(plan.table)
	if !ok || len(table.Indexes) > 0 || !canFastPositionedInsert(&t.writes, table) {
		return pendingInsertRun{}, false
	}
	data := t.writes.Tables[table.Name]
	if data == nil || len(data.Pending) == 0 {
		return pendingInsertRun{}, false
	}
	return pendingInsertRun{table: table.Name, index: len(data.Pending) - 1, count: 1}, true
}

func (t *Tx) pendingInsertLastCount() int {
	if len(t.pendingInserts) == 0 {
		return 0
	}
	return t.pendingInserts[len(t.pendingInserts)-1].count
}

func (t *Tx) flushPendingInsertLogs() {
	if len(t.pendingInserts) == 0 {
		return
	}
	for _, run := range t.pendingInserts {
		table := t.writes.Catalog.Tables[run.table]
		data := t.writes.Tables[run.table]
		if table == nil || data == nil || run.index < 0 || run.count < 0 || run.index+run.count > len(data.Pending) {
			continue
		}
		for i := run.index; i < run.index+run.count; i++ {
			row := data.Pending[i]
			t.ops = append(t.ops, logicalRecord{
				SQL:  insertSQLForTable(table),
				Args: t.copyLogArgs(row.positionedValues()),
			})
		}
	}
	t.pendingInserts = nil
}

func insertSQLForTable(t *catalog.Table) string {
	return "INSERT INTO " + t.Name + " VALUES (" + strings.TrimRight(strings.Repeat("?,", len(t.Columns)), ",") + ")"
}

func (t *Tx) Query(ctx context.Context, query string, args ...any) (*Rows, error) {
	if err := t.db.guardPolicies(ctx, query); err != nil {
		return nil, err
	}
	if err := t.check(); err != nil {
		return nil, err
	}
	if stmts, err := t.db.scriptOf(query); err != nil {
		return nil, err
	} else if stmts != nil {
		return runScriptQuery(ctx, t, stmts, args)
	}
	t.writes.materializePending()
	stateView := t.writes
	stateView.ctes = nil
	return queryRows(ctx, &stateView, query, args...)
}

func (t *Tx) Commit() error {
	return t.CommitContext(context.Background())
}

// CommitContext commits the transaction, waiting for another process to
// release the writer lock until either the database busy timeout or ctx ends.
// A canceled wait leaves the transaction open so the caller may retry.
func (t *Tx) CommitContext(ctx context.Context) error {
	defer t.db.memSafepoint()
	if err := t.check(); err != nil {
		return err
	}
	if err := t.checkDeferredKeys(); err != nil {
		return err // the transaction stays open, as in SQLite
	}
	if err := t.db.commit(ctx, t); err != nil {
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			t.closed = true
			t.tx.Close()
		}
		return err
	}
	t.closed = true
	t.tx.Close()
	return nil
}

func (t *Tx) Rollback() error {
	if t.closed {
		return nil
	}
	t.closed = true
	t.tx.Close()
	return nil
}

func (t *Tx) execTransactionControl(query string) (bool, error) {
	if cmd, ok := classifyTxCommand(query); ok {
		_, err := t.execTransactionCommand(cmd)
		return true, err
	}
	if !looksLikeTransactionControl(query) {
		return false, nil
	}
	type parsedTxControl struct {
		action string
		name   string
		valid  bool
	}
	parsed, err := withQueryStatement(query, func(stmt ast.Statement) (parsedTxControl, error) {
		txstmt, ok := stmt.(*ast.TransactionStmt)
		if !ok {
			return parsedTxControl{}, nil
		}
		name := ""
		if txstmt.Savepoint != nil {
			name = strings.ToLower(txstmt.Savepoint.Unquoted)
		}
		return parsedTxControl{action: strings.ToLower(strings.TrimSpace(string(txstmt.Action))), name: name, valid: true}, nil
	})
	if err != nil || !parsed.valid {
		return false, nil
	}
	action, name := parsed.action, parsed.name
	switch action {
	case "begin", "start", "start_transaction", "commit":
		return true, nil
	case "rollback":
		if name == "" {
			t.restart()
			return true, nil
		}
		for i := len(t.savepoints) - 1; i >= 0; i-- {
			if t.savepoints[i].name == name {
				t.writes = t.savepoints[i].state.clone()
				t.ops = t.ops[:t.savepoints[i].ops]
				t.pendingInserts = t.pendingInserts[:t.savepoints[i].pendingInserts]
				if len(t.pendingInserts) > 0 {
					t.pendingInserts[len(t.pendingInserts)-1].count = t.savepoints[i].pendingLast
				}
				t.savepoints = t.savepoints[:i+1]
				return true, nil
			}
		}
		return true, errors.New("no such savepoint: " + name)
	case "savepoint":
		if name == "" {
			return true, errors.New("savepoint name is required")
		}
		t.savepoints = append(t.savepoints, savepoint{name: name, state: t.writes.clone(), ops: len(t.ops), pendingInserts: len(t.pendingInserts), pendingLast: t.pendingInsertLastCount()})
		return true, nil
	case "release", "release_savepoint":
		if name == "" {
			return true, errors.New("savepoint name is required")
		}
		for i := len(t.savepoints) - 1; i >= 0; i-- {
			if t.savepoints[i].name == name {
				t.savepoints = t.savepoints[:i]
				return true, nil
			}
		}
		return true, errors.New("no such savepoint: " + name)
	default:
		return true, nil
	}
}

func looksLikeTransactionControl(query string) bool {
	q := strings.TrimSpace(query)
	if q == "" {
		return false
	}
	end := 0
	for end < len(q) {
		c := q[end]
		if c == ';' || c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			break
		}
		end++
	}
	first := q[:end]
	switch {
	case strings.EqualFold(first, "begin"),
		strings.EqualFold(first, "start"),
		strings.EqualFold(first, "commit"),
		strings.EqualFold(first, "end"),
		strings.EqualFold(first, "rollback"),
		strings.EqualFold(first, "savepoint"),
		strings.EqualFold(first, "release"):
		return true
	default:
		return false
	}
}

func (t *Tx) execTransactionCommand(cmd txCommand) (Result, error) {
	switch cmd.kind {
	case "begin":
		return Result{}, nil
	case "commit":
		return Result{}, nil
	case "rollback":
		t.restart()
		return Result{}, nil
	case "rollback_to":
		if cmd.name == "" {
			return Result{}, errors.New("savepoint name is required")
		}
		for i := len(t.savepoints) - 1; i >= 0; i-- {
			if t.savepoints[i].name == cmd.name {
				t.writes = t.savepoints[i].state.clone()
				t.ops = t.ops[:t.savepoints[i].ops]
				t.pendingInserts = t.pendingInserts[:t.savepoints[i].pendingInserts]
				if len(t.pendingInserts) > 0 {
					t.pendingInserts[len(t.pendingInserts)-1].count = t.savepoints[i].pendingLast
				}
				t.savepoints = t.savepoints[:i+1]
				return Result{}, nil
			}
		}
		return Result{}, errors.New("no such savepoint: " + cmd.name)
	case "savepoint":
		if cmd.name == "" {
			return Result{}, errors.New("savepoint name is required")
		}
		t.savepoints = append(t.savepoints, savepoint{name: cmd.name, state: t.writes.clone(), ops: len(t.ops), pendingInserts: len(t.pendingInserts), pendingLast: t.pendingInsertLastCount()})
		return Result{}, nil
	case "release":
		if cmd.name == "" {
			return Result{}, errors.New("savepoint name is required")
		}
		for i := len(t.savepoints) - 1; i >= 0; i-- {
			if t.savepoints[i].name == cmd.name {
				t.savepoints = t.savepoints[:i]
				return Result{}, nil
			}
		}
		return Result{}, errors.New("no such savepoint: " + cmd.name)
	default:
		return Result{}, nil
	}
}

func (t *Tx) check() error {
	if t == nil || t.closed {
		return errors.New("transaction is closed")
	}
	return t.db.checkOpen()
}

var _ = isql.Result{}

// isReturningWrite reports INSERT/UPDATE/DELETE/REPLACE ... RETURNING.
func isReturningWrite(query string) bool {
	q := strings.TrimSpace(query)
	for _, prefix := range []string{"INSERT", "UPDATE", "DELETE", "REPLACE", "WITH"} {
		if hasFoldPrefix(q, prefix) {
			return containsFold(q, "RETURNING")
		}
	}
	return false
}

// defaultMemoryLimit applies when Options.MemoryLimit is zero. Tests set it to
// run the whole suite under constant spilling; it is otherwise zero (unlimited).
var defaultMemoryLimit int64

// memSafepoint runs between statements. Over the memory limit it lets go of
// the chunks the live tables own (they copy on their next write) so that they
// can be spilled, then evicts until under the limit.
func (d *DB) memSafepoint() {
	m := d.mgr
	if m == nil || !m.due() {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.state.mgr = m
	for _, data := range d.state.Tables {
		if data != nil && data.Rows.mgr != nil {
			data.Rows.sealAll()
			data.sealTrees()
		}
	}
	m.enforce(nil)
	m.afterSafepoint.Store(m.resident.Load())
}

// hasFoldPrefix/containsFold avoid case-folding a copy of the whole
// statement on hot paths.
func containsFold(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if strings.EqualFold(s[i:i+len(sub)], sub) {
			return true
		}
	}
	return false
}
