package cqlite

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/oarkflow/cqlite/internal/blobstore"
	"github.com/oarkflow/cqlite/internal/btree"
	"github.com/oarkflow/cqlite/internal/catalog"
)

// Paged storage (Options.PagedStorage). A checkpoint keeps each table as row
// chunks and index nodes in an append-only data file, writing only those that
// changed, and records where each table starts in the checkpoint metadata. Open
// attaches to those starting points: rows and index entries are read when a
// query first touches them.
//
// The data file is flushed before the metadata that points into it is written,
// and nothing in it is overwritten, so a crash leaves the previous checkpoint
// whole.

// forcePaged lets the tests run the whole suite over paged storage.
// pagedCacheBytes bounds the rows and index leaves a paged database keeps in
// memory when Options.MemoryLimit is zero.
var pagedCacheBytes int64 = 128 << 20

// hasDataFile reports whether the directory holds a paged database.
func hasDataFile(dir string) bool {
	names, _ := filepath.Glob(filepath.Join(dir, "data_*.cqs"))
	return len(names) > 0
}

var forcePaged bool

// dataCompactSlack is how far the data file may outgrow twice its size after
// the last rewrite before a checkpoint rewrites it.
var dataCompactSlack int64 = 64 << 20

type dataRef struct {
	Off int64 `json:"off"`
	Len int   `json:"len"`
}

type dataFile struct {
	name  string // file name inside the database directory
	blobs *blobstore.Store
	// base is the file's size just after it was last written whole.
	base int64
}

func (d *DB) dataAEAD() (cipher.AEAD, error) {
	if len(d.key) == 0 {
		return nil, nil
	}
	block, err := aes.NewCipher(d.key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

func (d *DB) openDataFile(name string) (*dataFile, error) {
	aead, err := d.dataAEAD()
	if err != nil {
		return nil, err
	}
	blobs, err := blobstore.Open(filepath.Join(d.path, name), aead, d.opts.ReadOnly)
	if err != nil {
		return nil, err
	}
	return &dataFile{name: name, blobs: blobs}, nil
}

// useDataFile makes name the current data file. Handles on earlier files stay
// open until Close: snapshots may still read from them.
func (d *DB) useDataFile(name string, base int64) error {
	if d.data == nil || d.data.name != name {
		f, err := d.openDataFile(name)
		if err != nil {
			return err
		}
		d.retireDataFile()
		d.data = f
	}
	d.data.base = base
	return nil
}

func (d *DB) retireDataFile() {
	d.dropCompaction()
	if d.data != nil {
		d.oldData = append(d.oldData, d.data)
		d.data = nil
	}
}

func (d *DB) closeDataFiles() error {
	d.retireDataFile()
	var errs []error
	for _, f := range d.oldData {
		errs = append(errs, f.blobs.Close())
	}
	d.oldData = nil
	return errors.Join(errs...)
}

// persistTable writes what changed in a table and returns its descriptor.
func persistTable(store *blobstore.Store, schema *catalog.Table, t *tableData) (dataRef, error) {
	if t.deferRuntime || t.rowids == nil || t.indexes == nil {
		t.rebuildRuntime(schema)
	}
	// Keep an id tree even while ids run in sequence: building one when the
	// first insert breaks the sequence would read every row.
	if t.rowidsDense {
		t.undenseRowIDs(t.Rows.Len())
	}
	rows, err := t.Rows.persist(store)
	if err != nil {
		return dataRef{}, err
	}
	put := func(b, part []byte) []byte {
		return append(binary.AppendUvarint(b, uint64(len(part))), part...)
	}
	fp := sidecarFingerprint(schema, "", 0)
	desc := put(nil, fp[:])
	desc = put(desc, rows)
	dense := byte(0)
	if t.rowidsDense {
		dense = 1
	}
	desc = append(desc, dense)
	desc = binary.AppendVarint(desc, t.rowidBase)
	ids, err := t.rowids.Persist(store)
	if err != nil {
		return dataRef{}, err
	}
	desc = put(desc, ids)
	names := make([]string, 0, len(t.indexes))
	for name := range t.indexes {
		names = append(names, name)
	}
	slices.Sort(names)
	desc = binary.AppendUvarint(desc, uint64(len(names)))
	for _, name := range names {
		tree, err := t.indexes[name].Persist(store)
		if err != nil {
			return dataRef{}, err
		}
		desc = put(put(desc, []byte(name)), tree)
	}
	ref, err := store.Append(desc)
	return dataRef{ref.Off, ref.Len}, err
}

var errTableDesc = errors.New("cqlite: stored table description corrupt")

// openTable attaches to a table a checkpoint persisted. Nothing but its
// descriptor is read.
func (d *DB) openTable(schema *catalog.Table, at dataRef) (*tableData, error) {
	store := d.data.blobs
	desc, err := store.Read(btree.Ref{Off: at.Off, Len: at.Len})
	if err != nil {
		return nil, err
	}
	bad := false
	part := func() []byte {
		n, ok := takeUint(&desc)
		if !ok || n > uint64(len(desc)) {
			bad, desc = true, nil
			return nil
		}
		out := desc[:n]
		desc = desc[n:]
		return out
	}
	fp := part()
	rows, err := openRowStore(store, d.mgr, part())
	if err != nil || bad || len(desc) == 0 {
		return nil, errors.Join(errTableDesc, err)
	}
	t := &tableData{Rows: rows, baseRows: rows.Len()}
	t.rowidsDense = desc[0] == 1
	base, k := binary.Varint(desc[1:])
	if k <= 0 {
		return nil, errTableDesc
	}
	t.rowidBase, desc = base, desc[1+k:]
	want := sidecarFingerprint(schema, "", 0)
	if string(fp) != string(want[:]) {
		// The schema moved since the indexes were written: build them again.
		t.deferRuntime = true
		return t, nil
	}
	var sp *chunkMgr = d.mgr
	tree := func(image []byte) (*btree.Tree, error) {
		if sp == nil {
			return btree.Open(store, nil, image)
		}
		return btree.Open(store, sp, image)
	}
	if t.rowids, err = tree(part()); err != nil {
		return nil, err
	}
	n, ok := takeUint(&desc)
	if !ok || n > uint64(len(desc)) {
		return nil, errTableDesc
	}
	t.indexes = make(map[string]*btree.Tree, n)
	for range n {
		name := string(part())
		if t.indexes[name], err = tree(part()); err != nil {
			return nil, err
		}
	}
	if bad || len(desc) != 0 {
		return nil, errTableDesc
	}
	t.treesValid, t.runtimeStored = true, true
	return t, nil
}

// persistTables writes every table to the data file and makes it durable. It
// returns what the checkpoint metadata must record. Unchanged chunks and index
// nodes cost nothing, so no table needs to be known dirty.
func (d *DB) persistTables(state persistedState, gen uint64) (name string, base int64, refs map[string]dataRef, err error) {
	newFile := func() (*dataFile, error) {
		return d.openDataFile("data_" + strconv.FormatUint(gen, 10) + ".cqs")
	}
	whole := d.data == nil
	grown := !whole && d.data.blobs.Size() > 2*d.data.base+dataCompactSlack
	var moving *compaction
	if grown {
		// Close waits for the copier: no statement is held up by it, and a
		// process that only ever runs briefly must still shrink its file.
		if d.compact != nil && d.closed.Load() {
			<-d.compact.ready
		}
		moving = d.takeCompaction()
		whole = moving == nil && d.closed.Load()
	}
	switch {
	case moving != nil:
		moving.file.blobs.SetMoves(moving.from, moving.moved)
		defer moving.file.blobs.SetMoves(nil, nil)
		d.retireDataFile()
		d.data, whole = moving.file, true
	case whole:
		f, err := newFile()
		if err != nil {
			return "", 0, nil, err
		}
		d.retireDataFile()
		d.data = f
	default:
		if err := d.data.blobs.Refresh(); err != nil {
			return "", 0, nil, err
		}
	}
	refs = make(map[string]dataRef, len(state.Tables))
	for table, data := range state.Tables {
		schema := state.Catalog.Tables[table]
		if schema == nil || data == nil {
			continue
		}
		if err := data.materializeLazy(schema); err != nil {
			return "", 0, nil, err
		}
		if refs[table], err = persistTable(d.data.blobs, schema, data); err != nil {
			return "", 0, nil, fmt.Errorf("store table %s: %w", table, err)
		}
	}
	if err := d.data.blobs.Sync(); err != nil {
		return "", 0, nil, err
	}
	if whole {
		d.data.base = d.data.blobs.Size()
		if moving != nil {
			d.data.base = moving.live
		}
		if err := syncDir(d.path); err != nil {
			return "", 0, nil, err
		}
	}
	if c := d.compact; c != nil {
		c.note(refs)
	} else if grown && !whole {
		f, err := newFile()
		if err != nil {
			return "", 0, nil, err
		}
		d.compact = startCompaction(f, d.data.blobs, refs)
	}
	return d.data.name, d.data.base, refs, nil
}

// removeStaleDataFiles deletes data files the committed checkpoint no longer
// points at.
func (d *DB) removeStaleDataFiles() error {
	entries, err := os.ReadDir(d.path)
	if err != nil {
		return err
	}
	for _, e := range entries {
		n := e.Name()
		if strings.HasPrefix(n, "data_") && strings.HasSuffix(n, ".cqs") && (d.data == nil || n != d.data.name) && (d.compact == nil || n != d.compact.file.name) {
			if err := os.Remove(filepath.Join(d.path, n)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}
	return nil
}
