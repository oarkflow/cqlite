package cqlite

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/oarkflow/cqlite/internal/btree"
	"github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/spill"
)

// Persisted index trees ("index sidecars").
//
// The first time a table loaded from a given list of checkpoint segments has
// its index trees built, the leaves of every runtime index are written to one
// file beside the segments (write behind). When the table is later opened from
// exactly that segment list, the trees are attached to the stored leaves
// instead of being rebuilt row by row: no key is recomputed, no leaf is split,
// and with a memory limit no leaf is resident until a lookup reaches it.
//
// The sidecar is only an accelerator, never a source of truth. It is used
// only when all of the following hold, and otherwise the trees are rebuilt as
// before:
//
//   - the file exists, its checksum verifies, and its fingerprint matches. The
//     fingerprint covers the exact segment list, the live row count and every
//     schema property that decides index keys (column identity, type,
//     collation, generated expression, primary key, the index definitions);
//   - the table is still exactly what the segments describe: its row store has
//     not been written since load (rowStore.gen), nothing is staged, so row
//     positions are the ones the writer saw;
//   - it has every index the schema needs.
//
// Index values hold row positions. Loading the same segment list always yields
// the same row order, and the writer only runs when no row is deleted, so the
// positions it stores are the ones a later load will produce.
//
// File layout (little endian):
//
//	header  magic[8] fingerprint[32] liveRows u64
//	body    leaf images, back to back
//	dir     nIndexes u32; per index: nameLen u16, name, nLeaves u32;
//	        per leaf: minLen u32, min, entries u32, bodyOffset u64, imageLen u32
//	footer  dirOff u64, dirLen u64, crc32 u32 (header..footer so far), magic[8]

const (
	sidecarMagic     = "CQIDXTR1"
	sidecarHeaderLen = 8 + 32 + 8
	sidecarFooterLen = 8 + 8 + 4 + 8
)

var errSidecar = errors.New("cqlite: index sidecar unusable")

// Counters for tests and diagnostics.
var (
	sidecarLoads     atomic.Int64
	sidecarFallbacks atomic.Int64
)

// sidecarDisabled reports the CQLITE_DISABLE_INDEX_SIDECAR kill switch: when
// set to anything but "" or "0", sidecars are neither read nor written and
// indexes are rebuilt at open as before. Existing files are left alone.
func sidecarDisabled() bool {
	v := os.Getenv("CQLITE_DISABLE_INDEX_SIDECAR")
	return v != "" && v != "0"
}

// indexSidecarRef points a freshly loaded table at its sidecar.
type indexSidecarRef struct {
	path    string
	segsKey string // identifies the exact segment list
	rows    int    // live rows the segments hold
	exists  bool
	// loadGen and loadRows describe the row store right after load; the table
	// is pristine while they still hold.
	loadGen  uint64
	loadRows int
}

// sidecarMinRows is the table size below which rebuilding is cheaper than a
// file.
const sidecarMinRows = 4096

func segsKey(segs []uint64) string {
	h := sha256.New()
	for _, g := range segs {
		h.Write(binary.LittleEndian.AppendUint64(nil, g))
	}
	return fmt.Sprintf("%x", h.Sum(nil)[:8])
}

func (d *DB) indexSidecarPath(table string, segs []uint64) string {
	last := uint64(0)
	if len(segs) > 0 {
		last = segs[len(segs)-1]
	}
	return filepath.Join(d.path, "itree_"+safeName(table)+"_"+strconv.FormatUint(last, 10)+"_"+segsKey(segs)+".cqx")
}

// newSidecarRef records where a table loaded from segs would find its
// sidecar. Call it once the table is loaded.
func (d *DB) newSidecarRef(name string, td *tableData, segs []uint64) {
	// Sidecars hold index keys in the clear, so an encrypted database has none.
	if td == nil || !td.deferRuntime || td.baseRows < sidecarMinRows || sidecarDisabled() || len(d.key) > 0 {
		return
	}
	p := d.indexSidecarPath(name, segs)
	td.sidecar = &indexSidecarRef{
		path: p, segsKey: segsKey(segs), rows: td.baseRows, exists: fileExists(p),
		loadGen: td.Rows.gen, loadRows: td.Rows.Len(),
	}
}

// sidecarFingerprint hashes everything that decides what the index trees
// contain for a given segment. Volatile schema fields (next rowid, schema
// version) are deliberately left out: they change without invalidating it.
func sidecarFingerprint(schema *catalog.Table, segs string, rows int) [32]byte {
	type col struct {
		ID                 uint32
		Name, DeclType     string
		Type               catalog.Type
		Collation          string
		Generated          string
		Stored, PrimaryKey bool
	}
	cols := make([]col, len(schema.Columns))
	for i, c := range schema.Columns {
		cols[i] = col{c.ID, c.Name, c.DeclType, c.Type, c.Collation, c.Generated, c.Stored, c.PrimaryKey}
	}
	raw, _ := json.Marshal(struct {
		V       int
		Name    string
		Cols    []col
		PK      []string
		NoRowID bool
		Strict  bool
		Indexes []catalog.Index
		Segs    string
		Rows    int
	}{1, schema.Name, cols, schema.PrimaryKeyColumns, schema.WithoutRowID, schema.Strict, schema.Indexes, segs, rows})
	return sha256.Sum256(raw)
}

// runtimeIndexNames lists the indexes the runtime keeps trees for, in the
// order rebuildRuntime creates them.
func sidecarIndexNames(schema *catalog.Table) []string {
	var names []string
	seen := map[string]bool{}
	forEachRuntimeIndex(schema, func(idx catalog.Index) {
		if len(idx.Columns) > 0 && !seen[idx.Name] {
			seen[idx.Name] = true
			names = append(names, idx.Name)
		}
	})
	return names
}

type sidecarLeaf struct {
	min       []byte
	n         int
	off       int64
	imageSize int
}

// writeIndexSidecar writes the table's runtime index trees to ref.path. It is
// best effort: any error leaves no file behind and the next open simply
// rebuilds the indexes. The caller guarantees no row is deleted and the rows
// are the ones the segment list describes.
func (t *tableData) writeIndexSidecar(ref *indexSidecarRef, schema *catalog.Table) (err error) {
	names := sidecarIndexNames(schema)
	if len(names) == 0 || t.indexes == nil {
		return errSidecar
	}
	n := t.Rows.Len()
	tmp, err := os.CreateTemp(filepath.Dir(ref.path), ".itree-*.tmp")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			tmp.Close()
			os.Remove(tmp.Name())
		}
	}()
	crc := crc32.NewIEEE()
	bw := bufio.NewWriterSize(io.MultiWriter(tmp, crc), 256<<10)
	var written int64
	put := func(b []byte) error {
		written += int64(len(b))
		_, err := bw.Write(b)
		return err
	}
	fp := sidecarFingerprint(schema, ref.segsKey, n)
	hdr := append(append([]byte(sidecarMagic), fp[:]...), binary.LittleEndian.AppendUint64(nil, uint64(n))...)
	if err = put(hdr); err != nil {
		return err
	}

	dirs := make([][]sidecarLeaf, len(names))
	for ni, iname := range names {
		tr := t.indexes[iname]
		if tr == nil {
			return errSidecar
		}
		err = tr.EachLeaf(func(keys, values [][]byte) error {
			for i := range keys {
				v := values[i]
				if len(v) < 8 || (len(v)-8)%8 != 0 {
					return errSidecar
				}
				for o := 8; o < len(v); o += 8 {
					if binary.LittleEndian.Uint64(v[o:]) >= uint64(n) {
						return errSidecar
					}
				}
			}
			img := btree.EncodeLeafImage(keys, values)
			dirs[ni] = append(dirs[ni], sidecarLeaf{
				min: append([]byte(nil), keys[0]...), n: len(keys),
				off: written - sidecarHeaderLen, imageSize: len(img),
			})
			return put(img)
		})
		if err != nil {
			return err
		}
	}

	dirOff := written - sidecarHeaderLen
	var dir []byte
	dir = binary.LittleEndian.AppendUint32(dir, uint32(len(names)))
	for ni, iname := range names {
		dir = binary.LittleEndian.AppendUint16(dir, uint16(len(iname)))
		dir = append(dir, iname...)
		dir = binary.LittleEndian.AppendUint32(dir, uint32(len(dirs[ni])))
		for _, l := range dirs[ni] {
			dir = binary.LittleEndian.AppendUint32(dir, uint32(len(l.min)))
			dir = append(dir, l.min...)
			dir = binary.LittleEndian.AppendUint32(dir, uint32(l.n))
			dir = binary.LittleEndian.AppendUint64(dir, uint64(l.off))
			dir = binary.LittleEndian.AppendUint32(dir, uint32(l.imageSize))
		}
	}
	if err = put(dir); err != nil {
		return err
	}
	var foot []byte
	foot = binary.LittleEndian.AppendUint64(foot, uint64(dirOff))
	foot = binary.LittleEndian.AppendUint64(foot, uint64(len(dir)))
	if err = put(foot); err != nil {
		return err
	}
	if err = bw.Flush(); err != nil {
		return err
	}
	tail := binary.LittleEndian.AppendUint32(nil, crc.Sum32())
	tail = append(tail, sidecarMagic...)
	if _, err = tmp.Write(tail); err != nil {
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), ref.path)
}

// prepareIndexSidecar attaches the table's index trees to its sidecar when the
// table is still exactly what its segments describe. It must run before the
// rows are materialised. When there is no usable sidecar and the table is
// pristine, it arranges for one to be written once the trees are built.
func (t *tableData) prepareIndexSidecar(schema *catalog.Table) {
	ref := t.sidecar
	t.sidecar = nil
	if ref == nil || schema == nil {
		return
	}
	pristine := t.Rows.gen == ref.loadGen && t.Rows.Len() == ref.loadRows && len(t.Pending) == 0
	if !pristine {
		return
	}
	if ref.exists {
		if trees, err := t.loadIndexSidecar(ref, schema); err == nil {
			sidecarLoads.Add(1)
			t.loadedIdx, t.loadedIdxRows = trees, ref.rows
			return
		}
		sidecarFallbacks.Add(1)
	}
	t.sidecarWrite = ref
}

func (t *tableData) loadIndexSidecar(ref *indexSidecarRef, schema *catalog.Table) (map[string]*btree.Tree, error) {
	f, err := os.Open(ref.path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	size := st.Size()
	if size < sidecarHeaderLen+4+sidecarFooterLen {
		return nil, errSidecar
	}
	foot := make([]byte, sidecarFooterLen)
	if _, err := f.ReadAt(foot, size-sidecarFooterLen); err != nil {
		return nil, err
	}
	if string(foot[20:]) != sidecarMagic {
		return nil, errSidecar
	}
	dirOff := int64(binary.LittleEndian.Uint64(foot[0:]))
	dirLen := int64(binary.LittleEndian.Uint64(foot[8:]))
	wantCRC := binary.LittleEndian.Uint32(foot[16:])
	if dirOff < sidecarHeaderLen || dirLen < 4 || dirOff+sidecarHeaderLen+dirLen+sidecarFooterLen != size {
		return nil, errSidecar
	}
	hdr := make([]byte, sidecarHeaderLen)
	if _, err := f.ReadAt(hdr, 0); err != nil {
		return nil, err
	}
	if string(hdr[:8]) != sidecarMagic {
		return nil, errSidecar
	}
	live := int(binary.LittleEndian.Uint64(hdr[40:]))
	fp := sidecarFingerprint(schema, ref.segsKey, ref.rows)
	if live != ref.rows || !bytes.Equal(hdr[8:40], fp[:]) {
		return nil, errSidecar
	}

	// One sequential pass verifies the whole file. With a spill manager the
	// leaf images are copied into the spill file as they stream by; without
	// one they are only checksummed here and read again one leaf at a time
	// while the tree is built, so no second copy of the index is ever held.
	crc := crc32.NewIEEE()
	crc.Write(hdr)
	bodyLen := dirOff
	body := io.TeeReader(io.NewSectionReader(f, sidecarHeaderLen, bodyLen), crc)
	mgr := t.Rows.mgr
	var base int64
	if mgr != nil {
		if base, err = mgr.importFrom(body, bodyLen); err != nil {
			return nil, err
		}
	} else if _, err = io.CopyBuffer(io.Discard, body, make([]byte, 256<<10)); err != nil {
		return nil, err
	}
	dir := make([]byte, dirLen)
	if _, err := io.ReadFull(io.TeeReader(io.NewSectionReader(f, sidecarHeaderLen+dirOff, dirLen), crc), dir); err != nil {
		return nil, err
	}
	crc.Write(foot[:16])
	if crc.Sum32() != wantCRC {
		return nil, errSidecar
	}

	var scratch []byte // reused by Load: decoding copies out of it

	// Parse the directory (bounds-checked: the checksum guards bit rot, not a
	// hand-edited file).
	r := dirReader{b: dir}
	nIdx := r.u32()
	refs := make(map[string][]btree.LeafRef, nIdx)
	for i := uint32(0); i < nIdx && !r.bad; i++ {
		name := string(r.bytes(int(r.u16())))
		nl := r.u32()
		lr := make([]btree.LeafRef, 0, min(int(nl), 1<<20))
		for j := uint32(0); j < nl && !r.bad; j++ {
			mn := append([]byte(nil), r.bytes(int(r.u32()))...)
			n := int(r.u32())
			off := int64(r.u64())
			ln := int(r.u32())
			if off < 0 || ln <= 0 || n <= 0 || off+int64(ln) > bodyLen {
				return nil, errSidecar
			}
			ref := btree.LeafRef{Min: mn, N: n}
			if mgr != nil {
				ref.Loc = spill.Extent{Off: base + off, Len: ln}
			} else {
				off, ln := off, ln
				ref.Load = func() ([]byte, error) {
					if cap(scratch) < ln {
						scratch = make([]byte, ln)
					}
					scratch = scratch[:ln]
					_, err := f.ReadAt(scratch, sidecarHeaderLen+off)
					return scratch, err
				}
			}
			lr = append(lr, ref)
		}
		refs[name] = lr
	}
	if r.bad || len(r.b) != 0 {
		return nil, errSidecar
	}

	trees := make(map[string]*btree.Tree, len(refs))
	for _, name := range sidecarIndexNames(schema) {
		lr, ok := refs[name]
		if !ok {
			return nil, errSidecar
		}
		var sp spill.Manager
		if mgr != nil {
			sp = mgr
		}
		tr, err := btree.FromLeaves(sp, lr)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", errSidecar, err)
		}
		trees[name] = tr
	}
	return trees, nil
}

type dirReader struct {
	b   []byte
	bad bool
}

func (r *dirReader) bytes(n int) []byte {
	if n < 0 || n > len(r.b) {
		r.bad = true
		r.b = nil
		return nil
	}
	out := r.b[:n]
	r.b = r.b[n:]
	return out
}
func (r *dirReader) u16() uint16 {
	if b := r.bytes(2); len(b) == 2 {
		return binary.LittleEndian.Uint16(b)
	}
	return 0
}
func (r *dirReader) u32() uint32 {
	if b := r.bytes(4); len(b) == 4 {
		return binary.LittleEndian.Uint32(b)
	}
	return 0
}
func (r *dirReader) u64() uint64 {
	if b := r.bytes(8); len(b) == 8 {
		return binary.LittleEndian.Uint64(b)
	}
	return 0
}

// removeSidecars deletes every index sidecar and unfinished sidecar file.
func (d *DB) removeSidecars() error {
	entries, err := os.ReadDir(d.path)
	if err != nil {
		return err
	}
	for _, e := range entries {
		n := e.Name()
		if strings.HasPrefix(n, "itree_") && strings.HasSuffix(n, ".cqx") ||
			strings.HasPrefix(n, ".itree-") && strings.HasSuffix(n, ".tmp") {
			if err := os.Remove(filepath.Join(d.path, n)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}
	return nil
}

// sweepSidecars removes sidecars of tables that no longer exist and temp files
// a crashed writer left behind. A temp file younger than an hour may belong
// to a writer in another process, so it is left alone.
func (d *DB) sweepSidecars(tables map[string]*catalog.Table) error {
	prefixes := make([]string, 0, len(tables))
	for name := range tables {
		prefixes = append(prefixes, "itree_"+safeName(name)+"_")
	}
	entries, err := os.ReadDir(d.path)
	if err != nil {
		return err
	}
	for _, e := range entries {
		n := e.Name()
		switch {
		case strings.HasPrefix(n, "itree_") && strings.HasSuffix(n, ".cqx"):
			owned := false
			for _, p := range prefixes {
				if strings.HasPrefix(n, p) {
					owned = true
					break
				}
			}
			if !owned {
				if err := os.Remove(filepath.Join(d.path, n)); err != nil && !errors.Is(err, os.ErrNotExist) {
					return err
				}
			}
		case strings.HasPrefix(n, ".itree-") && strings.HasSuffix(n, ".tmp"):
			if info, err := e.Info(); err == nil && time.Since(info.ModTime()) > time.Hour {
				_ = os.Remove(filepath.Join(d.path, n))
			}
		}
	}
	return nil
}
