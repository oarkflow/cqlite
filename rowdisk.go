package cqlite

import (
	"encoding/binary"
	"errors"
	"math"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/oarkflow/cqlite/internal/btree"
)

// Stored row chunks. persist writes the chunks a blob store does not hold yet,
// and openRowStore attaches a row store to them: a chunk is read when a row in
// it is first used, and a page of chunk refs when one of its chunks is. A
// stored chunk is sealed, so writing a row copies its chunk, and the copy has
// no stored form until the next persist.

type storedBlob struct {
	store btree.NodeStore
	ref   btree.Ref
}

// lazyPage is the state of a chunk page that has a stored form.
type lazyPage struct {
	storedBlob
	mu     sync.Mutex
	unread atomic.Bool
	base   int // index of the page's first chunk
	rows   int // rows in the store the page belongs to
}

var errRowDesc = errors.New("cqlite: stored row directory corrupt")

func appendRef(b []byte, r btree.Ref) []byte {
	b = binary.AppendUvarint(b, uint64(r.Off))
	return binary.AppendUvarint(b, uint64(r.Len))
}

func takeUint(b *[]byte) (uint64, bool) {
	v, k := binary.Uvarint(*b)
	if k <= 0 {
		return 0, false
	}
	*b = (*b)[k:]
	return v, true
}

func takeRef(b *[]byte) (btree.Ref, bool) {
	off, ok1 := takeUint(b)
	n, ok2 := takeUint(b)
	return btree.Ref{Off: int64(off), Len: int(n)}, ok1 && ok2
}

// persist stores what changed and returns the description openRowStore needs.
// The store must be quiescent.
func (s *rowStore) persist(store btree.NodeStore) ([]byte, error) {
	keep := (s.n + rowChunkSize - 1) >> rowChunkShift
	if keep != s.nchunks {
		s.truncateChunks(keep)
	}
	desc := binary.AppendUvarint(nil, uint64(s.n))
	for pi, p := range s.pages {
		if p.disk == nil || p.disk.store != store {
			var image []byte
			for ci := pi << chunkPageShift; ci < min(s.nchunks, (pi+1)<<chunkPageShift); ci++ {
				ref, err := s.persistChunk(store, ci)
				if err != nil {
					return nil, err
				}
				image = appendRef(image, ref)
			}
			ref, err := store.Append(image)
			if err != nil {
				return nil, err
			}
			p.disk = &lazyPage{storedBlob: storedBlob{store, ref}, base: pi << chunkPageShift, rows: s.n}
		}
		desc = appendRef(desc, p.disk.ref)
	}
	return desc, nil
}

func (s *rowStore) persistChunk(store btree.NodeStore, ci int) (btree.Ref, error) {
	c := s.at(ci)
	if d := c.disk.Load(); d != nil {
		if d.store == store {
			return d.ref, nil
		}
		// Moving to another file: copy the image, decoding nothing.
		var ref btree.Ref
		var copied bool
		if m, ok := store.(btree.Mover); ok {
			ref, copied = m.Moves(d.store)[d.ref.Off]
		}
		if !copied {
			image, err := d.store.Read(d.ref)
			if err != nil {
				return btree.Ref{}, err
			}
			if ref, err = store.Append(image); err != nil {
				return ref, err
			}
		}
		c.disk.Store(&storedBlob{store, ref})
		return ref, nil
	}
	rows := c.get()
	if left := s.n - ci<<rowChunkShift; len(rows) > left {
		// Rows past the end are not part of the store: store a chunk without them.
		rows = rows[:left]
	}
	ref, err := storeChunk(store, c, rows)
	if err == nil {
		s.mgr.release(c)
	}
	return ref, err
}

// release lets go of a chunk just stored, if memory is over the limit: a
// checkpoint reads back what had been spilled, and must not end up holding it.
func (m *chunkMgr) release(c *rowChunk) {
	if m.over() && c.disk.Load() != nil {
		c.evict(m)
	}
}

// storeChunk appends rows, the contents of chunk c or a leading part of them.
func storeChunk(store btree.NodeStore, c *rowChunk, rows []rowVersion) (btree.Ref, error) {
	buf := chunkBufs.Get().(*[]byte)
	defer chunkBufs.Put(buf)
	image, ok := encodeChunk((*buf)[:0], rows)
	if !ok {
		image, ok = encodeChunk(image[:0], storageClasses(rows))
	}
	if !ok {
		return btree.Ref{}, errors.New("cqlite: a row has a value with no stored form")
	}
	*buf = image
	ref, err := store.Append(image) // which keeps a copy, not the buffer
	if err != nil {
		return ref, err
	}
	c.sealed.Store(true)
	if len(rows) == c.n {
		c.disk.Store(&storedBlob{store, ref})
	}
	return ref, nil
}

// storageClasses returns a copy of rows with the Go integer and float types
// that a row can be handed reduced to int64 and float64, as every saved form
// of a row reduces them.
func storageClasses(rows []rowVersion) []rowVersion {
	out := append([]rowVersion(nil), rows...)
	for i := range out {
		pos := append([]any(nil), out[i].Pos...)
		for j, v := range pos {
			switch x := v.(type) {
			case int:
				pos[j] = int64(x)
			case int8:
				pos[j] = int64(x)
			case int16:
				pos[j] = int64(x)
			case int32:
				pos[j] = int64(x)
			case uint8:
				pos[j] = int64(x)
			case uint16:
				pos[j] = int64(x)
			case uint32:
				pos[j] = int64(x)
			case uint:
				if uint64(x) <= math.MaxInt64 {
					pos[j] = int64(x)
				}
			case uint64:
				if x <= math.MaxInt64 {
					pos[j] = int64(x)
				}
			case float32:
				pos[j] = float64(x)
			}
		}
		out[i].Pos = pos
	}
	return out
}

// openRowStore returns the store a persist description names. Only the
// description is used: nothing is read from the blob store.
func openRowStore(store btree.NodeStore, mgr *chunkMgr, desc []byte) (rowStore, error) {
	n, ok := takeUint(&desc)
	s := rowStore{n: int(n), mgr: mgr, id: rowStoreIDs.Add(1), pageID: rowStoreIDs.Add(1)}
	s.sharedUpTo = s.n
	s.nchunks = (s.n + rowChunkSize - 1) >> rowChunkShift
	for pi := 0; ok && pi < (s.nchunks+chunkPageMask)>>chunkPageShift; pi++ {
		var ref btree.Ref
		if ref, ok = takeRef(&desc); ok {
			p := &chunkPage{disk: &lazyPage{storedBlob: storedBlob{store, ref}, base: pi << chunkPageShift, rows: s.n}}
			p.disk.unread.Store(true)
			s.pages = append(s.pages, p)
		}
	}
	if !ok || len(desc) != 0 {
		return rowStore{}, errRowDesc
	}
	return s, nil
}

// expand reads a page's chunk refs and installs unread chunks for them.
func (p *chunkPage) expand(mgr *chunkMgr) {
	d := p.disk
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.unread.Load() {
		return
	}
	image, err := d.store.Read(d.ref)
	if err != nil {
		panic("cqlite: row chunk directory unreadable: " + err.Error())
	}
	for i := 0; i <= chunkPageMask && len(image) > 0; i++ {
		ref, ok := takeRef(&image)
		if !ok {
			panic("cqlite: row chunk directory corrupt")
		}
		p.c[i] = storedChunk(storedBlob{d.store, ref}, min(rowChunkSize, d.rows-(d.base+i)<<rowChunkShift), mgr)
	}
	d.unread.Store(false) // publishes p.c
}

func storedChunk(blob storedBlob, n int, mgr *chunkMgr) *rowChunk {
	c := &rowChunk{n: n, mgr: mgr, mark: new(atomic.Int32)}
	c.mark.Store(int32(n))
	c.sealed.Store(true)
	c.disk.Store(&blob)
	if mgr != nil {
		c.cell = new(atomic.Int64)
		cell := c.cell
		runtime.AddCleanup(c, func(m *chunkMgr) { m.resident.Add(-cell.Swap(0)) }, mgr)
		mgr.register(c)
	}
	return c
}

// loadStored reads a stored chunk's rows; callers hold no lock.
func (c *rowChunk) loadStored(blob *storedBlob) []rowVersion {
	c.mu.Lock()
	if d := c.d.Load(); d != nil {
		c.mu.Unlock()
		return d.rows
	}
	image, err := blob.store.Read(blob.ref)
	var rows []rowVersion
	if err == nil {
		rows, err = decodeChunk(image, c.n)
	}
	if err != nil {
		c.mu.Unlock()
		panic("cqlite: stored row chunk unreadable: " + err.Error())
	}
	c.d.Store(&chunkData{rows: rows})
	c.last.Store(nil)
	c.ref.Store(true)
	if c.mgr != nil {
		c.mgr.account(c, estimateChunk(rows))
	}
	c.mu.Unlock()
	if c.mgr != nil {
		c.mgr.enforce(c)
	}
	return rows
}
