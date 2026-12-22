package cqlite

import (
	"encoding/binary"
	"errors"
	"math"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"weak"

	"github.com/oarkflow/cqlite/internal/spill"
)

// Spilling row chunks to disk.
//
// With a memory limit set, rowStore chunks that nothing can still modify in
// place are written to a spill file and dropped from memory; the next read
// decodes them again. A chunk is safe to spill when it is
//
//   - clean: its rows equal the copy already on disk, or
//   - sealed: a Fork gave up ownership, so no store will write it in place.
//
// A chunk its owner has just filled (Append moved on to the next one) can also
// be spilled by that owner. Pointers returned by Ref/Mut stay valid as memory
// (the garbage collector keeps the old slice alive) but are not written back,
// which is why only chunks that cannot be modified are evicted behind them.

// chunkMgr accounts resident chunk bytes and owns the spill file.
type chunkMgr struct {
	limit    int64
	resident atomic.Int64

	mu   sync.Mutex // ring and hand
	ring []func() spill.Evictable
	hand int
	live sync.Map // owner ids that can still write the nodes they own

	fmu  sync.Mutex // spill file offsets
	f    *os.File
	end  int64
	path string
}

func newChunkMgr(limit int64, dir string) (*chunkMgr, error) {
	f, err := os.CreateTemp(dir, "cqlite-spill-*")
	if err != nil {
		// A read-only database directory: spill to the system temp dir.
		if f, err = os.CreateTemp("", "cqlite-spill-*"); err != nil {
			return nil, err
		}
	}
	return &chunkMgr{limit: limit, f: f, path: f.Name()}, nil
}

// Close removes the spill file. Chunks still spilled become unreadable, so
// the owner must be done with its stores.
func (m *chunkMgr) Close() error {
	if m == nil {
		return nil
	}
	m.fmu.Lock()
	defer m.fmu.Unlock()
	if m.f == nil {
		return nil
	}
	err := m.f.Close()
	_ = os.Remove(m.path)
	m.f = nil
	return err
}

func (m *chunkMgr) over() bool { return m != nil && m.resident.Load() > m.limit }

// Resident returns the estimated bytes of chunk rows held in memory.
func (m *chunkMgr) Resident() int64 { return m.resident.Load() }

// SpillBytes returns the size of the spill file.
func (m *chunkMgr) SpillBytes() int64 {
	m.fmu.Lock()
	defer m.fmu.Unlock()
	return m.end
}

type extent = spill.Extent

func (m *chunkMgr) write(loc *spill.Extent, blob []byte) error {
	m.fmu.Lock()
	defer m.fmu.Unlock()
	if m.f == nil {
		return errors.New("spill file closed")
	}
	if loc.Cap >= len(blob) && loc.Cap > 0 {
		// Rewrite in place: the owner is unshared, so nobody reads the old image.
		loc.Len = len(blob)
	} else {
		loc.Off, loc.Len, loc.Cap = m.end, len(blob), len(blob)
		m.end += int64(len(blob))
	}
	_, err := m.f.WriteAt(blob, loc.Off)
	return err
}

func (m *chunkMgr) read(loc spill.Extent) ([]byte, error) {
	m.fmu.Lock()
	f := m.f
	m.fmu.Unlock()
	if f == nil {
		return nil, errors.New("spill file closed")
	}
	buf := make([]byte, loc.Len)
	_, err := f.ReadAt(buf, loc.Off)
	return buf, err
}

func (m *chunkMgr) register(c *rowChunk) { m.Track(c) }

// The spill.Manager surface, for B+tree leaves and other clients.

func (m *chunkMgr) WriteBlob(loc *spill.Extent, blob []byte) error { return m.write(loc, blob) }
func (m *chunkMgr) ReadBlob(loc spill.Extent) ([]byte, error)      { return m.read(loc) }
func (m *chunkMgr) Account(cell *atomic.Int64, bytes int64) {
	m.resident.Add(bytes - cell.Swap(bytes))
}
func (m *chunkMgr) Over() bool       { return m.over() }
func (m *chunkMgr) Claim(id uint64)  { m.live.Store(id, struct{}{}) }
func (m *chunkMgr) Retire(id uint64) { m.live.Delete(id) }
func (m *chunkMgr) Live(id uint64) bool {
	_, ok := m.live.Load(id)
	return ok
}
func (m *chunkMgr) ReleaseOnCollect(obj any, cell *atomic.Int64) {
	panic("use runtime.AddCleanup at the call site")
}

// Track registers e without keeping it alive.
func (m *chunkMgr) Track(e spill.Evictable) {
	m.mu.Lock()
	m.ring = append(m.ring, e.Weak())
	m.mu.Unlock()
}

func (m *chunkMgr) Enforce(skip spill.Evictable) { m.enforceItem(skip) }

// account moves a chunk's resident estimate to bytes.
func (m *chunkMgr) account(c *rowChunk, bytes int64) {
	delta := bytes - c.cell.Swap(bytes)
	m.resident.Add(delta)
}

// enforce evicts spillable objects (clock order, one second chance) until the
// resident estimate is under the limit. skip is never evicted.
func (m *chunkMgr) enforce(skip *rowChunk) {
	if skip == nil {
		m.enforceItem(nil)
		return
	}
	m.enforceItem(skip)
}

func (m *chunkMgr) enforceItem(skip spill.Evictable) {
	if !m.over() {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	budget := 2 * len(m.ring)
	for ; budget > 0 && m.resident.Load() > m.limit && len(m.ring) > 0; budget-- {
		if m.hand >= len(m.ring) {
			m.hand = 0
		}
		e := m.ring[m.hand]()
		if e == nil {
			m.ring[m.hand] = m.ring[len(m.ring)-1]
			m.ring = m.ring[:len(m.ring)-1]
			continue
		}
		m.hand++
		if skip != nil && e == skip {
			continue
		}
		if !e.Spillable() {
			continue
		}
		if e.Referenced() {
			continue
		}
		e.Evict()
	}
}

// rowChunk is one fixed-size run of rows.
type rowChunk struct {
	owner uint64
	n     int // rows held (valid while evicted)
	d     atomic.Pointer[chunkData]

	mu     sync.Mutex // load / evict
	mgr    *chunkMgr
	cell   *atomic.Int64
	onDisk bool
	dirty  bool // owner wrote rows since the disk copy
	loc    extent
	// vshared[i] means row i's Values map may still be shared with the chunk
	// this one was copied from; Mut clones it on first write (nil: none shared).
	vshared []bool
	// mark is how many slots of the row array have ever been written,
	// shared by every chunk header over that array. It only rises; a store
	// appends in place only by advancing it from its own length (claimTail).
	mark *atomic.Int32
	// borrowed: the row array is another chunk's, so rows below the
	// store's fork point belong to snapshots.
	borrowed bool
	sealed   atomic.Bool
	noSpill  atomic.Bool
	ref      atomic.Bool
}

type chunkData struct{ rows []rowVersion }

func (c *rowChunk) clean() bool { return c.onDisk && !c.dirty }

// spill.Evictable
func (c *rowChunk) Spillable() bool {
	return c.d.Load() != nil && !c.noSpill.Load() && (c.sealed.Load() || c.clean())
}
func (c *rowChunk) Referenced() bool { return c.ref.Swap(false) }
func (c *rowChunk) Evict() bool      { return c.evict(c.mgr) }
func (c *rowChunk) Weak() func() spill.Evictable {
	wp := weak.Make(c)
	return func() spill.Evictable {
		if p := wp.Value(); p != nil {
			return p
		}
		return nil
	}
}

func newChunk(owner uint64, rows []rowVersion, mgr *chunkMgr) *rowChunk {
	c := &rowChunk{owner: owner, n: len(rows), mgr: mgr}
	c.d.Store(&chunkData{rows: rows})
	c.mark = new(atomic.Int32)
	c.mark.Store(int32(len(rows)))
	if mgr != nil {
		c.cell = new(atomic.Int64)
		cell := c.cell
		runtime.AddCleanup(c, func(m *chunkMgr) { m.resident.Add(-cell.Swap(0)) }, mgr)
		mgr.register(c)
		mgr.account(c, estimateChunk(rows))
	}
	return c
}

// get returns the chunk's rows, reading them back from disk when evicted.
func (c *rowChunk) get() []rowVersion {
	if d := c.d.Load(); d != nil {
		if c.mgr != nil && !c.ref.Load() {
			c.ref.Store(true)
		}
		return d.rows
	}
	return c.load()
}

func (c *rowChunk) load() []rowVersion {
	c.mu.Lock()
	if d := c.d.Load(); d != nil {
		c.mu.Unlock()
		return d.rows
	}
	blob, err := c.mgr.read(c.loc)
	if err != nil {
		c.mu.Unlock()
		panic("cqlite: spilled row chunk unreadable: " + err.Error())
	}
	rows, err := decodeChunk(blob, c.n)
	if err != nil {
		c.mu.Unlock()
		panic("cqlite: spilled row chunk corrupt: " + err.Error())
	}
	c.d.Store(&chunkData{rows: rows})
	c.ref.Store(true)
	c.mgr.account(c, estimateChunk(rows))
	c.mu.Unlock()
	c.mgr.enforce(c)
	return rows
}

// evict writes the chunk if its disk copy is stale and drops its rows.
func (c *rowChunk) evict(m *chunkMgr) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	d := c.d.Load()
	if d == nil {
		return false
	}
	if !c.clean() {
		blob, ok := encodeChunk(d.rows)
		if !ok {
			c.noSpill.Store(true)
			return false
		}
		if err := m.write(&c.loc, blob); err != nil {
			return false
		}
		c.onDisk, c.dirty = true, false
	}
	c.d.Store(nil)
	m.account(c, 0)
	return true
}

// markDirty records an in-place write by the owner.
func (c *rowChunk) markDirty() {
	if c.mgr != nil {
		c.dirty = true
	}
}

func estimateRow(r *rowVersion) int64 {
	b := int64(96 + 16*len(r.Pos))
	for _, v := range r.Pos {
		switch x := v.(type) {
		case string:
			b += int64(len(x))
		case []byte:
			b += int64(len(x))
		case int64, float64:
			b += 8
		}
	}
	return b
}

func estimateChunk(rows []rowVersion) int64 {
	var b int64
	for i := range rows {
		b += estimateRow(&rows[i])
	}
	return b
}

// encodeChunk serialises rows; ok is false when a value has no encoding
// (the chunk then stays in memory).
func encodeChunk(rows []rowVersion) ([]byte, bool) {
	buf := make([]byte, 0, 64*len(rows))
	for i := range rows {
		r := &rows[i]
		if r.Values != nil {
			return nil, false
		}
		buf = binary.AppendVarint(buf, r.RowID)
		buf = binary.AppendUvarint(buf, r.Created)
		buf = binary.AppendUvarint(buf, r.Deleted)
		buf = binary.AppendUvarint(buf, uint64(len(r.Pos)))
		for _, v := range r.Pos {
			switch x := v.(type) {
			case nil:
				buf = append(buf, 0)
			case int64:
				buf = append(buf, 1)
				buf = binary.LittleEndian.AppendUint64(buf, uint64(x))
			case float64:
				buf = append(buf, 2)
				buf = binary.LittleEndian.AppendUint64(buf, math.Float64bits(x))
			case string:
				buf = append(buf, 3)
				buf = binary.AppendUvarint(buf, uint64(len(x)))
				buf = append(buf, x...)
			case []byte:
				if x == nil {
					buf = append(buf, 0)
					break
				}
				buf = append(buf, 4)
				buf = binary.AppendUvarint(buf, uint64(len(x)))
				buf = append(buf, x...)
			case bool:
				if x {
					buf = append(buf, 6)
				} else {
					buf = append(buf, 5)
				}
			default:
				return nil, false
			}
		}
	}
	return buf, true
}

var errChunkCorrupt = errors.New("corrupt chunk image")

func decodeChunk(b []byte, n int) ([]rowVersion, error) {
	rows := make([]rowVersion, n, rowChunkSize)
	uv := func() (uint64, error) {
		v, k := binary.Uvarint(b)
		if k <= 0 {
			return 0, errChunkCorrupt
		}
		b = b[k:]
		return v, nil
	}
	for i := 0; i < n; i++ {
		r := &rows[i]
		id, k := binary.Varint(b)
		if k <= 0 {
			return nil, errChunkCorrupt
		}
		b = b[k:]
		r.RowID = id
		var err error
		if r.Created, err = uv(); err != nil {
			return nil, err
		}
		if r.Deleted, err = uv(); err != nil {
			return nil, err
		}
		np, err := uv()
		if err != nil || np > 1<<16 {
			return nil, errChunkCorrupt
		}
		if np > 0 {
			r.Pos = make([]any, np)
		}
		for j := range r.Pos {
			if len(b) == 0 {
				return nil, errChunkCorrupt
			}
			tag := b[0]
			b = b[1:]
			switch tag {
			case 0:
			case 1, 2:
				if len(b) < 8 {
					return nil, errChunkCorrupt
				}
				u := binary.LittleEndian.Uint64(b)
				b = b[8:]
				if tag == 1 {
					r.Pos[j] = int64(u)
				} else {
					r.Pos[j] = math.Float64frombits(u)
				}
			case 3, 4:
				l, err := uv()
				if err != nil || uint64(len(b)) < l {
					return nil, errChunkCorrupt
				}
				if tag == 3 {
					r.Pos[j] = string(b[:l])
				} else {
					r.Pos[j] = append([]byte{}, b[:l]...)
				}
				b = b[l:]
			case 5:
				r.Pos[j] = false
			case 6:
				r.Pos[j] = true
			default:
				return nil, errChunkCorrupt
			}
		}
	}
	return rows, nil
}
