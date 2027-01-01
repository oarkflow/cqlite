package cqlite

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"runtime"
	"runtime/debug"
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
	dirty writeQueue // changed chunks of a paged database

	// aead, set for encrypted databases, seals everything spilled under a key
	// that lives only as long as this process.
	aead cipher.AEAD
	// free holds released extents by size; guarded by fmu.
	free map[int][]int64
	// afterSafepoint is the resident size the last safepoint left behind.
	afterSafepoint atomic.Int64
	limit          int64
	resident       atomic.Int64

	// stallUntil: after a full sweep that evicted nothing, enforcement is
	// skipped until resident reaches this value (or something becomes
	// evictable and resetStall runs). Without it every load rescans the whole
	// ring, which is quadratic while the trees being built are still live.
	stallUntil atomic.Int64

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

// due reports whether sealing and enforcing is worth it again. Sealing makes
// every later write copy its path, so a database that stays over its limit
// must not seal after each statement: it waits until an eighth of the limit
// has become resident since the last time.
func (m *chunkMgr) due() bool {
	if !m.over() {
		return false
	}
	now, last := m.resident.Load(), m.afterSafepoint.Load()
	if now < last {
		m.afterSafepoint.Store(now)
		return false
	}
	return now-last > m.limit/8
}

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
	if m.aead != nil {
		nonce := make([]byte, m.aead.NonceSize(), m.aead.NonceSize()+len(blob)+m.aead.Overhead())
		rand.Read(nonce)
		blob = m.aead.Seal(nonce, nonce, blob, nil)
	}
	m.fmu.Lock()
	defer m.fmu.Unlock()
	if m.f == nil {
		return errors.New("spill file closed")
	}
	if loc.Cap >= len(blob) && loc.Cap > 0 {
		// Rewrite in place: the owner is unshared, so nobody reads the old image.
		loc.Len = len(blob)
	} else {
		m.releaseLocked(*loc)
		// Rounded sizes let an extent freed by one owner serve another.
		size := (len(blob) + spillAlign - 1) &^ (spillAlign - 1)
		if free := m.free[size]; len(free) > 0 {
			loc.Off = free[len(free)-1]
			m.free[size] = free[:len(free)-1]
		} else {
			loc.Off = (m.end + spillAlign - 1) &^ (spillAlign - 1)
			m.end = loc.Off + int64(size)
		}
		loc.Len, loc.Cap = len(blob), size
	}
	_, err := m.f.WriteAt(blob, loc.Off)
	return err
}

// spillAlign is the granularity of spill file extents.
const spillAlign = 512

// Release returns an extent nothing will read again to the free list, so a
// long-lived database reuses its spill file instead of growing it.
func (m *chunkMgr) Release(loc spill.Extent) {
	m.fmu.Lock()
	defer m.fmu.Unlock()
	m.releaseLocked(loc)
}

func (m *chunkMgr) releaseLocked(loc spill.Extent) {
	// Imported extents are packed, not aligned, and are left where they are.
	if loc.Cap == 0 || loc.Cap%spillAlign != 0 || loc.Off%spillAlign != 0 {
		return
	}
	if m.free == nil {
		m.free = map[int][]int64{}
	}
	m.free[loc.Cap] = append(m.free[loc.Cap], loc.Off)
}

func (m *chunkMgr) read(loc spill.Extent) ([]byte, error) {
	m.fmu.Lock()
	f := m.f
	m.fmu.Unlock()
	if f == nil {
		return nil, errors.New("spill file closed")
	}
	buf := make([]byte, loc.Len)
	if _, err := f.ReadAt(buf, loc.Off); err != nil {
		return nil, err
	}
	if m.aead == nil {
		return buf, nil
	}
	n := m.aead.NonceSize()
	if len(buf) < n {
		return nil, errChunkCorrupt
	}
	return m.aead.Open(buf[n:n], buf[:n], buf[n:], nil)
}

// encryptSpill makes every later write to the spill file encrypted.
func (m *chunkMgr) encryptSpill() error {
	key := make([]byte, 32)
	rand.Read(key)
	block, err := aes.NewCipher(key)
	if err != nil {
		return err
	}
	m.aead, err = cipher.NewGCM(block)
	return err
}

// importFrom appends exactly n bytes read from r to the spill file and
// returns the offset they start at. Leaf images of a persisted index are
// brought in this way, so that leaves can be read back through the ordinary
// extent path. The space is reserved first and copied outside the lock; if
// the copy fails the reserved region is simply never referenced.
func (m *chunkMgr) importFrom(r io.Reader, n int64) (int64, error) {
	m.fmu.Lock()
	if m.f == nil {
		m.fmu.Unlock()
		return 0, errors.New("spill file closed")
	}
	f, off := m.f, m.end
	m.end += n
	m.fmu.Unlock()
	buf := make([]byte, 256<<10)
	w := io.NewOffsetWriter(f, off)
	if _, err := io.CopyBuffer(w, io.LimitReader(r, n), buf); err != nil {
		return 0, err
	}
	return off, nil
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
func (m *chunkMgr) Retire(id uint64) { m.live.Delete(id); m.resetStall() }

// resetStall re-enables enforcement after objects became evictable.
func (m *chunkMgr) resetStall() { m.stallUntil.Store(0) }

// maxScanPerEnforce bounds the ring entries examined by one enforce call; the
// clock hand persists, so a larger deficit is worked off across calls.
const maxScanPerEnforce = 512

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
	if m.resident.Load() < m.stallUntil.Load() {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	budget := 2 * len(m.ring)
	full := budget <= maxScanPerEnforce
	if !full {
		budget = maxScanPerEnforce
	}
	evicted := false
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
		if e.Evict() {
			evicted = true
		}
	}
	if evicted {
		m.stallUntil.Store(0)
	} else if budget <= 0 || full {
		// A whole sweep found nothing to evict: wait for growth before
		// scanning again.
		m.stallUntil.Store(m.resident.Load() + max(m.limit/64, 1<<20))
	}
}

// rowChunk is one fixed-size run of rows.
type rowChunk struct {
	owner uint64
	n     int // rows held (valid while evicted)
	d     atomic.Pointer[chunkData]
	disk  atomic.Pointer[storedBlob] // set while a blob store holds these rows
	// single counts the reads answered by decoding one stored row.
	single atomic.Uint32
	last   atomic.Pointer[oneRow] // the latest of them

	mu     sync.Mutex // load / evict
	mgr    *chunkMgr
	cell   *atomic.Int64
	onDisk bool
	dirty  bool // owner wrote rows since the disk copy
	loc    extent
	box    *extent // loc, for the cleanup that releases it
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
	replaced atomic.Bool // a newer copy took its place in a store
	noSpill  atomic.Bool
	ref      atomic.Bool
}

type chunkData struct{ rows []rowVersion }

func (c *rowChunk) clean() bool { return c.disk.Load() != nil || c.onDisk && !c.dirty }

// spill.Evictable
func (c *rowChunk) Spillable() bool {
	return c.d.Load() != nil && !c.noSpill.Load() && c.sealed.Load()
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
	if mgr == nil {
		// Nothing is ever evicted: the row header and mark share an allocation.
		head := &struct {
			data chunkData
			mark atomic.Int32
		}{data: chunkData{rows: rows}}
		c.d.Store(&head.data)
		c.mark = &head.mark
	} else {
		// Apart, so that a mark outliving c cannot hold evicted rows.
		c.d.Store(&chunkData{rows: rows})
		c.mark = new(atomic.Int32)
	}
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
	if disk := c.disk.Load(); disk != nil {
		c.mu.Unlock()
		return c.loadStored(disk)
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

// singleRowReads is how many times one row is decoded from a stored chunk
// before the whole chunk is loaded and kept.
const singleRowReads = 4

type oneRow struct {
	j   int
	row rowVersion
}

// row returns row j for reading. A row of a chunk that is only stored is
// decoded on its own the first few times, so a random lookup does not pay for,
// or hold, its neighbours.
func (c *rowChunk) row(j int) *rowVersion {
	if c.d.Load() == nil {
		// A statement asks for the same row more than once.
		if last := c.last.Load(); last != nil && last.j == j {
			return &last.row
		}
		if disk := c.disk.Load(); disk != nil && c.single.Add(1) <= singleRowReads {
			image, err := disk.store.Read(disk.ref)
			one := &oneRow{j: j}
			if err == nil {
				err = decodeChunkRowAt(image, j, &one.row)
			}
			if err != nil {
				panic("cqlite: stored row chunk unreadable: " + err.Error())
			}
			c.last.Store(one)
			return &one.row
		}
	}
	return &c.get()[j]
}

// cold reports that the chunk's rows are only in the blob store.
func (c *rowChunk) cold() bool { return c.d.Load() == nil && c.disk.Load() != nil }

// evict writes the chunk if its disk copy is stale and drops its rows.
func (c *rowChunk) evict(m *chunkMgr) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	d := c.d.Load()
	if d == nil {
		return false
	}
	if c.disk.Load() == nil && !c.clean() {
		// The image is only read by write: reuse its buffer.
		buf := chunkBufs.Get().(*[]byte)
		defer chunkBufs.Put(buf)
		blob, ok := encodeChunk((*buf)[:0], d.rows)
		*buf = blob
		if !ok {
			c.noSpill.Store(true)
			return false
		}
		if err := m.write(&c.loc, blob); err != nil {
			return false
		}
		if c.box == nil {
			// The cleanup must not refer to c, so it reads the extent from a
			// box that follows it.
			c.box = new(extent)
			runtime.AddCleanup(c, func(box *extent) { m.Release(*box) }, c.box)
		}
		*c.box = c.loc
		c.onDisk, c.dirty = true, false
	}
	c.d.Store(nil)
	c.single.Store(0)
	c.last.Store(nil)
	if m != nil {
		m.account(c, 0)
	}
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
func encodeChunk(buf []byte, rows []rowVersion) ([]byte, bool) {
	for i := range rows {
		r := &rows[i]
		if r.Values != nil {
			return buf, false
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
				return buf, false
			}
		}
	}
	return buf, true
}

var chunkBufs = sync.Pool{New: func() any { return new([]byte) }}

var errChunkCorrupt = errors.New("corrupt chunk image")

func decodeChunk(b []byte, n int) ([]rowVersion, error) {
	rows := make([]rowVersion, n, rowChunkSize)
	var slab []any // the rows' values, allocated together
	for i := range rows {
		var err error
		if b, slab, err = decodeChunkRow(b, &rows[i], slab, n-i); err != nil {
			return nil, err
		}
	}
	return rows, nil
}

// decodeChunkRowAt decodes only row j of a chunk image.
func decodeChunkRowAt(b []byte, j int, row *rowVersion) error {
	for range j {
		var err error
		if b, err = skipChunkRow(b); err != nil {
			return err
		}
	}
	_, _, err := decodeChunkRow(b, row, nil, 1)
	return err
}

// chunkRowHeader reads what precedes a row's values.
func chunkRowHeader(b []byte, r *rowVersion) ([]byte, int, error) {
	id, k := binary.Varint(b)
	if k <= 0 {
		return nil, 0, errChunkCorrupt
	}
	b = b[k:]
	var head [3]uint64 // created, deleted, number of values
	for i := range head {
		v, k := binary.Uvarint(b)
		if k <= 0 {
			return nil, 0, errChunkCorrupt
		}
		head[i], b = v, b[k:]
	}
	if head[2] > 1<<16 {
		return nil, 0, errChunkCorrupt
	}
	r.RowID, r.Created, r.Deleted = id, head[0], head[1]
	return b, int(head[2]), nil
}

// chunkValue splits the next value into its tag and payload.
func chunkValue(b []byte) (tag byte, payload, rest []byte, err error) {
	if len(b) == 0 {
		return 0, nil, nil, errChunkCorrupt
	}
	tag, b = b[0], b[1:]
	var n uint64
	switch tag {
	case 0, 5, 6:
	case 1, 2:
		n = 8
	case 3, 4:
		v, k := binary.Uvarint(b)
		if k <= 0 {
			return 0, nil, nil, errChunkCorrupt
		}
		n, b = v, b[k:]
	default:
		return 0, nil, nil, errChunkCorrupt
	}
	if uint64(len(b)) < n {
		return 0, nil, nil, errChunkCorrupt
	}
	return tag, b[:n], b[n:], nil
}

func skipChunkRow(b []byte) ([]byte, error) {
	var r rowVersion
	b, values, err := chunkRowHeader(b, &r)
	for ; err == nil && values > 0; values-- {
		_, _, b, err = chunkValue(b)
	}
	return b, err
}

// decodeChunkRow decodes the row at the head of b into r, taking its values'
// slice from slab. A new slab is sized for the left rows still to decode.
func decodeChunkRow(b []byte, r *rowVersion, slab []any, left int) ([]byte, []any, error) {
	b, values, err := chunkRowHeader(b, r)
	if err != nil || values == 0 {
		return b, slab, err
	}
	if len(slab) < values {
		// A value takes at least a byte, which bounds a corrupt image.
		slab = make([]any, max(values, min(values*left, len(b))))
	}
	r.Pos, slab = slab[:values:values], slab[values:]
	for j := range r.Pos {
		tag, payload, rest, err := chunkValue(b)
		if err != nil {
			return nil, nil, err
		}
		b = rest
		switch tag {
		case 1:
			r.Pos[j] = int64(binary.LittleEndian.Uint64(payload))
		case 2:
			r.Pos[j] = math.Float64frombits(binary.LittleEndian.Uint64(payload))
		case 3:
			r.Pos[j] = string(payload)
		case 4:
			r.Pos[j] = append([]byte{}, payload...)
		case 5:
			r.Pos[j] = false
		case 6:
			r.Pos[j] = true
		}
	}
	return b, slab, nil
}

// gcTightPercent is the GC target while the runtime is rebuilt under a
// memory limit. Rebuilding decodes every chunk and allocates index leaves, so
// at the default GOGC=100 the heap peaks near twice its live size; a tighter
// target trades some CPU for a much lower peak RSS.
const gcTightPercent = 25

var gcTight struct {
	mu   sync.Mutex
	n    int
	prev int
}

// tightenGC lowers the process GC target until the returned function runs.
// It is reference counted so overlapping rebuilds (several databases) restore
// the original value once, and it never loosens a target the application
// already set below gcTightPercent or turned off. It does nothing without a
// memory limit, so applications that did not ask for a bounded footprint keep
// their GC settings.
func (m *chunkMgr) tightenGC() func() {
	if m == nil {
		return func() {}
	}
	gcTight.mu.Lock()
	if gcTight.n == 0 {
		prev := debug.SetGCPercent(gcTightPercent)
		if prev < 0 || prev <= gcTightPercent {
			debug.SetGCPercent(prev)
			gcTight.prev = -2 // leave alone
		} else {
			gcTight.prev = prev
		}
	}
	gcTight.n++
	gcTight.mu.Unlock()
	return func() {
		gcTight.mu.Lock()
		gcTight.n--
		if gcTight.n == 0 && gcTight.prev >= 0 {
			debug.SetGCPercent(gcTight.prev)
		}
		gcTight.mu.Unlock()
	}
}
