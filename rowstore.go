package cqlite

import (
	"encoding/json"
	"iter"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"
)

// rowStore holds a table's row versions in fixed-size chunks that states can
// share. Cloning a store is O(rows/rowChunkSize): it copies chunk pointers, and
// a write copies only the chunk it lands in. This replaced a flat []rowVersion
// whose clone shared the whole array and whose first write copied all of it
// (56 bytes a row), which made every small transaction cost O(table).
//
// Ownership. Each store has an id; a chunk records the id of the store that
// may modify it. Fork gives both stores new ids, so every existing chunk
// becomes shared and the next write on either side copies its chunk — with
// one exception: appending at or past the fork point may claim the tail
// chunk's spare capacity (see claimTail), because no snapshot can see the
// slot being written. A chunk copy shares each row's Pos and Values with
// the source until Mut clones them for the row being written (vshared), so
// code that holds a row from Mut may write its Pos directly.
//
//	Len, At, Ref   read (Ref returns a pointer into the chunk: do not write it)
//	Mut, Set       write (copy the chunk first when it is shared)
//	Append         add a row at the end
//	All            iterate (index, row)
type rowStore struct {
	chunks []*rowChunk
	n      int
	id     uint64
	// mgr, when set, lets chunks spill to disk under a memory limit.
	mgr *chunkMgr
	// modified is set by any write since the store was created or forked, so a
	// forked store with modified == false still equals the state it came from.
	modified bool
	// sharedUpTo is the largest length at which this store's chunks were
	// shared with another store (Fork). Rows below it may be visible to a
	// snapshot; appends at or past it write slots no snapshot can see.
	sharedUpTo int
	// lastMut/lastMutN count consecutive Mut calls on one chunk, so a
	// bulk update materialises shared Pos arrays as one slab instead of
	// cloning them row by row (see Mut).
	lastMut  *rowChunk
	lastMutN int
	// claimed is the tail chunk this store claimed for appends (see
	// claimTail), with its registry key/token so Fork can release it.
	claimed      *rowChunk
	claimedKey   uintptr
	claimedToken uint64
}

const (
	rowChunkShift = 8
	rowChunkSize  = 1 << rowChunkShift
	rowChunkMask  = rowChunkSize - 1
)

var rowStoreIDs atomic.Uint64

func (s *rowStore) ensureID() uint64 {
	if s.id == 0 {
		s.id = rowStoreIDs.Add(1)
	}
	return s.id
}

func newRowStore(rows []rowVersion) rowStore {
	var s rowStore
	s.AppendSlice(rows)
	return s
}

func (s *rowStore) Len() int { return s.n }

func (s *rowStore) At(i int) rowVersion {
	return s.chunks[i>>rowChunkShift].get()[i&rowChunkMask]
}

// Ref returns a pointer to row i without copying its chunk. It must only be
// used to read, or to write after Mut(i) has made the chunk private.
func (s *rowStore) Ref(i int) *rowVersion {
	if i < 0 || i >= s.n {
		panic("rowStore: index out of range")
	}
	return &s.chunks[i>>rowChunkShift].get()[i&rowChunkMask]
}

// Mut returns a pointer to row i in a chunk this store owns.
func (s *rowStore) Mut(i int) *rowVersion {
	if i < 0 || i >= s.n {
		panic("rowStore: index out of range")
	}
	s.modified = true
	c := s.ownChunkForWrite(i)
	c.markDirty()
	r := &c.get()[i&rowChunkMask]
	if slot := i & rowChunkMask; c.vshared != nil && slot < len(c.vshared) && c.vshared[slot] {
		// Pos and Values are still shared with the snapshot this chunk
		// was copied/claimed from: give this row private copies before
		// handing out a writable pointer.
		r.Pos = clonePositionedValues(r.Pos)
		r.Values = cloneValues(r.Values)
		c.vshared[slot] = false
		if c == s.lastMut {
			s.lastMutN++
			if s.lastMutN == 9 {
				// A bulk write is walking this chunk: materialise the
				// remaining shared rows as one Pos slab (the old
				// ownChunk behaviour) instead of an allocation a row.
				materialiseShared(c)
			}
		} else {
			s.lastMut, s.lastMutN = c, 1
		}
	}
	return r
}

// materialiseShared gives every still-shared row of an owned chunk a
// private Pos (one slab) and Values, clearing the sharing marks.
func materialiseShared(c *rowChunk) {
	rows := c.get()
	width := 0
	for i, shared := range c.vshared {
		if shared && i < len(rows) {
			width += len(rows[i].Pos)
		}
	}
	slab := make([]any, width)
	for i, shared := range c.vshared {
		if !shared || i >= len(rows) {
			continue
		}
		r := &rows[i]
		if len(r.Pos) > 0 {
			w := len(r.Pos)
			copy(slab[:w], r.Pos)
			r.Pos = slab[:w:w]
			slab = slab[w:]
		}
		r.Values = cloneValues(r.Values)
		c.vshared[i] = false
	}
}

func (s *rowStore) Set(i int, r rowVersion) {
	if i < 0 || i >= s.n {
		panic("rowStore: index out of range")
	}
	s.modified = true
	c := s.ownChunkForWrite(i)
	c.markDirty()
	if slot := i & rowChunkMask; c.vshared != nil && slot < len(c.vshared) {
		c.vshared[slot] = false // r replaces the shared row wholesale
	}
	c.get()[i&rowChunkMask] = r
}

// Modified reports whether the store was written since it was forked.
func (s *rowStore) Modified() bool { return s.modified }

// ownChunk makes chunk ci private to this store.
func (s *rowStore) ownChunk(ci int) *rowChunk {
	id := s.ensureID()
	c := s.chunks[ci]
	if c.owner == id {
		return c
	}
	return s.copyChunk(ci)
}

// ownChunkForWrite is ownChunk for writing row i. A claimed tail chunk
// is owned by this store but its headers below sharedUpTo are still the
// snapshot's rows, so writing one of those must copy the chunk first;
// writing an appended row (i >= sharedUpTo) is private already.
func (s *rowStore) ownChunkForWrite(i int) *rowChunk {
	ci := i >> rowChunkShift
	if cur := s.chunks[ci]; cur.owner == s.id && s.id != 0 && i < s.sharedUpTo && backingClaimed(cur) {
		c := s.copyChunk(ci)
		if s.claimed == cur {
			s.releaseClaim()
		}
		return c
	}
	return s.ownChunk(ci)
}

// copyChunk replaces chunk ci with a private copy of its row headers.
func (s *rowStore) copyChunk(ci int) *rowChunk {
	id := s.ensureID()
	c := s.chunks[ci]
	src := c.get()
	// Exact capacity: a copied chunk is usually written, not appended
	// to, and reserving a full chunk of row headers was the largest
	// single allocation of a small commit. Append grows it if needed.
	rows := make([]rowVersion, len(src))
	copy(rows, src)
	// Rows past the logical end (after a truncate) are never read again.
	limit := len(rows)
	if end := s.n - ci<<rowChunkShift; end < limit {
		limit = end
	}
	// Pos and Values stay shared with the source chunk until Mut
	// clones them for a row actually written; copying every Pos into
	// a slab up front cost ~16 bytes a column a row per commit.
	var vshared []bool
	for i := 0; i < limit; i++ {
		if rows[i].Values != nil || len(rows[i].Pos) > 0 {
			if vshared == nil {
				vshared = make([]bool, len(rows))
			}
			vshared[i] = true
		}
	}
	nc := newChunk(id, rows, s.mgr)
	nc.vshared = vshared
	s.chunks[ci] = nc
	return nc
}

// tailClaims records backing arrays whose spare tail capacity one store
// has claimed for appends, keyed by the backing array's base address:
// rival stores hold different chunk headers over the same backing, so
// the backing, not the header, is the thing to exclude. Values are
// claim tokens, so a cleanup or release only removes its own claim.
// The entry is removed when the claimer's chunk header is collected
// (its lineage is gone; any remaining header holder is then the sole
// appender) or when the claimer forks or copies the chunk. A stale
// entry surviving into an address reuse only makes a later claim fail
// and fall back to copying, never the reverse.
var tailClaims sync.Map // uintptr -> uint64 token

var tailClaimTokens atomic.Uint64

func chunkBackingKey(c *rowChunk) uintptr {
	rows := c.get()
	if cap(rows) == 0 {
		return 0
	}
	return uintptr(unsafe.Pointer(&rows[:1][0]))
}

func backingClaimed(c *rowChunk) bool {
	key := chunkBackingKey(c)
	if key == 0 {
		return false
	}
	_, ok := tailClaims.Load(key)
	return ok
}

func (s *rowStore) releaseClaim() {
	if s.claimed != nil {
		tailClaims.CompareAndDelete(s.claimedKey, s.claimedToken)
		s.claimed, s.claimedKey, s.claimedToken = nil, 0, 0
	}
}

// claimTail tries to append into the shared tail chunk's spare capacity
// instead of copying the chunk. It is safe only when every slot written
// is invisible to every other store sharing the chunk:
//
//   - s.n >= s.sharedUpTo: the append slot is at or past the length the
//     chunks had when they were last shared, so no snapshot's logical
//     rows include it. A truncate below the fork point followed by an
//     append fails this test and copies, as before — that slot is a
//     snapshot row and overwriting it would corrupt the snapshot.
//   - The claim is exclusive (tailClaims): of two stores forked
//     from the same snapshot, only the first to append writes into the
//     shared backing array; the other copies its chunk. Without this
//     both would write the same slot.
//   - The shared chunk object is never mutated: this store swaps in a
//     new chunk header over the same backing array, so a concurrent
//     snapshot reader sees its own slice header and rows below its
//     length, none of which are written. Rows below the append slot
//     keep shared Pos/Values, marked vshared for Mut to clone.
//
// Stores that alias chunks without Fork (the read-only diff snapshots
// in state.go) never append, so they cannot claim or be claimed over:
// their length equals the writer's at creation and appends land past it.
func (s *rowStore) claimTail(ci, slot int) *rowChunk {
	if s.n < s.sharedUpTo {
		return nil
	}
	c := s.chunks[ci]
	src := c.get()
	if cap(src) <= slot {
		return nil
	}
	key := uintptr(unsafe.Pointer(&src[:1][0]))
	token := tailClaimTokens.Add(1)
	if _, loaded := tailClaims.LoadOrStore(key, token); loaded {
		return nil
	}
	rows := src[:slot+1]
	var vshared []bool
	for i := 0; i < slot; i++ {
		if rows[i].Values != nil || len(rows[i].Pos) > 0 {
			if vshared == nil {
				vshared = make([]bool, slot)
			}
			vshared[i] = true
		}
	}
	nc := newChunk(s.ensureID(), rows, s.mgr)
	nc.vshared = vshared
	s.chunks[ci] = nc
	s.claimed, s.claimedKey, s.claimedToken = nc, key, token
	runtime.AddCleanup(nc, func(kt [2]uint64) {
		tailClaims.CompareAndDelete(uintptr(kt[0]), kt[1])
	}, [2]uint64{uint64(key), token})
	return nc
}

// Append adds a row. The row's Pos belongs to the store from here on.
func (s *rowStore) Append(r rowVersion) {
	s.modified = true
	ci := s.n >> rowChunkShift
	if ci == len(s.chunks) {
		s.chunks = append(s.chunks, newChunk(s.ensureID(), make([]rowVersion, 0, rowChunkSize), s.mgr))
	}
	var c *rowChunk
	if cur := s.chunks[ci]; cur.owner == s.id && s.id != 0 {
		if s.n < s.sharedUpTo && backingClaimed(cur) {
			// Truncated back into snapshot rows of a claimed chunk:
			// the slot is a snapshot row, so copy before writing it.
			c = s.copyChunk(ci)
			if s.claimed == cur {
				s.releaseClaim()
			}
		} else {
			c = cur
		}
	} else if c = s.claimTail(ci, s.n&rowChunkMask); c == nil {
		c = s.ownChunk(ci)
	}
	c.get()
	d := c.d.Load()
	slot := s.n & rowChunkMask
	if c.vshared != nil && slot < len(c.vshared) {
		c.vshared[slot] = false
	}
	if slot < len(d.rows) {
		d.rows[slot] = r
	} else {
		d.rows = append(d.rows, r)
		c.n = len(d.rows)
	}
	c.markDirty()
	if c.mgr != nil {
		c.mgr.account(c, c.cell.Load()+estimateRow(&r))
	}
	s.n++
	if slot == rowChunkMask && s.mgr != nil && s.mgr.over() {
		// The chunk is full and its owner has moved on: spill it now so a
		// bulk load is bounded by the limit rather than the table.
		c.evict(s.mgr)
		s.mgr.enforce(nil)
	}
}

func (s *rowStore) AppendSlice(rows []rowVersion) {
	for _, r := range rows {
		s.Append(r)
	}
}

// Truncate drops rows from n on.
func (s *rowStore) Truncate(n int) {
	if n < 0 || n >= s.n {
		return
	}
	s.modified = true
	s.n = n
	keep := (n + rowChunkSize - 1) >> rowChunkShift
	for i := keep; i < len(s.chunks); i++ {
		s.chunks[i] = nil
	}
	s.chunks = s.chunks[:keep]
}

// Fork returns a store with the same rows that shares every chunk with s.
func (s *rowStore) Fork() rowStore {
	f := rowStore{chunks: append([]*rowChunk(nil), s.chunks...), n: s.n, id: rowStoreIDs.Add(1), mgr: s.mgr, sharedUpTo: s.n}
	if s.n > s.sharedUpTo {
		s.sharedUpTo = s.n
	}
	s.releaseClaim()
	s.id = rowStoreIDs.Add(1)
	if s.mgr != nil {
		// Neither side may write these chunks in place any more: they can be
		// spilled and evicted whenever memory is short.
		for _, c := range s.chunks {
			if !c.sealed.Load() {
				c.sealed.Store(true)
			}
		}
	}
	return f
}

// Slice returns the rows as one slice (a copy of the row headers).
func (s *rowStore) Slice() []rowVersion {
	out := make([]rowVersion, 0, s.n)
	for ci, c := range s.chunks {
		rows := c.get()
		end := s.n - ci<<rowChunkShift
		if end > len(rows) {
			end = len(rows)
		}
		out = append(out, rows[:end]...)
	}
	return out
}

// All iterates the rows in order. With a memory limit it lets go of chunks it
// has finished with, so a scan holds a few chunks, not the table.
func (s *rowStore) All() iter.Seq2[int, rowVersion] {
	return func(yield func(int, rowVersion) bool) {
		i := 0
		for ci := 0; ci < len(s.chunks); ci++ {
			c := s.chunks[ci]
			rows := c.get()
			for j := 0; j < len(rows) && i < s.n; j, i = j+1, i+1 {
				if !yield(i, rows[j]) {
					return
				}
			}
			if s.mgr != nil && s.mgr.over() && (c.sealed.Load() || c.clean()) {
				c.ref.Store(false)
				c.evict(s.mgr)
			}
		}
	}
}

// SharesChunk reports whether row i sits in a chunk another store can see.
func (s *rowStore) SharesChunk(i int) bool {
	c := s.chunks[i>>rowChunkShift]
	if c.owner != s.id || s.id == 0 {
		return true
	}
	return i < s.sharedUpTo && backingClaimed(c)
}

func (s rowStore) MarshalJSON() ([]byte, error) { return json.Marshal(s.Slice()) }

func (s *rowStore) UnmarshalJSON(data []byte) error {
	var rows []rowVersion
	if err := json.Unmarshal(data, &rows); err != nil {
		return err
	}
	*s = newRowStore(rows)
	return nil
}

// sealAll gives up in-place ownership of every chunk (the next write to one
// copies it). Only called with the store quiescent.
func (s *rowStore) sealAll() {
	for _, c := range s.chunks {
		if !c.sealed.Load() {
			c.sealed.Store(true)
		}
	}
}
