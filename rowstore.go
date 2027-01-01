package cqlite

import (
	"encoding/json"
	"iter"
	"slices"
	"sync/atomic"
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
var rowStoreGen atomic.Uint64

type rowStore struct {
	// pages hold the chunk pointers, so a fork or a write copies a page of
	// them rather than the whole table's.
	pages   []*chunkPage
	nchunks int
	pageID  uint64
	n       int
	id      uint64
	// mgr, when set, lets chunks spill to disk under a memory limit.
	mgr *chunkMgr
	// track makes Mut and Set record in written the rowid of each row they
	// hand out: a transaction's write set, which comparing values cannot
	// give (writing the value a row already holds is still a write).
	track   bool
	written []int64
	// modified is set by any write since the store was created or forked, so a
	// forked store with modified == false still equals the state it came from.
	modified bool
	// gen is unique to each content of the store: every write takes a new
	// value and forks inherit it, so caches can tell versions apart.
	gen uint64
	// sharedUpTo is the largest length at which this store's chunks were
	// shared with another store (Fork). Rows below it may be visible to a
	// snapshot; appends at or past it write slots no snapshot can see.
	sharedUpTo int
	// lastMut/lastMutN count consecutive Mut calls on one chunk, so a
	// bulk update materialises shared Pos arrays as one slab instead of
	// cloning them row by row (see Mut).
	lastMut  *rowChunk
	lastMutN int
	// Once swept, unsealed lists the chunks that may not be sealed yet, so
	// that sealing costs what was written and not the size of the table.
	swept    bool
	unsealed []*rowChunk
}

// chunkPage is a fixed-size run of chunk pointers.
type chunkPage struct {
	owner uint64
	disk  *lazyPage // the stored form, while the page still matches it
	c     [chunkPageMask + 1]*rowChunk
}

const (
	chunkPageShift = 6
	chunkPageMask  = 1<<chunkPageShift - 1

	// A chunk is what a write copies and, under a memory limit, what is read
	// back and rewritten for one row.
	rowChunkShift = 7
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
	return *s.at(i >> rowChunkShift).row(i & rowChunkMask)
}

// Ref returns a pointer to row i without copying its chunk. It must only be
// used to read, or to write after Mut(i) has made the chunk private.
func (s *rowStore) Ref(i int) *rowVersion {
	if i < 0 || i >= s.n {
		panic("rowStore: index out of range")
	}
	return s.at(i >> rowChunkShift).row(i & rowChunkMask)
}

// Mut returns a pointer to row i in a chunk this store owns.
func (s *rowStore) Mut(i int) *rowVersion {
	if i < 0 || i >= s.n {
		panic("rowStore: index out of range")
	}
	s.modified = true
	s.gen = rowStoreGen.Add(1)
	c := s.ownChunkForWrite(i)
	c.markDirty()
	r := &c.get()[i&rowChunkMask]
	if s.track {
		s.written = append(s.written, r.RowID)
	}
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
	s.gen = rowStoreGen.Add(1)
	c := s.ownChunkForWrite(i)
	c.markDirty()
	if slot := i & rowChunkMask; c.vshared != nil && slot < len(c.vshared) {
		c.vshared[slot] = false // r replaces the shared row wholesale
	}
	if s.track {
		s.written = append(s.written, c.get()[i&rowChunkMask].RowID)
	}
	c.get()[i&rowChunkMask] = r
}

// Modified reports whether the store was written since it was forked.
func (s *rowStore) Modified() bool { return s.modified }

// ownChunk makes chunk ci private to this store.
func (s *rowStore) ownChunk(ci int) *rowChunk {
	id := s.ensureID()
	c := s.at(ci)
	// A sealed chunk may be on its way to disk: writing it in place then
	// would be lost.
	if c.owner == id && !c.sealed.Load() {
		return c
	}
	return s.copyChunk(ci)
}

// ownChunkForWrite is ownChunk for writing row i. A borrowed tail chunk
// is owned by this store but its rows below sharedUpTo are still the
// snapshot's, so writing one of those must copy the chunk first; writing
// an appended row (i >= sharedUpTo) is private already.
func (s *rowStore) ownChunkForWrite(i int) *rowChunk {
	ci := i >> rowChunkShift
	if cur := s.at(ci); cur.owner == s.id && s.id != 0 && i < s.sharedUpTo && cur.borrowed {
		return s.copyChunk(ci)
	}
	return s.ownChunk(ci)
}

// copyChunk replaces chunk ci with a private copy of its row headers.
func (s *rowStore) copyChunk(ci int) *rowChunk {
	id := s.ensureID()
	c := s.at(ci)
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
	c.replaced.Store(true)
	s.put(ci, nc)
	return nc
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
//   - The slot has never been written through any header of this array
//     (mark == slot), and taking it advances the mark atomically: of two
//     stores forked from the same snapshot only the first to append
//     writes into the shared array, and a store forked before another
//     appended can never overwrite that append, however many forks and
//     headers came between.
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
	c := s.at(ci)
	src := c.get()
	if cap(src) <= slot {
		return nil
	}
	if !c.mark.CompareAndSwap(int32(slot), int32(slot+1)) {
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
	s.put(ci, nc)
	nc.mark, nc.borrowed = c.mark, true
	return nc
}

// raiseMark records that slots below n of a row array have been written.
func raiseMark(mark *atomic.Int32, n int32) {
	for old := mark.Load(); old < n; old = mark.Load() {
		if mark.CompareAndSwap(old, n) {
			return
		}
	}
}

// Append adds a row. The row's Pos belongs to the store from here on.
func (s *rowStore) Append(r rowVersion) {
	s.modified = true
	s.gen = rowStoreGen.Add(1)
	ci := s.n >> rowChunkShift
	if ci == s.nchunks {
		s.put(ci, newChunk(s.ensureID(), make([]rowVersion, 0, rowChunkSize), s.mgr))
	}
	var c *rowChunk
	if cur := s.at(ci); cur.owner == s.id && s.id != 0 && !cur.sealed.Load() {
		if s.n < s.sharedUpTo && cur.borrowed {
			// Truncated back into snapshot rows of a borrowed chunk:
			// the slot is a snapshot row, so copy before writing it.
			c = s.copyChunk(ci)
		} else {
			c = cur
		}
	} else if c = s.claimTail(ci, s.n&rowChunkMask); c == nil {
		c = s.ownChunk(ci)
	}
	c.get()
	d := c.d.Load()
	slot := s.n & rowChunkMask
	raiseMark(c.mark, int32(slot+1))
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
	s.gen = rowStoreGen.Add(1)
	s.n = n
	s.truncateChunks((n + rowChunkSize - 1) >> rowChunkShift)
}

// Fork returns a store with the same rows that shares every chunk with s.
func (s *rowStore) Fork() rowStore {
	f := s.alias()
	f.track, f.written = s.track, s.written[:len(s.written):len(s.written)]
	f.id = rowStoreIDs.Add(1)
	f.sharedUpTo = s.n
	f.unsealed = nil // sealed below, as the chunks are the same
	if s.n > s.sharedUpTo {
		s.sharedUpTo = s.n
	}
	s.id = rowStoreIDs.Add(1)
	if s.mgr != nil {
		// Neither side may write these chunks in place any more: they can be
		// spilled and evicted whenever memory is short.
		s.sealAll()
		f.swept = true // they are f's chunks too
	}
	return f
}

// alias returns a view of s's current chunks. It copies only the page list;
// s takes a new page token, so its later writes copy a page before changing it
// and the view keeps what it saw.
func (s *rowStore) alias() rowStore {
	s.pageID = rowStoreIDs.Add(1)
	return rowStore{
		pages:    append([]*chunkPage(nil), s.pages...),
		nchunks:  s.nchunks,
		n:        s.n,
		id:       s.id,
		pageID:   rowStoreIDs.Add(1),
		mgr:      s.mgr,
		swept:    s.swept,
		unsealed: slices.Clone(s.unsealed),
	}
}

// at returns chunk ci.
func (s *rowStore) at(ci int) *rowChunk {
	p := s.pages[ci>>chunkPageShift]
	if p.disk != nil && p.disk.unread.Load() {
		p.expand(s.mgr)
	}
	return p.c[ci&chunkPageMask]
}

// eachChunk yields every chunk in order.
func (s *rowStore) eachChunk(yield func(*rowChunk) bool) {
	for ci := 0; ci < s.nchunks; ci++ {
		if !yield(s.at(ci)) {
			return
		}
	}
}

// ownPage returns page pi as one only this store refers to.
func (s *rowStore) ownPage(pi int) *chunkPage {
	if s.pageID == 0 {
		s.pageID = rowStoreIDs.Add(1)
	}
	p := s.pages[pi]
	if p.disk != nil && p.disk.unread.Load() {
		p.expand(s.mgr)
	}
	if p.owner != s.pageID {
		cp := *p
		cp.owner = s.pageID
		p = &cp
		s.pages[pi] = p
	}
	return p
}

// put replaces chunk ci, or appends it when ci == nchunks.
func (s *rowStore) put(ci int, c *rowChunk) {
	if ci>>chunkPageShift == len(s.pages) {
		if s.pageID == 0 {
			s.pageID = rowStoreIDs.Add(1)
		}
		s.pages = append(s.pages, &chunkPage{owner: s.pageID})
	}
	p := s.ownPage(ci >> chunkPageShift)
	p.c[ci&chunkPageMask], p.disk = c, nil
	if s.swept && !c.sealed.Load() {
		s.unsealed = append(s.unsealed, c)
	}
	if ci == s.nchunks {
		s.nchunks++
	}
}

// truncateChunks drops the chunks from keep on.
func (s *rowStore) truncateChunks(keep int) {
	if keep >= s.nchunks {
		return
	}
	pages := (keep + chunkPageMask) >> chunkPageShift
	if keep&chunkPageMask != 0 {
		p := s.ownPage(pages - 1)
		clear(p.c[keep&chunkPageMask:])
		p.disk = nil
	}
	clear(s.pages[pages:])
	s.pages = s.pages[:pages]
	s.nchunks = keep
}

// Slice returns the rows as one slice (a copy of the row headers).
func (s *rowStore) Slice() []rowVersion {
	out := make([]rowVersion, 0, s.n)
	for ci := 0; ci < s.nchunks; ci++ {
		c := s.at(ci)
		rows := c.get()
		end := s.n - ci<<rowChunkShift
		if end > len(rows) {
			end = len(rows)
		}
		out = append(out, rows[:end]...)
	}
	return out
}

// mayEvict reports whether a scan of s may evict c: nothing can write it
// (sealed), or only s can, and s is here reading, not writing. Evictions
// from other goroutines take sealed chunks only.
func (s *rowStore) mayEvict(c *rowChunk) bool {
	return c.sealed.Load() || c.owner == s.id && c.clean()
}

// All iterates the rows in order. It lets go of the stored chunks it had to
// read, and with a memory limit of any chunk it has finished with, so a scan
// holds a few chunks, not the table.
func (s *rowStore) All() iter.Seq2[int, rowVersion] {
	return func(yield func(int, rowVersion) bool) {
		w := rowScan{s: s}
		ci, i := 0, 0
		defer func() { w.stop(ci) }()
		for ; ci < s.nchunks && i < s.n; ci++ {
			for _, row := range w.rows(ci) {
				if !yield(i, row) {
					return
				}
				i++
			}
			w.done(ci)
		}
	}
}

// Chunks iterates the rows a chunk at a time, for hot loops: ranging over All
// makes a call per row, ranging over each chunk's slice does not.
func (s *rowStore) Chunks() iter.Seq[[]rowVersion] {
	return func(yield func([]rowVersion) bool) {
		w := rowScan{s: s}
		ci := 0
		defer func() { w.stop(ci) }()
		for ; ci < s.numChunks(); ci++ {
			if !yield(w.rows(ci)) {
				return
			}
			w.done(ci)
		}
	}
}

// numChunks is how many chunks a rowScan visits; loops too hot to run inside
// an iterator's closure drive one themselves.
func (s *rowStore) numChunks() int { return (s.n + rowChunkSize - 1) >> rowChunkShift }

// finish ends a scan's use of c; cold says the scan is what loaded it.
func (s *rowStore) finish(c *rowChunk, cold bool) {
	switch {
	case cold && c.disk.Load() != nil:
		c.evict(s.mgr) // stored already: nothing is written
	case s.mgr != nil && s.mgr.over() && s.mayEvict(c):
		c.ref.Store(false)
		c.evict(s.mgr)
	}
}

// SharesChunk reports whether row i sits in a chunk another store can see.
func (s *rowStore) SharesChunk(i int) bool {
	c := s.at(i >> rowChunkShift)
	if c.owner != s.id || s.id == 0 || c.sealed.Load() {
		return true
	}
	return i < s.sharedUpTo && c.borrowed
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
// copies it). Only called with the store quiescent. A page with a stored form
// holds only chunks that are sealed already, so it is skipped unread.
func (s *rowStore) sealAll() {
	if s.swept {
		for _, c := range s.unsealed {
			c.sealed.Store(true)
			if s.mgr != nil && c.disk.Load() == nil {
				s.mgr.dirty.add(c)
			}
		}
		s.unsealed = nil
		return
	}
	s.swept, s.unsealed = true, nil
	for pi, p := range s.pages {
		if p.disk != nil {
			continue
		}
		for ci := pi << chunkPageShift; ci < min(s.nchunks, (pi+1)<<chunkPageShift); ci++ {
			if c := p.c[ci&chunkPageMask]; !c.sealed.Load() {
				c.sealed.Store(true)
			}
		}
	}
}
