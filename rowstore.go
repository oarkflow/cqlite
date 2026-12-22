package cqlite

import (
	"encoding/json"
	"iter"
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
// becomes shared and the next write on either side copies its chunk. A chunk
// copy also gives each of its rows a private position array (and value map), so
// a chunk a store owns can be edited in place: code that holds a row from an
// owned chunk may write its Pos directly.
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
	c := s.ownChunk(i >> rowChunkShift)
	c.markDirty()
	r := &c.get()[i&rowChunkMask]
	if slot := i & rowChunkMask; c.vshared != nil && slot < len(c.vshared) && c.vshared[slot] {
		r.Values = cloneValues(r.Values)
		c.vshared[i&rowChunkMask] = false
	}
	return r
}

func (s *rowStore) Set(i int, r rowVersion) {
	*s.Mut(i) = r // Mut cleared the sharing mark; r's Values is the caller's own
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
	src := c.get()
	rows := make([]rowVersion, len(src), rowChunkSize)
	copy(rows, src)
	// Rows past the logical end (after a truncate) are never read again.
	limit := len(rows)
	if end := s.n - ci<<rowChunkShift; end < limit {
		limit = end
	}
	width := 0
	for i := 0; i < limit; i++ {
		width += len(rows[i].Pos)
	}
	slab := make([]any, width)
	var vshared []bool
	for i := 0; i < limit; i++ {
		r := &rows[i]
		if len(r.Pos) > 0 {
			w := len(r.Pos)
			copy(slab[:w], r.Pos)
			r.Pos = slab[:w:w]
			slab = slab[w:]
		}
		if r.Values != nil {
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

// Append adds a row. The row's Pos belongs to the store from here on.
func (s *rowStore) Append(r rowVersion) {
	s.modified = true
	ci := s.n >> rowChunkShift
	if ci == len(s.chunks) {
		s.chunks = append(s.chunks, newChunk(s.ensureID(), make([]rowVersion, 0, rowChunkSize), s.mgr))
	}
	c := s.ownChunk(ci)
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
	f := rowStore{chunks: append([]*rowChunk(nil), s.chunks...), n: s.n, id: rowStoreIDs.Add(1), mgr: s.mgr}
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
	return s.chunks[i>>rowChunkShift].owner != s.id || s.id == 0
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
