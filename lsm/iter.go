package lsm

import (
	"bytes"
	"container/heap"
)

// source is a sorted run of entries.
type source interface {
	valid() bool
	cur() *entry
	next()
	error() error
}

type sliceSource struct {
	es  []entry
	pos int
}

func (s *sliceSource) valid() bool  { return s.pos < len(s.es) }
func (s *sliceSource) cur() *entry  { return &s.es[s.pos] }
func (s *sliceSource) next()        { s.pos++ }
func (s *sliceSource) error() error { return nil }

// memSource walks a live memtable without copying it. Entries are never
// changed or removed once inserted, only linked in, so the lock is needed just
// to follow a link; entries newer than a reader's snapshot are its to skip.
type memSource struct {
	m *memtable
	n *node
}

func newMemSource(m *memtable, lo []byte) *memSource {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return &memSource{m: m, n: m.sl.seek(lo)}
}

func (s *memSource) valid() bool { return s.n != nil }
func (s *memSource) cur() *entry { return &s.n.e }
func (s *memSource) next() {
	s.m.mu.RLock()
	s.n = s.n.next[0]
	s.m.mu.RUnlock()
}
func (s *memSource) error() error { return nil }

type tableSource struct{ it *tableIter }

func (s tableSource) valid() bool  { return s.it.valid }
func (s tableSource) cur() *entry  { return s.it.cur() }
func (s tableSource) next()        { s.it.next() }
func (s tableSource) error() error { return s.it.err }

type mergeIter struct {
	h    srcHeap
	errs error
}

type srcHeap []source

func (h srcHeap) Len() int           { return len(h) }
func (h srcHeap) Less(i, j int) bool { return cmpEntry(h[i].cur(), h[j].cur()) < 0 }
func (h srcHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *srcHeap) Push(x any)        { *h = append(*h, x.(source)) }
func (h *srcHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

func newMerge(srcs []source) *mergeIter {
	m := &mergeIter{}
	for _, s := range srcs {
		if s.valid() {
			m.h = append(m.h, s)
		} else if err := s.error(); err != nil {
			m.errs = err
		}
	}
	heap.Init(&m.h)
	return m
}

func (m *mergeIter) valid() bool { return len(m.h) > 0 && m.errs == nil }
func (m *mergeIter) cur() *entry { return m.h[0].cur() }
func (m *mergeIter) next() {
	top := m.h[0]
	top.next()
	if top.valid() {
		heap.Fix(&m.h, 0)
		return
	}
	if err := top.error(); err != nil {
		m.errs = err
	}
	heap.Pop(&m.h)
}

// byteArena hands out disjoint slices from geometrically growing chunks.
// Slices stay valid and unmodified for the arena's lifetime (chunks are
// never reused or moved), so retained Key()/Value() and batch key/value
// copies keep their copy semantics at O(chunks) allocations, not O(rows).
type byteArena struct {
	cur      []byte
	used     int
	minChunk int // first chunk size; 0 means 256 (a one-row batch stays small)
}

func (a *byteArena) carve(n int) []byte {
	if len(a.cur)-a.used < n {
		size := 2 * len(a.cur)
		if size < a.minChunk {
			size = a.minChunk
		}
		if size < 256 {
			size = 256
		}
		if size < n {
			size = n
		}
		if size > 1<<16 && n <= 1<<16 {
			size = 1 << 16
		}
		a.cur = make([]byte, size)
		a.used = 0
	}
	b := a.cur[a.used : a.used+n : a.used+n]
	a.used += n
	return b
}

// Iterator walks live keys in order as of a snapshot. Close it when done.
type Iterator struct {
	m       *mergeIter
	snap    uint64
	hi      []byte
	key     []byte
	val     []byte
	last    []byte // scratch: last key seen, reused across Next calls
	arena   byteArena
	release func()
	err     error
	started bool
}

// Next advances to the next live key and reports whether there is one.
func (it *Iterator) Next() bool {
	if it.err != nil {
		return false
	}
	var last []byte
	if it.started {
		last = it.last
	}
	it.started = true
	for it.m.valid() {
		e := it.m.cur()
		if it.hi != nil && bytes.Compare(e.key, it.hi) >= 0 {
			return false
		}
		if last != nil && bytes.Equal(e.key, last) {
			it.m.next()
			continue
		}
		if e.seq > it.snap {
			it.m.next()
			continue
		}
		// The newest visible version of this key decides.
		it.last = append(it.last[:0], e.key...)
		last = it.last
		if e.kind == kindDel {
			it.m.next()
			continue
		}
		// Key+value carved from the iterator's arena: retained Key()/Value()
		// slices stay valid across later Next calls (disjoint carves, never
		// overwritten), at one allocation per chunk instead of per row.
		buf := it.arena.carve(len(e.key) + len(e.val))
		copy(buf, e.key)
		copy(buf[len(e.key):], e.val)
		it.key, it.val = buf[:len(e.key):len(e.key)], buf[len(e.key):]
		it.m.next()
		return true
	}
	it.err = it.m.errs
	return false
}

func (it *Iterator) Key() []byte   { return it.key }
func (it *Iterator) Value() []byte { return it.val }
func (it *Iterator) Err() error    { return it.err }
func (it *Iterator) Close() {
	if it.release != nil {
		it.release()
		it.release = nil
	}
}
