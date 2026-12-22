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

// Iterator walks live keys in order as of a snapshot. Close it when done.
type Iterator struct {
	m       *mergeIter
	snap    uint64
	hi      []byte
	key     []byte
	val     []byte
	last    []byte // scratch: last key seen, reused across Next calls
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
		// One allocation for key+value; retained Key()/Value() slices stay
		// valid across later Next calls (each row gets a fresh buffer).
		buf := make([]byte, len(e.key)+len(e.val))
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
