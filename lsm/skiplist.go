package lsm

import (
	"bytes"
	"math/rand"
)

type kind byte

const (
	kindPut kind = 1
	kindDel kind = 2
)

// entry is one version of a key. Entries sort by key ascending, then newest
// (highest seq) first.
type entry struct {
	key  []byte
	seq  uint64
	kind kind
	val  []byte
}

func cmpEntry(a, b *entry) int {
	if c := bytes.Compare(a.key, b.key); c != 0 {
		return c
	}
	switch {
	case a.seq > b.seq:
		return -1
	case a.seq < b.seq:
		return 1
	}
	return 0
}

const maxHeight = 16

type node struct {
	e    entry
	next [maxHeight]*node
	h    int
}

// skiplist is the memtable. Writers are serialised by the DB; readers may run
// concurrently with the single writer because nodes are published by pointer
// writes after being fully built, and a memtable is frozen once rotated.
type skiplist struct {
	head *node
	h    int
	rnd  *rand.Rand
	size int
	n    int
	// Node arena: nodes are never freed individually (the whole memtable is
	// dropped at flush), so hand them out of fixed chunks instead of one
	// heap allocation per insert. A chunk is never reallocated after nodes
	// are handed out, so node pointers stay valid; old chunks stay alive
	// through the node pointers into them.
	chunk []node
	used  int
}

func (s *skiplist) newNode(e entry, h int) *node {
	if s.used == len(s.chunk) {
		s.chunk = make([]node, 1024)
		s.used = 0
	}
	n := &s.chunk[s.used]
	s.used++
	n.e, n.h = e, h
	return n
}

func newSkiplist() *skiplist {
	return &skiplist{head: &node{h: maxHeight}, h: 1, rnd: rand.New(rand.NewSource(1))}
}

func (s *skiplist) randHeight() int {
	h := 1
	for h < maxHeight && s.rnd.Intn(4) == 0 {
		h++
	}
	return h
}

func (s *skiplist) put(e entry) {
	var prev [maxHeight]*node
	x := s.head
	for l := s.h - 1; l >= 0; l-- {
		for x.next[l] != nil && cmpEntry(&x.next[l].e, &e) < 0 {
			x = x.next[l]
		}
		prev[l] = x
	}
	h := s.randHeight()
	if h > s.h {
		for l := s.h; l < h; l++ {
			prev[l] = s.head
		}
		s.h = h
	}
	n := s.newNode(e, h)
	for l := 0; l < h; l++ {
		n.next[l] = prev[l].next[l]
		prev[l].next[l] = n
	}
	s.size += len(e.key) + len(e.val) + 32
	s.n++
}

// seek returns the first node with key >= key (newest version first).
func (s *skiplist) seek(key []byte) *node {
	x := s.head
	for l := s.h - 1; l >= 0; l-- {
		for x.next[l] != nil && bytes.Compare(x.next[l].e.key, key) < 0 {
			x = x.next[l]
		}
	}
	return x.next[0]
}
