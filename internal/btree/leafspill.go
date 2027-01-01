package btree

import (
	"encoding/binary"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"weak"

	"github.com/oarkflow/cqlite/internal/spill"
)

// leafEntryOverhead approximates the slice headers and bookkeeping per entry.
const leafEntryOverhead = 48

// leafSpill is the spill state of one leaf (present only with a Spiller).
type leafSpill struct {
	mu      sync.Mutex
	sp      spill.Manager
	cell    atomic.Int64
	onDisk  bool
	dirty   bool
	loc     spill.Extent
	box     *spill.Extent // loc, for the cleanup that releases it
	ref     atomic.Bool
	noSpill atomic.Bool
	order   int
}

// setLeaf installs a leaf's contents and, with a Spiller, tracks and accounts it.
func (t *Tree) setLeaf(n *node, ld *leafData) {
	n.d.Store(ld)
	n.n = len(ld.keys)
	if len(ld.keys) > 0 {
		n.min = ld.keys[0]
	}
	if t.sp == nil {
		return
	}
	n.ls = &leafSpill{sp: t.sp, order: t.order}
	n.ls.dirty = true
	runtime.AddCleanup(n, func(l *leafSpill) { l.sp.Account(&l.cell, 0) }, n.ls)
	t.sp.Track(n)
	t.sp.Account(&n.ls.cell, estimateLeaf(ld))
}

// adopt starts tracking an existing leaf (a tree that got its Spiller late).
func (t *Tree) adopt(n *node, ld *leafData) *node {
	t.setLeaf(n, ld)
	return n
}

func estimateLeaf(ld *leafData) int64 {
	b := int64(128)
	for i := range ld.keys {
		b += int64(len(ld.keys[i]) + len(ld.values[i]) + leafEntryOverhead)
	}
	return b
}

// leafOf returns the leaf's contents, reading them back when evicted.
func (t *Tree) leafOf(n *node) *leafData {
	if d := n.d.Load(); d != nil {
		if n.ls != nil && !n.ls.ref.Load() {
			n.ls.ref.Store(true)
		}
		return d
	}
	return n.load()
}

func (n *node) load() *leafData {
	l := n.ls
	if l == nil {
		// A stored leaf of a tree with no spiller: read once, keep.
		ld, err := n.readStored(defaultOrder)
		if err != nil {
			panic("cqlite: index leaf unreadable: " + err.Error())
		}
		if !n.d.CompareAndSwap(nil, ld) {
			ld = n.d.Load()
		}
		return ld
	}
	l.mu.Lock()
	if d := n.d.Load(); d != nil {
		l.mu.Unlock()
		return d
	}
	var ld *leafData
	var err error
	if n.st.Load() != nil {
		ld, err = n.readStored(l.order)
	} else {
		var blob []byte
		if blob, err = l.sp.ReadBlob(l.loc); err == nil {
			ld, err = decodeLeaf(blob, n.n, l.order)
		}
	}
	if err != nil {
		l.mu.Unlock()
		panic("cqlite: spilled index leaf unreadable: " + err.Error())
	}
	n.d.Store(ld)
	l.ref.Store(true)
	l.sp.Account(&l.cell, estimateLeaf(ld))
	l.mu.Unlock()
	l.sp.Enforce(n)
	return ld
}

// touch refreshes a leaf's remembered minimum and entry count after a change
// and marks it dirty.
func (t *Tree) touch(n *node, ld *leafData) {
	n.n = len(ld.keys)
	if len(ld.keys) > 0 {
		n.min = ld.keys[0]
	}
	t.markDirty(n)
}

func (t *Tree) markDirty(n *node) {
	if n.ls != nil {
		n.ls.dirty = true
	}
}

func (t *Tree) grew(n *node, by int) {
	if n.ls != nil && by != 0 {
		t.sp.Account(&n.ls.cell, n.ls.cell.Load()+int64(by))
	}
}

func (t *Tree) shrunk(n *node, by int) { t.grew(n, -by) }

// spill.Evictable

func (n *node) Spillable() bool {
	l := n.ls
	if l == nil || n.d.Load() == nil || l.noSpill.Load() {
		return false
	}
	// Never a leaf a tree may still write: it could be serialised halfway
	// through a change, which would then be lost.
	return !l.sp.Live(n.owner)
}

func (n *node) Referenced() bool { return n.ls.ref.Swap(false) }

func (n *node) Evict() bool {
	l := n.ls
	l.mu.Lock()
	defer l.mu.Unlock()
	d := n.d.Load()
	if d == nil {
		return false
	}
	// A stored leaf is already on disk and never changes.
	if n.st.Load() == nil && !(l.onDisk && !l.dirty) {
		if err := l.sp.WriteBlob(&l.loc, encodeLeaf(d)); err != nil {
			return false
		}
		if l.box == nil {
			// The cleanup must not refer to l, so it reads the extent from a
			// box that follows it.
			l.box = new(spill.Extent)
			sp := l.sp
			runtime.AddCleanup(l, func(box *spill.Extent) { sp.Release(*box) }, l.box)
		}
		*l.box = l.loc
		l.onDisk, l.dirty = true, false
	}
	n.d.Store(nil)
	l.sp.Account(&l.cell, 0)
	return true
}

func (n *node) readStored(order int) (*leafData, error) {
	s := n.st.Load()
	image, err := s.store.Read(s.ref)
	if err != nil {
		return nil, err
	}
	return decodeLeaf(image, n.n, order)
}

func (n *node) Weak() func() spill.Evictable {
	wp := weak.Make(n)
	return func() spill.Evictable {
		if p := wp.Value(); p != nil {
			return p
		}
		return nil
	}
}

func encodeLeaf(ld *leafData) []byte {
	size := 8
	for i := range ld.keys {
		size += len(ld.keys[i]) + len(ld.values[i]) + 8
	}
	buf := make([]byte, 0, size)
	for i := range ld.keys {
		buf = binary.AppendUvarint(buf, uint64(len(ld.keys[i])))
		buf = append(buf, ld.keys[i]...)
		buf = binary.AppendUvarint(buf, uint64(len(ld.values[i])))
		buf = append(buf, ld.values[i]...)
	}
	return buf
}

var errLeafCorrupt = errors.New("corrupt leaf image")

func decodeLeaf(b []byte, n, order int) (*leafData, error) {
	capacity := order + 2
	if n > capacity {
		capacity = n
	}
	ld := &leafData{keys: make([][]byte, 0, capacity), values: make([][]byte, 0, capacity)}
	// One backing array for the whole leaf.
	buf := append([]byte(nil), b...)
	take := func() ([]byte, error) {
		l, k := binary.Uvarint(buf)
		if k <= 0 || uint64(len(buf)-k) < l {
			return nil, errLeafCorrupt
		}
		v := buf[k : k+int(l) : k+int(l)]
		buf = buf[k+int(l):]
		return v, nil
	}
	for i := 0; i < n; i++ {
		k, err := take()
		if err != nil {
			return nil, err
		}
		v, err := take()
		if err != nil {
			return nil, err
		}
		ld.keys = append(ld.keys, k)
		ld.values = append(ld.values, v)
	}
	return ld, nil
}
