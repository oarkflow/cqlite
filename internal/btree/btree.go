package btree

import (
	"bytes"
	"encoding/binary"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/oarkflow/cqlite/internal/spill"
)

// A wider in-memory node reduces split and slice-copy churn on append-heavy
// table workloads while binary search keeps lookups logarithmic in the node.
const defaultOrder = 64

// Tree is a B+tree whose nodes can be shared between trees (see Fork) and
// whose leaves can be written to disk (see SetSpiller).
//
// Every node records which tree created or last copied it (owner). A tree
// mutates only nodes it owns; before touching a shared node it copies it and
// the path above it. Fork hands both trees fresh ids, so every existing node
// becomes shared and the next write on either side copies just its own path.
// Readers never see a node change: a node is written only while exactly one
// tree references it.
//
// Spilling. With a Spiller set, a leaf whose owner id is no longer live (it was
// shared by a Fork or Seal, so no tree can write it in place) or that is clean
// on disk may be written out and dropped from memory. Internal nodes stay
// resident, keeping each leaf's smallest key so routing never reads a leaf.
type Tree struct {
	mu       sync.RWMutex
	id       uint64
	order    int
	root     *node
	intArena []byte
	sp       spill.Manager
	owned    *atomic.Uint64 // the id the cleanup retires, once the tree is gone
}

type node struct {
	owner    uint64
	leaf     bool
	keys     [][]byte // internal separators
	children []*node
	min      []byte // smallest key of a leaf (valid while it has entries)
	d        atomic.Pointer[leafData]
	n        int // entries a leaf holds (valid while evicted)
	ls       *leafSpill
	st       atomic.Pointer[stored] // set once the node is on disk
	lazy     atomic.Bool            // an internal node not read yet
}

// leafData is a leaf's contents; replaced wholesale when a leaf is evicted.
type leafData struct {
	keys   [][]byte
	values [][]byte
}

var treeIDs atomic.Uint64

type splitResult struct {
	key   []byte
	right *node
}

func New() *Tree {
	return NewWithOrder(defaultOrder)
}

func NewWithOrder(order int) *Tree {
	if order < 4 {
		order = 4
	}
	id := treeIDs.Add(1)
	t := &Tree{id: id, order: order}
	t.root = t.newLeaf(id)
	return t
}

// SetSpiller lets the tree's leaves spill under sp's memory limit. Call it on
// an empty tree (Fork carries it to forks).
func (t *Tree) SetSpiller(sp spill.Manager) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.sp = sp
	t.claim()
	if t.root != nil && t.root.leaf && t.root.ls == nil {
		d := t.root.d.Load()
		t.root = t.adopt(t.root, d)
	}
}

func (t *Tree) claim() {
	if t.sp == nil {
		return
	}
	t.sp.Claim(t.id)
	// One cleanup for the tree's life, whatever ids it goes through: a
	// cleanup per id piled up on a long-lived tree, each one slower to add.
	if t.owned == nil {
		t.owned = new(atomic.Uint64)
		sp := t.sp
		runtime.AddCleanup(t, func(id *atomic.Uint64) { sp.Retire(id.Load()) }, t.owned)
	}
	t.owned.Store(t.id)
}

// reid gives the tree a fresh id: every node it owned becomes immutable.
func (t *Tree) reid() {
	old := t.id
	t.id = treeIDs.Add(1)
	if t.sp != nil {
		t.sp.Retire(old)
		t.claim()
	}
	t.intArena = nil
}

// Seal makes every node the tree owns immutable (the next write copies its
// path), so they can be spilled. It is O(1).
func (t *Tree) Seal() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.sp != nil {
		t.reid()
	}
}

func (t *Tree) newLeaf(owner uint64) *node {
	n := &node{owner: owner, leaf: true}
	t.setLeaf(n, &leafData{keys: make([][]byte, 0, t.order+1), values: make([][]byte, 0, t.order+1)})
	return n
}

// Fork returns a tree with the same contents. It costs O(1): the two trees
// share every node until one of them writes, and a write copies only the
// root-to-leaf path it touches. Neither tree observes the other's later writes.
func (t *Tree) Fork() *Tree {
	f := new(Tree)
	t.ForkInto(f)
	return f
}

// ForkInto is Fork into a zero Tree the caller allocated, so a snapshot of
// many trees can allocate them together.
func (t *Tree) ForkInto(f *Tree) {
	t.mu.Lock()
	defer t.mu.Unlock()
	f.order, f.root, f.id, f.sp = t.order, t.root, treeIDs.Add(1), t.sp
	f.claim()
	t.reid()
}

// own returns n if this tree may modify it, else a private copy. Value
// buffers stay shared: only AppendValue writes to them, see there.
func (t *Tree) own(n *node) *node {
	if n.owner == t.id {
		return n
	}
	c := &node{owner: t.id, leaf: n.leaf}
	if n.leaf {
		src := t.leafOf(n)
		// One backing array for both halves.
		both, c2 := make([][]byte, 2*(t.order+2)), t.order+2
		ld := &leafData{keys: both[:len(src.keys):c2], values: both[c2 : c2+len(src.values) : 2*c2]}
		copy(ld.keys, src.keys)
		copy(ld.values, src.values)
		t.setLeaf(c, ld)
		return c
	}
	t.expand(n)
	c.keys = make([][]byte, len(n.keys), t.order+2)
	copy(c.keys, n.keys)
	c.children = make([]*node, len(n.children), t.order+3)
	copy(c.children, n.children)
	return c
}

// ownPath returns the leaf for key with every node on the way owned.
func (t *Tree) ownPath(key []byte) *node {
	t.root = t.own(t.root)
	n := t.root
	for !n.leaf {
		t.expand(n)
		pos := childPos(n.keys, key)
		c := t.own(n.children[pos])
		n.children[pos] = c
		n = c
	}
	return n
}

func (t *Tree) installRootSplit(res *splitResult) {
	keys := make([][]byte, 1, t.order+1)
	keys[0] = res.key
	children := make([]*node, 2, t.order+2)
	children[0] = t.root
	children[1] = res.right
	t.root = &node{owner: t.id, keys: keys, children: children}
}

func (t *Tree) Put(key, value []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.root = t.own(t.root)
	if res := t.insert(t.root, clone(key), clone(value)); res != nil {
		t.installRootSplit(res)
	}
}

func (t *Tree) PutOwned(key, value []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.root = t.own(t.root)
	if res := t.insert(t.root, key, value); res != nil {
		t.installRootSplit(res)
	}
}

// AppendValue appends suffix to the existing value for key and keeps spare
// capacity for later appends. It returns false when key is absent. The suffix
// is copied. This is the only operation that writes into a value's buffer.
//
// Forked trees share value buffers, each through its own slice length. An
// append writes in place only past every length any of them holds: the
// buffer's last word records how far it has been written, and an appender
// takes the next bytes only by advancing that mark from exactly its own
// length. A second lineage appending to the same buffer finds the mark moved
// and copies, so a hot key costs O(1) an append instead of a copy per fork.
func (t *Tree) AppendValue(key, suffix []byte) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	probe := t.leafOf(t.findLeaf(key))
	if _, ok := searchKeys(probe.keys, key); !ok {
		return false
	}
	leaf := t.ownPath(key)
	ld := t.leafOf(leaf)
	pos, _ := searchKeys(ld.keys, key)
	ld.values[pos] = appendShared(ld.values[pos], suffix)
	t.grew(leaf, len(suffix))
	t.markDirty(leaf)
	return true
}

// appendMarkTag distinguishes a buffer's high-water mark from stray bytes.
const appendMarkTag = uint64(0xA11D) << 48

func appendShared(value, suffix []byte) []byte {
	newLen := len(value) + len(suffix)
	if c := cap(value); c%8 == 0 && c >= newLen+8 {
		full := value[:c]
		if mark := (*uint64)(unsafe.Pointer(&full[c-8])); uintptr(unsafe.Pointer(mark))%8 == 0 &&
			atomic.CompareAndSwapUint64(mark, appendMarkTag|uint64(len(value)), appendMarkTag|uint64(newLen)) {
			copy(full[len(value):], suffix)
			return full[:newLen]
		}
	}
	grown := make([]byte, (newLen*2+15)&^7)
	copy(grown, value)
	copy(grown[len(value):], suffix)
	*(*uint64)(unsafe.Pointer(&grown[len(grown)-8])) = appendMarkTag | uint64(newLen)
	return grown[:newLen]
}

// PutInt64 inserts an ordered signed integer key and integer value without
// allocating a separate byte slice for every entry. The tree retains the
// encoded bytes from its own arena until the tree is collected.
func (t *Tree) PutInt64(key int64, value int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.intArena) < 16 {
		t.intArena = make([]byte, 4096)
	}
	entry := t.intArena[:16:16]
	t.intArena = t.intArena[16:]
	binary.BigEndian.PutUint64(entry[:8], uint64(key)^(uint64(1)<<63))
	binary.LittleEndian.PutUint64(entry[8:], uint64(value))
	t.root = t.own(t.root)
	if res := t.insert(t.root, entry[:8], entry[8:]); res != nil {
		t.installRootSplit(res)
	}
}

// PutManyOwnedFunc inserts entries generated by next. The tree holds its
// write lock once for the whole batch and takes ownership of returned slices.
func (t *Tree) PutManyOwnedFunc(count int, next func(int) (key, value []byte)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.root = t.own(t.root)
	for i := 0; i < count; i++ {
		key, value := next(i)
		if res := t.insert(t.root, key, value); res != nil {
			t.installRootSplit(res)
		}
	}
}

func (t *Tree) Get(key []byte) ([]byte, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	ld := t.leafOf(t.findLeaf(key))
	pos, found := searchKeys(ld.keys, key)
	if !found {
		return nil, false
	}
	return clone(ld.values[pos]), true
}

func (t *Tree) View(key []byte, fn func([]byte)) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	ld := t.leafOf(t.findLeaf(key))
	pos, found := searchKeys(ld.keys, key)
	if !found {
		return false
	}
	fn(ld.values[pos])
	return true
}

func (t *Tree) Delete(key []byte) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	ld := t.leafOf(t.findLeaf(key))
	if _, found := searchKeys(ld.keys, key); !found {
		return false
	}
	t.root = t.own(t.root)
	t.deleteFrom(t.root, key)
	for !t.root.leaf {
		if t.expand(t.root); len(t.root.children) != 1 {
			break
		}
		t.root = t.root.children[0]
	}
	return true
}

// deleteFrom removes key from the selected leaf and prunes empty children.
// Non-empty nodes may be underfull; keeping their existing height avoids a
// costly whole-tree rebalance while preserving logarithmic routing.
func (t *Tree) deleteFrom(n *node, key []byte) bool {
	if n.leaf {
		ld := t.leafOf(n)
		pos, found := searchKeys(ld.keys, key)
		if !found {
			return len(ld.keys) == 0
		}
		t.shrunk(n, len(ld.keys[pos])+len(ld.values[pos]))
		last := len(ld.keys) - 1
		copy(ld.keys[pos:], ld.keys[pos+1:])
		copy(ld.values[pos:], ld.values[pos+1:])
		ld.keys[last], ld.values[last] = nil, nil
		ld.keys, ld.values = ld.keys[:last], ld.values[:last]
		t.touch(n, ld)
		return len(ld.keys) == 0
	}
	t.expand(n)
	pos := childPos(n.keys, key)
	n.children[pos] = t.own(n.children[pos])
	if t.deleteFrom(n.children[pos], key) {
		last := len(n.children) - 1
		copy(n.children[pos:], n.children[pos+1:])
		n.children[last] = nil
		n.children = n.children[:last]
	}
	if len(n.children) == 0 {
		return true
	}
	n.keys = n.keys[:0]
	for i := 1; i < len(n.children); i++ {
		if min := firstKey(n.children[i]); min != nil {
			n.keys = append(n.keys, min)
		}
	}
	return false
}

// firstKey is the smallest key under n; for a leaf it is the remembered
// minimum, so a spilled leaf is not read, and an unread internal node was
// stored with its own.
func firstKey(n *node) []byte {
	for n != nil && !n.leaf {
		if n.lazy.Load() {
			return n.min
		}
		if len(n.children) == 0 {
			return nil
		}
		n = n.children[0]
	}
	if n == nil || n.n == 0 {
		return nil
	}
	return n.min
}

func (t *Tree) Scan(start, end []byte, fn func(key, value []byte) bool) {
	t.scan(start, end, func(key, value []byte) bool {
		return fn(clone(key), clone(value))
	})
}

func (t *Tree) ViewScan(start, end []byte, fn func(key, value []byte) bool) {
	t.scan(start, end, fn)
}

func (t *Tree) scan(start, end []byte, fn func(key, value []byte) bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	type frame struct {
		n *node
		i int
	}
	var stack [48]frame
	depth := 0
	n := t.root
	for !n.leaf {
		t.expand(n)
		pos := 0
		if len(start) > 0 {
			pos = childPos(n.keys, start)
		}
		stack[depth] = frame{n, pos}
		depth++
		n = n.children[pos]
	}
	ld := t.leafOf(n)
	cur := n
	i := 0
	if len(start) > 0 {
		i, _ = searchKeys(ld.keys, start)
	}
	for {
		for ; i < len(ld.keys); i++ {
			if len(end) > 0 && bytes.Compare(ld.keys[i], end) >= 0 {
				return
			}
			if !fn(ld.keys[i], ld.values[i]) {
				return
			}
		}
		done := cur
		// Next leaf: climb to the nearest ancestor with a right sibling.
		for depth > 0 {
			f := &stack[depth-1]
			f.i++
			if f.i < len(f.n.children) {
				n = f.n.children[f.i]
				break
			}
			depth--
		}
		if depth == 0 {
			return
		}
		for !n.leaf {
			t.expand(n)
			stack[depth] = frame{n, 0}
			depth++
			n = n.children[0]
		}
		cur = n
		ld = t.leafOf(n)
		i = 0
		if t.sp != nil && done.ls != nil && t.sp.Over() && done.Spillable() {
			// Let go of the leaf just finished: nothing can write it.
			done.ls.ref.Store(false)
			done.Evict()
		}
	}
}

func (t *Tree) insert(n *node, key, value []byte) *splitResult {
	if n.leaf {
		ld := t.leafOf(n)
		pos, found := searchKeys(ld.keys, key)
		if found {
			t.shrunk(n, len(ld.values[pos]))
			t.grew(n, len(value))
			ld.values[pos] = value
			t.markDirty(n)
			return nil
		}
		if pos == len(ld.keys) {
			// Monotonic inserts are common for rowids. Appending avoids copying
			// the existing leaf on every insert while preserving the general
			// insertion path for out-of-order keys.
			ld.keys = append(ld.keys, key)
			ld.values = append(ld.values, value)
		} else {
			ld.keys = insertBytes(ld.keys, pos, key)
			ld.values = insertBytes(ld.values, pos, value)
		}
		t.grew(n, len(key)+len(value)+leafEntryOverhead)
		t.touch(n, ld)
		if len(ld.keys) <= t.order {
			return nil
		}
		mid := len(ld.keys) / 2
		if pos == len(ld.keys)-1 && n == t.lastLeaf() {
			// Ascending inserts never come back to the left half: leave it
			// full rather than half empty for good.
			mid = len(ld.keys) - 1
		}
		return t.splitLeaf(n, ld, mid)
	}
	t.expand(n)
	pos := childPos(n.keys, key)
	n.children[pos] = t.own(n.children[pos])
	res := t.insert(n.children[pos], key, value)
	if res == nil {
		return nil
	}
	if pos == len(n.children)-1 {
		n.keys = append(n.keys, res.key)
		n.children = append(n.children, res.right)
	} else {
		n.keys = insertBytes(n.keys, pos, res.key)
		n.children = insertChild(n.children, pos+1, res.right)
	}
	if len(n.keys) <= t.order {
		return nil
	}
	return splitInternal(n, t.order, t.id)
}

// lastLeaf returns the leaf holding the largest keys.
func (t *Tree) lastLeaf() *node {
	n := t.root
	for !n.leaf {
		t.expand(n)
		n = n.children[len(n.children)-1]
	}
	return n
}

func (t *Tree) splitLeaf(left *node, ld *leafData, mid int) *splitResult {
	keys := make([][]byte, len(ld.keys)-mid, t.order+1)
	copy(keys, ld.keys[mid:])
	values := make([][]byte, len(ld.values)-mid, t.order+1)
	copy(values, ld.values[mid:])
	var moved int
	for i := range keys {
		moved += len(keys[i]) + len(values[i]) + leafEntryOverhead
	}
	ld.keys = ld.keys[:mid]
	ld.values = ld.values[:mid]
	t.shrunk(left, moved)
	t.touch(left, ld)
	right := &node{owner: t.id, leaf: true}
	t.setLeaf(right, &leafData{keys: keys, values: values})
	return &splitResult{key: keys[0], right: right}
}

func splitInternal(left *node, order int, owner uint64) *splitResult {
	mid := len(left.keys) / 2
	promoted := left.keys[mid]
	keys := make([][]byte, len(left.keys)-mid-1, order+1)
	copy(keys, left.keys[mid+1:])
	children := make([]*node, len(left.children)-mid-1, order+2)
	copy(children, left.children[mid+1:])
	right := &node{
		owner:    owner,
		keys:     keys,
		children: children,
	}
	left.keys = left.keys[:mid]
	left.children = left.children[:mid+1]
	return &splitResult{key: promoted, right: right}
}

func (t *Tree) findLeaf(key []byte) *node {
	n := t.root
	for !n.leaf {
		t.expand(n)
		n = n.children[childPos(n.keys, key)]
	}
	return n
}

func searchKeys(keys [][]byte, key []byte) (int, bool) {
	n := len(keys)
	if n <= 16 {
		for i, k := range keys {
			cmp := bytes.Compare(k, key)
			if cmp == 0 {
				return i, true
			}
			if cmp > 0 {
				return i, false
			}
		}
		return n, false
	}
	lo, hi := 0, n
	for lo < hi {
		mid := lo + (hi-lo)/2
		cmp := bytes.Compare(keys[mid], key)
		if cmp < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, lo < len(keys) && bytes.Equal(keys[lo], key)
}

func childPos(keys [][]byte, key []byte) int {
	pos, found := searchKeys(keys, key)
	if found {
		return pos + 1
	}
	return pos
}

func insertBytes(in [][]byte, pos int, value []byte) [][]byte {
	in = append(in, nil)
	copy(in[pos+1:], in[pos:])
	in[pos] = value
	return in
}

func insertChild(in []*node, pos int, value *node) []*node {
	in = append(in, nil)
	copy(in[pos+1:], in[pos:])
	in[pos] = value
	return in
}

func clone(in []byte) []byte {
	if in == nil {
		return nil
	}
	l := len(in)
	if l == 0 {
		return []byte{}
	}
	out := make([]byte, l)
	copy(out, in)
	return out
}

// ViewScanReverse is ViewScan in descending key order over the same half-open
// interval [start, end).
func (t *Tree) ViewScanReverse(start, end []byte, fn func(key, value []byte) bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	t.reverse(t.root, start, end, fn)
}

// reverse visits n right to left and reports whether to continue.
func (t *Tree) reverse(n *node, start, end []byte, fn func(key, value []byte) bool) bool {
	if n.leaf {
		ld := t.leafOf(n)
		i := len(ld.keys)
		if len(end) > 0 {
			i, _ = searchKeys(ld.keys, end)
		}
		for i--; i >= 0; i-- {
			if len(start) > 0 && bytes.Compare(ld.keys[i], start) < 0 {
				return false
			}
			if !fn(ld.keys[i], ld.values[i]) {
				return false
			}
		}
		return true
	}
	t.expand(n)
	first, last := 0, len(n.children)-1
	if len(start) > 0 {
		first = childPos(n.keys, start)
	}
	if len(end) > 0 {
		last = childPos(n.keys, end)
	}
	for i := last; i >= first; i-- {
		if !t.reverse(n.children[i], start, end, fn) {
			return false
		}
	}
	return true
}
