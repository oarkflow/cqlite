package btree

import (
	"errors"
	"runtime"

	"github.com/oarkflow/cqlite/internal/spill"
)

// Persisting a tree's leaves and attaching a tree to leaves that already sit
// on disk. A persisted index is a sequence of leaf images; FromLeaves builds
// the internal levels from each leaf's smallest key, so a tree can be opened
// without reinserting a single entry and, with a Spiller, without holding a
// single leaf in memory until a lookup reaches it.

// EachLeaf calls fn for every non-empty leaf in key order with its entries.
// fn must not retain or modify the slices. The tree is read-locked meanwhile.
func (t *Tree) EachLeaf(fn func(keys, values [][]byte) error) error {
	t.mu.RLock()
	defer t.mu.RUnlock()
	var walk func(n *node) error
	walk = func(n *node) error {
		if n.leaf {
			ld := t.leafOf(n)
			if len(ld.keys) == 0 {
				return nil
			}
			return fn(ld.keys, ld.values)
		}
		t.expand(n)
		for _, c := range n.children {
			if err := walk(c); err != nil {
				return err
			}
		}
		return nil
	}
	return walk(t.root)
}

// EncodeLeafImage serialises entries in the form FromLeaves reads back.
func EncodeLeafImage(keys, values [][]byte) []byte {
	return encodeLeaf(&leafData{keys: keys, values: values})
}

// LeafRef describes one persisted leaf for FromLeaves.
type LeafRef struct {
	Min []byte // smallest key in the leaf
	N   int    // entries in the leaf
	// Loc locates the image through the Spiller. It is used when the tree has
	// one; the leaf then stays on disk until first touched.
	Loc spill.Extent
	// Image is the leaf's bytes, used only when the tree has no Spiller.
	Image []byte
	// Load, when Image is nil, produces the bytes on demand (tree without a
	// Spiller). The result is decoded into a private copy at once, so Load may
	// return a buffer it reuses.
	Load func() ([]byte, error)
}

var errBadLeafRefs = errors.New("btree: leaf references out of order or empty")

// FromLeaves builds a tree over leaves given in key order. With sp != nil the
// leaves are not read: they are faulted in on demand and may be evicted again
// without being rewritten. With sp == nil every image is decoded now. The
// tree is sealed: its first write copies only the path it touches. A leaf
// image that fails to decode (without a Spiller) is reported as an error;
// with a Spiller the caller must have verified the bytes it stored.
func FromLeaves(sp spill.Manager, refs []LeafRef) (*Tree, error) {
	// Not New(): that would create (and, with a Spiller, register) an empty
	// root leaf which is replaced immediately.
	t := &Tree{id: treeIDs.Add(1), order: defaultOrder}
	if sp != nil {
		t.sp = sp
		t.claim()
	}
	if len(refs) == 0 {
		t.root = t.newLeaf(t.id)
		return t, nil
	}
	for i, r := range refs {
		if r.N <= 0 || len(r.Min) == 0 && r.N > 0 && i > 0 {
			return nil, errBadLeafRefs
		}
		if i > 0 && string(refs[i-1].Min) >= string(r.Min) {
			return nil, errBadLeafRefs
		}
	}

	level := make([]*node, 0, len(refs))
	for _, r := range refs {
		n := &node{owner: t.id, leaf: true, n: r.N, min: r.Min}
		if sp == nil {
			img := r.Image
			if img == nil && r.Load != nil {
				var err error
				if img, err = r.Load(); err != nil {
					return nil, err
				}
			}
			ld, err := decodeLeaf(img, r.N, t.order)
			if err != nil {
				return nil, err
			}
			n.d.Store(ld)
		} else {
			n.ls = &leafSpill{sp: sp, order: t.order, onDisk: true, loc: r.Loc}
			runtime.AddCleanup(n, func(l *leafSpill) { l.sp.Account(&l.cell, 0) }, n.ls)
			sp.Track(n)
		}
		level = append(level, n)
	}

	// Internal levels. A node with c children carries c-1 separators and
	// child i+1's smallest key separates it from child i (childPos sends a key
	// equal to a separator right). Groups stay below the split threshold and
	// never hold a single child.
	fan := t.order - 1
	mins := make([][]byte, len(level))
	for i, r := range refs {
		mins[i] = r.Min
	}
	for len(level) > 1 {
		var next []*node
		var nextMins [][]byte
		for lo := 0; lo < len(level); {
			hi := lo + fan
			if hi >= len(level) || len(level)-hi == 1 {
				hi = len(level)
			}
			kids := append([]*node(nil), level[lo:hi]...)
			keys := make([][]byte, 0, len(kids)-1)
			for j := lo + 1; j < hi; j++ {
				keys = append(keys, mins[j])
			}
			next = append(next, &node{owner: t.id, keys: keys, children: kids})
			nextMins = append(nextMins, mins[lo])
			lo = hi
		}
		level, mins = next, nextMins
	}
	t.root = level[0]
	t.Seal()
	return t, nil
}
