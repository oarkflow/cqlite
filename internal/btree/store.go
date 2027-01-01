package btree

import (
	"context"
	"encoding/binary"
	"errors"
	"runtime"
	"sync"

	"github.com/oarkflow/cqlite/internal/spill"
)

// Durable trees. Persist writes the nodes a tree has not stored yet, bottom up,
// and Open attaches a tree to a stored root. Nothing below the root is read
// until a lookup reaches it, and persisting again writes only the paths that
// changed since.
//
// A stored node is immutable: Persist gives the tree a fresh id, so the next
// write copies the path it touches, and the copies have no stored form yet.

// Ref locates one stored node. The zero Ref is "not stored".
type Ref struct {
	Off int64
	Len int
}

// NodeStore keeps node images. Read must verify what it returns.
type NodeStore interface {
	Append(image []byte) (Ref, error)
	Read(Ref) ([]byte, error)
}

// stored is the durable identity of a node.
type stored struct {
	store NodeStore
	ref   Ref
	mu    sync.Mutex // expanding an internal node
}

var errNodeCorrupt = errors.New("btree: stored node corrupt")

// expand reads an internal node's keys and children if they are still on disk.
// Every descent calls it before touching them.
func (t *Tree) expand(n *node) {
	if !n.lazy.Load() {
		return
	}
	s := n.st.Load()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !n.lazy.Load() {
		return
	}
	image, err := s.store.Read(s.ref)
	if err == nil {
		err = t.decodeInternal(s.store, image, n)
	}
	if err != nil {
		panic("cqlite: index node unreadable: " + err.Error())
	}
	n.lazy.Store(false) // publishes keys and children
}

// appendEntry describes a stored node to its parent.
func appendEntry(b []byte, n *node) []byte {
	s := n.st.Load()
	leaf := byte(0)
	if n.leaf {
		leaf = 1
	}
	b = append(b, leaf)
	b = binary.AppendUvarint(b, uint64(n.n))
	lowest := firstKey(n)
	b = binary.AppendUvarint(b, uint64(len(lowest)))
	b = append(b, lowest...)
	b = binary.AppendUvarint(b, uint64(s.ref.Off))
	return binary.AppendUvarint(b, uint64(s.ref.Len))
}

type imageReader struct {
	b   []byte
	bad bool
}

func (r *imageReader) uint() uint64 {
	v, k := binary.Uvarint(r.b)
	if k <= 0 {
		r.bad, r.b = true, nil
		return 0
	}
	r.b = r.b[k:]
	return v
}

func (r *imageReader) bytes(n uint64) []byte {
	if n > uint64(len(r.b)) {
		r.bad, r.b = true, nil
		return nil
	}
	out := r.b[:n:n]
	r.b = r.b[n:]
	return out
}

// stub builds the unread node an entry describes.
func (t *Tree) stub(store NodeStore, r *imageReader) *node {
	leaf := r.bytes(1)
	count := int(r.uint())
	lowest := append([]byte(nil), r.bytes(r.uint())...)
	ref := Ref{Off: int64(r.uint()), Len: int(r.uint())}
	if r.bad {
		return nil
	}
	// Owner 0 is no tree's id, so a write always copies the node first.
	n := &node{leaf: leaf[0] == 1, n: count, min: lowest}
	n.st.Store(&stored{store: store, ref: ref})
	switch {
	case !n.leaf:
		n.lazy.Store(true)
	case t.sp != nil:
		n.ls = &leafSpill{sp: t.sp, order: t.order, onDisk: true}
		runtime.AddCleanup(n, func(l *leafSpill) { l.sp.Account(&l.cell, 0) }, n.ls)
		t.sp.Track(n)
	}
	return n
}

// An internal node image is: nkeys, each key, then one entry per child.
func (t *Tree) decodeInternal(store NodeStore, image []byte, n *node) error {
	r := &imageReader{b: image}
	count := r.uint()
	if count > uint64(len(image)) {
		return errNodeCorrupt
	}
	keys := make([][]byte, 0, max(int(count), t.order)+1)
	for range count {
		keys = append(keys, append([]byte(nil), r.bytes(r.uint())...))
	}
	children := make([]*node, 0, max(int(count), t.order)+2)
	for range count + 1 {
		child := t.stub(store, r)
		if child == nil {
			return errNodeCorrupt
		}
		children = append(children, child)
	}
	if r.bad || len(r.b) != 0 {
		return errNodeCorrupt
	}
	n.keys, n.children = keys, children
	return nil
}

// Persist stores every node that store does not hold yet and returns the
// description Open needs. Its cost follows what changed since the last call.
// The caller must not write the tree meanwhile.
func (t *Tree) Persist(store NodeStore) ([]byte, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	var write func(n *node) error
	write = func(n *node) error {
		if s := n.st.Load(); s != nil {
			if s.store == store {
				return nil // immutable, so its whole subtree is stored too
			}
			// Moving to another store: what is not in memory is copied as
			// bytes, or rewriting a file would read the whole index into it.
			var moved map[int64]Ref
			if m, ok := store.(Mover); ok {
				moved = m.Moves(s.store)
			}
			_, copied := moved[s.ref.Off]
			if n.leaf && (copied || n.d.Load() == nil) || n.lazy.Load() {
				ref, err := copyStored(context.Background(), s.store, s.ref, n.leaf, store, moved)
				if err != nil {
					return err
				}
				n.st.Store(&stored{store: store, ref: ref})
				return nil
			}
		}
		var image []byte
		if n.leaf {
			image = encodeLeaf(t.leafOf(n))
		} else {
			t.expand(n)
			image = binary.AppendUvarint(nil, uint64(len(n.keys)))
			for _, k := range n.keys {
				image = binary.AppendUvarint(image, uint64(len(k)))
				image = append(image, k...)
			}
			for _, c := range n.children {
				if err := write(c); err != nil {
					return err
				}
				image = appendEntry(image, c)
			}
		}
		ref, err := store.Append(image)
		if err != nil {
			return err
		}
		n.st.Store(&stored{store: store, ref: ref})
		return nil
	}
	err := write(t.root)
	// Even after an error: nodes already stored must not change any more.
	t.reid()
	if err != nil {
		return nil, err
	}
	return appendEntry(nil, t.root), nil
}

// copyStored copies a stored node and everything under it to another store.
// Only the references an internal node holds differ in the copy.
func copyStored(ctx context.Context, from NodeStore, ref Ref, leaf bool, to NodeStore, moved map[int64]Ref) (Ref, error) {
	if r, ok := moved[ref.Off]; ok {
		return r, nil
	}
	if err := ctx.Err(); err != nil {
		return Ref{}, err
	}
	image, err := from.Read(ref)
	if err != nil {
		return Ref{}, err
	}
	keep := func(image []byte) (Ref, error) {
		r, err := to.Append(image)
		if err == nil && moved != nil {
			moved[ref.Off] = r
		}
		return r, err
	}
	if leaf {
		return keep(image)
	}
	r := &imageReader{b: image}
	count := r.uint()
	for range count {
		r.bytes(r.uint()) // key
	}
	if r.bad || count > uint64(len(image)) {
		return Ref{}, errNodeCorrupt
	}
	out := append([]byte(nil), image[:len(image)-len(r.b)]...)
	for range count + 1 {
		start := r.b
		kind := r.bytes(1)
		r.uint()          // entry count
		r.bytes(r.uint()) // lowest key
		head := start[:len(start)-len(r.b)]
		child := Ref{Off: int64(r.uint()), Len: int(r.uint())}
		if r.bad {
			return Ref{}, errNodeCorrupt
		}
		at, err := copyStored(ctx, from, child, kind[0] == 1, to, moved)
		if err != nil {
			return Ref{}, err
		}
		out = append(out, head...)
		out = binary.AppendUvarint(out, uint64(at.Off))
		out = binary.AppendUvarint(out, uint64(at.Len))
	}
	return keep(out)
}

// A Mover is a store that already holds copies of some of another's blobs.
// Moves maps the offset of each in that store to where its copy is.
type Mover interface {
	Moves(from NodeStore) map[int64]Ref
}

// CopyTree copies the stored tree desc (as Persist returned it) to another
// store, adding what it copies to moved and skipping what is there already.
func CopyTree(ctx context.Context, from NodeStore, desc []byte, to NodeStore, moved map[int64]Ref) error {
	r := &imageReader{b: desc}
	kind := r.bytes(1)
	r.uint()          // entry count
	r.bytes(r.uint()) // lowest key
	root := Ref{Off: int64(r.uint()), Len: int(r.uint())}
	if r.bad || len(r.b) != 0 {
		return errNodeCorrupt
	}
	_, err := copyStored(ctx, from, root, kind[0] == 1, to, moved)
	return err
}

// Open returns the tree a Persist description names. Only the description is
// read. sp may be nil.
func Open(store NodeStore, sp spill.Manager, desc []byte) (*Tree, error) {
	t := &Tree{id: treeIDs.Add(1), order: defaultOrder, sp: sp}
	t.claim()
	r := &imageReader{b: desc}
	t.root = t.stub(store, r)
	if t.root == nil || len(r.b) != 0 {
		return nil, errNodeCorrupt
	}
	return t, nil
}
