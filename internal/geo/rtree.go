package geo

import (
	"container/heap"
	"fmt"
	"sort"
	"sync"
)

// NearestResult is one hit from RTree.Nearest.
type NearestResult struct {
	ID             int64
	DistanceMeters float64
}

type entry struct {
	id    int64 // leaf entries only
	box   BBox
	child *rtNode // nil for leaf entries
}

type rtNode struct {
	leaf    bool
	entries []entry
}

func (n *rtNode) box() BBox {
	b := n.entries[0].box
	for _, e := range n.entries[1:] {
		b = b.Expand(e.box)
	}
	return b
}

// RTree is a concurrency-safe R-tree (Guttman, 1984) mapping int64 IDs to
// bounding boxes, with quadratic node splitting. Inserting an existing ID
// replaces its box. Searches take a read lock; mutations a write lock.
type RTree struct {
	mu         sync.RWMutex
	maxEntries int
	minEntries int
	root       *rtNode
	boxes      map[int64]BBox
}

// Options configures an RTree. Zero values get production defaults.
type Options struct {
	// MaxEntries per node. Default 16, minimum 4.
	MaxEntries int
	// MinEntries per node (except root). Default MaxEntries/2, minimum 2.
	MinEntries int
}

// NewRTree creates an empty R-tree.
func NewRTree(opts Options) (*RTree, error) {
	maxE := opts.MaxEntries
	if maxE == 0 {
		maxE = 16
	}
	if maxE < 4 {
		return nil, fmt.Errorf("%w: MaxEntries must be >= 4", ErrInvalidBBox)
	}
	minE := opts.MinEntries
	if minE == 0 {
		minE = maxE / 2
	}
	if minE < 2 || minE > maxE/2 {
		return nil, fmt.Errorf("%w: MinEntries must be in [2, MaxEntries/2]", ErrInvalidBBox)
	}
	return &RTree{
		maxEntries: maxE,
		minEntries: minE,
		root:       &rtNode{leaf: true},
		boxes:      make(map[int64]BBox),
	}, nil
}

// Len returns the number of indexed IDs.
func (t *RTree) Len() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.boxes)
}

// Insert indexes box under id, replacing any previous box for that id.
func (t *RTree) Insert(id int64, box BBox) error {
	if err := box.validate(); err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, exists := t.boxes[id]; exists {
		t.deleteLocked(id)
	}
	t.insertEntry(entry{id: id, box: box})
	t.boxes[id] = box
	return nil
}

// Delete removes id. It reports whether the id was present.
func (t *RTree) Delete(id int64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.boxes[id]; !ok {
		return false
	}
	t.deleteLocked(id)
	delete(t.boxes, id)
	return true
}

// Search returns the IDs whose boxes intersect query, sorted ascending.
func (t *RTree) Search(query BBox) ([]int64, error) {
	if err := query.validate(); err != nil {
		return nil, err
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	var out []int64
	var walk func(n *rtNode)
	walk = func(n *rtNode) {
		for _, e := range n.entries {
			if !e.box.Intersects(query) {
				continue
			}
			if n.leaf {
				out = append(out, e.id)
			} else {
				walk(e.child)
			}
		}
	}
	walk(t.root)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

type pqItem struct {
	dist  float64
	node  *rtNode // expand this node
	id    int64   // leaf hit when node == nil
	isHit bool
}

type pq []pqItem

func (p pq) Len() int           { return len(p) }
func (p pq) Less(i, j int) bool { return p[i].dist < p[j].dist }
func (p pq) Swap(i, j int)      { p[i], p[j] = p[j], p[i] }
func (p *pq) Push(x any)        { *p = append(*p, x.(pqItem)) }
func (p *pq) Pop() any {
	old := *p
	n := len(old)
	v := old[n-1]
	*p = old[:n-1]
	return v
}

// Nearest returns up to k IDs nearest to p, nearest first, where distance
// is the haversine distance to the closest point of each box (zero when p
// is inside the box). Best-first branch and bound; exact, not approximate.
func (t *RTree) Nearest(p Point, k int) ([]NearestResult, error) {
	if err := p.validate(); err != nil {
		return nil, err
	}
	if k <= 0 {
		return nil, nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	queue := &pq{}
	heap.Push(queue, pqItem{dist: 0, node: t.root})
	var out []NearestResult
	for queue.Len() > 0 && len(out) < k {
		item := heap.Pop(queue).(pqItem)
		if item.isHit {
			out = append(out, NearestResult{ID: item.id, DistanceMeters: item.dist})
			continue
		}
		for _, e := range item.node.entries {
			d := e.box.minDistMeters(p)
			if item.node.leaf {
				heap.Push(queue, pqItem{dist: d, id: e.id, isHit: true})
			} else {
				heap.Push(queue, pqItem{dist: d, node: e.child})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].DistanceMeters != out[j].DistanceMeters {
			return out[i].DistanceMeters < out[j].DistanceMeters
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

// insertEntry inserts a leaf entry, splitting nodes on the way back up.
func (t *RTree) insertEntry(e entry) {
	// Descend to a leaf, recording the path.
	type frame struct {
		node *rtNode
		idx  int // entry index taken to reach the next node
	}
	var path []frame
	n := t.root
	for !n.leaf {
		idx := chooseSubtree(n, e.box)
		path = append(path, frame{node: n, idx: idx})
		n = n.entries[idx].child
	}
	n.entries = append(n.entries, e)

	// Adjust upward, splitting overfull nodes.
	var split *rtNode
	if len(n.entries) > t.maxEntries {
		split = t.splitNode(n)
	}
	for i := len(path) - 1; i >= 0; i-- {
		parent, idx := path[i].node, path[i].idx
		child := parent.entries[idx].child
		parent.entries[idx].box = child.box()
		if split != nil {
			parent.entries = append(parent.entries, entry{box: split.box(), child: split})
			split = nil
		}
		if len(parent.entries) > t.maxEntries {
			split = t.splitNode(parent)
		}
	}
	if split != nil {
		t.root = &rtNode{leaf: false, entries: []entry{
			{box: t.root.box(), child: t.root},
			{box: split.box(), child: split},
		}}
	}
}

func chooseSubtree(n *rtNode, box BBox) int {
	best, bestEnlargement, bestArea := 0, -1.0, 0.0
	for i, e := range n.entries {
		enl := e.box.Enlargement(box)
		area := e.box.Area()
		if bestEnlargement < 0 || enl < bestEnlargement ||
			(enl == bestEnlargement && area < bestArea) {
			best, bestEnlargement, bestArea = i, enl, area
		}
	}
	return best
}

// splitNode splits an overfull node in place (keeping the first group in n)
// and returns the new sibling node. Quadratic split.
func (t *RTree) splitNode(n *rtNode) *rtNode {
	entries := n.entries
	// Pick the pair wasting the most area as seeds.
	seedA, seedB, worst := 0, 1, -1.0
	for i := 0; i < len(entries); i++ {
		for j := i + 1; j < len(entries); j++ {
			waste := entries[i].box.Expand(entries[j].box).Area() -
				entries[i].box.Area() - entries[j].box.Area()
			if waste > worst {
				seedA, seedB, worst = i, j, waste
			}
		}
	}
	groupA := []entry{entries[seedA]}
	groupB := []entry{entries[seedB]}
	boxA, boxB := entries[seedA].box, entries[seedB].box
	var rest []entry
	for i, e := range entries {
		if i != seedA && i != seedB {
			rest = append(rest, e)
		}
	}
	for len(rest) > 0 {
		// Guarantee minimum fill.
		if len(groupA)+len(rest) == t.minEntries {
			for _, e := range rest {
				groupA = append(groupA, e)
			}
			break
		}
		if len(groupB)+len(rest) == t.minEntries {
			for _, e := range rest {
				groupB = append(groupB, e)
			}
			break
		}
		// Assign the entry with the strongest preference.
		bestIdx, bestDiff := 0, -1.0
		for i, e := range rest {
			diff := abs(boxA.Enlargement(e.box) - boxB.Enlargement(e.box))
			if diff > bestDiff {
				bestIdx, bestDiff = i, diff
			}
		}
		e := rest[bestIdx]
		rest = append(rest[:bestIdx], rest[bestIdx+1:]...)
		enlA, enlB := boxA.Enlargement(e.box), boxB.Enlargement(e.box)
		switch {
		case enlA < enlB:
			groupA, boxA = append(groupA, e), boxA.Expand(e.box)
		case enlB < enlA:
			groupB, boxB = append(groupB, e), boxB.Expand(e.box)
		case boxA.Area() < boxB.Area():
			groupA, boxA = append(groupA, e), boxA.Expand(e.box)
		case boxB.Area() < boxA.Area():
			groupB, boxB = append(groupB, e), boxB.Expand(e.box)
		case len(groupA) <= len(groupB):
			groupA, boxA = append(groupA, e), boxA.Expand(e.box)
		default:
			groupB, boxB = append(groupB, e), boxB.Expand(e.box)
		}
	}
	n.entries = groupA
	return &rtNode{leaf: n.leaf, entries: groupB}
}

func abs(x float64) float64 {
	if x < 0 {
		return -x
	}
	return x
}

// deleteLocked removes id (assumed present in t.boxes), condenses underfull
// nodes, and reinserts orphaned leaf entries.
func (t *RTree) deleteLocked(id int64) {
	box := t.boxes[id]
	// Find the leaf holding id, recording the path.
	type frame struct {
		node *rtNode
		idx  int
	}
	var path []frame
	var find func(n *rtNode) bool
	find = func(n *rtNode) bool {
		for i, e := range n.entries {
			if n.leaf {
				if e.id == id {
					n.entries = append(n.entries[:i], n.entries[i+1:]...)
					return true
				}
				continue
			}
			if e.box.Contains(box) {
				path = append(path, frame{node: n, idx: i})
				if find(e.child) {
					return true
				}
				path = path[:len(path)-1]
			}
		}
		return false
	}
	if !find(t.root) {
		return // inconsistent state; boxes map is authoritative for Len
	}

	// Condense: walk up removing underfull nodes, collecting orphans.
	var orphans []entry
	var collect func(n *rtNode)
	collect = func(n *rtNode) {
		for _, e := range n.entries {
			if n.leaf {
				orphans = append(orphans, e)
			} else {
				collect(e.child)
			}
		}
	}
	// The leaf itself may now be underfull; its parent frame handles it,
	// unless the leaf is the root.
	for i := len(path) - 1; i >= 0; i-- {
		parent, idx := path[i].node, path[i].idx
		child := parent.entries[idx].child
		if len(child.entries) < t.minEntries {
			collect(child)
			parent.entries = append(parent.entries[:idx], parent.entries[idx+1:]...)
		} else {
			parent.entries[idx].box = child.box()
		}
	}
	// Shrink a root with a single internal child.
	for !t.root.leaf && len(t.root.entries) == 1 {
		t.root = t.root.entries[0].child
	}
	if !t.root.leaf && len(t.root.entries) == 0 {
		t.root = &rtNode{leaf: true}
	}
	for _, e := range orphans {
		t.insertEntry(e)
	}
}
