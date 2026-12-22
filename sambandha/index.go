package sambandha

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

// index holds sorted adjacency / role / field lists over live facts.
// Reverse-path steps and WHERE candidate selection intersect these
// sorted lists (worst-case-optimal style multiway intersection)
// instead of scanning all nodes.
type revEntry struct {
	From int64
	Kind string
	Role string
}
type index struct {
	byType           map[string][]int64
	nodes            map[string][]*Node   // live nodes per kind, same order as byType (read-only for callers)
	reverse          map[int64][]revEntry // target -> referrers, sorted by From
	field            map[string][]int64   // kind.field\x00value -> node ids sorted
	indexed          map[int64]bool
	unique           map[uint64]int64
	uniqueCollisions map[uint64][]int64
	cols             map[string][]any
	link1            map[string][]int64
	scaled           map[string][]int64
	colRefs          map[string][]colRef // kind -> precomputed column keys, so fillCols never concatenates per node
	maxID            int64
	stamp            []int32
	stampGen         int32
	slot             []int32 // scratch for columnar GROUP BY: target id -> group index+1; always left zeroed
	revNames         map[string]*revName
}

// revName is the reverse index narrowed to one path segment. It is built only
// once a segment has been walked revNameAfter times without the links
// changing: walking the raw lists is cheaper for a write-then-read workload,
// the narrowed map for a read-heavy one.
type revName struct {
	uses     int
	byTarget map[int64][]int64
	kind     *Kind
}

const revNameAfter = 32

// reverseBySegment returns the narrowed index for seg, or nil while the
// caller should walk the raw lists.
func (d *DB) reverseBySegment(idx *index, seg string) *revName {
	rn := idx.revNames[seg]
	if rn == nil {
		if idx.revNames == nil {
			idx.revNames = map[string]*revName{}
		}
		if len(idx.revNames) >= 64 { // bounded whatever paths are asked for
			return nil
		}
		rn = &revName{}
		idx.revNames[seg] = rn
	}
	if rn.byTarget != nil {
		return rn
	}
	if rn.uses++; rn.uses < revNameAfter {
		return nil
	}
	rn.byTarget = map[int64][]int64{}
	match := reverseMatcher{seg: seg}
	for target, revs := range idx.reverse {
		for _, rev := range revs {
			if match.match(rev.Kind, rev.Role) {
				rn.byTarget[target] = append(rn.byTarget[target], rev.From)
				rn.kind = d.st.Kinds[rev.Kind]
			}
		}
	}
	return rn
}

// sprintVal is fmt.Sprint for the scalar types fields actually hold,
// without fmt's reflection/boxing. Anything else falls back to fmt.Sprint,
// so index keys are byte-identical to before.
func sprintVal(v any) string {
	switch x := v.(type) {
	case nil:
		return "<nil>"
	case string:
		return x
	case Decimal:
		return string(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.FormatInt(int64(x), 10)
	case bool:
		if x {
			return "true"
		}
		return "false"
	}
	return fmt.Sprint(v)
}

func (d *DB) indexLocked() *index {
	if d.idx != nil && d.idxState == d.st {
		return d.idx
	}
	idx := &index{byType: map[string][]int64{}, nodes: map[string][]*Node{}, reverse: map[int64][]revEntry{}, field: map[string][]int64{}, indexed: map[int64]bool{}, unique: map[uint64]int64{}}
	ids := make([]int64, 0, len(d.st.Nodes))
	for id, n := range d.st.Nodes {
		if !n.Deleted && !n.pending {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		n := d.st.Nodes[id]
		idx.indexed[id] = true
		idx.byType[n.Kind] = append(idx.byType[n.Kind], id)
		idx.nodes[n.Kind] = append(idx.nodes[n.Kind], n)
		if k := d.st.Kinds[n.Kind]; k != nil && len(k.Unique) > 0 {
			idx.addUnique(k, n, d.st.Nodes)
		}
		for fname, v := range n.Fields {
			key := n.Kind + "." + fname + "\x00" + sprintVal(v)
			idx.field[key] = append(idx.field[key], id)
		}
		for role, targets := range n.Links {
			for _, t := range targets {
				idx.reverse[t] = append(idx.reverse[t], revEntry{id, n.Kind, role})
			}
		}
	}
	d.idx, d.idxState = idx, d.st
	return idx
}

func intersectSorted(lists [][]int64) []int64 {
	if len(lists) == 0 {
		return nil
	}
	// shortest first; galloping membership via binary search
	sort.Slice(lists, func(i, j int) bool { return len(lists[i]) < len(lists[j]) })
	var out []int64
outer:
	for _, id := range lists[0] {
		for _, l := range lists[1:] {
			i := sort.Search(len(l), func(i int) bool { return l[i] >= id })
			if i >= len(l) || l[i] != id {
				continue outer
			}
		}
		out = append(out, id)
	}
	return out
}

// candidatesForWhere extracts indexable conjuncts (field = literal,
// role.field = literal) and intersects their sorted candidate lists.
func (d *DB) candidatesForWhere(kindName string, where expr) ([]int64, bool) {
	ids, ok, _ := d.candidatesCovered(kindName, where)
	return ids, ok
}

// candidatesCovered also reports whether every WHERE conjunct was
// index-covered, so callers can skip re-evaluating WHERE per root.
func (d *DB) candidatesCovered(kindName string, where expr) ([]int64, bool, bool) {
	var conjuncts []cmpExpr
	var walk func(e expr)
	walk = func(e expr) {
		switch x := e.(type) {
		case binExpr:
			if x.Op == "AND" {
				walk(x.L)
				walk(x.R)
			}
		case cmpExpr:
			if x.Op == "=" {
				conjuncts = append(conjuncts, x)
			}
		}
	}
	if where != nil {
		walk(where)
	}
	totalConjuncts := 0
	var countWalk func(e expr)
	countWalk = func(e expr) {
		if x, isBin := e.(binExpr); isBin && x.Op == "AND" {
			countWalk(x.L)
			countWalk(x.R)
		} else if e != nil {
			totalConjuncts++
		}
	}
	countWalk(where)
	idx := d.indexLocked()
	k := d.st.Kinds[kindName]
	if k == nil {
		return nil, false, false
	}
	var lists [][]int64
	for _, c := range conjuncts {
		path, ok := c.L.(pathExpr)
		if !ok {
			continue
		}
		lit, isLit := c.R.(string)
		if !isLit {
			if _, isPath := c.R.(pathExpr); isPath {
				continue
			}
			lit = sprintVal(c.R)
		}
		if len(path.Parts) == 1 {
			key := k.Name + "." + path.Parts[0] + "\x00" + lit
			if ids, ok := idx.field[key]; ok {
				lists = append(lists, ids)
			}
		} else if len(path.Parts) == 2 {
			f := k.field(path.Parts[0])
			if f == nil || !f.Link {
				continue
			}
			key := f.Type + "." + path.Parts[1] + "\x00" + lit
			targets, ok := idx.field[key]
			if !ok {
				continue
			}
			var roots []int64
			for _, t := range targets {
				for _, rev := range idx.reverse[t] {
					if rev.Kind == k.Name && strings.EqualFold(rev.Role, f.Name) {
						roots = append(roots, rev.From)
					}
				}
			}
			sort.Slice(roots, func(i, j int) bool { return roots[i] < roots[j] })
			lists = append(lists, roots)
		}
	}
	if len(lists) == 0 {
		return nil, false, false
	}
	return intersectSorted(lists), true, len(lists) == totalConjuncts
}

// addNode incrementally indexes a newly created node.
func (d *DB) addNodeToIndex(n *Node) {
	if d.idx == nil || d.idxState != d.st || d.idx.indexed[n.ID] {
		return
	}
	d.idx.indexed[n.ID] = true
	d.idx.extendCols(n)
	d.idx.byType[n.Kind] = append(d.idx.byType[n.Kind], n.ID)
	d.idx.nodes[n.Kind] = append(d.idx.nodes[n.Kind], n)
	if k := d.st.Kinds[n.Kind]; k != nil && len(k.Unique) > 0 {
		d.idx.addUnique(k, n, d.st.Nodes)
	}
	for fname, v := range n.Fields {
		key := n.Kind + "." + fname + "\x00" + sprintVal(v)
		d.idx.field[key] = append(d.idx.field[key], n.ID)
	}
	if len(n.Links) > 0 {
		d.idx.revNames = nil
	}
	for role, targets := range n.Links {
		for _, t := range targets {
			d.idx.reverse[t] = append(d.idx.reverse[t], revEntry{n.ID, n.Kind, role})
		}
	}
}

const uniqueHashOffset uint64 = 14695981039346656037
const uniqueHashPrime uint64 = 1099511628211

func uniqueHashByte(hash uint64, value byte) uint64 { return (hash ^ uint64(value)) * uniqueHashPrime }

func uniqueHashBytes(hash uint64, value []byte) uint64 {
	for _, b := range value {
		hash = uniqueHashByte(hash, b)
	}
	return hash
}

func uniqueHashString(hash uint64, value string) uint64 {
	for i := 0; i < len(value); i++ {
		hash = uniqueHashByte(hash, value[i])
	}
	return hash
}

func uniqueHash(k *Kind, n *Node) uint64 {
	hash := uniqueHashString(uniqueHashOffset, k.Name)
	hash = uniqueHashByte(hash, 0)
	for _, name := range k.Unique {
		f := k.field(name)
		if f != nil && f.Link {
			hash = uniqueHashByte(hash, '[')
			var digits [20]byte
			for i, id := range n.Links[name] {
				if i != 0 {
					hash = uniqueHashByte(hash, ' ')
				}
				hash = uniqueHashBytes(hash, strconv.AppendInt(digits[:0], id, 10))
			}
			hash = uniqueHashByte(hash, ']')
		} else {
			hash = hashUniqueScalar(hash, n.Fields[name])
		}
		hash = uniqueHashByte(hash, 0)
	}
	return hash
}

func hashUniqueScalar(hash uint64, value any) uint64 {
	switch x := value.(type) {
	case nil:
		return uniqueHashString(hash, "<nil>")
	case string:
		return uniqueHashString(hash, x)
	case Decimal:
		return uniqueHashString(hash, string(x))
	case int64:
		var digits [20]byte
		return uniqueHashBytes(hash, strconv.AppendInt(digits[:0], x, 10))
	case bool:
		if x {
			return uniqueHashByte(uniqueHashByte(uniqueHashByte(uniqueHashByte(hash, 't'), 'r'), 'u'), 'e')
		}
		return uniqueHashByte(uniqueHashByte(uniqueHashByte(uniqueHashByte(uniqueHashByte(hash, 'f'), 'a'), 'l'), 's'), 'e')
	default:
		return uniqueHashBytes(hash, []byte(fmt.Sprint(value)))
	}
}

func uniqueValuesEqual(k *Kind, a, b *Node) bool {
	for _, name := range k.Unique {
		f := k.field(name)
		if f != nil && f.Link {
			x, y := a.Links[name], b.Links[name]
			if len(x) != len(y) {
				return false
			}
			for i := range x {
				if x[i] != y[i] {
					return false
				}
			}
		} else if fmt.Sprint(a.Fields[name]) != fmt.Sprint(b.Fields[name]) {
			return false
		}
	}
	return true
}

func (idx *index) addUnique(k *Kind, n *Node, nodes map[int64]*Node) {
	hash := uniqueHash(k, n)
	if id, exists := idx.unique[hash]; exists {
		if other := nodes[id]; other != nil && uniqueValuesEqual(k, other, n) {
			return
		}
		for _, collisionID := range idx.uniqueCollisions[hash] {
			if other := nodes[collisionID]; other != nil && uniqueValuesEqual(k, other, n) {
				return
			}
		}
		if idx.uniqueCollisions == nil {
			idx.uniqueCollisions = make(map[uint64][]int64)
		}
		idx.uniqueCollisions[hash] = append(idx.uniqueCollisions[hash], n.ID)
		return
	}
	idx.unique[hash] = n.ID
}

func (idx *index) uniqueConflict(k *Kind, n *Node, nodes map[int64]*Node) (int64, bool) {
	hash := uniqueHash(k, n)
	if id, exists := idx.unique[hash]; exists {
		if other := nodes[id]; other != nil && uniqueValuesEqual(k, other, n) {
			return id, true
		}
	}
	for _, id := range idx.uniqueCollisions[hash] {
		if other := nodes[id]; other != nil && uniqueValuesEqual(k, other, n) {
			return id, true
		}
	}
	return 0, false
}

// scaledMissing marks a scaled-column slot with no exact scaled value: the
// node has no such field, or the value does not fit 6 decimal places in an
// int64. Aggregates over such a slot must use the exact path; reading it as 0
// would silently change COUNT/AVG/MIN.
const scaledMissing = math.MinInt64

func newScaledCol(n int64) []int64 {
	c := make([]int64, n)
	for i := range c {
		c[i] = scaledMissing
	}
	return c
}

// Columnar materialization: per kind.field value slices and
// kind.role first-target slices indexed by node ID. Built with the
// index, extended incrementally on insert, invalidated on update.
func (idx *index) ensureCols(d *DB) {
	if idx.cols != nil {
		return
	}
	idx.cols = map[string][]any{}
	idx.link1 = map[string][]int64{}
	idx.scaled = map[string][]int64{}
	idx.colRefs = map[string][]colRef{}
	maxID := int64(0)
	for id := range d.st.Nodes {
		if id > maxID {
			maxID = id
		}
	}
	idx.maxID = maxID
	for _, k := range d.st.Kinds {
		refs := make([]colRef, 0, len(k.Fields))
		for _, f := range k.Fields {
			key := k.Name + "." + f.Name
			refs = append(refs, colRef{name: f.Name, key: key, link: f.Link})
			if f.Link {
				idx.link1[key] = make([]int64, maxID+1)
			} else {
				idx.cols[key] = make([]any, maxID+1)
				idx.scaled[key] = newScaledCol(maxID + 1)
			}
		}
		idx.colRefs[k.Name] = refs
	}
	for id, n := range d.st.Nodes {
		if n.Deleted || n.pending {
			continue
		}
		idx.fillCols(n)
		_ = id
	}
}

type colRef struct {
	name, key string
	link      bool
}

func (idx *index) fillCols(n *Node) {
	refs, ok := idx.colRefs[n.Kind]
	if !ok {
		// Kind declared after the columns were built: no columns exist for
		// it, exactly as the key-lookup form behaved. Aggregates over it
		// take the general path until the index is rebuilt.
		return
	}
	for _, ref := range refs {
		if ref.link {
			if targets := n.Links[ref.name]; len(targets) > 0 {
				if col, ok := idx.link1[ref.key]; ok && n.ID < int64(len(col)) {
					col[n.ID] = targets[0]
				}
			}
			continue
		}
		v, present := n.Fields[ref.name]
		if !present {
			continue
		}
		if col, ok := idx.cols[ref.key]; ok && n.ID < int64(len(col)) {
			col[n.ID] = v
			if sc, ok2 := toScaled(v); ok2 {
				idx.scaled[ref.key][n.ID] = sc
			}
		}
	}
}

func (idx *index) extendCols(n *Node) {
	if idx.cols == nil {
		return
	}
	if n.ID > idx.maxID {
		// Grow geometrically: a fixed increment copies every column on every
		// few hundred inserts, which makes the cost of an insert grow with the
		// size of the table.
		newLen := n.ID + 1024
		if double := 2 * (idx.maxID + 1); double > newLen {
			newLen = double
		}
		for key, col := range idx.cols {
			nc := make([]any, newLen)
			copy(nc, col)
			idx.cols[key] = nc
			ns := newScaledCol(newLen)
			copy(ns, idx.scaled[key])
			idx.scaled[key] = ns
		}
		for key, col := range idx.link1 {
			nc := make([]int64, newLen)
			copy(nc, col)
			idx.link1[key] = nc
		}
		idx.maxID = newLen - 1
	}
	idx.fillCols(n)
}
