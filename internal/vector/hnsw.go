package vector

import (
	"cmp"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"sync"
)

// Result is one nearest-neighbor hit. Distance is under the index metric;
// smaller is more similar.
type Result struct {
	ID       int64
	Distance float32
}

// Options configures an HNSW index. Zero values get production defaults.
type Options struct {
	// Metric defaults to MetricCosine.
	Metric Metric
	// M is the max number of neighbors per node per layer (2*M on layer 0).
	// Default 16. Larger M improves recall at memory/build cost.
	M int
	// EfConstruction is the candidate list size while building. Default 200.
	EfConstruction int
	// Seed makes level assignment (and therefore the built graph)
	// deterministic for a given insertion order. Default 1.
	Seed int64
}

// Nodes are numbered densely in insertion order; their vectors sit in one slice
// and their links are node numbers, so a search does no map lookups.
type node struct {
	id        int64
	neighbors [][]int32 // per layer
	deleted   bool
}

// DefaultEf is the search width used when none is given.
const DefaultEf = 128

// HNSW is a concurrency-safe approximate nearest-neighbor index
// (Malkov & Yashunin, 2016). Insert and Delete take a write lock; Search
// takes a read lock and may run concurrently with other searches.
//
// Delete is a tombstone: the node stays in the graph for routing but is
// never returned. Re-inserting a deleted ID revives it with the new vector.
// Inserting an existing live ID replaces its vector in place (graph edges
// are kept, so recall for that node is best-effort after large moves;
// delete + insert under a new ID for an exact rebuild of its edges).
type HNSW struct {
	mu        sync.RWMutex
	dim       int
	metric    Metric
	m         int
	mMax0     int
	efConstr  int
	levelMult float64
	rng       *rand.Rand

	seed     int64
	nodes    []node
	vecs     []float32 // dim values per node, normalized when metric is cosine
	byID     map[int64]int32
	live     int
	entry    int32
	maxLevel int
	visits   sync.Pool // *visitSet
}

func (h *HNSW) vec(n int32) []float32 {
	i := int(n) * h.dim
	return h.vecs[i : i+h.dim : i+h.dim]
}

// NewHNSW creates an index for vectors of the given dimension.
func NewHNSW(dim int, opts Options) (*HNSW, error) {
	if dim <= 0 {
		return nil, ErrInvalidDimension
	}
	if opts.Metric < MetricCosine || opts.Metric > MetricInnerProduct {
		return nil, fmt.Errorf("%w: unknown metric %d", ErrInvalidVector, int(opts.Metric))
	}
	m := opts.M
	if m == 0 {
		m = 16
	}
	if m < 2 {
		return nil, fmt.Errorf("%w: M must be >= 2", ErrInvalidVector)
	}
	ef := opts.EfConstruction
	if ef == 0 {
		ef = 200
	}
	if ef < m {
		ef = m
	}
	seed := opts.Seed
	if seed == 0 {
		seed = 1
	}
	return &HNSW{
		dim:       dim,
		metric:    opts.Metric,
		m:         m,
		mMax0:     2 * m,
		efConstr:  ef,
		levelMult: 1 / math.Log(float64(m)),
		rng:       rand.New(rand.NewSource(seed)),
		seed:      seed,
		byID:      make(map[int64]int32),
	}, nil
}

// Dim returns the vector dimension the index accepts.
func (h *HNSW) Dim() int { return h.dim }

// Metric returns the index distance metric.
func (h *HNSW) Metric() Metric { return h.metric }

// Len returns the number of live (non-deleted) vectors.
func (h *HNSW) Len() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.live
}

func (h *HNSW) prepare(vec []float32) ([]float32, error) {
	if len(vec) != h.dim {
		return nil, fmt.Errorf("%w: got %d, index dimension is %d", ErrDimensionMismatch, len(vec), h.dim)
	}
	if err := Validate(vec); err != nil {
		return nil, err
	}
	if h.metric == MetricCosine {
		return Normalize(vec) // rejects the zero vector
	}
	out := make([]float32, len(vec))
	copy(out, vec)
	return out, nil
}

// dist is the internal distance on prepared vectors. For cosine both sides
// are unit length, so distance = 1 - dot. Float32 accumulation is plenty
// for graph routing and much faster than the float64 public helpers.
func (h *HNSW) dist(a, b []float32) float32 {
	switch h.metric {
	case MetricCosine:
		d := 1 - dot32(a, b)
		if d < 0 {
			d = 0
		} else if d > 2 {
			d = 2
		}
		return d
	case MetricInnerProduct:
		return -dot32(a, b)
	default: // MetricL2
		var s float32
		for i := range a {
			d := a[i] - b[i]
			s += d * d
		}
		return float32(math.Sqrt(float64(s)))
	}
}

func (h *HNSW) randomLevel() int {
	// -ln(U) * mL, U in (0,1]
	u := 1 - h.rng.Float64()
	lvl := int(-math.Log(u) * h.levelMult)
	if lvl < 0 {
		lvl = 0
	}
	return lvl
}

// Insert adds vec under id, replacing any previous vector for that id.
func (h *HNSW) Insert(id int64, vec []float32) error {
	prepared, err := h.prepare(vec)
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()

	if n, ok := h.byID[id]; ok {
		copy(h.vec(n), prepared)
		if h.nodes[n].deleted {
			h.nodes[n].deleted = false
			h.live++
		}
		return nil
	}

	level := h.randomLevel()
	n := int32(len(h.nodes))
	h.nodes = append(h.nodes, node{id: id, neighbors: make([][]int32, level+1)})
	h.vecs = append(h.vecs, prepared...)
	h.byID[id] = n
	h.live++

	if n == 0 {
		h.entry, h.maxLevel = n, level
		return nil
	}

	// Greedy descent from the top layer to level+1.
	cur := candidate{n: h.entry, dist: h.dist(prepared, h.vec(h.entry))}
	for lvl := h.maxLevel; lvl > level; lvl-- {
		cur = h.greedyClosest(prepared, cur, lvl)
	}

	// Connect on every layer the new node participates in.
	for lvl := min(level, h.maxLevel); lvl >= 0; lvl-- {
		candidates := h.searchLayer(prepared, cur, h.efConstr, lvl)
		maxConn := h.m
		if lvl == 0 {
			maxConn = h.mMax0
		}
		cur = candidates[0]
		selected := h.selectNeighbors(candidates, h.m)
		h.nodes[n].neighbors[lvl] = selected
		for _, nb := range selected {
			links := append(h.nodes[nb].neighbors[lvl], n)
			if len(links) > maxConn {
				// Prune with the same diversity rule: keeping only the
				// closest would cut the links that join clusters.
				cands := make([]candidate, len(links))
				for i, other := range links {
					cands[i] = candidate{n: other, dist: h.dist(h.vec(nb), h.vec(other))}
				}
				slices.SortFunc(cands, nearer)
				links = append(links[:0], h.selectNeighbors(cands, maxConn)...)
			}
			h.nodes[nb].neighbors[lvl] = links
		}
	}

	if level > h.maxLevel {
		h.entry, h.maxLevel = n, level
	}
	return nil
}

// Delete tombstones id. It reports whether a live vector was removed.
func (h *HNSW) Delete(id int64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	n, ok := h.byID[id]
	if !ok || h.nodes[n].deleted {
		return false
	}
	h.nodes[n].deleted = true
	h.live--
	return true
}

// Search returns up to k nearest live neighbors of query, nearest first.
// ef is the search candidate-list size; values below k are raised to k and
// ef <= 0 uses a default of max(k, DefaultEf). Larger ef improves recall.
func (h *HNSW) Search(query []float32, k, ef int) ([]Result, error) {
	if k <= 0 {
		return nil, nil
	}
	prepared, err := h.prepare(query)
	if err != nil {
		return nil, err
	}
	if ef <= 0 {
		ef = DefaultEf
	}
	if ef < k {
		ef = k
	}

	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.live == 0 {
		return nil, nil
	}

	cur := candidate{n: h.entry, dist: h.dist(prepared, h.vec(h.entry))}
	for lvl := h.maxLevel; lvl >= 1; lvl-- {
		cur = h.greedyClosest(prepared, cur, lvl)
	}
	candidates := h.searchLayer(prepared, cur, ef, 0)

	out := make([]Result, 0, min(k, len(candidates)))
	for _, c := range candidates {
		if h.nodes[c.n].deleted {
			continue
		}
		out = append(out, Result{ID: h.nodes[c.n].id, Distance: c.dist})
		if len(out) == k {
			break
		}
	}
	return out, nil
}

// greedyClosest walks layer lvl from cur while a neighbor is strictly closer.
func (h *HNSW) greedyClosest(query []float32, cur candidate, lvl int) candidate {
	for {
		improved := false
		if nd := &h.nodes[cur.n]; lvl < len(nd.neighbors) {
			for _, nb := range nd.neighbors[lvl] {
				if d := h.dist(query, h.vec(nb)); d < cur.dist {
					cur, improved = candidate{n: nb, dist: d}, true
				}
			}
		}
		if !improved {
			return cur
		}
	}
}

type candidate struct {
	n    int32
	dist float32
}

func nearer(a, b candidate) int {
	if c := cmp.Compare(a.dist, b.dist); c != 0 {
		return c
	}
	return cmp.Compare(a.n, b.n)
}

// visitSet marks nodes seen by one search; bumping the epoch clears it.
type visitSet struct {
	mark  []uint32
	epoch uint32
	front []candidate
}

func (h *HNSW) visitSet() *visitSet {
	v, _ := h.visits.Get().(*visitSet)
	if v == nil {
		v = &visitSet{}
	}
	if len(v.mark) < len(h.nodes) {
		v.mark = make([]uint32, len(h.nodes)+len(h.nodes)/4+16)
		v.epoch = 0
	}
	v.epoch++
	if v.epoch == 0 {
		clear(v.mark)
		v.epoch = 1
	}
	v.front = v.front[:0]
	return v
}

// Manual binary-heap operations on candidate slices (min-heap for the
// frontier, max-heap for the best set). Hand-rolled to avoid the
// interface-boxing allocations of container/heap on this hot path.
func pushMin(h *[]candidate, c candidate) {
	*h = append(*h, c)
	for i := len(*h) - 1; i > 0; {
		parent := (i - 1) / 2
		if (*h)[parent].dist <= (*h)[i].dist {
			break
		}
		(*h)[parent], (*h)[i] = (*h)[i], (*h)[parent]
		i = parent
	}
}

func popMin(h *[]candidate) candidate {
	old := *h
	top := old[0]
	n := len(old) - 1
	old[0] = old[n]
	*h = old[:n]
	for i := 0; ; {
		l, r, smallest := 2*i+1, 2*i+2, i
		if l < n && (*h)[l].dist < (*h)[smallest].dist {
			smallest = l
		}
		if r < n && (*h)[r].dist < (*h)[smallest].dist {
			smallest = r
		}
		if smallest == i {
			break
		}
		(*h)[i], (*h)[smallest] = (*h)[smallest], (*h)[i]
		i = smallest
	}
	return top
}

func pushMax(h *[]candidate, c candidate) {
	*h = append(*h, c)
	for i := len(*h) - 1; i > 0; {
		parent := (i - 1) / 2
		if (*h)[parent].dist >= (*h)[i].dist {
			break
		}
		(*h)[parent], (*h)[i] = (*h)[i], (*h)[parent]
		i = parent
	}
}

func popMax(h *[]candidate) candidate {
	old := *h
	top := old[0]
	n := len(old) - 1
	old[0] = old[n]
	*h = old[:n]
	for i := 0; ; {
		l, r, largest := 2*i+1, 2*i+2, i
		if l < n && (*h)[l].dist > (*h)[largest].dist {
			largest = l
		}
		if r < n && (*h)[r].dist > (*h)[largest].dist {
			largest = r
		}
		if largest == i {
			break
		}
		(*h)[i], (*h)[largest] = (*h)[largest], (*h)[i]
		i = largest
	}
	return top
}

// searchLayer is the standard HNSW beam search on one layer. It returns up
// to ef candidates sorted nearest-first. Tombstoned nodes are traversed and
// may appear in the result; callers filter them for final output.
func (h *HNSW) searchLayer(query []float32, entry candidate, ef, lvl int) []candidate {
	v := h.visitSet()
	defer h.visits.Put(v)
	v.mark[entry.n] = v.epoch
	pushMin(&v.front, entry)
	best := make([]candidate, 1, ef+1)
	best[0] = entry
	for len(v.front) > 0 {
		cur := popMin(&v.front)
		if len(best) >= ef && cur.dist > best[0].dist {
			break
		}
		nd := &h.nodes[cur.n]
		if lvl >= len(nd.neighbors) {
			continue
		}
		for _, nb := range nd.neighbors[lvl] {
			if v.mark[nb] == v.epoch {
				continue
			}
			v.mark[nb] = v.epoch
			d := h.dist(query, h.vec(nb))
			if len(best) < ef || d < best[0].dist {
				pushMin(&v.front, candidate{n: nb, dist: d})
				pushMax(&best, candidate{n: nb, dist: d})
				if len(best) > ef {
					popMax(&best)
				}
			}
		}
	}
	slices.SortFunc(best, nearer)
	return best
}

// selectNeighbors applies the HNSW neighbor-selection heuristic (Algorithm 4)
// to candidates sorted nearest-first: one is kept only if it is closer to the
// base node than to every neighbor already kept, which preserves the links
// between clusters. Remaining slots take the closest leftovers.
func (h *HNSW) selectNeighbors(candidates []candidate, maxConn int) []int32 {
	selected := make([]int32, 0, maxConn+1)
	var leftover []int32
	for _, c := range candidates {
		if len(selected) >= maxConn {
			break
		}
		keep := true
		for _, sel := range selected {
			if h.dist(h.vec(c.n), h.vec(sel)) < c.dist {
				keep = false
				break
			}
		}
		if keep {
			selected = append(selected, c.n)
		} else {
			leftover = append(leftover, c.n)
		}
	}
	return append(selected, leftover[:min(len(leftover), maxConn-len(selected))]...)
}
