package vector

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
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

type node struct {
	id        int64
	vec       []float32 // normalized when metric is cosine
	neighbors [][]int64 // per layer
	deleted   bool
}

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

	nodes    map[int64]*node
	live     int
	entryID  int64
	maxLevel int
	hasEntry bool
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
		nodes:     make(map[int64]*node),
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

func dot32(a, b []float32) float32 {
	var s0, s1, s2, s3 float32
	i := 0
	for ; i+4 <= len(a); i += 4 {
		s0 += a[i] * b[i]
		s1 += a[i+1] * b[i+1]
		s2 += a[i+2] * b[i+2]
		s3 += a[i+3] * b[i+3]
	}
	s := (s0 + s1) + (s2 + s3)
	for ; i < len(a); i++ {
		s += a[i] * b[i]
	}
	return s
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

	if existing, ok := h.nodes[id]; ok {
		existing.vec = prepared
		if existing.deleted {
			existing.deleted = false
			h.live++
		}
		return nil
	}

	level := h.randomLevel()
	nd := &node{id: id, vec: prepared, neighbors: make([][]int64, level+1)}
	h.nodes[id] = nd
	h.live++

	if !h.hasEntry {
		h.entryID, h.maxLevel, h.hasEntry = id, level, true
		return nil
	}

	// Greedy descent from the top layer to level+1.
	cur := h.entryID
	curDist := h.dist(prepared, h.nodes[cur].vec)
	for lvl := h.maxLevel; lvl > level; lvl-- {
		cur, curDist = h.greedyClosest(prepared, cur, curDist, lvl)
	}

	// Connect on every layer the new node participates in.
	for lvl := min(level, h.maxLevel); lvl >= 0; lvl-- {
		candidates := h.searchLayer(prepared, []candidate{{id: cur, dist: curDist}}, h.efConstr, lvl)
		maxConn := h.m
		if lvl == 0 {
			maxConn = h.mMax0
		}
		selected := h.selectNeighbors(prepared, candidates, maxConn, id)
		nd.neighbors[lvl] = selected
		for _, nbID := range selected {
			nb := h.nodes[nbID]
			nb.neighbors[lvl] = append(nb.neighbors[lvl], id)
			if len(nb.neighbors[lvl]) > maxConn {
				// Prune the neighbor's list to its closest maxConn.
				// (Full heuristic here is the build-time hot spot and
				// buys little recall over closest-M for pruning.)
				cands := make([]candidate, 0, len(nb.neighbors[lvl]))
				for _, other := range nb.neighbors[lvl] {
					if other == nbID {
						continue
					}
					cands = append(cands, candidate{id: other, dist: h.dist(nb.vec, h.nodes[other].vec)})
				}
				sort.Slice(cands, func(i, j int) bool { return cands[i].dist < cands[j].dist })
				pruned := nb.neighbors[lvl][:0]
				for _, c := range cands[:maxConn] {
					pruned = append(pruned, c.id)
				}
				nb.neighbors[lvl] = pruned
			}
		}
		if len(candidates) > 0 {
			cur, curDist = candidates[0].id, candidates[0].dist
		}
	}

	if level > h.maxLevel {
		h.entryID, h.maxLevel = id, level
	}
	return nil
}

// Delete tombstones id. It reports whether a live vector was removed.
func (h *HNSW) Delete(id int64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	nd, ok := h.nodes[id]
	if !ok || nd.deleted {
		return false
	}
	nd.deleted = true
	h.live--
	return true
}

// Search returns up to k nearest live neighbors of query, nearest first.
// ef is the search candidate-list size; values below k are raised to k and
// ef <= 0 uses a default of max(k, 64). Larger ef improves recall.
func (h *HNSW) Search(query []float32, k, ef int) ([]Result, error) {
	if k <= 0 {
		return nil, nil
	}
	prepared, err := h.prepare(query)
	if err != nil {
		return nil, err
	}
	if ef <= 0 {
		ef = max(k, 64)
	}
	if ef < k {
		ef = k
	}

	h.mu.RLock()
	defer h.mu.RUnlock()
	if !h.hasEntry || h.live == 0 {
		return nil, nil
	}

	cur := h.entryID
	curDist := h.dist(prepared, h.nodes[cur].vec)
	for lvl := h.maxLevel; lvl >= 1; lvl-- {
		cur, curDist = h.greedyClosest(prepared, cur, curDist, lvl)
	}
	candidates := h.searchLayer(prepared, []candidate{{id: cur, dist: curDist}}, ef, 0)

	out := make([]Result, 0, min(k, len(candidates)))
	for _, c := range candidates {
		if h.nodes[c.id].deleted {
			continue
		}
		out = append(out, Result{ID: c.id, Distance: c.dist})
		if len(out) == k {
			break
		}
	}
	return out, nil
}

// greedyClosest walks layer lvl from cur while a neighbor is strictly closer.
func (h *HNSW) greedyClosest(query []float32, cur int64, curDist float32, lvl int) (int64, float32) {
	for {
		improved := false
		nd := h.nodes[cur]
		if lvl < len(nd.neighbors) {
			for _, nbID := range nd.neighbors[lvl] {
				d := h.dist(query, h.nodes[nbID].vec)
				if d < curDist {
					cur, curDist, improved = nbID, d, true
				}
			}
		}
		if !improved {
			return cur, curDist
		}
	}
}

type candidate struct {
	id   int64
	dist float32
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
func (h *HNSW) searchLayer(query []float32, entry []candidate, ef, lvl int) []candidate {
	visited := make(map[int64]struct{}, ef*2)
	var frontier, best []candidate
	for _, e := range entry {
		if _, seen := visited[e.id]; seen {
			continue
		}
		visited[e.id] = struct{}{}
		pushMin(&frontier, e)
		pushMax(&best, e)
	}
	for len(frontier) > 0 {
		cur := popMin(&frontier)
		if len(best) >= ef && cur.dist > best[0].dist {
			break
		}
		nd := h.nodes[cur.id]
		if lvl >= len(nd.neighbors) {
			continue
		}
		for _, nbID := range nd.neighbors[lvl] {
			if _, seen := visited[nbID]; seen {
				continue
			}
			visited[nbID] = struct{}{}
			d := h.dist(query, h.nodes[nbID].vec)
			if len(best) < ef || d < best[0].dist {
				pushMin(&frontier, candidate{id: nbID, dist: d})
				pushMax(&best, candidate{id: nbID, dist: d})
				if len(best) > ef {
					popMax(&best)
				}
			}
		}
	}
	out := best
	sort.Slice(out, func(i, j int) bool {
		if out[i].dist != out[j].dist {
			return out[i].dist < out[j].dist
		}
		return out[i].id < out[j].id
	})
	return out
}

// selectNeighbors applies the HNSW neighbor-selection heuristic
// (Algorithm 4): a candidate is kept only if it is closer to the query
// than to every already-selected neighbor, which preserves graph diversity
// and recall versus plain closest-M. Remaining slots are backfilled with
// the closest leftover candidates.
func (h *HNSW) selectNeighbors(query []float32, candidates []candidate, maxConn int, selfID int64) []int64 {
	sorted := make([]candidate, 0, len(candidates))
	for _, c := range candidates {
		if c.id != selfID {
			sorted = append(sorted, c)
		}
	}
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].dist != sorted[j].dist {
			return sorted[i].dist < sorted[j].dist
		}
		return sorted[i].id < sorted[j].id
	})
	// Only the nearest few multiples of maxConn can plausibly be selected;
	// capping keeps the O(candidates x selected) heuristic cheap.
	if cap := max(maxConn*4, 64); len(sorted) > cap {
		sorted = sorted[:cap]
	}
	selected := make([]int64, 0, maxConn)
	var leftover []candidate
	for _, c := range sorted {
		if len(selected) >= maxConn {
			break
		}
		keep := true
		for _, selID := range selected {
			if h.dist(h.nodes[c.id].vec, h.nodes[selID].vec) < c.dist {
				keep = false
				break
			}
		}
		if keep {
			selected = append(selected, c.id)
		} else {
			leftover = append(leftover, c)
		}
	}
	for _, c := range leftover {
		if len(selected) >= maxConn {
			break
		}
		selected = append(selected, c.id)
	}
	return selected
}
