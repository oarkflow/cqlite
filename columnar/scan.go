package columnar

import (
	"encoding/binary"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

type predKind int

const (
	pCmp predKind = iota
	pBetween
	pIn
	pIsNull
	pNotNull
)

type cmpOp int

const (
	opEq cmpOp = iota
	opNe
	opLt
	opLe
	opGt
	opGe
)

// typedVal is a predicate constant, kept unboxed. kind: 0 int64, 1 float64,
// 2 string, 3 bool.
type typedVal struct {
	kind int
	i    int64
	f    float64
	s    string
	b    bool
}

type pred struct {
	col  int
	kind predKind
	op   cmpOp
	val  typedVal
	lo   typedVal
	hi   typedVal
	vals []typedVal
}

type aggSpec struct {
	fn  string // count, sum, avg, min, max
	col int    // -1 for count(*)
	typ Type   // column type (Int for count(*))
}

type outCol struct {
	name string
	col  int // plain column, or -1
	agg  int // index into aggs, or -1
}

type orderKey struct {
	out  int
	desc bool
}

type plan struct {
	execOnce sync.Once
	exec     *execPlan // derived once; a plan belongs to one table's schema
	out      []outCol
	aggs     []aggSpec
	where    []pred
	groupBy  []int
	order    []orderKey
	limit    int // -1 none
	offset   int
	hidden   int // trailing output columns used only for ORDER BY
}

// ---- comparisons ----
//
// These preserve the engine's long-standing comparison semantics exactly,
// including cross-type numeric comparison through float64 and NaN comparing
// equal to everything (neither < nor > holds).

func cmpAny(a, b any) int {
	if a == nil || b == nil {
		switch {
		case a == nil && b == nil:
			return 0
		case a == nil:
			return -1
		}
		return 1
	}
	if x, ok := a.(int64); ok {
		if y, ok := b.(int64); ok {
			return cmpInt64(x, y)
		}
	}
	if fa, ok := num(a); ok {
		if fb, ok := num(b); ok {
			return cmpFloat64(fa, fb)
		}
		return -1 // numbers before text
	}
	if _, ok := num(b); ok {
		return 1
	}
	if sa, ok := a.(string); ok {
		if sb, ok := b.(string); ok {
			return strings.Compare(sa, sb)
		}
	}
	if ba, ok := a.(bool); ok {
		if bb, ok := b.(bool); ok {
			return cmpBool(ba, bb)
		}
	}
	return 0
}

func num(v any) (float64, bool) {
	switch x := v.(type) {
	case int64:
		return float64(x), true
	case float64:
		return x, true
	}
	return 0, false
}

func cmpInt64(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func cmpFloat64(a, b float64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func cmpBool(a, b bool) int {
	switch {
	case a == b:
		return 0
	case !a:
		return -1
	}
	return 1
}

// cmpTyped compares a cell of column type typ (given unboxed) with a
// predicate constant.
func cmpIntVal(v int64, t typedVal) int {
	if t.kind == 0 {
		return cmpInt64(v, t.i)
	}
	return cmpFloat64(float64(v), t.f)
}

func cmpFloatVal(v float64, t typedVal) int {
	if t.kind == 1 {
		return cmpFloat64(v, t.f)
	}
	return cmpFloat64(v, float64(t.i))
}

func holds(c int, op cmpOp) bool {
	switch op {
	case opEq:
		return c == 0
	case opNe:
		return c != 0
	case opLt:
		return c < 0
	case opLe:
		return c <= 0
	case opGt:
		return c > 0
	}
	return c >= 0
}

// zoneCmp compares the chunk's [min, max] against a constant: the comparison
// of min and of max, without boxing either.
func (c *chunk) zoneCmp(t typedVal) (int, int) {
	switch c.Type {
	case Int:
		return cmpIntVal(c.MinI, t), cmpIntVal(c.MaxI, t)
	case Float:
		return cmpFloatVal(c.MinF, t), cmpFloatVal(c.MaxF, t)
	case Text:
		return strings.Compare(c.MinS, t.s), strings.Compare(c.MaxS, t.s)
	}
	return 0, 0
}

// canMatch is the zone-map test: false means no row of the chunk can satisfy p.
func (c *chunk) canMatch(p *pred) bool {
	switch p.kind {
	case pIsNull:
		return c.NullN > 0
	case pNotNull:
		return c.NullN < c.N
	}
	if !c.HasRange {
		return false // all NULL: no comparison is true
	}
	if c.Type == Bool {
		return true
	}
	switch p.kind {
	case pCmp:
		cl, ch := c.zoneCmp(p.val)
		switch p.op {
		case opEq:
			return cl <= 0 && ch >= 0
		case opNe:
			return !(cl == 0 && ch == 0)
		case opLt:
			return cl < 0
		case opLe:
			return cl <= 0
		case opGt:
			return ch > 0
		}
		return ch >= 0
	case pBetween:
		_, ch := c.zoneCmp(p.lo)
		cl, _ := c.zoneCmp(p.hi)
		return ch >= 0 && cl <= 0
	case pIn:
		for _, v := range p.vals {
			cl, ch := c.zoneCmp(v)
			if cl <= 0 && ch >= 0 {
				return true
			}
		}
		return false
	}
	return true
}

// ---- filtering ----
//
// Selection vectors live in pooled scratch: a scan allocates nothing per row
// and, after the first query of a given size, nothing per group either.

type scratch struct {
	selA, selB []int32
	ok         []bool
	keyBuf     []byte
	// Group-by working set, pooled across queries: arena chunks, slot
	// slice, group list and lookup maps. A partial holds its scratch
	// until run() has merged it and built result rows, so no other query
	// can overwrite groupAccs still being read.
	arena  groupArena
	slots  []*groupAcc
	all    []*groupAcc
	vals   []colVal
	accs   []acc
	single map[uint64]*groupAcc
	pair   map[gkey2]*groupAcc
	multi  map[string]*groupAcc
}

var scratchPool = sync.Pool{New: func() any { return &scratch{} }}

func getScratch() *scratch { return scratchPool.Get().(*scratch) }

func putScratch(s *scratch) {
	// Do not pin absurd buffers from a one-off huge row group.
	if cap(s.selA) > 1<<21 || cap(s.selB) > 1<<21 || cap(s.ok) > 1<<20 || cap(s.keyBuf) > 1<<16 ||
		cap(s.arena.gas) > 1<<16 || cap(s.slots) > 1<<16 || cap(s.all) > 1<<16 {
		return
	}
	s.selA, s.selB, s.ok, s.keyBuf = s.selA[:0], s.selB[:0], s.ok[:0], s.keyBuf[:0]
	scratchPool.Put(s)
}

func (s *scratch) slotsFor(n int) []*groupAcc {
	if cap(s.slots) < n {
		s.slots = make([]*groupAcc, n)
	} else {
		s.slots = s.slots[:n]
		clear(s.slots)
	}
	return s.slots
}

// filter narrows sel (nil = every row) by p over chunk c, writing the result
// into dst (reset first) and returning it.
func (c *chunk) filter(p *pred, sel, dst []int32, sc *scratch) []int32 {
	out := dst[:0]
	n := c.N
	// matchRow is evaluated per candidate row; the switch on column type is
	// outside the row loop in each branch below via a typed predicate.
	switch p.kind {
	case pIsNull:
		if c.Nulls == nil {
			return out
		}
		if sel == nil {
			for i := 0; i < n; i++ {
				if c.isNull(i) {
					out = append(out, int32(i))
				}
			}
		} else {
			for _, i := range sel {
				if c.isNull(int(i)) {
					out = append(out, i)
				}
			}
		}
		return out
	case pNotNull:
		if sel == nil {
			for i := 0; i < n; i++ {
				if !c.isNull(i) {
					out = append(out, int32(i))
				}
			}
		} else {
			for _, i := range sel {
				if !c.isNull(int(i)) {
					out = append(out, i)
				}
			}
		}
		return out
	}

	// cmpOf compares cell i against a constant; match applies the predicate.
	switch c.Type {
	case Int:
		match := func(v int64) bool {
			switch p.kind {
			case pCmp:
				return holds(cmpIntVal(v, p.val), p.op)
			case pBetween:
				return cmpIntVal(v, p.lo) >= 0 && cmpIntVal(v, p.hi) <= 0
			}
			for _, w := range p.vals {
				if cmpIntVal(v, w) == 0 {
					return true
				}
			}
			return false
		}
		out = filterRows(c, sel, out, func(i int) bool { return match(c.intAt(i)) })
	case Float:
		match := func(v float64) bool {
			switch p.kind {
			case pCmp:
				return holds(cmpFloatVal(v, p.val), p.op)
			case pBetween:
				return cmpFloatVal(v, p.lo) >= 0 && cmpFloatVal(v, p.hi) <= 0
			}
			for _, w := range p.vals {
				if cmpFloatVal(v, w) == 0 {
					return true
				}
			}
			return false
		}
		out = filterRows(c, sel, out, func(i int) bool { return match(c.Flt[i]) })
	case Text:
		// Evaluate the predicate once per dictionary entry, then test ids.
		ok := sc.ok[:0]
		for _, s := range c.Dict {
			ok = append(ok, matchText(s, p))
		}
		sc.ok = ok
		out = filterRows(c, sel, out, func(i int) bool { return ok[c.packedAt(i)] })
	case Bool:
		okF, okT := matchBool(false, p), matchBool(true, p)
		out = filterRows(c, sel, out, func(i int) bool {
			if c.boolAt(i) {
				return okT
			}
			return okF
		})
	}
	return out
}

func matchText(s string, p *pred) bool {
	switch p.kind {
	case pCmp:
		return holds(strings.Compare(s, p.val.s), p.op)
	case pBetween:
		return strings.Compare(s, p.lo.s) >= 0 && strings.Compare(s, p.hi.s) <= 0
	}
	for _, w := range p.vals {
		if s == w.s {
			return true
		}
	}
	return false
}

func matchBool(v bool, p *pred) bool {
	switch p.kind {
	case pCmp:
		return holds(cmpBool(v, p.val.b), p.op)
	case pBetween:
		return cmpBool(v, p.lo.b) >= 0 && cmpBool(v, p.hi.b) <= 0
	}
	for _, w := range p.vals {
		if v == w.b {
			return true
		}
	}
	return false
}

// filterRows appends candidate rows that are non-NULL and satisfy keep.
func filterRows(c *chunk, sel, out []int32, keep func(i int) bool) []int32 {
	if sel == nil {
		if c.Nulls == nil {
			for i := 0; i < c.N; i++ {
				if keep(i) {
					out = append(out, int32(i))
				}
			}
		} else {
			for i := 0; i < c.N; i++ {
				if !c.isNull(i) && keep(i) {
					out = append(out, int32(i))
				}
			}
		}
		return out
	}
	if c.Nulls == nil {
		for _, i := range sel {
			if keep(int(i)) {
				out = append(out, i)
			}
		}
	} else {
		for _, i := range sel {
			if !c.isNull(int(i)) && keep(int(i)) {
				out = append(out, i)
			}
		}
	}
	return out
}

// ---- aggregation ----

// colVal is one extracted cell, unboxed. id carries the dictionary id for
// Text (so grouping never hashes the string) and the bit for Bool.
type colVal struct {
	i    int64
	f    float64
	s    string
	id   uint64
	b    bool
	null bool
}

func (c *chunk) extract(i int, nullOnly bool) colVal {
	if c.isNull(i) {
		return colVal{null: true}
	}
	if nullOnly {
		return colVal{}
	}
	switch c.Type {
	case Int:
		return colVal{i: c.intAt(i)}
	case Float:
		return colVal{f: c.Flt[i]}
	case Text:
		id := c.packedAt(i)
		return colVal{s: c.Dict[id], id: id}
	}
	b := c.boolAt(i)
	v := colVal{b: b}
	if b {
		v.id = 1
	}
	return v
}

func (v colVal) boxed(typ Type) any {
	if v.null {
		return nil
	}
	switch typ {
	case Int:
		return v.i
	case Float:
		return v.f
	case Text:
		return v.s
	}
	return v.b
}

// code is a comparable, allocation-free encoding of a group-key cell within
// one row group (Text by dictionary id). NULL is reported separately.
func (v colVal) code(typ Type) uint64 {
	switch typ {
	case Int:
		return uint64(v.i)
	case Float:
		if math.IsNaN(v.f) {
			return math.Float64bits(math.NaN()) // all NaNs were one group
		}
		return math.Float64bits(v.f) // -0 and +0 stay distinct, as before
	case Text, Bool:
		return v.id
	}
	return 0
}

type acc struct {
	vs     string // min/max text
	count  int64  // rows (count(*)) or non-null values
	isum   int64
	fsum   float64
	vi     int64 // min/max int
	vf     float64
	isF    bool
	hasVal bool
	vb     bool // min/max bool
}

func (a *acc) add(v colVal, spec aggSpec) {
	if v.null {
		return // count(col) and the rest ignore NULLs
	}
	a.count++
	switch spec.fn {
	case "count":
	case "sum", "avg":
		if spec.typ == Int {
			a.isum += v.i
			a.fsum += float64(v.i)
		} else {
			a.isF = true
			a.fsum += v.f
		}
	case "min":
		if !a.hasVal || cmpColVal(v, a, spec.typ) < 0 {
			a.setVal(v)
		}
	case "max":
		if !a.hasVal || cmpColVal(v, a, spec.typ) > 0 {
			a.setVal(v)
		}
	}
}

func (a *acc) setVal(v colVal) {
	a.vi, a.vf, a.vs, a.vb, a.hasVal = v.i, v.f, v.s, v.b, true
}

func cmpColVal(v colVal, a *acc, typ Type) int {
	switch typ {
	case Int:
		return cmpInt64(v.i, a.vi)
	case Float:
		return cmpFloat64(v.f, a.vf)
	case Text:
		return strings.Compare(v.s, a.vs)
	}
	return cmpBool(v.b, a.vb)
}

func (a *acc) merge(o *acc, spec aggSpec) {
	a.count += o.count
	a.isum += o.isum
	a.fsum += o.fsum
	a.isF = a.isF || o.isF
	if o.hasVal {
		ov := colVal{i: o.vi, f: o.vf, s: o.vs, b: o.vb}
		if !a.hasVal || (spec.fn == "min" && cmpColVal(ov, a, spec.typ) < 0) ||
			(spec.fn == "max" && cmpColVal(ov, a, spec.typ) > 0) {
			a.setVal(ov)
		}
	}
}

func (a *acc) result(spec aggSpec) any {
	switch spec.fn {
	case "count":
		return a.count
	case "sum":
		switch {
		case a.count == 0:
			return nil
		case a.isF:
			return a.fsum
		}
		return a.isum
	case "avg":
		if a.count == 0 {
			return nil
		}
		return a.fsum / float64(a.count)
	}
	if !a.hasVal {
		return nil
	}
	return colVal{i: a.vi, f: a.vf, s: a.vs, b: a.vb}.boxed(spec.typ)
}

type groupAcc struct {
	key  []colVal // typed, boxed only when a result row is built
	accs []acc
}

// groupArena allocates groupAccs and their key/acc slices from chunks, so
// creating a distinct group costs no allocation in the common case.
// Pointers into a chunk stay valid: a full chunk is replaced, never grown.
type groupArena struct {
	gas   []groupAcc
	keys  []colVal
	accs  []acc
	nkeys int
	naggs int
	hint  int // exact first-chunk size when the distinct count is bounded
}

// reset prepares a pooled arena for a new row group, reusing chunk
// backing when it is large enough for the hint.
func (a *groupArena) reset(nkeys, naggs, hint int) {
	a.nkeys, a.naggs, a.hint = nkeys, naggs, hint
	if hint > 0 {
		if cap(a.gas) < hint {
			a.gas = make([]groupAcc, 0, hint)
		} else {
			a.gas = a.gas[:0]
		}
		if cap(a.keys) < hint*nkeys {
			a.keys = make([]colVal, 0, hint*nkeys)
		} else {
			a.keys = a.keys[:0]
		}
		if cap(a.accs) < hint*naggs {
			a.accs = make([]acc, 0, hint*naggs)
		} else {
			a.accs = a.accs[:0]
		}
		return
	}
	a.gas, a.keys, a.accs = a.gas[:0], a.keys[:0], a.accs[:0]
}

func (a *groupArena) next(vals []colVal, keyNeed []int) *groupAcc {
	// Chunks grow independently: a pooled arena may hold capacities from a
	// query with different key/aggregate counts. Replaced chunks stay
	// alive through the groupAccs pointing into them.
	if len(a.gas) == cap(a.gas) {
		size := max(16, 2*cap(a.gas))
		if cap(a.gas) == 0 && a.hint > 0 {
			size = a.hint
		}
		a.gas = make([]groupAcc, 0, size)
	}
	if len(a.keys)+a.nkeys > cap(a.keys) {
		size := max(16*a.nkeys, 2*cap(a.keys))
		if cap(a.keys) == 0 && a.hint > 0 {
			size = a.hint * a.nkeys
		}
		a.keys = make([]colVal, 0, size)
	}
	if len(a.accs)+a.naggs > cap(a.accs) {
		size := max(16*a.naggs, 2*cap(a.accs))
		if cap(a.accs) == 0 && a.hint > 0 {
			size = a.hint * a.naggs
		}
		a.accs = make([]acc, 0, size)
	}
	a.gas = a.gas[:len(a.gas)+1]
	ga := &a.gas[len(a.gas)-1]
	ga.key = a.keys[len(a.keys) : len(a.keys)+a.nkeys : len(a.keys)+a.nkeys]
	a.keys = a.keys[:len(a.keys)+a.nkeys]
	for i, ni := range keyNeed {
		ga.key[i] = vals[ni]
	}
	ga.accs = a.accs[len(a.accs) : len(a.accs)+a.naggs : len(a.accs)+a.naggs]
	a.accs = a.accs[:len(a.accs)+a.naggs]
	clear(ga.accs) // pooled chunks carry the previous query's accumulators
	return ga
}

type partial struct {
	sc               *scratch // returned to the pool by run() after merging
	rows             [][]any
	accs             []acc // no-GROUP-BY aggregate over this row group
	all              []*groupAcc
	scanned, skipped int
}

// mergeKey identifies a group across row groups without allocating: text
// keys travel as the string itself, other keys as their code. For more
// than two keys s holds the binary encoding instead.
type mergeKey struct {
	s     string
	sx    string
	sy    string
	x, y  uint64
	nulls uint8
}

func makeMergeKey(ga *groupAcc, keyTypes []Type, buf []byte) mergeKey {
	if len(keyTypes) > 2 {
		return mergeKey{s: string(encodeKeyVals(buf, ga.key, keyTypes))}
	}
	var mk mergeKey
	for i, v := range ga.key {
		if v.null {
			mk.nulls |= 1 << uint(i)
			continue
		}
		if keyTypes[i] == Text {
			if i == 0 {
				mk.sx = v.s
			} else {
				mk.sy = v.s
			}
		} else if i == 0 {
			mk.x = v.code(keyTypes[i])
		} else {
			mk.y = v.code(keyTypes[i])
		}
	}
	return mk
}

// encodeKeyVals renders a group key (boxed values + column types) as a
// binary string for merging partials across row groups. Called once per
// distinct group per row group, never per row. Text is length-prefixed;
// floats keep their exact bits with NaN canonicalised, matching code().
func encodeKeyVals(dst []byte, key []colVal, types []Type) []byte {
	dst = dst[:0]
	var tmp [8]byte
	for i, v := range key {
		if v.null {
			dst = append(dst, 'n')
			continue
		}
		switch types[i] {
		case Int:
			dst = append(dst, 'i')
			binary.LittleEndian.PutUint64(tmp[:], uint64(v.i))
			dst = append(dst, tmp[:]...)
		case Float:
			dst = append(dst, 'f')
			binary.LittleEndian.PutUint64(tmp[:], v.code(Float))
			dst = append(dst, tmp[:]...)
		case Text:
			dst = append(dst, 's')
			binary.LittleEndian.PutUint64(tmp[:], uint64(len(v.s)))
			dst = append(dst, tmp[:]...)
			dst = append(dst, v.s...)
		case Bool:
			if v.b {
				dst = append(dst, 't')
			} else {
				dst = append(dst, 'b')
			}
		}
	}
	return dst
}

type gkey2 struct {
	x, y  uint64
	nulls uint8
}

// execPlan is the per-query derived form of a plan: which columns to
// extract per row and how aggregates/keys map onto them. Built once per
// query, shared read-only by the row-group workers.
type execPlan struct {
	needs     []need
	keyNeed   []int
	aggNeed   []int
	keyTypes  []Type
	anyRowAgg bool
}

type need struct {
	ci       int
	nullOnly bool
}

func (p *plan) prepare(colTypes []Type) *execPlan {
	e := &execPlan{
		needs:    make([]need, 0, len(p.groupBy)+len(p.aggs)),
		keyNeed:  make([]int, len(p.groupBy)),
		aggNeed:  make([]int, len(p.aggs)),
		keyTypes: make([]Type, len(p.groupBy)),
	}
	needIdx := func(ci int, nullOnly bool) int {
		for i := range e.needs {
			if e.needs[i].ci == ci {
				if !nullOnly {
					e.needs[i].nullOnly = false
				}
				return i
			}
		}
		e.needs = append(e.needs, need{ci, nullOnly})
		return len(e.needs) - 1
	}
	for i, ci := range p.groupBy {
		e.keyNeed[i] = needIdx(ci, false)
		e.keyTypes[i] = colTypes[ci]
	}
	for i, a := range p.aggs {
		if a.col < 0 {
			e.aggNeed[i] = -1
			continue
		}
		e.aggNeed[i] = needIdx(a.col, a.fn == "count")
		e.anyRowAgg = true
	}
	return e
}

func (p *plan) evalGroup(g *rowGroup, part *partial, e *execPlan) {
	for i := range p.where {
		if !g.Chunks[p.where[i].col].canMatch(&p.where[i]) {
			part.skipped++
			return
		}
	}
	part.scanned++
	sc := getScratch()
	part.sc = sc // run() returns it after merging this partial
	var sel []int32
	bufs := [2][]int32{sc.selA, sc.selB}
	for i := range p.where {
		sel = g.Chunks[p.where[i].col].filter(&p.where[i], sel, bufs[i%2], sc)
		bufs[i%2] = sel
		if len(sel) == 0 {
			sc.selA, sc.selB = bufs[0], bufs[1]
			return
		}
	}
	sc.selA, sc.selB = bufs[0], bufs[1]
	n := g.N
	if sel != nil {
		n = len(sel)
	}
	row := func(k int) int {
		if sel == nil {
			return k
		}
		return int(sel[k])
	}
	aggregated := len(p.aggs) > 0 || len(p.groupBy) > 0
	if !aggregated {
		limit := n
		if p.limit >= 0 && len(p.order) == 0 && p.limit+p.offset < limit {
			limit = p.limit + p.offset
		}
		flat := make([]any, limit*len(p.out))
		rows := make([][]any, limit)
		for k := 0; k < limit; k++ {
			r := row(k)
			out := flat[k*len(p.out) : (k+1)*len(p.out) : (k+1)*len(p.out)]
			for i, o := range p.out {
				out[i] = g.Chunks[o.col].valueAt(r)
			}
			rows[k] = out
		}
		part.rows = rows
		return
	}

	needs, keyNeed, aggNeed, keyTypes := e.needs, e.keyNeed, e.aggNeed, e.keyTypes
	if cap(sc.vals) < len(needs) {
		sc.vals = make([]colVal, len(needs))
	}
	vals := sc.vals[:len(needs)]
	extract := func(r int) {
		for i, nd := range needs {
			vals[i] = g.Chunks[nd.ci].extract(r, nd.nullOnly)
		}
	}
	addAggs := func(accs []acc) {
		for i, a := range p.aggs {
			if aggNeed[i] < 0 {
				accs[i].count++ // count(*)
			} else {
				accs[i].add(vals[aggNeed[i]], a)
			}
		}
	}

	if len(p.groupBy) == 0 {
		if cap(sc.accs) < len(p.aggs) {
			sc.accs = make([]acc, len(p.aggs))
		}
		accs := sc.accs[:len(p.aggs)]
		clear(accs)
		if !e.anyRowAgg {
			for i := range accs {
				accs[i].count = int64(n) // count(*) only: no row loop at all
			}
		} else {
			for k := 0; k < n; k++ {
				extract(row(k))
				addAggs(accs)
			}
		}
		part.accs = accs
		return
	}

	// GROUP BY. Slot lookup is allocation-free: a slot slice when the key
	// space is bounded and small (dictionary ids, bools, narrow int ranges
	// from the zone map), a code/struct-key map otherwise, and a reusable
	// binary buffer (map lookup on string(buf) does not allocate) for more
	// than two keys. Distinct groups come from an arena.
	arena := &sc.arena
	newGroup := func() *groupAcc { return arena.next(vals, keyNeed) }
	// dim is the slot count for a key column in this row group (last slot =
	// NULL), or 0 when the key space is not usefully bounded.
	dim := func(i int) int {
		c := g.Chunks[p.groupBy[i]]
		switch keyTypes[i] {
		case Text:
			return len(c.Dict) + 1
		case Bool:
			return 3
		case Int:
			if c.HasRange {
				if span := uint64(c.MaxI) - uint64(c.MinI); span < 8192 {
					return int(span) + 2
				}
			}
		}
		return 0
	}
	slotOf := func(i int) int {
		v := vals[keyNeed[i]]
		c := g.Chunks[p.groupBy[i]]
		switch {
		case v.null:
			return dim(i) - 1
		case keyTypes[i] == Int:
			return int(v.i - c.MinI)
		default:
			return int(v.id)
		}
	}
	var slots []*groupAcc
	slotDim := 0 // first key's dimension when two keys share one slot slice
	var single map[uint64]*groupAcc
	var nullGA *groupAcc
	var pair map[gkey2]*groupAcc
	var multi map[string]*groupAcc
	switch {
	case len(p.groupBy) == 1 && dim(0) > 0 && dim(0) <= 65536:
		slots = sc.slotsFor(dim(0))
	case len(p.groupBy) == 1:
		if sc.single == nil {
			sc.single = map[uint64]*groupAcc{}
		} else {
			clear(sc.single)
		}
		single = sc.single
	case len(p.groupBy) == 2 && dim(0) > 0 && dim(1) > 0 && dim(0)*dim(1) <= 65536:
		slotDim = dim(1)
		slots = sc.slotsFor(dim(0) * dim(1))
	case len(p.groupBy) == 2:
		if sc.pair == nil {
			sc.pair = map[gkey2]*groupAcc{}
		} else {
			clear(sc.pair)
		}
		pair = sc.pair
	default:
		if sc.multi == nil {
			sc.multi = map[string]*groupAcc{}
		} else {
			clear(sc.multi)
		}
		multi = sc.multi
	}
	hint := 0
	if slots != nil {
		hint = min(len(slots), n)
	}
	arena.reset(len(p.groupBy), len(p.aggs), hint)
	all := sc.all[:0]
	if cap(all) < hint {
		all = make([]*groupAcc, 0, hint)
	}
	defer func() { sc.all = all }()
	for k := 0; k < n; k++ {
		extract(row(k))
		var ga *groupAcc
		switch {
		case slots != nil && slotDim == 0:
			s := slotOf(0)
			if ga = slots[s]; ga == nil {
				ga = newGroup()
				slots[s] = ga
				all = append(all, ga)
			}
		case slots != nil:
			s := slotOf(0)*slotDim + slotOf(1)
			if ga = slots[s]; ga == nil {
				ga = newGroup()
				slots[s] = ga
				all = append(all, ga)
			}
		case single != nil:
			v := vals[keyNeed[0]]
			if v.null {
				if ga = nullGA; ga == nil {
					ga = newGroup()
					nullGA = ga
					all = append(all, ga)
				}
			} else if ga = single[v.code(keyTypes[0])]; ga == nil {
				ga = newGroup()
				single[v.code(keyTypes[0])] = ga
				all = append(all, ga)
			}
		case pair != nil:
			var gk gkey2
			if vals[keyNeed[0]].null {
				gk.nulls |= 1
			} else {
				gk.x = vals[keyNeed[0]].code(keyTypes[0])
			}
			if vals[keyNeed[1]].null {
				gk.nulls |= 2
			} else {
				gk.y = vals[keyNeed[1]].code(keyTypes[1])
			}
			if ga = pair[gk]; ga == nil {
				ga = newGroup()
				pair[gk] = ga
				all = append(all, ga)
			}
		default:
			buf := sc.keyBuf[:0]
			var tmp [8]byte
			for i := range p.groupBy {
				v := vals[keyNeed[i]]
				if v.null {
					buf = append(buf, 'n')
					continue
				}
				buf = append(buf, byte(keyTypes[i]))
				binary.LittleEndian.PutUint64(tmp[:], v.code(keyTypes[i]))
				buf = append(buf, tmp[:]...)
			}
			sc.keyBuf = buf
			if ga = multi[string(buf)]; ga == nil {
				ga = newGroup()
				multi[string(buf)] = ga
				all = append(all, ga)
			}
		}
		addAggs(ga.accs)
	}
	part.all = all
}

// Result of a query.
type Result struct {
	Columns []string
	Rows    [][]any
	// GroupsScanned and GroupsSkipped show how many row groups the zone maps pruned.
	GroupsScanned, GroupsSkipped int
}

func (t *Table) run(p *plan) (*Result, error) {
	groups := t.snapshotGroups()
	p.execOnce.Do(func() {
		colTypes := make([]Type, len(t.cols))
		for i, c := range t.cols {
			colTypes[i] = c.Type
		}
		p.exec = p.prepare(colTypes)
	})
	exec := p.exec
	parts := make([]partial, len(groups))
	defer func() {
		for i := range parts {
			if parts[i].sc != nil {
				putScratch(parts[i].sc)
			}
		}
	}()
	if len(groups) == 1 {
		p.evalGroup(groups[0], &parts[0], exec)
	} else if len(groups) > 1 {
		workers := min(runtime.GOMAXPROCS(0), len(groups))
		var next atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					i := int(next.Add(1) - 1)
					if i >= len(groups) {
						return
					}
					p.evalGroup(groups[i], &parts[i], exec)
				}
			}()
		}
		wg.Wait()
	}
	res := &Result{Columns: make([]string, len(p.out))}
	for i, o := range p.out {
		res.Columns[i] = o.name
	}
	for i := range parts {
		res.GroupsScanned += parts[i].scanned
		res.GroupsSkipped += parts[i].skipped
	}
	switch {
	case len(p.aggs) == 0 && len(p.groupBy) == 0:
		total := 0
		for i := range parts {
			total += len(parts[i].rows)
		}
		res.Rows = make([][]any, 0, total)
		for i := range parts {
			res.Rows = append(res.Rows, parts[i].rows...)
		}
	case len(p.groupBy) == 0:
		// One row even over no input. Partials merge in row-group order, so
		// float summation order is unchanged from the sequential definition.
		accs := make([]acc, len(p.aggs))
		for i := range parts {
			for j := range parts[i].accs {
				accs[j].merge(&parts[i].accs[j], p.aggs[j])
			}
		}
		row := make([]any, len(p.out))
		for i, o := range p.out {
			row[i] = accs[o.agg].result(p.aggs[o.agg])
		}
		res.Rows = [][]any{row}
	default:
		keyTypes := exec.keyTypes
		merged := map[mergeKey]*groupAcc{}
		var order []*groupAcc
		var buf []byte
		for i := range parts {
			for _, ga := range parts[i].all {
				mk := makeMergeKey(ga, keyTypes, buf)
				if ex := merged[mk]; ex != nil {
					for j := range ga.accs {
						ex.accs[j].merge(&ga.accs[j], p.aggs[j])
					}
				} else {
					merged[mk] = ga
					order = append(order, ga)
				}
			}
		}
		// One flat backing for every result row, as in the plain scan path.
		flat := make([]any, len(order)*len(p.out))
		res.Rows = make([][]any, len(order))
		for ri, ga := range order {
			row := flat[ri*len(p.out) : (ri+1)*len(p.out) : (ri+1)*len(p.out)]
			for i, o := range p.out {
				if o.agg >= 0 {
					row[i] = ga.accs[o.agg].result(p.aggs[o.agg])
				} else {
					for gi, gc := range p.groupBy {
						if gc == o.col {
							row[i] = ga.key[gi].boxed(keyTypes[gi])
						}
					}
				}
			}
			res.Rows[ri] = row
		}
	}
	if len(p.order) > 0 {
		slices.SortStableFunc(res.Rows, func(a, b []any) int {
			for _, o := range p.order {
				c := cmpAny(a[o.out], b[o.out])
				if c == 0 {
					continue
				}
				if o.desc {
					return -c
				}
				return c
			}
			return 0
		})
	}
	if p.offset > 0 {
		if p.offset >= len(res.Rows) {
			res.Rows = nil
		} else {
			res.Rows = res.Rows[p.offset:]
		}
	}
	if p.limit >= 0 && p.limit < len(res.Rows) {
		res.Rows = res.Rows[:p.limit]
	}
	if p.hidden > 0 {
		keep := len(res.Columns) - p.hidden
		res.Columns = res.Columns[:keep]
		for i := range res.Rows {
			res.Rows[i] = res.Rows[i][:keep]
		}
	}
	return res, nil
}
