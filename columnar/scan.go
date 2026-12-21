package columnar

import (
	"fmt"
	"runtime"
	"sort"
	"strings"
	"sync"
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

type pred struct {
	col  int
	kind predKind
	op   cmpOp
	val  any // normalised: int64, float64, string, bool
	lo   any
	hi   any
	vals []any
}

type aggSpec struct {
	fn  string // count, sum, avg, min, max
	col int    // -1 for count(*)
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
	out     []outCol
	aggs    []aggSpec
	where   []pred
	groupBy []int
	order   []orderKey
	limit   int // -1 none
	offset  int
	hidden  int // trailing output columns used only for ORDER BY
}

// ---- value helpers ----

func num(v any) (float64, bool) {
	switch x := v.(type) {
	case int64:
		return float64(x), true
	case float64:
		return x, true
	}
	return 0, false
}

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
			switch {
			case x < y:
				return -1
			case x > y:
				return 1
			}
			return 0
		}
	}
	if fa, ok := num(a); ok {
		if fb, ok := num(b); ok {
			switch {
			case fa < fb:
				return -1
			case fa > fb:
				return 1
			}
			return 0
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
			switch {
			case ba == bb:
				return 0
			case !ba:
				return -1
			}
			return 1
		}
	}
	return 0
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
	var lo, hi any
	switch c.Type {
	case Int:
		lo, hi = c.MinI, c.MaxI
	case Float:
		lo, hi = c.MinF, c.MaxF
	case Text:
		lo, hi = c.MinS, c.MaxS
	default:
		return true
	}
	switch p.kind {
	case pCmp:
		cl, ch := cmpAny(lo, p.val), cmpAny(hi, p.val)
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
		return cmpAny(hi, p.lo) >= 0 && cmpAny(lo, p.hi) <= 0
	case pIn:
		for _, v := range p.vals {
			if cmpAny(lo, v) <= 0 && cmpAny(hi, v) >= 0 {
				return true
			}
		}
		return false
	}
	return true
}

// filter narrows sel (nil = every row) by p over chunk c.
func (c *chunk) filter(p *pred, sel []int32) []int32 {
	n := c.N
	keep := func(i int, ok bool) bool { return ok && !c.isNull(i) }
	out := make([]int32, 0, n)
	each := func(fn func(i int) bool) {
		if sel == nil {
			for i := 0; i < n; i++ {
				if fn(i) {
					out = append(out, int32(i))
				}
			}
			return
		}
		for _, i := range sel {
			if fn(int(i)) {
				out = append(out, i)
			}
		}
	}
	switch p.kind {
	case pIsNull:
		each(func(i int) bool { return c.isNull(i) })
		return out
	case pNotNull:
		each(func(i int) bool { return !c.isNull(i) })
		return out
	}
	match := func(v any) bool {
		switch p.kind {
		case pCmp:
			return holds(cmpAny(v, p.val), p.op)
		case pBetween:
			return cmpAny(v, p.lo) >= 0 && cmpAny(v, p.hi) <= 0
		}
		for _, w := range p.vals {
			if cmpAny(v, w) == 0 {
				return true
			}
		}
		return false
	}
	switch c.Type {
	case Int:
		vals := c.ints(nil)
		each(func(i int) bool { return keep(i, match(vals[i])) })
	case Float:
		each(func(i int) bool { return keep(i, match(c.Flt[i])) })
	case Text:
		// Evaluate the predicate once per dictionary entry, then test ids.
		ok := make([]bool, len(c.Dict))
		for id, s := range c.Dict {
			ok[id] = match(s)
		}
		ids := c.ids(nil)
		each(func(i int) bool { return keep(i, ok[ids[i]]) })
	case Bool:
		bits := c.ids(nil)
		each(func(i int) bool { return keep(i, match(bits[i] == 1)) })
	}
	return out
}

func (c *chunk) value(i int, ints []int64, ids []uint64) any {
	if c.isNull(i) {
		return nil
	}
	switch c.Type {
	case Int:
		return ints[i]
	case Float:
		return c.Flt[i]
	case Text:
		return c.Dict[ids[i]]
	}
	return ids[i] == 1
}

// ---- aggregation ----

type acc struct {
	count  int64 // rows (count(*)) or non-null values
	isum   int64
	fsum   float64
	isF    bool
	val    any // min / max
	hasVal bool
}

type groupAcc struct {
	key  []any
	accs []acc
}

func (a *acc) add(v any, fn string) {
	if v == nil {
		return // count(col) and the rest ignore NULLs; count(*) passes a non-NULL
	}
	if fn == "count" {
		a.count++
		return
	}
	a.count++
	switch fn {
	case "sum", "avg":
		switch x := v.(type) {
		case int64:
			a.isum += x
			a.fsum += float64(x)
		case float64:
			a.isF = true
			a.fsum += x
		}
	case "min":
		if !a.hasVal || cmpAny(v, a.val) < 0 {
			a.val, a.hasVal = v, true
		}
	case "max":
		if !a.hasVal || cmpAny(v, a.val) > 0 {
			a.val, a.hasVal = v, true
		}
	}
}

func (a *acc) merge(o *acc, fn string) {
	a.count += o.count
	a.isum += o.isum
	a.fsum += o.fsum
	a.isF = a.isF || o.isF
	if o.hasVal {
		if !a.hasVal || (fn == "min" && cmpAny(o.val, a.val) < 0) || (fn == "max" && cmpAny(o.val, a.val) > 0) {
			a.val, a.hasVal = o.val, true
		}
	}
}

func (a *acc) result(fn string) any {
	switch fn {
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
	return a.val
}

type partial struct {
	rows             [][]any
	groups           map[string]*groupAcc
	order            []string
	scanned, skipped int
}

func keyOf(vals []any) string {
	var sb strings.Builder
	for _, v := range vals {
		switch x := v.(type) {
		case nil:
			sb.WriteString("n|")
		case int64:
			fmt.Fprintf(&sb, "i%d|", x)
		case float64:
			fmt.Fprintf(&sb, "f%v|", x)
		case string:
			fmt.Fprintf(&sb, "s%d:%s|", len(x), x)
		case bool:
			fmt.Fprintf(&sb, "b%v|", x)
		}
	}
	return sb.String()
}

func (p *plan) evalGroup(g *rowGroup, part *partial) {
	for i := range p.where {
		if !g.Chunks[p.where[i].col].canMatch(&p.where[i]) {
			part.skipped++
			return
		}
	}
	part.scanned++
	var sel []int32
	for i := range p.where {
		sel = g.Chunks[p.where[i].col].filter(&p.where[i], sel)
		if len(sel) == 0 {
			return
		}
	}
	n := len(sel)
	if sel == nil {
		n = g.N
	}
	row := func(k int) int {
		if sel == nil {
			return k
		}
		return int(sel[k])
	}
	aggregated := len(p.aggs) > 0 || len(p.groupBy) > 0
	if !aggregated {
		// Projection: decode only the output columns.
		type dec struct {
			c    *chunk
			ints []int64
			ids  []uint64
		}
		decs := make([]dec, len(p.out))
		for i, o := range p.out {
			c := g.Chunks[o.col]
			decs[i].c = c
			switch c.Type {
			case Int:
				decs[i].ints = c.ints(nil)
			case Text, Bool:
				decs[i].ids = c.ids(nil)
			}
		}
		limit := n
		if p.limit >= 0 && len(p.order) == 0 && p.limit+p.offset < limit {
			limit = p.limit + p.offset
		}
		for k := 0; k < limit; k++ {
			r := row(k)
			out := make([]any, len(p.out))
			for i, d := range decs {
				out[i] = d.c.value(r, d.ints, d.ids)
			}
			part.rows = append(part.rows, out)
		}
		return
	}
	// Group keys and aggregate inputs, decoded once per group.
	type col struct {
		c    *chunk
		ints []int64
		ids  []uint64
	}
	load := func(ci int) col {
		c := g.Chunks[ci]
		d := col{c: c}
		switch c.Type {
		case Int:
			d.ints = c.ints(nil)
		case Text, Bool:
			d.ids = c.ids(nil)
		}
		return d
	}
	keys := make([]col, len(p.groupBy))
	for i, ci := range p.groupBy {
		keys[i] = load(ci)
	}
	ins := make([]col, len(p.aggs))
	for i, a := range p.aggs {
		if a.col >= 0 {
			ins[i] = load(a.col)
		}
	}
	if part.groups == nil {
		part.groups = map[string]*groupAcc{}
	}
	slots := map[string]*groupAcc{}
	// Fast path: one dictionary-encoded key indexes a slice instead of hashing.
	var dictSlots []*groupAcc
	if len(keys) == 1 && keys[0].c.Type == Text {
		dictSlots = make([]*groupAcc, len(keys[0].c.Dict)+1)
	}
	kv := make([]any, len(keys))
	for k := 0; k < n; k++ {
		r := row(k)
		var ga *groupAcc
		if dictSlots != nil {
			s := len(dictSlots) - 1
			if !keys[0].c.isNull(r) {
				s = int(keys[0].ids[r])
			}
			if ga = dictSlots[s]; ga == nil {
				ga = &groupAcc{key: []any{keys[0].c.value(r, nil, keys[0].ids)}, accs: make([]acc, len(p.aggs))}
				dictSlots[s] = ga
			}
		} else {
			for i := range keys {
				kv[i] = keys[i].c.value(r, keys[i].ints, keys[i].ids)
			}
			key := keyOf(kv)
			if ga = slots[key]; ga == nil {
				ga = &groupAcc{key: append([]any(nil), kv...), accs: make([]acc, len(p.aggs))}
				slots[key] = ga
			}
		}
		for i, a := range p.aggs {
			var v any = int64(1)
			if a.col >= 0 {
				v = ins[i].c.value(r, ins[i].ints, ins[i].ids)
			}
			ga.accs[i].add(v, a.fn)
		}
	}
	emit := func(ga *groupAcc) {
		key := keyOf(ga.key)
		if ex := part.groups[key]; ex != nil {
			for i := range ga.accs {
				ex.accs[i].merge(&ga.accs[i], p.aggs[i].fn)
			}
			return
		}
		part.groups[key] = ga
		part.order = append(part.order, key)
	}
	for _, ga := range dictSlots {
		if ga != nil {
			emit(ga)
		}
	}
	for _, ga := range slots {
		emit(ga)
	}
}

// Result of a query.
type Result struct {
	Columns []string
	Rows    [][]any
	// GroupsScanned and GroupsSkipped show how many row groups the zone maps pruned.
	GroupsScanned, GroupsSkipped int
}

func (t *Table) run(p *plan) (*Result, error) {
	t.mu.RLock()
	groups := append([]*rowGroup(nil), t.groups...)
	if len(t.buf) > 0 {
		groups = append(groups, buildGroup(t.cols, t.buf))
	}
	t.mu.RUnlock()

	parts := make([]partial, len(groups))
	var wg sync.WaitGroup
	sem := make(chan struct{}, runtime.GOMAXPROCS(0))
	for i, g := range groups {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, g *rowGroup) {
			defer func() { <-sem; wg.Done() }()
			p.evalGroup(g, &parts[i])
		}(i, g)
	}
	wg.Wait()
	res := &Result{}
	for _, o := range p.out {
		res.Columns = append(res.Columns, o.name)
	}
	for i := range parts {
		res.GroupsScanned += parts[i].scanned
		res.GroupsSkipped += parts[i].skipped
	}
	if len(p.aggs) == 0 && len(p.groupBy) == 0 {
		for i := range parts {
			res.Rows = append(res.Rows, parts[i].rows...)
		}
	} else {
		merged := map[string]*groupAcc{}
		var order []string
		for i := range parts {
			for _, k := range parts[i].order {
				ga := parts[i].groups[k]
				if ex := merged[k]; ex != nil {
					for j := range ga.accs {
						ex.accs[j].merge(&ga.accs[j], p.aggs[j].fn)
					}
				} else {
					merged[k] = ga
					order = append(order, k)
				}
			}
		}
		if len(merged) == 0 && len(p.groupBy) == 0 {
			ga := &groupAcc{accs: make([]acc, len(p.aggs))} // an aggregate over nothing is one row
			merged[""] = ga
			order = []string{""}
		}
		for _, k := range order {
			ga := merged[k]
			row := make([]any, len(p.out))
			for i, o := range p.out {
				if o.agg >= 0 {
					row[i] = ga.accs[o.agg].result(p.aggs[o.agg].fn)
				} else {
					for gi, gc := range p.groupBy {
						if gc == o.col {
							row[i] = ga.key[gi]
						}
					}
				}
			}
			res.Rows = append(res.Rows, row)
		}
	}
	if len(p.order) > 0 {
		sort.SliceStable(res.Rows, func(a, b int) bool {
			for _, o := range p.order {
				c := cmpAny(res.Rows[a][o.out], res.Rows[b][o.out])
				if c == 0 {
					continue
				}
				if o.desc {
					return c > 0
				}
				return c < 0
			}
			return false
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
