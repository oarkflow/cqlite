package cqlite

import (
	"errors"
	"math"
	"sort"
	"sync/atomic"

	"github.com/oarkflow/cqlite/internal/catalog"
	isql "github.com/oarkflow/cqlite/internal/sql"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
)

// Tuple join pipeline.
//
// The general join path builds one map[string]any per joined row, in the order
// the tables are written. For the common analytic shape — inner joins on plain
// column equalities, a WHERE made only of per-table conditions, and either an
// aggregate or a DISTINCT list of plain columns — none of that is needed. This
// pipeline walks the joined rows as a tuple of row versions (one per table),
// starting from the table with the fewest candidate rows and reaching each
// further table through an index probe (or a hash built once), reads the
// columns it needs straight from the rows' positional values, and folds the
// result into the streaming aggregate. It allocates per group and per distinct
// key, not per joined row.
//
// It declines (and the general path runs) for anything it cannot reproduce
// exactly: outer joins, USING/NATURAL, non-equality ON terms, a WHERE term that
// is not a per-table condition or a column <> column, subqueries, CTEs, views,
// virtual tables, expression arguments to aggregates, non-binary collations, or
// key values it cannot hash safely.

// joinPipelineHits counts statements the pipeline answered (tests check it ran).
var joinPipelineHits atomic.Int64

var errPipeFallback = errors.New("join pipeline: use the general path")

type pipeCol struct {
	leaf int
	idx  int
	name string
}

type pipeEdge struct {
	a, b pipeCol
}

type pipeLeaf struct {
	joinLeaf
	data         *tableData
	keep         func(rowVersion) bool
	positions    []int
	hasPositions bool
	est          int
	refName      string
}

type pipeStep struct {
	leaf  int
	edge  pipeEdge // edge.a is on an already bound leaf, edge.b on this leaf
	extra []pipeEdge
	neq   []pipeEdge // <> conditions whose tables are all bound at this step
	probe bool
	ints  map[int64][]int
	flts  map[float64][]int
	strs  map[string][]int
	built bool
}

type joinPipe struct {
	s      *persistedState
	st     *ast.SelectStmt
	leaves []pipeLeaf
	edges  []pipeEdge
	neqs   []pipeEdge
	onCond []ast.Expr // ON terms that must turn into per-table filters
	steps  []pipeStep
	driver int
	tuple  []rowVersion

	exprs  []ast.Expr
	cols   []string
	agg    *aggState
	groups []pipeCol
	args   []pipeCol // per aggregate call; leaf -1 for COUNT(*)
	outs   []pipeCol // plain projection
	// Computed projection (scalar expressions over columns): evaluated
	// against one reused row map.
	computed bool
	scratch  map[string]any
	eb       binder
	distinct []map[string]struct{} // per aggregate call: seen (group, value)
	keybuf   []byte
	seen     map[string]struct{}
	flat     []any // plain projection output, row-major
	vals     []any
}

func cellOf(l *pipeLeaf, r rowVersion, c pipeCol) any {
	if c.idx >= 0 && c.idx < len(r.Pos) {
		return r.Pos[c.idx]
	}
	return r.value(l.table, c.name)
}

// pipeKey normalises a join key. Integral floats join with integers, as in SQL
// equality; kinds this does not cover make the pipeline decline.
func pipeKey(v any) (i int64, f float64, s string, class byte, ok bool) {
	switch x := v.(type) {
	case int64:
		return x, 0, "", 'i', true
	case int:
		return int64(x), 0, "", 'i', true
	case float64:
		if x == math.Trunc(x) && math.Abs(x) < 9e18 {
			return int64(x), 0, "", 'i', true
		}
		return 0, x, "", 'f', true
	case string:
		return 0, 0, x, 's', true
	}
	return 0, 0, "", 0, false
}

func pipeEqual(a, b any) (bool, error) {
	ai, af, as, ac, aok := pipeKey(a)
	bi, bf, bs, bc, bok := pipeKey(b)
	if !aok || !bok {
		return false, errPipeFallback
	}
	if ac != bc {
		return false, nil
	}
	switch ac {
	case 'i':
		return ai == bi, nil
	case 'f':
		return af == bf, nil
	}
	return as == bs, nil
}

// execJoinPipeline runs the statement through the tuple pipeline. ok is false
// when the statement is not eligible (or a value defeated it midway); nothing
// has been returned or changed then.
func execJoinPipeline(s *persistedState, st *ast.SelectStmt, args []any) (rows *Rows, ok bool, err error) {
	if streamingDisabled || hashJoinsDisabled {
		return nil, false, nil
	}
	if st.SetOp != nil || st.With != nil || len(st.DistinctOn) > 0 || len(st.Windows) > 0 || st.Lock != nil ||
		len(st.From) != 1 || len(s.outerRows) != 0 || s.compositeRead {
		return nil, false, nil
	}
	jt, isJoin := st.From[0].(*ast.JoinTable)
	if !isJoin {
		return nil, false, nil
	}
	p := &joinPipe{s: s, st: st}
	var leaves []joinLeaf
	opaque := false
	collectLeaves(st.From, &leaves, s, &opaque)
	if opaque || len(leaves) < 2 || len(leaves) > 8 {
		return nil, false, nil
	}
	seenAlias := map[string]bool{}
	for _, lf := range leaves {
		if seenAlias[lf.alias] {
			return nil, false, nil
		}
		seenAlias[lf.alias] = true
		data := s.Tables[catalog.Normalize(lf.table.Name)]
		if data == nil || data.runtimeDeferred() {
			return nil, false, nil
		}
		p.leaves = append(p.leaves, pipeLeaf{joinLeaf: lf, data: data, refName: qname(lf.ref.Name)})
	}
	if !p.collectEdges(jt) {
		return nil, false, nil
	}
	tables := make([]*catalog.Table, len(p.leaves))
	for i, l := range p.leaves {
		tables[i] = l.table
	}
	cols, exprs, serr := selectList(tables, st.Columns)
	if serr != nil {
		return nil, false, nil
	}
	p.cols, p.exprs = cols, exprs
	aggregated := len(st.GroupBy) > 0 || hasAggregate(exprs)
	if !p.compileOutputs(aggregated, args) {
		return nil, false, nil
	}

	prevCols := s.leafColumns
	s.leafColumns = selectedLeafColumns(s, st)
	defer func() { s.leafColumns = prevCols }()
	computeLeafFilters(s, st.From, p.filterExpr(), args, p.onCond...)
	defer func() { s.leafKeep = nil }()
	if !s.leafCovered {
		return nil, false, nil
	}
	for i := range p.leaves {
		l := &p.leaves[i]
		l.est = l.data.Rows.Len()
		if f := s.leafKeep[l.ref]; f != nil {
			l.keep, l.positions, l.hasPositions = f.keep, f.positions, f.hasPositions
			if f.hasPositions {
				l.est = len(f.positions)
			} else if f.keep != nil {
				l.est = l.est/2 + 1
			}
		}
	}
	if !p.plan() {
		return nil, false, nil
	}

	prevTables := s.currentTables
	s.currentTables = tables
	defer func() { s.currentTables = prevTables }()
	out, flat, outCols, rerr := p.run(args)
	if errors.Is(rerr, errPipeFallback) {
		return nil, false, nil
	}
	if rerr != nil {
		return nil, true, rerr
	}
	joinPipelineHits.Add(1)
	if flat != nil || p.agg == nil {
		// Plain projection: DISTINCT already applied in emitRow, no
		// ORDER BY (compileOutputs declined it); only LIMIT remains.
		flat, ferr := applyFlatLimit(flat, len(outCols), st.Limit, args, st)
		if ferr != nil {
			return nil, true, ferr
		}
		return isql.NewFlatRows(outCols, flat), true, nil
	}
	res, ferr := finishAggregated(s, st, tables, outCols, out, args)
	return res, true, ferr
}

// leafIndex resolves a column reference to one leaf, or reports false.
func (p *joinPipe) resolveCol(e ast.Expr) (pipeCol, bool) {
	var qual, col string
	switch x := e.(type) {
	case *ast.Ident:
		col = catalog.Normalize(x.Unquoted)
	case *ast.QualifiedIdent:
		if len(x.Parts) != 2 {
			return pipeCol{}, false
		}
		qual, col = catalog.Normalize(x.Parts[0].Unquoted), catalog.Normalize(x.Parts[1].Unquoted)
	default:
		return pipeCol{}, false
	}
	if col == "rowid" || col == "_rowid_" || col == "oid" {
		return pipeCol{}, false
	}
	found := pipeCol{leaf: -1}
	for i, l := range p.leaves {
		if qual != "" && l.alias != qual {
			continue
		}
		_, idx, ok := l.table.Column(col)
		if !ok {
			continue
		}
		if found.leaf >= 0 {
			return pipeCol{}, false // ambiguous
		}
		found = pipeCol{leaf: i, idx: idx, name: col}
	}
	return found, found.leaf >= 0
}

// collectEdges reads the join tree: inner joins whose ON is a conjunction of
// column equalities between two different tables of identical type.
func (p *joinPipe) collectEdges(ref ast.TableRef) bool {
	switch r := ref.(type) {
	case *ast.SimpleTable:
		return true
	case *ast.JoinTable:
		if r.Kind != ast.InnerJoin || r.Natural || len(r.Using) > 0 || r.On == nil {
			return false
		}
		if !p.collectEdges(r.Left) || !p.collectEdges(r.Right) {
			return false
		}
		for _, c := range splitConjuncts(r.On) {
			if e, op, ok := p.columnPair(c); ok {
				if op == lexer.EQ {
					p.edges = append(p.edges, e)
				} else {
					p.neqs = append(p.neqs, e)
				}
				continue
			}
			// Anything else must become a per-table filter, or the
			// pipeline declines (s.leafCovered).
			p.onCond = append(p.onCond, c)
		}
		return true
	}
	return false
}

// columnPair recognises "a.x = b.y" and "a.x <> b.y" between two different
// tables whose columns have the same hashable type and BINARY collation.
func (p *joinPipe) columnPair(c ast.Expr) (pipeEdge, lexer.TokenType, bool) {
	x, ok := c.(*ast.BinaryExpr)
	if !ok || (x.Op != lexer.EQ && x.Op != lexer.NEQ) {
		return pipeEdge{}, 0, false
	}
	a, aok := p.resolveCol(x.Left)
	b, bok := p.resolveCol(x.Right)
	if !aok || !bok || a.leaf == b.leaf {
		return pipeEdge{}, 0, false
	}
	ta, tb := p.leaves[a.leaf].table, p.leaves[b.leaf].table
	ca, _, _ := ta.Column(a.name)
	cb, _, _ := tb.Column(b.name)
	if ca.Type != cb.Type || columnCollation(ta, a.name) != "BINARY" || columnCollation(tb, b.name) != "BINARY" {
		return pipeEdge{}, 0, false
	}
	switch ca.Type {
	case catalog.Integer, catalog.Text, catalog.Real, catalog.Numeric:
	default:
		return pipeEdge{}, 0, false
	}
	return pipeEdge{a: a, b: b}, x.Op, true
}

// filterExpr is the WHERE terms that must become per-table filters: all but the
// column <> column ones, which are checked on the tuple.
func (p *joinPipe) filterExpr() ast.Expr {
	if p.st.Where == nil {
		return nil
	}
	moved := false
	var rest []ast.Expr
	for _, c := range splitConjuncts(p.st.Where) {
		if e, op, ok := p.columnPair(c); ok && op == lexer.NEQ {
			p.neqs = append(p.neqs, e)
			moved = true
			continue
		}
		rest = append(rest, c)
	}
	if !moved {
		return p.st.Where
	}
	var out ast.Expr
	for _, t := range rest {
		if out == nil {
			out = t
		} else {
			out = &ast.BinaryExpr{Left: out, Op: lexer.AND, Right: t}
		}
	}
	return out
}

// computable reports whether e is a scalar expression the pipeline can
// evaluate per tuple: columns that resolve to one table, constants, operators
// and a few pure functions.
func (p *joinPipe) computable(e ast.Expr) bool {
	switch x := e.(type) {
	case *ast.Ident, *ast.QualifiedIdent:
		_, ok := p.resolveCol(x)
		return ok
	case *ast.NullLit, *ast.Param:
		return true
	case *ast.BinaryExpr:
		return p.computable(x.Left) && p.computable(x.Right)
	case *ast.UnaryExpr:
		return p.computable(x.Expr)
	case *ast.FuncCall:
		if x.Name == nil || x.Distinct || x.Star || x.Filter != nil || x.Over != nil {
			return false
		}
		switch funcCallName(x) {
		case "json_extract", "upper", "lower", "length", "coalesce", "ifnull", "abs", "substr", "round", "typeof":
		default:
			return false
		}
		for _, a := range x.Args {
			if !p.computable(a) {
				return false
			}
		}
		return true
	}
	return isConstantExpr(e)
}

// compileOutputs resolves the select list, GROUP BY and aggregate arguments to
// columns. It reports false when any of them is more than a plain column.
func (p *joinPipe) compileOutputs(aggregated bool, args []any) bool {
	st := p.st
	if _, win, err := collectWindowCalls(st, p.exprs); err != nil || len(win) > 0 {
		return false
	}
	if !aggregated {
		if len(st.OrderBy) > 0 || st.Having != nil {
			return false
		}
		for _, e := range p.exprs {
			c, ok := p.resolveCol(e)
			if !ok {
				p.computed = true
				break
			}
			p.outs = append(p.outs, c)
		}
		if p.computed {
			for _, e := range p.exprs {
				if !p.computable(e) {
					return false
				}
			}
			p.outs, p.scratch, p.eb = nil, map[string]any{}, binder{args: args}
		}
		p.seen = map[string]struct{}{}
		return true
	}
	for _, sc := range st.Columns {
		if sc.Alias != nil {
			alias := catalog.Normalize(sc.Alias.Unquoted)
			for _, g := range st.GroupBy {
				if id, ok := g.(*ast.Ident); ok && catalog.Normalize(id.Unquoted) == alias {
					return false // GROUP BY alias: leave to the general path
				}
			}
		}
	}
	for _, g := range st.GroupBy {
		c, ok := p.resolveCol(g)
		if !ok || columnCollation(p.leaves[c.leaf].table, c.name) != "BINARY" {
			return false
		}
		p.groups = append(p.groups, c)
	}
	agg := newAggState(p.s, st, p.cols, p.exprs, nil, args)
	if agg == nil {
		agg = p.distinctCountState(args)
	}
	if agg == nil {
		return false
	}
	for _, call := range agg.calls {
		if call.Star {
			p.args = append(p.args, pipeCol{leaf: -1})
			continue
		}
		c, ok := p.resolveCol(call.Args[0])
		if !ok {
			return false
		}
		p.args = append(p.args, c)
	}
	p.agg = agg
	return true
}

// distinctCountState accepts count(DISTINCT integer column), which the general
// streaming aggregate declines; the pipeline tracks the seen values itself.
func (p *joinPipe) distinctCountState(args []any) *aggState {
	if p.st.Having != nil || len(p.st.OrderBy) > 0 {
		return nil
	}
	var calls []*ast.FuncCall
	var restore []*ast.FuncCall
	for _, e := range p.exprs {
		for _, c := range collectAggregateCalls(e) {
			if c.Distinct {
				if funcCallName(c) != "count" || c.Filter != nil || len(c.OrderBy) > 0 || len(c.Args) != 1 {
					return nil
				}
				col, ok := p.resolveCol(c.Args[0])
				if !ok {
					return nil
				}
				if info, _, _ := p.leaves[col.leaf].table.Column(col.name); info.Type != catalog.Integer {
					return nil
				}
				restore = append(restore, c)
			}
			calls = append(calls, c)
		}
	}
	if len(restore) == 0 {
		return nil
	}
	// Check every call is otherwise streamable, on copies so the shared AST
	// is never written.
	for _, c := range calls {
		plain := *c
		plain.Distinct = false
		if !streamableCall(&plain) {
			return nil
		}
	}
	a := &aggState{s: p.s, st: p.st, cols: p.cols, exprs: p.exprs, args: args,
		index: make(map[*ast.FuncCall]int, len(calls)), groups: map[string]*streamGroup{},
		wb: new(binder), gb: new(binder), fb: new(binder)}
	p.distinct = nil
	for _, c := range calls {
		if _, dup := a.index[c]; dup {
			continue
		}
		a.index[c] = len(a.calls)
		a.calls = append(a.calls, c)
		var seen map[string]struct{}
		if c.Distinct {
			seen = map[string]struct{}{}
		}
		p.distinct = append(p.distinct, seen)
	}
	return a
}

func (p *joinPipe) indexable(leaf int, c pipeCol) bool {
	l := &p.leaves[leaf]
	return isPrimaryKeyColumn(l.table, c.name) || usableIndexForColumn(p.s, l.table.Name, c.name) != "" ||
		compositeLeadingIndex(p.s, l.table.Name, c.name) != ""
}

// plan picks the driving table (fewest candidate rows) and the order in which
// the others are reached, preferring index probes. It reports false when some
// table is not connected to the rest.
func (p *joinPipe) plan() bool {
	n := len(p.leaves)
	p.driver = 0
	for i := 1; i < n; i++ {
		if p.leaves[i].est < p.leaves[p.driver].est {
			p.driver = i
		}
	}
	bound := make([]bool, n)
	bound[p.driver] = true
	used := make([]bool, len(p.edges))
	for len(p.steps) < n-1 {
		best, bestEdge, bestProbe := -1, -1, false
		for j := 0; j < n; j++ {
			if bound[j] {
				continue
			}
			edgeIdx, probe := -1, false
			for ei, e := range p.edges {
				var far pipeCol
				switch {
				case e.a.leaf == j && bound[e.b.leaf]:
					far = e.a
				case e.b.leaf == j && bound[e.a.leaf]:
					far = e.b
				default:
					continue
				}
				if edgeIdx < 0 || (!probe && p.indexable(j, far)) {
					edgeIdx, probe = ei, p.indexable(j, far)
				}
			}
			if edgeIdx < 0 {
				continue
			}
			better := best < 0 || (probe && !bestProbe) ||
				(probe == bestProbe && p.leaves[j].est < p.leaves[best].est)
			if better {
				best, bestEdge, bestProbe = j, edgeIdx, probe
			}
		}
		if best < 0 {
			return false
		}
		e := p.edges[bestEdge]
		if e.b.leaf != best { // orient: a bound, b the new leaf
			e.a, e.b = e.b, e.a
		}
		step := pipeStep{leaf: best, edge: e, probe: bestProbe}
		used[bestEdge] = true
		bound[best] = true
		for _, q := range p.neqs {
			if (q.a.leaf == best && bound[q.b.leaf]) || (q.b.leaf == best && bound[q.a.leaf]) {
				step.neq = append(step.neq, q)
			}
		}
		for ei, o := range p.edges {
			if used[ei] {
				continue
			}
			if (o.a.leaf == best && bound[o.b.leaf]) || (o.b.leaf == best && bound[o.a.leaf]) {
				step.extra = append(step.extra, o)
				used[ei] = true
			}
		}
		p.steps = append(p.steps, step)
	}
	return true
}

// each calls fn for the live rows of leaf that pass its filter, with the row's
// position in the table.
func (p *joinPipe) each(l *pipeLeaf, fn func(pos int, row rowVersion) bool) {
	if l.hasPositions {
		n := l.data.Rows.Len()
		for _, pos := range l.positions {
			if pos < 0 || pos >= n {
				continue
			}
			row := l.data.Rows.At(pos)
			if row.Deleted != 0 || (l.keep != nil && !l.keep(row)) {
				continue
			}
			if !fn(pos, row) {
				return
			}
		}
		return
	}
	for pos, row := range l.data.Rows.All() {
		if row.Deleted != 0 || (l.keep != nil && !l.keep(row)) {
			continue
		}
		if !fn(pos, row) {
			return
		}
	}
}

func (st *pipeStep) memo(v any) (m []int, found bool, err error) {
	i, f, s, class, ok := pipeKey(v)
	if !ok {
		return nil, false, errPipeFallback
	}
	switch class {
	case 'i':
		m, found = st.ints[i]
	case 'f':
		m, found = st.flts[f]
	default:
		m, found = st.strs[s]
	}
	return m, found, nil
}

func (st *pipeStep) store(v any, pos []int) {
	i, f, s, class, _ := pipeKey(v)
	switch class {
	case 'i':
		if st.ints == nil {
			st.ints = map[int64][]int{}
		}
		st.ints[i] = pos
	case 'f':
		if st.flts == nil {
			st.flts = map[float64][]int{}
		}
		st.flts[f] = pos
	default:
		if st.strs == nil {
			st.strs = map[string][]int{}
		}
		st.strs[s] = pos
	}
}

func (st *pipeStep) add(v any, pos int) {
	i, f, s, class, _ := pipeKey(v)
	switch class {
	case 'i':
		if st.ints == nil {
			st.ints = map[int64][]int{}
		}
		st.ints[i] = append(st.ints[i], pos)
	case 'f':
		if st.flts == nil {
			st.flts = map[float64][]int{}
		}
		st.flts[f] = append(st.flts[f], pos)
	default:
		if st.strs == nil {
			st.strs = map[string][]int{}
		}
		st.strs[s] = append(st.strs[s], pos)
	}
}

// lookup returns the positions of the step's rows whose join column equals v.
func (p *joinPipe) lookup(st *pipeStep, v any) ([]int, error) {
	if v == nil {
		return nil, nil
	}
	l := &p.leaves[st.leaf]
	if !st.probe {
		if !st.built {
			st.built = true
			var bad bool
			p.each(l, func(pos int, row rowVersion) bool {
				kv := cellOf(l, row, st.edge.b)
				if kv == nil {
					return true
				}
				if _, _, _, _, ok := pipeKey(kv); !ok {
					bad = true
					return false
				}
				st.add(kv, pos)
				return true
			})
			if bad {
				return nil, errPipeFallback
			}
		}
		m, _, err := st.memo(v)
		return m, err
	}
	m, found, err := st.memo(v)
	if err != nil || found {
		return m, err
	}
	// Probe the index directly: equalityPositions allocated a []any{v}
	// wrapper and a positions slice that was then filtered into a second
	// slice, per distinct join key.
	col := st.edge.b.name
	var kept []int
	keepPos := func(ps int) {
		if ps < 0 || ps >= l.data.Rows.Len() {
			return
		}
		row := l.data.Rows.At(ps)
		if row.Deleted != 0 || (l.keep != nil && !l.keep(row)) {
			return
		}
		kept = append(kept, ps)
	}
	if isPrimaryKeyColumn(l.table, col) {
		if id, ok := asInt(coerceForColumn(l.table, col, v)); ok {
			if pos, ok := l.data.lookupRowID(id); ok {
				keepPos(pos)
			}
		}
	} else if idx := usableIndexForColumn(p.s, l.table.Name, col); idx != "" {
		l.data.eachEqual(l.table, col, idx, coerceForColumn(l.table, col, v), func(ps int) bool {
			keepPos(ps)
			return true
		})
	} else if cidx := compositeLeadingIndex(p.s, l.table.Name, col); cidx != "" {
		if cv := coerceForColumn(l.table, col, v); cv != nil {
			l.data.eachEqualLeading(l.table, col, cidx, cv, func(ps int) bool {
				keepPos(ps)
				return true
			})
		}
	} else {
		return nil, errPipeFallback
	}
	if len(kept) > 1 {
		// Same order equalityPositions gave: sorted, de-duplicated.
		sort.Ints(kept)
		w := 1
		for _, ps := range kept[1:] {
			if ps != kept[w-1] {
				kept[w] = ps
				w++
			}
		}
		kept = kept[:w]
	}
	st.store(v, kept)
	return kept, nil
}

func (p *joinPipe) edgeHolds(e pipeEdge) (bool, error) {
	a := cellOf(&p.leaves[e.a.leaf], p.tuple[e.a.leaf], e.a)
	b := cellOf(&p.leaves[e.b.leaf], p.tuple[e.b.leaf], e.b)
	if a == nil || b == nil {
		return false, nil
	}
	return pipeEqual(a, b)
}

func (p *joinPipe) walk(i int, emit func() error) error {
	if i == len(p.steps) {
		return emit()
	}
	st := &p.steps[i]
	v := cellOf(&p.leaves[st.edge.a.leaf], p.tuple[st.edge.a.leaf], st.edge.a)
	pos, err := p.lookup(st, v)
	if err != nil {
		return err
	}
	l := &p.leaves[st.leaf]
	for _, ps := range pos {
		p.tuple[st.leaf] = l.data.Rows.At(ps)
		ok := true
		for _, e := range st.extra {
			h, err := p.edgeHolds(e)
			if err != nil {
				return err
			}
			if !h {
				ok = false
				break
			}
		}
		for _, e := range st.neq {
			if !ok {
				break
			}
			a := cellOf(&p.leaves[e.a.leaf], p.tuple[e.a.leaf], e.a)
			b := cellOf(&p.leaves[e.b.leaf], p.tuple[e.b.leaf], e.b)
			if a == nil || b == nil {
				ok = false
				break
			}
			eq, err := pipeEqual(a, b)
			if err != nil {
				return err
			}
			ok = !eq
		}
		if !ok {
			continue
		}
		if err := p.walk(i+1, emit); err != nil {
			return err
		}
	}
	return nil
}

// firstRow builds the map the group's bare columns and wrapper expressions
// read, once per group.
func (p *joinPipe) firstRow() map[string]any {
	vals := map[string]any{}
	for i := range p.leaves {
		l := &p.leaves[i]
		fillRowContext(vals, l.refName, l.ref, l.table, p.tuple[i], p.s.leafColumns[l.ref])
	}
	return vals
}

func (p *joinPipe) emitAgg() error {
	a := p.agg
	p.keybuf = p.keybuf[:0]
	if len(p.groups) == 0 {
		p.keybuf = append(p.keybuf, '*')
	}
	for _, g := range p.groups {
		p.keybuf = appendGroupKey(p.keybuf, cellOf(&p.leaves[g.leaf], p.tuple[g.leaf], g))
	}
	g := a.groups[string(p.keybuf)]
	if g == nil {
		g = &streamGroup{first: rowContext{Values: p.firstRow()}, accs: a.allocAccs()}
		a.groups[string(p.keybuf)] = g
		a.order = append(a.order, g)
	}
	for i, c := range a.calls {
		ac := p.args[i]
		name := funcCallName(c)
		if ac.leaf < 0 {
			g.accs[i].n++
			continue
		}
		v := cellOf(&p.leaves[ac.leaf], p.tuple[ac.leaf], ac)
		if p.distinct != nil && p.distinct[i] != nil {
			if v == nil {
				continue
			}
			// keybuf holds the group key; extend it with the value.
			n := len(p.keybuf)
			p.keybuf = appendGroupKey(p.keybuf, v)
			if _, dup := p.distinct[i][string(p.keybuf)]; !dup {
				p.distinct[i][string(p.keybuf)] = struct{}{}
				g.accs[i].n++
			}
			p.keybuf = p.keybuf[:n]
			continue
		}
		if err := foldValue(&g.accs[i], name, v, "BINARY"); err != nil {
			return err
		}
	}
	return nil
}

// emitComputed is emitRow for scalar expression outputs.
func (p *joinPipe) emitComputed() error {
	for i := range p.leaves {
		l := &p.leaves[i]
		fillRowContext(p.scratch, l.refName, l.ref, l.table, p.tuple[i], p.s.leafColumns[l.ref])
	}
	start := len(p.flat)
	for _, e := range p.exprs {
		v, err := evalExpr(e, p.scratch, &p.eb)
		if err != nil {
			return err
		}
		p.flat = append(p.flat, v)
	}
	if p.st.Distinct {
		p.keybuf = p.keybuf[:0]
		for _, v := range p.flat[start:] {
			p.keybuf = appendGroupKey(p.keybuf, v)
		}
		if _, dup := p.seen[string(p.keybuf)]; dup {
			p.flat = p.flat[:start]
		} else {
			p.seen[string(p.keybuf)] = struct{}{}
		}
	}
	return nil
}

func (p *joinPipe) emitRow() error {
	if p.st.Distinct {
		p.keybuf = p.keybuf[:0]
		for _, c := range p.outs {
			p.keybuf = appendGroupKey(p.keybuf, cellOf(&p.leaves[c.leaf], p.tuple[c.leaf], c))
		}
		if _, dup := p.seen[string(p.keybuf)]; dup {
			return nil
		}
		p.seen[string(p.keybuf)] = struct{}{}
	}
	for _, c := range p.outs {
		p.flat = append(p.flat, cellOf(&p.leaves[c.leaf], p.tuple[c.leaf], c))
	}
	return nil
}

func (p *joinPipe) run(args []any) (out [][]any, flat []any, cols []string, err error) {
	p.tuple = make([]rowVersion, len(p.leaves))
	emit := p.emitRow
	if p.computed {
		emit = p.emitComputed
	}
	if p.agg != nil {
		emit = p.emitAgg
	}
	var werr error
	d := &p.leaves[p.driver]
	p.each(d, func(_ int, row rowVersion) bool {
		p.tuple[p.driver] = row
		if werr = p.walk(0, emit); werr != nil {
			return false
		}
		return true
	})
	if werr != nil {
		return nil, nil, nil, werr
	}
	if p.agg == nil {
		return nil, p.flat, p.cols, nil
	}
	out, cols, _, err = p.agg.finish()
	return out, nil, cols, err
}
