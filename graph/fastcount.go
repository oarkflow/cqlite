package graph

import (
	"context"
	"math"
	"slices"
	"strconv"
	"strings"

	cqlite "github.com/oarkflow/cqlite"
)

// Fast path for count/filter MATCH shapes.
//
// The general path compiles
//
//	MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > 70 RETURN count(*)
//
// to a three-way SQL join (edges, start nodes, a derived table of filtered
// end nodes). The SQL engine builds a generic row context per joined edge
// row, so the query allocated ~27 times per edge even though the answer is
// one integer.
//
// For the narrow shape below the same answer is computed in Go from two
// plain single-table scans, which the engine serves from its fast
// single-table path (one flat []any per scan, no per-row contexts):
//
//   - one pattern: a single node, or two nodes joined by one directed,
//     fixed-length relationship (no path variable, no undirected hop);
//   - node labels and pattern property equalities, relationship types and
//     pattern property equalities;
//   - WHERE as a conjunction of property comparisons (=, <>, <, <=, >, >=,
//     IS [NOT] NULL, exists(prop)) against a literal or scalar parameter,
//     on either endpoint or the relationship;
//   - RETURN of count(*)/count(var)/count(DISTINCT var) items only, with
//     no DISTINCT, ORDER BY, SKIP or LIMIT.
//
// Property values are read by a small JSON scanner that extracts only the
// compared keys as typed values (int64/float64/text/null, JSON true/false
// as 1/0), exactly as json_extract would return them, and comparisons use
// SQLite ordering (NULL never compares true; numeric < text). Anything the
// scanner or planner cannot prove equivalent — malformed or non-object
// props, an object/array value for a compared key, a duplicate compared
// key, non-integer endpoint ids, duplicate node ids on a matched side, a
// missing/list/blob/NaN parameter, a scan error — abandons the fast path
// and runs the general compiled SQL, so errors and semantics are the
// general ones. Compile still returns the general SQL for every query.
//
// The two scans are separate statements (as in ShortestPath's adjacency
// load), so a writer committing between them can make the count reflect
// the node set of one snapshot and the edge set of the next; a single
// statement would need a core snapshot-scan API (see the report).

type valKind uint8

const (
	vNull valKind = iota
	vInt
	vFloat
	vText
	vComplex // object/array: json_extract would return JSON text; fall back
)

// sqlVal is a typed property or right-hand-side value. For text read from
// props, s is the raw JSON string content and esc reports whether it
// contains backslash escapes (decoded lazily, only for text comparisons).
type sqlVal struct {
	kind valKind
	i    int64
	f    float64
	s    string
	esc  bool
}

func (v sqlVal) rank() int {
	if v.kind == vText {
		return 2
	}
	return 1 // numeric
}

// compareSQL orders two values as SQLite does. ok is false when either
// side is NULL (every comparison is then NULL, hence false in WHERE) or
// complex (the caller falls back before comparing those).
func compareSQL(a, b sqlVal) (int, bool) {
	if a.kind == vNull || b.kind == vNull || a.kind == vComplex || b.kind == vComplex {
		return 0, false
	}
	if ra, rb := a.rank(), b.rank(); ra != rb {
		if ra < rb {
			return -1, true
		}
		return 1, true
	}
	if a.kind == vText {
		as, aok := a.text()
		bs, bok := b.text()
		if !aok || !bok {
			return 0, false
		}
		return strings.Compare(as, bs), true
	}
	// Numeric.
	if a.kind == vInt && b.kind == vInt {
		switch {
		case a.i < b.i:
			return -1, true
		case a.i > b.i:
			return 1, true
		}
		return 0, true
	}
	if a.kind == vFloat && b.kind == vFloat {
		switch {
		case a.f < b.f:
			return -1, true
		case a.f > b.f:
			return 1, true
		}
		return 0, true
	}
	if a.kind == vInt {
		return cmpIntFloat(a.i, b.f), true
	}
	return -cmpIntFloat(b.i, a.f), true
}

func (v sqlVal) text() (string, bool) {
	if !v.esc {
		return v.s, true
	}
	return decodeJSONString(v.s)
}

// cmpIntFloat compares an int64 with a float64 exactly, as SQLite does
// (converting the int to float would equate distinct large integers).
func cmpIntFloat(i int64, f float64) int {
	if math.IsInf(f, 1) {
		return -1
	}
	if math.IsInf(f, -1) {
		return 1
	}
	// f is finite here (NaN parameters fall back; JSON numbers are finite
	// or overflow to ±Inf, handled above).
	if f >= 9223372036854775808.0 { // 2^63
		return -1
	}
	if f < -9223372036854775808.0 {
		return 1
	}
	fi := int64(f) // truncates toward zero
	switch {
	case i < fi:
		return -1
	case i > fi:
		return 1
	}
	// i equals the truncated f; the fractional part decides. For negative
	// f the truncation rounded up, so f < i when there is a fraction.
	frac := f - float64(fi)
	switch {
	case frac > 0:
		return -1
	case frac < 0:
		return 1
	}
	return 0
}

// ---- plan ----

type rhsSpec struct {
	param    string
	hasParam bool
	neg      bool
	lit      sqlVal
}

// resolve turns a literal/parameter into a typed value. ok is false for a
// missing parameter, a list, a blob, NaN, or any other type the general
// path should handle (including producing its exact error).
func (r rhsSpec) resolve(params map[string]any) (sqlVal, bool) {
	v := r.lit
	if r.hasParam {
		pv, present := params[r.param]
		if !present || isList(pv) {
			return v, false
		}
		var ok bool
		if v, ok = scalarVal(pv); !ok {
			return v, false
		}
	}
	if r.neg {
		switch v.kind {
		case vNull:
		case vInt:
			if v.i == math.MinInt64 {
				v = sqlVal{kind: vFloat, f: -float64(v.i)}
			} else {
				v.i = -v.i
			}
		case vFloat:
			v.f = -v.f
		default: // -'text' coerces in SQLite; let the general path do it
			return v, false
		}
	}
	return v, true
}

func scalarVal(pv any) (sqlVal, bool) {
	switch x := pv.(type) {
	case nil:
		return sqlVal{kind: vNull}, true
	case bool:
		if x {
			return sqlVal{kind: vInt, i: 1}, true
		}
		return sqlVal{kind: vInt}, true
	case int:
		return sqlVal{kind: vInt, i: int64(x)}, true
	case int8:
		return sqlVal{kind: vInt, i: int64(x)}, true
	case int16:
		return sqlVal{kind: vInt, i: int64(x)}, true
	case int32:
		return sqlVal{kind: vInt, i: int64(x)}, true
	case int64:
		return sqlVal{kind: vInt, i: x}, true
	case uint:
		return uintVal(uint64(x))
	case uint8:
		return sqlVal{kind: vInt, i: int64(x)}, true
	case uint16:
		return sqlVal{kind: vInt, i: int64(x)}, true
	case uint32:
		return sqlVal{kind: vInt, i: int64(x)}, true
	case uint64:
		return uintVal(x)
	case float32:
		return floatVal(float64(x))
	case float64:
		return floatVal(x)
	case string:
		return sqlVal{kind: vText, s: x}, true
	}
	return sqlVal{}, false
}

func uintVal(x uint64) (sqlVal, bool) {
	if x > math.MaxInt64 {
		return sqlVal{}, false
	}
	return sqlVal{kind: vInt, i: int64(x)}, true
}

func floatVal(f float64) (sqlVal, bool) {
	if math.IsNaN(f) {
		return sqlVal{}, false
	}
	return sqlVal{kind: vFloat, f: f}, true
}

type propCond struct {
	key    string
	keyIdx int // index into the node or edge key list
	op     string
	rhs    rhsSpec
}

type countItem struct {
	name     string
	which    int // 0 = total/star, 1 = a, 2 = b, 3 = edge
	distinct bool
}

type fastPlan struct {
	nodeOnly  bool
	dir       int // +1: a is src; -1: a is dst
	aLabel    string
	bLabel    string
	hasALabel bool
	hasBLabel bool
	types     []string

	nodeKeys []string
	edgeKeys []string
	aConds   []propCond
	bConds   []propCond
	eConds   []propCond

	items      []countItem
	distinctA  bool
	distinctB  bool
	nodeSQL    string
	edgeSQL    string
	needLabel  bool
	needProps  bool
	needEType  bool // more than one type: check in Go
	needEProps bool
}

// fastPlanFor returns the cached plan for query, building it on first use.
// A nil plan means the general path handles the query.
func (g *Graph) fastPlanFor(query string) *fastPlan {
	g.mu.RLock()
	plan, seen := g.fastCache[query]
	g.mu.RUnlock()
	if seen {
		return plan
	}
	q, err := parseQuery(query)
	if err == nil {
		plan = g.planFastCount(q)
	}
	g.mu.Lock()
	if g.fastCache == nil {
		g.fastCache = map[string]*fastPlan{}
	}
	if len(g.fastCache) >= 256 {
		g.fastCache = map[string]*fastPlan{}
	}
	g.fastCache[query] = plan
	g.mu.Unlock()
	return plan
}

// scalarRHS reports whether e is a literal or scalar parameter (optionally
// negated), returning its spec.
func scalarRHS(e expr) (rhsSpec, bool) {
	switch x := e.(type) {
	case *litExpr:
		v, ok := scalarVal(x.v)
		return rhsSpec{lit: v}, ok
	case *paramExpr:
		return rhsSpec{param: x.name, hasParam: true}, true
	case *unExpr:
		if x.op == "-" {
			if r, ok := scalarRHS(x.x); ok && !r.neg {
				r.neg = true
				return r, true
			}
		}
	}
	return rhsSpec{}, false
}

func (g *Graph) planFastCount(q *query) *fastPlan {
	if len(q.patterns) != 1 || q.distinct || len(q.order) > 0 || q.skip != nil || q.limit != nil {
		return nil
	}
	pt := q.patterns[0]
	if pt.pathVar != "" || len(pt.nodes) < 1 || len(pt.nodes) > 2 || len(pt.rels) != len(pt.nodes)-1 {
		return nil
	}
	p := &fastPlan{nodeOnly: len(pt.nodes) == 1}
	a, b := pt.nodes[0], (*nodePat)(nil)
	if !p.nodeOnly {
		b = pt.nodes[1]
		rel := pt.rels[0]
		if rel.varLen || rel.dir == 0 {
			return nil
		}
		p.dir = rel.dir
		p.types = append(p.types, rel.types...)
		if a.v != "" && a.v == b.v {
			return nil
		}
		if rel.v != "" && (rel.v == a.v || rel.v == b.v) {
			return nil
		}
	}
	relVar := ""
	if !p.nodeOnly {
		relVar = pt.rels[0].v
	}
	p.aLabel, p.hasALabel = a.label, a.label != ""
	if b != nil {
		p.bLabel, p.hasBLabel = b.label, b.label != ""
	}
	// Pattern property equalities.
	addPatternProps := func(dst *[]propCond, props []kv) bool {
		for _, pr := range props {
			rhs, ok := scalarRHS(pr.val)
			if !ok {
				return false
			}
			*dst = append(*dst, propCond{key: pr.key, op: "=", rhs: rhs})
		}
		return true
	}
	if !addPatternProps(&p.aConds, a.props) {
		return nil
	}
	if b != nil && !addPatternProps(&p.bConds, b.props) {
		return nil
	}
	if !p.nodeOnly && !addPatternProps(&p.eConds, pt.rels[0].props) {
		return nil
	}
	// WHERE conjunction of property comparisons.
	sideOf := func(base string) (*[]propCond, bool) {
		switch {
		case base != "" && base == a.v:
			return &p.aConds, true
		case b != nil && base != "" && base == b.v:
			return &p.bConds, true
		case relVar != "" && base == relVar:
			return &p.eConds, true
		}
		return nil, false
	}
	for _, w := range splitAnd(q.where) {
		switch x := w.(type) {
		case *nullTest:
			pr, ok := x.x.(*propExpr)
			if !ok {
				return nil
			}
			dst, ok := sideOf(pr.base)
			if !ok {
				return nil
			}
			op := "ISNULL"
			if x.not {
				op = "NOTNULL"
			}
			*dst = append(*dst, propCond{key: pr.key, op: op})
		case *callExpr:
			// exists(v.prop) compiles to json_extract(...) IS NOT NULL.
			if x.name != "exists" || x.star || x.distinct || len(x.args) != 1 {
				return nil
			}
			pr, ok := x.args[0].(*propExpr)
			if !ok {
				return nil
			}
			dst, ok := sideOf(pr.base)
			if !ok {
				return nil
			}
			*dst = append(*dst, propCond{key: pr.key, op: "NOTNULL"})
		case *binExpr:
			switch x.op {
			case "=", "<>", "<", "<=", ">", ">=":
			default:
				return nil
			}
			// prop <op> scalar, or scalar <op> prop (flip).
			if pr, ok := x.l.(*propExpr); ok {
				dst, ok := sideOf(pr.base)
				if !ok {
					return nil
				}
				rhs, ok := scalarRHS(x.r)
				if !ok {
					return nil
				}
				*dst = append(*dst, propCond{key: pr.key, op: x.op, rhs: rhs})
			} else if pr, ok := x.r.(*propExpr); ok {
				dst, ok := sideOf(pr.base)
				if !ok {
					return nil
				}
				rhs, ok := scalarRHS(x.l)
				if !ok {
					return nil
				}
				*dst = append(*dst, propCond{key: pr.key, op: flipOp(x.op), rhs: rhs})
			} else {
				return nil
			}
		default:
			return nil
		}
	}
	// RETURN count items only.
	if len(q.items) == 0 {
		return nil
	}
	for _, it := range q.items {
		call, ok := it.e.(*callExpr)
		if !ok || call.name != "count" {
			return nil
		}
		name := it.alias
		if name == "" {
			name = it.text
		}
		item := countItem{name: name, distinct: call.distinct}
		if call.star {
			if call.distinct || len(call.args) != 0 {
				return nil
			}
		} else {
			if len(call.args) != 1 {
				return nil
			}
			id, ok := call.args[0].(*identExpr)
			if !ok {
				return nil
			}
			switch {
			case a.v != "" && id.name == a.v:
				item.which = 1
			case b != nil && b.v != "" && id.name == b.v:
				item.which = 2
			case relVar != "" && id.name == relVar:
				item.which = 3
			default:
				return nil
			}
		}
		if item.distinct && item.which == 1 {
			p.distinctA = true
		}
		if item.distinct && item.which == 2 {
			p.distinctB = true
		}
		p.items = append(p.items, item)
	}
	// Distinct keys per scan, with cond key indexes resolved.
	p.nodeKeys = assignKeys(&p.aConds, &p.bConds)
	p.edgeKeys = assignKeys(&p.eConds)
	p.needLabel = p.hasALabel || p.hasBLabel
	p.needProps = len(p.nodeKeys) > 0
	p.needEProps = len(p.edgeKeys) > 0
	p.needEType = len(p.types) > 1

	var nb strings.Builder
	nb.WriteString("SELECT id")
	if p.needLabel {
		nb.WriteString(", label")
	}
	if p.needProps {
		nb.WriteString(", props")
	}
	nb.WriteString(" FROM " + g.nodes)
	p.nodeSQL = nb.String()
	if !p.nodeOnly {
		var eb strings.Builder
		eb.WriteString("SELECT src, dst")
		if p.needEType {
			eb.WriteString(", type")
		}
		if p.needEProps {
			eb.WriteString(", props")
		}
		eb.WriteString(" FROM " + g.edges)
		if len(p.types) == 1 {
			eb.WriteString(" WHERE type = ?")
		}
		p.edgeSQL = eb.String()
	}
	return p
}

func flipOp(op string) string {
	switch op {
	case "<":
		return ">"
	case "<=":
		return ">="
	case ">":
		return "<"
	case ">=":
		return "<="
	}
	return op // =, <>
}

func assignKeys(groups ...*[]propCond) []string {
	var keys []string
	index := map[string]int{}
	for _, grp := range groups {
		for i := range *grp {
			c := &(*grp)[i]
			if idx, ok := index[c.key]; ok {
				c.keyIdx = idx
			} else {
				c.keyIdx = len(keys)
				index[c.key] = len(keys)
				keys = append(keys, c.key)
			}
		}
	}
	return keys
}

// ---- execution ----

func resolveConds(conds []propCond, params map[string]any) ([]sqlVal, bool) {
	if len(conds) == 0 {
		return nil, true
	}
	out := make([]sqlVal, len(conds))
	for i, c := range conds {
		if c.op == "ISNULL" || c.op == "NOTNULL" {
			continue
		}
		v, ok := c.rhs.resolve(params)
		if !ok {
			return nil, false
		}
		out[i] = v
	}
	return out, true
}

func evalConds(conds []propCond, vals, rhs []sqlVal) bool {
	for i, c := range conds {
		v := vals[c.keyIdx]
		switch c.op {
		case "ISNULL":
			if v.kind != vNull {
				return false
			}
			continue
		case "NOTNULL":
			if v.kind == vNull {
				return false
			}
			continue
		}
		cmp, ok := compareSQL(v, rhs[i])
		if !ok {
			return false
		}
		switch c.op {
		case "=":
			if cmp != 0 {
				return false
			}
		case "<>":
			if cmp == 0 {
				return false
			}
		case "<":
			if cmp >= 0 {
				return false
			}
		case "<=":
			if cmp > 0 {
				return false
			}
		case ">":
			if cmp <= 0 {
				return false
			}
		case ">=":
			if cmp < 0 {
				return false
			}
		}
	}
	return true
}

func asID(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	}
	return 0, false
}

func rowCount(rows *cqlite.Rows, width int) int {
	if rows.Flat != nil && width > 0 {
		return len(rows.Flat) / width
	}
	return len(rows.Values)
}

// execFastCount runs a plan. ok is false when the caller should run the
// general path instead (unsupported parameter value, unexpected stored
// data, or a scan error the general path will reproduce).
func (g *Graph) execFastCount(ctx context.Context, p *fastPlan, params map[string]any) (*cqlite.Rows, bool) {
	aRHS, ok := resolveConds(p.aConds, params)
	if !ok {
		return nil, false
	}
	bRHS, ok := resolveConds(p.bConds, params)
	if !ok {
		return nil, false
	}
	eRHS, ok := resolveConds(p.eConds, params)
	if !ok {
		return nil, false
	}

	// Node scan: ids of nodes matching each side's label/property conds.
	nodeRows, err := g.db.Query(ctx, p.nodeSQL)
	if err != nil {
		return nil, false
	}
	nWidth := 1
	if p.needLabel {
		nWidth++
	}
	if p.needProps {
		nWidth++
	}
	capHint := min(rowCount(nodeRows, nWidth), 8192)
	aIDs := make([]int64, 0, capHint)
	var bIDs []int64
	if !p.nodeOnly {
		bIDs = make([]int64, 0, capHint)
	}
	vals := make([]sqlVal, len(p.nodeKeys))
	found := make([]bool, len(p.nodeKeys))
	for row, ok := nodeRows.Next(); ok; row, ok = nodeRows.Next() {
		if len(row) != nWidth {
			return nil, false
		}
		id, ok := asID(row[0])
		if !ok {
			return nil, false
		}
		col := 1
		label := ""
		if p.needLabel {
			s, ok := row[col].(string)
			if !ok {
				return nil, false
			}
			label, col = s, col+1
		}
		if p.needProps {
			props, ok := row[col].(string)
			if !ok || !extractProps(props, p.nodeKeys, vals, found) {
				return nil, false
			}
			for _, v := range vals {
				if v.kind == vComplex {
					return nil, false
				}
			}
		}
		if (!p.hasALabel || label == p.aLabel) && evalConds(p.aConds, vals, aRHS) {
			aIDs = append(aIDs, id)
		}
		if !p.nodeOnly && (!p.hasBLabel || label == p.bLabel) && evalConds(p.bConds, vals, bRHS) {
			bIDs = append(bIDs, id)
		}
	}
	slices.Sort(aIDs)
	slices.Sort(bIDs)

	var total, distinctA, distinctB int64
	if p.nodeOnly {
		total = int64(len(aIDs))
		if p.distinctA {
			distinctA = countDistinctSorted(aIDs)
		}
		return p.result(total, distinctA, distinctB), true
	}
	// Duplicate ids on a matched side would multiply join rows in the
	// general path (the table's primary key normally forbids them).
	if hasDupSorted(aIDs) || hasDupSorted(bIDs) {
		return nil, false
	}

	// Edge scan.
	var edgeRows *cqlite.Rows
	if len(p.types) == 1 {
		edgeRows, err = g.db.Query(ctx, p.edgeSQL, p.types[0])
	} else {
		edgeRows, err = g.db.Query(ctx, p.edgeSQL)
	}
	if err != nil {
		return nil, false
	}
	eWidth := 2
	if p.needEType {
		eWidth++
	}
	if p.needEProps {
		eWidth++
	}
	eVals := make([]sqlVal, len(p.edgeKeys))
	eFound := make([]bool, len(p.edgeKeys))
	var seenA, seenB map[int64]struct{}
	if p.distinctA {
		seenA = make(map[int64]struct{}, 64)
	}
	if p.distinctB {
		seenB = make(map[int64]struct{}, 64)
	}
	// Probe the smaller side first.
	bFirst := len(bIDs) < len(aIDs)
	for row, ok := edgeRows.Next(); ok; row, ok = edgeRows.Next() {
		if len(row) != eWidth {
			return nil, false
		}
		src, ok1 := asID(row[0])
		dst, ok2 := asID(row[1])
		if !ok1 || !ok2 {
			return nil, false
		}
		col := 2
		if p.needEType {
			typ, ok := row[col].(string)
			if !ok {
				return nil, false
			}
			col++
			if !slices.Contains(p.types, typ) {
				continue
			}
		}
		if p.needEProps {
			props, ok := row[col].(string)
			if !ok || !extractProps(props, p.edgeKeys, eVals, eFound) {
				return nil, false
			}
			complex := false
			for _, v := range eVals {
				if v.kind == vComplex {
					complex = true
					break
				}
			}
			if complex {
				return nil, false
			}
			if !evalConds(p.eConds, eVals, eRHS) {
				continue
			}
		}
		aID, bID := src, dst
		if p.dir < 0 {
			aID, bID = dst, src
		}
		if bFirst {
			if _, hit := slices.BinarySearch(bIDs, bID); !hit {
				continue
			}
			if _, hit := slices.BinarySearch(aIDs, aID); !hit {
				continue
			}
		} else {
			if _, hit := slices.BinarySearch(aIDs, aID); !hit {
				continue
			}
			if _, hit := slices.BinarySearch(bIDs, bID); !hit {
				continue
			}
		}
		total++
		if seenA != nil {
			seenA[aID] = struct{}{}
		}
		if seenB != nil {
			seenB[bID] = struct{}{}
		}
	}
	distinctA, distinctB = int64(len(seenA)), int64(len(seenB))
	return p.result(total, distinctA, distinctB), true
}

func (p *fastPlan) result(total, distinctA, distinctB int64) *cqlite.Rows {
	cols := make([]string, len(p.items))
	flat := make([]any, len(p.items))
	for i, it := range p.items {
		cols[i] = it.name
		n := total
		if it.distinct {
			switch it.which {
			case 1:
				n = distinctA
			case 2:
				n = distinctB
			}
		}
		flat[i] = n
	}
	// Values form, matching the general aggregate path's result shape.
	return &cqlite.Rows{Columns: cols, Values: [][]any{flat}}
}

func hasDupSorted(ids []int64) bool {
	for i := 1; i < len(ids); i++ {
		if ids[i] == ids[i-1] {
			return true
		}
	}
	return false
}

func countDistinctSorted(ids []int64) int64 {
	var n int64
	for i, id := range ids {
		if i == 0 || id != ids[i-1] {
			n++
		}
	}
	return n
}

// ---- JSON property scanner ----

// extractProps fills vals with the typed values of keys in the JSON object
// props (vNull when absent). It reports false for anything it cannot
// prove equivalent to json_extract: malformed JSON, a non-object top
// level, or a duplicate compared key. Object/array values are reported
// as vComplex for the caller to fall back on.
func extractProps(props string, keys []string, vals []sqlVal, found []bool) bool {
	for i := range vals {
		vals[i] = sqlVal{kind: vNull}
		found[i] = false
	}
	s := &jsonScan{s: props}
	s.ws()
	if !s.eat('{') {
		return false
	}
	s.ws()
	if s.eat('}') {
		s.ws()
		return s.i == len(s.s)
	}
	for {
		s.ws()
		rawKey, esc, ok := s.stringRaw()
		if !ok {
			return false
		}
		s.ws()
		if !s.eat(':') {
			return false
		}
		s.ws()
		v, ok := s.value(0)
		if !ok {
			return false
		}
		// Match the key against the compared keys.
		key := rawKey
		if esc {
			decoded, ok := decodeJSONString(rawKey)
			if !ok {
				return false
			}
			key = decoded
		}
		for ki, want := range keys {
			if key == want {
				if found[ki] {
					return false // duplicate compared key
				}
				found[ki] = true
				vals[ki] = v
				break
			}
		}
		s.ws()
		if s.eat(',') {
			continue
		}
		if s.eat('}') {
			break
		}
		return false
	}
	s.ws()
	return s.i == len(s.s)
}

type jsonScan struct {
	s string
	i int
}

func (s *jsonScan) ws() {
	for s.i < len(s.s) {
		switch s.s[s.i] {
		case ' ', '\t', '\n', '\r':
			s.i++
		default:
			return
		}
	}
}

func (s *jsonScan) eat(c byte) bool {
	if s.i < len(s.s) && s.s[s.i] == c {
		s.i++
		return true
	}
	return false
}

// stringRaw scans a JSON string, returning its raw (still escaped)
// content. Escapes and control characters are validated.
func (s *jsonScan) stringRaw() (string, bool, bool) {
	if !s.eat('"') {
		return "", false, false
	}
	start := s.i
	esc := false
	for s.i < len(s.s) {
		c := s.s[s.i]
		switch {
		case c == '"':
			raw := s.s[start:s.i]
			s.i++
			return raw, esc, true
		case c == '\\':
			esc = true
			s.i++
			if s.i >= len(s.s) {
				return "", false, false
			}
			switch s.s[s.i] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				s.i++
			case 'u':
				n, ok := s.hex4(s.i + 1)
				if !ok {
					return "", false, false
				}
				s.i += 5
				if 0xD800 <= n && n <= 0xDBFF {
					// A high surrogate must be paired; a lone
					// surrogate has no well-defined SQL text.
					if s.i+1 >= len(s.s) || s.s[s.i] != '\\' || s.s[s.i+1] != 'u' {
						return "", false, false
					}
					lo, ok := s.hex4(s.i + 2)
					if !ok || lo < 0xDC00 || lo > 0xDFFF {
						return "", false, false
					}
					s.i += 6
				} else if 0xDC00 <= n && n <= 0xDFFF {
					return "", false, false
				}
			default:
				return "", false, false
			}
		case c < 0x20:
			return "", false, false
		default:
			s.i++
		}
	}
	return "", false, false
}

func isHex(c byte) bool {
	return '0' <= c && c <= '9' || 'a' <= c && c <= 'f' || 'A' <= c && c <= 'F'
}

// hex4 reads the four hex digits starting at i.
func (s *jsonScan) hex4(i int) (int, bool) {
	if i+3 >= len(s.s) {
		return 0, false
	}
	n := 0
	for _, h := range s.s[i : i+4] {
		if !isHex(byte(h)) {
			return 0, false
		}
		n *= 16
		switch {
		case '0' <= h && h <= '9':
			n += int(h - '0')
		case 'a' <= h && h <= 'f':
			n += int(h-'a') + 10
		default:
			n += int(h-'A') + 10
		}
	}
	return n, true
}

func (s *jsonScan) literal(word string) bool {
	if strings.HasPrefix(s.s[s.i:], word) {
		s.i += len(word)
		return true
	}
	return false
}

// value scans one JSON value. Nested objects/arrays are validated and
// reported as vComplex.
func (s *jsonScan) value(depth int) (sqlVal, bool) {
	if depth > 64 || s.i >= len(s.s) {
		return sqlVal{}, false
	}
	switch c := s.s[s.i]; {
	case c == '"':
		raw, esc, ok := s.stringRaw()
		if !ok {
			return sqlVal{}, false
		}
		return sqlVal{kind: vText, s: raw, esc: esc}, true
	case c == '{':
		s.i++
		s.ws()
		if s.eat('}') {
			return sqlVal{kind: vComplex}, true
		}
		for {
			s.ws()
			if _, _, ok := s.stringRaw(); !ok {
				return sqlVal{}, false
			}
			s.ws()
			if !s.eat(':') {
				return sqlVal{}, false
			}
			s.ws()
			if _, ok := s.value(depth + 1); !ok {
				return sqlVal{}, false
			}
			s.ws()
			if s.eat(',') {
				continue
			}
			if s.eat('}') {
				return sqlVal{kind: vComplex}, true
			}
			return sqlVal{}, false
		}
	case c == '[':
		s.i++
		s.ws()
		if s.eat(']') {
			return sqlVal{kind: vComplex}, true
		}
		for {
			s.ws()
			if _, ok := s.value(depth + 1); !ok {
				return sqlVal{}, false
			}
			s.ws()
			if s.eat(',') {
				continue
			}
			if s.eat(']') {
				return sqlVal{kind: vComplex}, true
			}
			return sqlVal{}, false
		}
	case c == 't':
		if s.literal("true") {
			return sqlVal{kind: vInt, i: 1}, true
		}
	case c == 'f':
		if s.literal("false") {
			return sqlVal{kind: vInt}, true
		}
	case c == 'n':
		if s.literal("null") {
			return sqlVal{kind: vNull}, true
		}
	case c == '-' || '0' <= c && c <= '9':
		return s.number()
	}
	return sqlVal{}, false
}

// number scans and validates a JSON number: integral values that fit are
// int64 (as json_extract returns), the rest float64.
func (s *jsonScan) number() (sqlVal, bool) {
	start := s.i
	if s.i < len(s.s) && s.s[s.i] == '-' {
		s.i++
	}
	// Integer part: 0, or a non-zero digit followed by digits.
	if s.i >= len(s.s) {
		return sqlVal{}, false
	}
	if s.s[s.i] == '0' {
		s.i++
	} else if '1' <= s.s[s.i] && s.s[s.i] <= '9' {
		for s.i < len(s.s) && '0' <= s.s[s.i] && s.s[s.i] <= '9' {
			s.i++
		}
	} else {
		return sqlVal{}, false
	}
	integral := true
	if s.i < len(s.s) && s.s[s.i] == '.' {
		integral = false
		s.i++
		if s.i >= len(s.s) || s.s[s.i] < '0' || s.s[s.i] > '9' {
			return sqlVal{}, false
		}
		for s.i < len(s.s) && '0' <= s.s[s.i] && s.s[s.i] <= '9' {
			s.i++
		}
	}
	if s.i < len(s.s) && (s.s[s.i] == 'e' || s.s[s.i] == 'E') {
		integral = false
		s.i++
		if s.i < len(s.s) && (s.s[s.i] == '+' || s.s[s.i] == '-') {
			s.i++
		}
		if s.i >= len(s.s) || s.s[s.i] < '0' || s.s[s.i] > '9' {
			return sqlVal{}, false
		}
		for s.i < len(s.s) && '0' <= s.s[s.i] && s.s[s.i] <= '9' {
			s.i++
		}
	}
	tok := s.s[start:s.i]
	if integral {
		if n, err := strconv.ParseInt(tok, 10, 64); err == nil {
			return sqlVal{kind: vInt, i: n}, true
		}
	}
	f, err := strconv.ParseFloat(tok, 64)
	if err != nil {
		// Range errors still give ±Inf/0, matching a REAL conversion.
		if ne, ok := err.(*strconv.NumError); !ok || ne.Err != strconv.ErrRange {
			return sqlVal{}, false
		}
	}
	return sqlVal{kind: vFloat, f: f}, true
}

// decodeJSONString decodes raw JSON string content. It reports false on a
// lone surrogate, whose SQL text form is not well defined here.
func decodeJSONString(raw string) (string, bool) {
	var b strings.Builder
	b.Grow(len(raw))
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c != '\\' {
			b.WriteByte(c)
			continue
		}
		i++
		if i >= len(raw) {
			return "", false
		}
		switch raw[i] {
		case '"', '\\', '/':
			b.WriteByte(raw[i])
		case 'b':
			b.WriteByte('\b')
		case 'f':
			b.WriteByte('\f')
		case 'n':
			b.WriteByte('\n')
		case 'r':
			b.WriteByte('\r')
		case 't':
			b.WriteByte('\t')
		case 'u':
			if i+4 >= len(raw) {
				return "", false
			}
			n, err := strconv.ParseUint(raw[i+1:i+5], 16, 32)
			if err != nil {
				return "", false
			}
			i += 4
			r := rune(n)
			if 0xD800 <= r && r <= 0xDBFF {
				// High surrogate: a low surrogate must follow.
				if i+6 >= len(raw) || raw[i+1] != '\\' || raw[i+2] != 'u' {
					return "", false
				}
				lo, err := strconv.ParseUint(raw[i+3:i+7], 16, 32)
				if err != nil || lo < 0xDC00 || lo > 0xDFFF {
					return "", false
				}
				r = 0x10000 + (r-0xD800)*0x400 + (rune(lo) - 0xDC00)
				i += 6
			} else if 0xDC00 <= r && r <= 0xDFFF {
				return "", false
			}
			b.WriteRune(r)
		default:
			return "", false
		}
	}
	return b.String(), true
}
