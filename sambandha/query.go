package sambandha

import (
	"fmt"
	"math"
	"math/big"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"
)

// evalPath follows a dot path from a node, expanding multi-links.
// Returns leaf values (scalars or *Node).
func (d *DB) evalPath(n *Node, parts []string) []any {
	cur := []any{n}
	for _, seg := range parts {
		var next []any
		for _, c := range cur {
			node, ok := c.(*Node)
			if !ok {
				continue
			}
			next = append(next, d.step(node, seg)...)
		}
		cur = next
		if len(cur) == 0 {
			break
		}
	}
	return cur
}

func (d *DB) step(n *Node, seg string) []any {
	k := d.st.Kinds[n.Kind]
	if k != nil {
		if f := k.field(seg); f != nil {
			if f.Link {
				var out []any
				for _, id := range n.Links[f.Name] {
					if t := d.st.Nodes[id]; t != nil && !t.Deleted {
						out = append(out, t)
					}
				}
				return out
			}
			if v, ok := n.Fields[f.Name]; ok {
				return []any{v}
			}
			return nil
		}
	}
	if seg == "id" {
		return []any{n.ID}
	}
	// reverse paths via sorted adjacency index
	idx := d.indexLocked()
	var out []any
	match := reverseMatcher{seg: seg}
	for _, rev := range idx.reverse[n.ID] {
		if !match.match(rev.Kind, rev.Role) {
			continue
		}
		if other := d.st.Nodes[rev.From]; other != nil && !other.Deleted {
			out = append(out, other)
		}
	}
	return out
}

// reverseNameMatches reports whether seg names the reverse of kind.role:
// "prescriptions_as_doctor", "prescription_as_doctor", "prescriptions" or
// "prescription" for Prescription.doctor. Allocation-free for ASCII (the
// old form lower-cased and concatenated three strings per adjacency entry
// scanned); non-ASCII falls back to the exact lower-casing comparison.
func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

// reverseMatcher remembers the answers for one segment: an adjacency list
// repeats very few (kind, role) pairs, and matching each entry afresh made a
// reverse step several times slower.
type reverseMatcher struct {
	seg  string
	seen [2]struct {
		kind, role string
		set, ok    bool
	}
	next int
}

func (m *reverseMatcher) match(kind, role string) bool {
	for i := range m.seen {
		if e := &m.seen[i]; e.set && e.role == role && e.kind == kind {
			return e.ok
		}
	}
	ok := reverseNameMatches(m.seg, kind, role)
	e := &m.seen[m.next]
	e.kind, e.role, e.set, e.ok = kind, role, true, ok
	m.next ^= 1
	return ok
}

func reverseNameMatches(seg, kind, role string) bool {
	if !isASCII(seg) || !isASCII(kind) || !isASCII(role) {
		segL, base := strings.ToLower(seg), strings.ToLower(kind)
		return segL == base+"s_as_"+strings.ToLower(role) ||
			segL == base+"_as_"+strings.ToLower(role) ||
			segL == base+"s" || segL == base
	}
	if len(seg) < len(kind) || !strings.EqualFold(seg[:len(kind)], kind) {
		return false
	}
	rest := seg[len(kind):]
	switch {
	case rest == "" || strings.EqualFold(rest, "s"):
		return true
	case len(rest) == len(role)+5 && strings.EqualFold(rest[:5], "s_as_"):
		return strings.EqualFold(rest[5:], role)
	case len(rest) == len(role)+4 && strings.EqualFold(rest[:4], "_as_"):
		return strings.EqualFold(rest[4:], role)
	}
	return false
}

func (d *DB) evalExprOn(n *Node, e expr) bool {
	switch x := e.(type) {
	case binExpr:
		switch x.Op {
		case "AND":
			return d.evalExprOn(n, x.L) && d.evalExprOn(n, x.R)
		case "OR":
			return d.evalExprOn(n, x.L) || d.evalExprOn(n, x.R)
		case "NOT":
			return !d.evalExprOn(n, x.L)
		}
	case existsExpr:
		vals := d.evalPath(n, x.Path.Parts)
		if x.Not {
			return len(vals) == 0
		}
		return len(vals) > 0
	case cmpExpr:
		return d.evalCmp(n, x)
	}
	return false
}

func (d *DB) operandVals(n *Node, o any) []any {
	switch x := o.(type) {
	case *subqueryExpr:
		vals := d.subqueryValues(x)
		if x.err != nil && d.subErr == nil {
			d.subErr = x.err
		}
		return vals
	case pathExpr:
		return d.evalPath(n, x.Parts)
	default:
		return []any{o}
	}
}

func (d *DB) evalCmp(n *Node, c cmpExpr) bool {
	if c.Op == "truthy" {
		vals := d.operandVals(n, c.L)
		return len(vals) > 0 && vals[0] == true
	}
	lvals := d.operandVals(n, c.L)
	if c.Op == "IN" {
		list, _ := c.R.([]any)
		if sq, ok := c.R.(*subqueryExpr); ok {
			list = d.subqueryValues(sq)
			if sq.err != nil && d.subErr == nil {
				d.subErr = sq.err
			}
		}
		for _, lv := range lvals {
			for _, rv := range list {
				if equalVal(lv, rv) {
					return true
				}
			}
		}
		return false
	}
	rvals := d.operandVals(n, c.R)
	for _, lv := range lvals {
		for _, rv := range rvals {
			if compareVals(lv, rv, c.Op) {
				return true
			}
		}
	}
	return false
}

func compareVals(a, b any, op string) bool {
	if na, ok := a.(*Node); ok {
		if nb, ok2 := b.(*Node); ok2 {
			switch op {
			case "=":
				return na.ID == nb.ID
			case "!=":
				return na.ID != nb.ID
			}
			return false
		}
		return false
	}
	switch op {
	case "=":
		return equalVal(a, b)
	case "!=":
		return !equalVal(a, b)
	case "LIKE":
		pat := fmt.Sprint(b)
		pat = strings.ReplaceAll(pat, "%", "")
		return strings.Contains(fmt.Sprint(a), pat)
	}
	// numeric if both numeric-ish, else text
	af, aok := numeric(a)
	bf, bok := numeric(b)
	if aok && bok {
		switch op {
		case ">":
			return af > bf
		case "<":
			return af < bf
		case ">=":
			return af >= bf
		case "<=":
			return af <= bf
		}
	}
	as, bs := fmt.Sprint(a), fmt.Sprint(b)
	switch op {
	case ">":
		return as > bs
	case "<":
		return as < bs
	case ">=":
		return as >= bs
	case "<=":
		return as <= bs
	}
	return false
}

func numeric(v any) (float64, bool) {
	switch v.(type) {
	case int64, Decimal, float64:
		return toFloat(v), true
	}
	return 0, false
}

// ---------- SELECT ----------
type selectItem struct {
	Path   *pathExpr
	Agg    any // aggCall or aggArith
	Nested *nestedItem
	Alias  string
	Why    bool
	Key    string    // resolved result key (rightmost segment)
	Calc   *calcItem // computed column: <path|literal> <op> <path|literal> AS name
	Lit    *litItem  // constant column: a literal AS name
}

// calcItem is a computed select column. Operands are single-valued paths of the
// row's own node or literals; the result is exact (rational) arithmetic.
type calcItem struct {
	L, R any // pathExpr or literal
	Op   string
}

type litItem struct{ V any }
type nestedItem struct {
	Path  pathExpr
	Items []selectItem
}

func (d *DB) selectLocked(p *parser, st *state) ([]map[string]any, error) {
	// SELECT ... FROM Kind [AS OF '...'] [WHERE ...] [GROUP BY ...]
	//        [HAVING ...] [ORDER BY path [DESC]] [LIMIT n] [OFFSET n]
	// deferTail: the select is a right-hand side of UNION/INTERSECT/EXCEPT, so a
	// trailing ORDER BY / LIMIT / OFFSET belongs to the whole compound query.
	deferTail := d.deferTail
	d.deferTail = false
	p.pos++ // SELECT
	distinct := p.eatKw("DISTINCT")
	var items []selectItem
	for {
		it, err := parseSelectItem(p)
		if err != nil {
			return nil, err
		}
		items = append(items, it)
		if !p.eatSym(",") {
			break
		}
	}
	resolveItemKeys(items)
	// recorded when this select finishes: a subquery run while it evaluates
	// would otherwise leave its own columns behind
	cols := columnNames(items)
	defer func() { d.lastColumns = cols }()
	if !p.eatKw("FROM") {
		return nil, fmt.Errorf("SELECT needs FROM <thing/relation>")
	}
	kindName, err := p.ident()
	if err != nil {
		return nil, err
	}
	// a CTE is a private state holding one kind named after it
	useState := st
	cte := d.cteFor(kindName)
	if cte != nil {
		useState = cte.st
	}
	// AS OF
	if p.eatKw("AS") && cte == nil {
		if !p.eatKw("OF") {
			return nil, fmt.Errorf("expected OF")
		}
		value, err := p.parseValue()
		if err != nil {
			return nil, err
		}
		switch v := value.(type) {
		case string:
			if ts, err := time.Parse("2006-01-02", v); err == nil {
				useState = d.stateAsOfTime(ts.Add(24 * time.Hour))
			} else if ts, err := time.Parse(time.RFC3339, v); err == nil {
				useState = d.stateAsOfTime(ts)
			} else {
				return nil, fmt.Errorf("invalid AS OF value %q", v)
			}
		case int64:
			useState = d.stateAsOfTx(v)
		default:
			return nil, fmt.Errorf("AS OF needs a date or tx number")
		}
	}
	var where expr
	if p.eatKw("WHERE") {
		where, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
	}
	var groupBy []pathExpr
	if p.eatKw("GROUP") {
		if !p.eatKw("BY") {
			return nil, fmt.Errorf("expected BY")
		}
		for {
			path, err := p.parsePath()
			if err != nil {
				return nil, err
			}
			groupBy = append(groupBy, path)
			if !p.eatSym(",") {
				break
			}
		}
	}
	var having expr
	if p.eatKw("HAVING") {
		having, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
	}
	// ORDER BY key [ASC|DESC] [, key [ASC|DESC]]...: a path, a select alias, or
	// an aggregate that is also in the select list
	type orderKey struct {
		key  string
		desc bool
	}
	var orderKeys []orderKey
	if !deferTail && p.eatKw("ORDER") {
		if !p.eatKw("BY") {
			return nil, fmt.Errorf("expected BY")
		}
		for {
			op, err := p.parseOperand()
			if err != nil {
				return nil, err
			}
			var key string
			switch x := op.(type) {
			case pathExpr:
				key = x.Parts[len(x.Parts)-1]
			case aggCall, aggArith:
				for _, it := range items {
					if it.Agg != nil && reflect.DeepEqual(it.Agg, x) {
						key = itemKey(it)
					}
				}
				if key == "" {
					return nil, fmt.Errorf("ORDER BY an aggregate needs that aggregate in the select list (give it a name with AS)")
				}
			default:
				return nil, fmt.Errorf("ORDER BY needs a path, a select-list name or an aggregate")
			}
			k := orderKey{key: key}
			if p.eatKw("DESC") {
				k.desc = true
			} else {
				p.eatKw("ASC")
			}
			orderKeys = append(orderKeys, k)
			if !p.eatSym(",") {
				break
			}
		}
	}
	limit, offset := -1, 0
	if !deferTail && p.eatKw("LIMIT") {
		if limit, err = p.parseCount("LIMIT"); err != nil {
			return nil, err
		}
	}
	if !deferTail && p.eatKw("OFFSET") {
		if offset, err = p.parseCount("OFFSET"); err != nil {
			return nil, err
		}
	}

	// run against useState by temporarily swapping; the index belongs to the
	// state it was built for, so set it aside rather than rebuild it afterwards
	saved := d.st
	if useState != saved {
		savedIdx, savedIdxState := d.idx, d.idxState
		d.idx = nil
		defer func() { d.idx, d.idxState = savedIdx, savedIdxState }()
	}
	d.st = useState
	defer func() { d.st = saved }()

	k, err := d.kind(kindName)
	if err != nil {
		return nil, err
	}
	var roots []*Node
	if candIDs, ok, covered := d.candidatesCovered(k.Name, where); ok {
		roots = make([]*Node, 0, len(candIDs))
		for _, id := range candIDs {
			n := d.st.Nodes[id]
			if n != nil && !n.Deleted && (covered || where == nil || d.evalExprOn(n, where)) {
				roots = append(roots, n)
			}
		}
	} else if where == nil {
		roots = d.liveNodes(k.Name) // shared, read-only: nothing below modifies roots
	} else {
		for _, n := range d.liveNodes(k.Name) {
			if d.evalExprOn(n, where) {
				roots = append(roots, n)
			}
		}
	}

	if err := d.takeSubErr(); err != nil {
		return nil, err
	}
	for _, it := range items {
		if it.Calc != nil || it.Lit != nil {
			for _, other := range items {
				if other.Agg != nil || len(groupBy) > 0 {
					return nil, fmt.Errorf("a computed column cannot be combined with aggregates or GROUP BY; compute it in a CTE first")
				}
			}
			break
		}
	}
	hasAgg := len(groupBy) > 0
	for _, it := range items {
		if it.Agg != nil {
			hasAgg = true
		}
	}

	var rows []map[string]any
	if hasAgg {
		rows = d.groupRows(roots, items, groupBy, havingRootsMode(having))
		renameGroupKeys(rows, items, groupBy)
		if having != nil {
			// having evaluated per group via aggregate substitution:
			// re-evaluate using group representative roots stored in __roots
			var kept []map[string]any
			for _, r := range rows {
				grp, _ := r["__roots"].([]*Node)
				count := int64(-1)
				if rep, ok := r["__rep"].(*Node); ok {
					grp = []*Node{rep}
					count, _ = r["__count"].(int64)
				}
				if d.evalHaving(grp, count, having) {
					kept = append(kept, r)
				}
			}
			rows = kept
		}
		for _, r := range rows {
			delete(r, "__roots")
			delete(r, "__rep")
			delete(r, "__count")
		}
	} else if len(items) == 1 && items[0].Path != nil && items[0].Nested == nil && !items[0].Why && distinct {
		key := itemKey(items[0])
		if vals, ok := d.traverseDistinct(roots, k, items[0].Path.Parts); ok {
			for _, v := range vals {
				rows = append(rows, map[string]any{key: v})
			}
			distinct = false
		} else {
			for _, n := range roots {
				for _, v := range d.evalPath(n, items[0].Path.Parts) {
					rows = append(rows, map[string]any{key: render(v)})
				}
			}
		}
	} else if len(items) == 1 && items[0].Path != nil && items[0].Nested == nil && !items[0].Why {
		key := itemKey(items[0])
		for _, n := range roots {
			for _, v := range d.evalPath(n, items[0].Path.Parts) {
				rows = append(rows, map[string]any{key: render(v)})
			}
		}
	} else {
		rows = make([]map[string]any, 0, len(roots))
		for _, n := range roots {
			rows = append(rows, d.expandRow(n, items)...)
		}
	}
	if distinct {
		seen := map[string]bool{}
		var uniq []map[string]any
		for _, r := range rows {
			key := fmt.Sprint(r)
			if !seen[key] {
				seen[key] = true
				uniq = append(uniq, r)
			}
		}
		rows = uniq
	}
	if len(orderKeys) > 0 {
		sort.SliceStable(rows, func(i, j int) bool {
			for _, k := range orderKeys {
				a, b := rows[i][k.key], rows[j][k.key]
				if equalVal(a, b) {
					continue
				}
				less := compareVals(a, b, "<")
				if k.desc {
					return !less
				}
				return less
			}
			return false
		})
	}
	if offset > 0 {
		if offset >= len(rows) {
			rows = nil
		} else {
			rows = rows[offset:]
		}
	}
	if limit >= 0 && limit < len(rows) {
		rows = rows[:limit]
	}
	if rows == nil {
		rows = []map[string]any{}
	}
	return rows, nil
}

func parseSelectItem(p *parser) (selectItem, error) {
	if p.eatKw("WHY") {
		path, err := p.parsePath()
		if err != nil {
			return selectItem{}, err
		}
		return selectItem{Path: &path, Why: true}, nil
	}
	if p.eatSym("*") {
		pp := pathExpr{[]string{"*"}}
		return selectItem{Path: &pp}, nil
	}
	// nested shape: path { items } — check before generic operand,
	// which would read `path {` as an object literal
	if p.peek().kind == "ident" {
		save := p.pos
		if path, err := p.parsePath(); err == nil && p.sym("{") {
			p.pos++
			var sub []selectItem
			for {
				si, err := parseSelectItem(p)
				if err != nil {
					return selectItem{}, err
				}
				sub = append(sub, si)
				if !p.eatSym(",") {
					break
				}
			}
			if err := p.expectSym("}"); err != nil {
				return selectItem{}, err
			}
			it := selectItem{Nested: &nestedItem{Path: path, Items: sub}}
			if p.eatKw("AS") {
				alias, err := p.ident()
				if err != nil {
					return selectItem{}, err
				}
				it.Alias = alias
			}
			return it, nil
		}
		p.pos = save
	}
	op, err := p.parseOperand()
	if err != nil {
		return selectItem{}, err
	}
	var it selectItem
	switch x := op.(type) {
	case pathExpr:
		// nested shape: path { items }
		if p.sym("{") {
			p.pos++
			var sub []selectItem
			for {
				si, err := parseSelectItem(p)
				if err != nil {
					return selectItem{}, err
				}
				sub = append(sub, si)
				if !p.eatSym(",") {
					break
				}
			}
			if err := p.expectSym("}"); err != nil {
				return selectItem{}, err
			}
			it = selectItem{Nested: &nestedItem{Path: x, Items: sub}}
		} else if p.arithSym() {
			it, err = p.parseCalc(x)
			if err != nil {
				return selectItem{}, err
			}
		} else {
			it = selectItem{Path: &x}
		}
	case aggCall, aggArith:
		it = selectItem{Agg: x}
	default: // a literal, alone or as the left side of a computed column
		if p.arithSym() {
			it, err = p.parseCalc(x)
			if err != nil {
				return selectItem{}, err
			}
		} else if _, isNum := toRat(x); isNum || isLiteral(x) {
			it = selectItem{Lit: &litItem{V: x}}
		} else {
			return selectItem{}, fmt.Errorf("invalid SELECT item %v", op)
		}
	}
	if p.eatKw("AS") {
		alias, err := p.ident()
		if err != nil {
			return selectItem{}, err
		}
		it.Alias = alias
	}
	if (it.Calc != nil || it.Lit != nil) && it.Alias == "" {
		return selectItem{}, fmt.Errorf("a computed or constant column needs a name: ... AS <name>")
	}
	return it, nil
}

func isLiteral(v any) bool {
	switch v.(type) {
	case string, int64, bool, Decimal, nil:
		return true
	}
	return false
}

// arithSym reports whether the next token is a binary arithmetic operator.
func (p *parser) arithSym() bool {
	return p.sym("+") || p.sym("-") || p.sym("*") || p.sym("/")
}

// parseCalc reads "<op> <operand>" after the left operand of a computed column.
func (p *parser) parseCalc(left any) (selectItem, error) {
	op := p.next().val
	right, err := p.parseOperand()
	if err != nil {
		return selectItem{}, err
	}
	switch right.(type) {
	case aggCall, aggArith:
		return selectItem{}, fmt.Errorf("a computed column cannot contain an aggregate; compute it in a CTE")
	}
	return selectItem{Calc: &calcItem{L: left, R: right, Op: op}}, nil
}

// evalCalcItem computes one computed or constant column for a row's node.
func (d *DB) evalCalcItem(root *Node, it selectItem) any {
	if it.Lit != nil {
		return it.Lit.V
	}
	val := func(o any) any {
		if pe, ok := o.(pathExpr); ok {
			if vs := d.evalPath(root, pe.Parts); len(vs) > 0 {
				return vs[0]
			}
			return nil
		}
		return o
	}
	r, ok := arithRat(val(it.Calc.L), it.Calc.Op, val(it.Calc.R))
	if !ok {
		return nil
	}
	if r.IsInt() && r.Num().IsInt64() {
		return r.Num().Int64()
	}
	return Decimal(ratPlainDecimal(r))
}

// expandRow expands multi-link paths with correlation via a trie walk.
func (d *DB) expandRow(root *Node, items []selectItem) []map[string]any {
	// fast path first: all items single-valued paths, no computed columns.
	// (Checking this before splitting calcs/rest avoids two slice
	// allocations per row on the common path.)
	fast := true
	for _, it := range items {
		if it.Path == nil || it.Nested != nil || it.Why || it.Calc != nil || it.Lit != nil {
			fast = false
			break
		}
	}
	if fast {
		row := make(map[string]any, len(items))
		for _, it := range items {
			if v, ok := d.evalPathFast(root, it.Path.Parts); ok {
				row[itemKey(it)] = render(v)
			} else {
				fast = false
				break
			}
		}
		if fast {
			return []map[string]any{row}
		}
	}
	// computed and constant columns come from the row's own node; expand the
	// rest, then add them to every resulting row
	var calcs, rest []selectItem
	for _, it := range items {
		if it.Calc != nil || it.Lit != nil {
			calcs = append(calcs, it)
		} else {
			rest = append(rest, it)
		}
	}
	if len(calcs) > 0 {
		rows := []map[string]any{{}}
		if len(rest) > 0 {
			rows = d.expandRow(root, rest)
		}
		for _, row := range rows {
			for _, c := range calcs {
				row[itemKey(c)] = d.evalCalcItem(root, c)
			}
		}
		return rows
	}
	// simple correlated expansion: branch on first multi-valued path
	// segment by segment using recursion over items' paths.
	type binding struct {
		node  *Node
		vals  map[string]any
		paths map[string][]string // remaining path per item index key
	}
	// collect scalar/nested items separately
	row := map[string]any{}
	var pathItems []selectItem
	for _, it := range items {
		if it.Nested != nil {
			row[itemKey(it)] = d.nestedValue(root, it.Nested)
		} else if it.Path != nil && len(it.Path.Parts) == 1 && it.Path.Parts[0] == "*" {
			for k, v := range root.Fields {
				row[k] = v
			}
			row["id"] = root.ID
		} else if it.Why {
			row["why"] = d.why(root)
			if it.Path != nil {
				vals := d.evalPath(root, it.Path.Parts)
				if len(vals) > 0 {
					row[itemKey(it)] = render(vals[0])
				}
			}
		} else {
			pathItems = append(pathItems, it)
		}
	}
	if len(pathItems) == 0 {
		return []map[string]any{row}
	}
	// recursive expansion
	var rec func(cur map[int][]any, idx int, acc map[string]any) []map[string]any
	// cur: item index -> current values (nodes or scalars) after consumed segments
	// Instead: expand by walking all paths simultaneously segment depth.
	maxDepth := 0
	for _, it := range pathItems {
		if len(it.Path.Parts) > maxDepth {
			maxDepth = len(it.Path.Parts)
		}
	}
	type stateAt struct {
		vals []any // per item current value set (single branch: one value each)
	}
	var walk func(depth int, cur []any) []map[string]any
	walk = func(depth int, cur []any) []map[string]any {
		if depth == maxDepth {
			r := map[string]any{}
			for k, v := range row {
				r[k] = v
			}
			for i, it := range pathItems {
				if cur[i] != nil {
					r[itemKey(it)] = render(cur[i])
				}
			}
			return []map[string]any{r}
		}
		// group items by (parent node identity, segment) to correlate
		type branch struct {
			assign map[int]any
		}
		branches := []branch{{assign: map[int]any{}}}
		// items whose path ended
		for i, it := range pathItems {
			if depth >= len(it.Path.Parts) {
				for bi := range branches {
					branches[bi].assign[i] = cur[i]
				}
			}
		}
		// group active items by parent+segment
		groups := map[string][]int{}
		var groupKeys []string
		for i, it := range pathItems {
			if depth >= len(it.Path.Parts) {
				continue
			}
			parent := cur[i]
			key := fmt.Sprintf("%p|%s", parent, it.Path.Parts[depth])
			if node, ok := parent.(*Node); ok {
				key = fmt.Sprintf("%d|%s", node.ID, it.Path.Parts[depth])
			}
			if _, ok := groups[key]; !ok {
				groupKeys = append(groupKeys, key)
			}
			groups[key] = append(groups[key], i)
		}
		for _, gk := range groupKeys {
			idxs := groups[gk]
			seg := pathItems[idxs[0]].Path.Parts[depth]
			parentNode, _ := cur[idxs[0]].(*Node)
			var vals []any
			if parentNode != nil {
				vals = d.step(parentNode, seg)
			}
			if len(vals) == 0 {
				vals = []any{nil}
			}
			var newBranches []branch
			for _, br := range branches {
				for _, v := range vals {
					nb := branch{assign: map[int]any{}}
					for k, val := range br.assign {
						nb.assign[k] = val
					}
					for _, i := range idxs {
						nb.assign[i] = v
					}
					newBranches = append(newBranches, nb)
				}
			}
			branches = newBranches
		}
		var out []map[string]any
		for _, br := range branches {
			next := make([]any, len(pathItems))
			for i := range pathItems {
				next[i] = br.assign[i]
			}
			out = append(out, walk(depth+1, next)...)
		}
		return out
	}
	init := make([]any, len(pathItems))
	for i := range init {
		init[i] = root
	}
	_ = rec
	return walk(0, init)
}

func itemKey(it selectItem) string {
	if it.Key != "" {
		return it.Key
	}
	if it.Alias != "" {
		return it.Alias
	}
	if it.Nested != nil {
		return it.Nested.Path.Parts[len(it.Nested.Path.Parts)-1]
	}
	if it.Path != nil {
		return it.Path.Parts[len(it.Path.Parts)-1]
	}
	switch x := it.Agg.(type) {
	case aggCall:
		if x.Star {
			return strings.ToLower(x.Fn)
		}
		return strings.ToLower(x.Fn) + "(" + x.Path.Parts[len(x.Path.Parts)-1] + ")"
	case aggArith:
		return strings.ToLower(x.Fn) + "(" + x.L.Parts[len(x.L.Parts)-1] + x.Op + x.R.Parts[len(x.R.Parts)-1] + ")"
	}
	return "value"
}

// resolveItemKeys assigns result keys: rightmost path segment,
// widening with parent segments only when rightmost names collide
// (patient.name + doctor.name stay qualified; patient.name alone
// displays as name).
func resolveItemKeys(items []selectItem) {
	partsOf := func(it selectItem) []string {
		if it.Nested != nil {
			return it.Nested.Path.Parts
		}
		if it.Path != nil {
			return it.Path.Parts
		}
		return nil
	}
	for i := range items {
		if items[i].Nested != nil {
			resolveItemKeys(items[i].Nested.Items)
		}
		if items[i].Alias != "" {
			items[i].Key = items[i].Alias
			continue
		}
		items[i].Key = itemKey(items[i])
	}
	// widen colliding path keys (item lists are short: count by scanning
	// instead of allocating a map per query). Collisions are judged on the
	// keys as they stand at the start of each pass, so both sides of a
	// collision widen together.
	for {
		var dupBuf [16]bool
		dups := dupBuf[:]
		if len(items) > len(dupBuf) {
			dups = make([]bool, len(items))
		} else {
			dups = dups[:len(items)]
		}
		for i := range items {
			for j := range items {
				if j != i && items[j].Key == items[i].Key {
					dups[i] = true
					break
				}
			}
		}
		changed := false
		for i := range items {
			if !dups[i] || items[i].Alias != "" {
				continue
			}
			parts := partsOf(items[i])
			if parts == nil {
				continue
			}
			depth := strings.Count(items[i].Key, ".") + 1
			if depth < len(parts) {
				items[i].Key = strings.Join(parts[len(parts)-depth-1:], ".")
				changed = true
			}
		}
		if !changed {
			break
		}
	}
}

func render(v any) any {
	if n, ok := v.(*Node); ok {
		m := map[string]any{"id": n.ID, "kind": n.Kind}
		for k, val := range n.Fields {
			m[k] = val
		}
		return m
	}
	return v
}

func (d *DB) nestedValue(root *Node, ni *nestedItem) any {
	vals := d.evalPath(root, ni.Path.Parts)
	var out []any
	for _, v := range vals {
		if node, ok := v.(*Node); ok {
			rows := d.expandRow(node, ni.Items)
			for _, r := range rows {
				out = append(out, r)
			}
		} else {
			out = append(out, render(v))
		}
	}
	if out == nil {
		out = []any{}
	}
	return out
}

func (d *DB) groupRows(roots []*Node, items []selectItem, groupBy []pathExpr, rootsMode int) []map[string]any {
	if !d.noColumnar {
		if len(groupBy) == 0 {
			if rows, ok := d.aggregateColumnar(roots, items, rootsMode > 0); ok {
				return rows
			}
		} else if rows, ok := d.groupRowsColumnar(roots, items, groupBy, rootsMode); ok {
			return rows
		}
	}
	if rows, ok := d.groupRowsFast(roots, items, groupBy); ok {
		return rows
	}
	groups := map[string][]*Node{}
	var keys []string
	keyVals := map[string][]any{}
	for _, n := range roots {
		var parts []string
		var vals []any
		for _, g := range groupBy {
			var v any
			if fv, ok := d.evalPathFast(n, g.Parts); ok {
				v = render(fv)
			} else if vs := d.evalPath(n, g.Parts); len(vs) > 0 {
				v = render(vs[0])
			}
			vals = append(vals, v)
			parts = append(parts, sprintVal(v))
		}
		key := strings.Join(parts, "\x00")
		if _, ok := groups[key]; !ok {
			keys = append(keys, key)
			keyVals[key] = vals
		}
		groups[key] = append(groups[key], n)
	}
	if len(groupBy) == 0 {
		keys = []string{""}
		groups[""] = roots
	}
	sort.Strings(keys)
	var rows []map[string]any
	for _, key := range keys {
		grp := groups[key]
		row := map[string]any{"__roots": grp}
		for i, g := range groupBy {
			row[g.Parts[len(g.Parts)-1]] = keyVals[key][i]
		}
		for _, it := range items {
			if it.Agg != nil {
				row[itemKey(it)] = d.evalAgg(grp, it.Agg)
			} else if it.Path != nil {
				// group key already set; otherwise first value
				k := itemKey(it)
				if _, ok := row[k]; !ok && len(grp) > 0 {
					vs := d.evalPath(grp[0], it.Path.Parts)
					if len(vs) > 0 {
						row[k] = render(vs[0])
					}
				}
			}
		}
		rows = append(rows, row)
	}
	return rows
}

func (d *DB) evalAgg(roots []*Node, agg any) any {
	switch x := agg.(type) {
	case aggCall:
		if x.Star || x.Fn == "COUNT" && x.Path == nil {
			return int64(len(roots))
		}
		var rats []*big.Rat
		var raw []any
		for _, n := range roots {
			if fv, ok := d.evalPathFast(n, x.Path.Parts); ok {
				raw = append(raw, fv)
				if r, ok2 := toRat(fv); ok2 {
					rats = append(rats, r)
				}
				continue
			}
			for _, v := range d.evalPath(n, x.Path.Parts) {
				raw = append(raw, v)
				if r, ok := toRat(v); ok {
					rats = append(rats, r)
				}
			}
		}
		return aggReduceRat(x.Fn, rats, raw)
	case aggArith:
		var rats []*big.Rat
		for _, n := range roots {
			lvs := d.evalPath(n, x.L.Parts)
			rvs := d.evalPath(n, x.R.Parts)
			// correlated by expansion order: pair by index when lengths match,
			// else cartesian within root (documented simplification)
			if len(lvs) == len(rvs) {
				for i := range lvs {
					if r, ok := arithRat(lvs[i], x.Op, rvs[i]); ok {
						rats = append(rats, r)
					}
				}
			} else {
				for _, l := range lvs {
					for _, r := range rvs {
						if v, ok := arithRat(l, x.Op, r); ok {
							rats = append(rats, v)
						}
					}
				}
			}
		}
		return aggReduceRat(x.Fn, rats, nil)
	}
	return nil
}

func arith(a float64, op string, b float64) float64 {
	switch op {
	case "*":
		return a * b
	case "+":
		return a + b
	case "-":
		return a - b
	case "/":
		if b != 0 {
			return a / b
		}
	}
	return 0
}

// havingRootsMode: 0 no HAVING, 1 representative+count suffices
// (COUNT(*) and path predicates), 2 every member node is needed.
func havingRootsMode(e expr) int {
	if e == nil {
		return 0
	}
	switch x := e.(type) {
	case binExpr:
		if havingRootsMode(x.L) == 2 || havingRootsMode(x.R) == 2 {
			return 2
		}
		return 1
	case cmpExpr:
		for _, o := range [2]any{x.L, x.R} {
			switch v := o.(type) {
			case aggCall:
				if !v.Star && v.Path != nil {
					return 2
				}
			case aggArith:
				return 2
			case pathExpr:
			default:
				// literals are fine; anything else (subqueries) is not
				// evaluated from a representative
				switch o.(type) {
				case nil, string, int64, int, float64, bool, Decimal:
				default:
					return 2
				}
			}
		}
		return 1
	}
	return 2
}

func (d *DB) evalHaving(grp []*Node, count int64, e expr) bool {
	switch x := e.(type) {
	case binExpr:
		switch x.Op {
		case "AND":
			return d.evalHaving(grp, count, x.L) && d.evalHaving(grp, count, x.R)
		case "OR":
			return d.evalHaving(grp, count, x.L) || d.evalHaving(grp, count, x.R)
		case "NOT":
			return !d.evalHaving(grp, count, x.L)
		}
	case cmpExpr:
		lv := d.havingOperand(grp, count, x.L)
		rv := d.havingOperand(grp, count, x.R)
		return compareVals(lv, rv, x.Op)
	}
	return false
}
func (d *DB) havingOperand(grp []*Node, count int64, o any) any {
	switch x := o.(type) {
	case aggCall:
		if count >= 0 && (x.Star || x.Fn == "COUNT" && x.Path == nil) {
			return count
		}
		return d.evalAgg(grp, x)
	case aggArith:
		return d.evalAgg(grp, x)
	case pathExpr:
		if len(grp) > 0 {
			vs := d.evalPath(grp[0], x.Parts)
			if len(vs) > 0 {
				return vs[0]
			}
		}
		return nil
	default:
		return o
	}
}

func (d *DB) stateAsOfTx(tx int64) *state {
	st := newState()
	for _, rec := range d.history {
		if rec.Tx > tx {
			break
		}
		if rec.State != nil {
			st = rec.State.clone()
		} else {
			applyDelta(st, rec.Delta)
		}
	}
	return st
}
func (d *DB) stateAsOfTime(ts time.Time) *state {
	st := newState()
	for _, rec := range d.history {
		if rec.Time.After(ts) {
			break
		}
		if rec.State != nil {
			st = rec.State.clone()
		} else {
			applyDelta(st, rec.Delta)
		}
	}
	return st
}

// History returns the transaction statements that touched a node kind/id.
func (d *DB) why(n *Node) string {
	var parts []string
	for _, rec := range d.history {
		var node *Node
		var ok bool
		if rec.Delta != nil {
			node, ok = rec.Delta.Nodes[n.ID]
		} else if rec.State != nil {
			node, ok = rec.State.Nodes[n.ID]
		}
		if ok {
			parts = append(parts, fmt.Sprintf("tx%d %s: %s#%d fields=%v links=%v deleted=%v",
				rec.Tx, rec.Time.Format(time.RFC3339), node.Kind, node.ID, node.Fields, node.Links, node.Deleted))
		}
	}
	if len(parts) == 0 {
		return "no history (uncommitted or in-memory new node)"
	}
	return strings.Join(parts, "\n")
}

// pow10 holds 10^0 .. 10^18, the powers that fit an int64.
var pow10 = [...]int64{1, 10, 100, 1000, 10000, 100000, 1000000, 10000000, 100000000,
	1000000000, 10000000000, 100000000000, 1000000000000, 10000000000000,
	100000000000000, 1000000000000000, 10000000000000000, 100000000000000000,
	1000000000000000000}

// decimalRat converts canonical decimal text to an exact rational. Plain
// decimals of up to 18 digits (the common case) are parsed by hand into an
// int64 numerator over a power of ten; anything else (exponents, longer
// digits strings) goes through big.Rat.SetString. There is deliberately no
// cache: a package-level map is a data race between databases and grows
// without bound, and the fast parse is cheaper than the map lookup was.
func decimalRat(s string) (*big.Rat, bool) {
	i, neg := 0, false
	if i < len(s) && (s[i] == '-' || s[i] == '+') {
		neg = s[i] == '-'
		i++
	}
	var num int64
	digits, scale := 0, -1
	for ; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= '0' && c <= '9':
			if digits >= 18 {
				return slowRat(s)
			}
			num = num*10 + int64(c-'0')
			digits++
			if scale >= 0 {
				scale++
			}
		case c == '.' && scale < 0:
			scale = 0
		default:
			return slowRat(s)
		}
	}
	if digits == 0 {
		return nil, false
	}
	if scale < 0 {
		scale = 0
	}
	if neg {
		num = -num
	}
	return big.NewRat(num, pow10[scale]), true
}

func toRat(v any) (*big.Rat, bool) {
	switch x := v.(type) {
	case int64:
		return big.NewRat(x, 1), true
	case Decimal:
		return decimalRat(string(x))
	case float64:
		return new(big.Rat).SetFloat64(x), true
	case string:
		return decimalRat(x)
	}
	return nil, false
}
func arithRat(a any, op string, b any) (*big.Rat, bool) {
	ra, ok1 := toRat(a)
	rb, ok2 := toRat(b)
	if !ok1 || !ok2 {
		return nil, false
	}
	switch op {
	case "*":
		return new(big.Rat).Mul(ra, rb), true
	case "+":
		return new(big.Rat).Add(ra, rb), true
	case "-":
		return new(big.Rat).Sub(ra, rb), true
	case "/":
		if rb.Sign() == 0 {
			return nil, false
		}
		return new(big.Rat).Quo(ra, rb), true
	}
	return nil, false
}
func ratDecimal(r *big.Rat) Decimal {
	if r.IsInt() {
		return Decimal(r.Num().String())
	}
	f, _ := r.Float64()
	s := strconv.FormatFloat(f, 'f', -1, 64)
	// exact when denominator is 2/5-smooth within float precision;
	// otherwise return fraction-exact decimal expansion to 20 places
	if back, ok := new(big.Rat).SetString(s); ok && back.Cmp(r) == 0 {
		return Decimal(s)
	}
	return Decimal(r.FloatString(20))
}
func aggReduceRat(fn string, vals []*big.Rat, raw []any) any {
	switch fn {
	case "COUNT":
		if raw != nil {
			return int64(len(raw))
		}
		return int64(len(vals))
	case "SUM", "AVG":
		s := new(big.Rat)
		for _, v := range vals {
			s.Add(s, v)
		}
		if fn == "AVG" {
			if len(vals) == 0 {
				return nil
			}
			s.Quo(s, big.NewRat(int64(len(vals)), 1))
		}
		return ratDecimal(s)
	case "MIN", "MAX":
		if len(vals) == 0 {
			return nil
		}
		m := vals[0]
		for _, v := range vals {
			if fn == "MIN" && v.Cmp(m) < 0 || fn == "MAX" && v.Cmp(m) > 0 {
				m = v
			}
		}
		return ratDecimal(m)
	}
	return nil
}

// evalPathFast resolves single-valued paths (field, role.field)
// without slice allocation.
func (d *DB) evalPathFast(n *Node, parts []string) (any, bool) {
	cur := n
	for i, seg := range parts {
		k := d.st.Kinds[cur.Kind]
		if k == nil {
			return nil, false
		}
		f := k.field(seg)
		if f == nil {
			return nil, false
		}
		if f.Link {
			ids := cur.Links[f.Name]
			if len(ids) != 1 {
				return nil, false
			}
			next := d.st.Nodes[ids[0]]
			if next == nil || next.Deleted {
				return nil, false
			}
			if i == len(parts)-1 {
				return next, true
			}
			cur = next
			continue
		}
		if i != len(parts)-1 {
			return nil, false
		}
		v, ok := cur.Fields[f.Name]
		return v, ok
	}
	return cur, true
}

// groupRowsFast: one pass over roots, accumulators per group.
func (d *DB) groupRowsFast(roots []*Node, items []selectItem, groupBy []pathExpr) ([]map[string]any, bool) {
	if len(groupBy) != 1 {
		return nil, false
	}
	type acc struct {
		keyVal any
		roots  []*Node
		sums   []int64 // scaled by 1e6, exact for <=6dp decimals
		counts []int64
		mins   []int64
		maxs   []int64
		hasMM  []bool
	}
	groups := map[string]*acc{}
	var order []string
	var rootKind *Kind
	if len(roots) > 0 {
		rootKind = d.st.Kinds[roots[0].Kind]
	}
	groupPlan := d.planPath(rootKind, groupBy[0].Parts)
	aggPlans := make([][]*Field, len(items))
	for i, it := range items {
		if call, isCall := it.Agg.(aggCall); isCall && call.Path != nil {
			aggPlans[i] = d.planPath(rootKind, call.Path.Parts)
		}
	}
	for _, n := range roots {
		kv, ok := d.evalPlan(n, groupPlan)
		if !ok {
			return nil, false
		}
		key, _ := kv.(string)
		if key == "" {
			key = fmt.Sprint(render(kv))
		}
		a, exists := groups[key]
		if !exists {
			a = &acc{keyVal: render(kv),
				sums: make([]int64, len(items)), counts: make([]int64, len(items)),
				mins: make([]int64, len(items)), maxs: make([]int64, len(items)),
				hasMM: make([]bool, len(items))}
			groups[key] = a
			order = append(order, key)
		}
		a.roots = append(a.roots, n)
		for i, it := range items {
			if it.Agg == nil {
				continue
			}
			call, isCall := it.Agg.(aggCall)
			if !isCall {
				return nil, false
			}
			if call.Star || call.Path == nil {
				a.counts[i]++
				continue
			}
			v, ok := d.evalPlan(n, aggPlans[i])
			if !ok {
				return nil, false
			}
			scaled, ok := toScaled(v)
			if !ok {
				return nil, false // fall back to exact Rat path
			}
			if cur := a.sums[i]; (scaled > 0 && cur > math.MaxInt64-scaled) || (scaled < 0 && cur < math.MinInt64-scaled) {
				return nil, false // the running sum would overflow int64: exact path
			}
			a.sums[i] += scaled
			a.counts[i]++
			if !a.hasMM[i] || scaled < a.mins[i] {
				a.mins[i] = scaled
			}
			if !a.hasMM[i] || scaled > a.maxs[i] {
				a.maxs[i] = scaled
			}
			a.hasMM[i] = true
		}
	}
	sort.Strings(order)
	var rows []map[string]any
	for _, key := range order {
		a := groups[key]
		row := map[string]any{"__roots": a.roots, groupBy[0].Parts[len(groupBy[0].Parts)-1]: a.keyVal}
		for i, it := range items {
			if it.Agg == nil {
				continue
			}
			call := it.Agg.(aggCall)
			switch call.Fn {
			case "COUNT":
				row[itemKey(it)] = a.counts[i]
			case "SUM":
				row[itemKey(it)] = scaledDecimal(a.sums[i])
			case "AVG":
				if a.counts[i] > 0 {
					row[itemKey(it)] = scaledAvgDecimal(a.sums[i], a.counts[i])
				}
			case "MIN":
				if a.hasMM[i] {
					row[itemKey(it)] = scaledDecimal(a.mins[i])
				}
			case "MAX":
				if a.hasMM[i] {
					row[itemKey(it)] = scaledDecimal(a.maxs[i])
				}
			}
		}
		rows = append(rows, row)
	}
	return rows, true
}

// planPath resolves path segments to fields once.
func (d *DB) planPath(rootKind *Kind, parts []string) []*Field {
	if rootKind == nil {
		return nil
	}
	var steps []*Field
	cur := rootKind
	for _, seg := range parts {
		f := cur.field(seg)
		if f == nil {
			return nil
		}
		steps = append(steps, f)
		if f.Link {
			next, err := d.kind(f.Type)
			if err != nil {
				return nil
			}
			cur = next
		}
	}
	return steps
}
func (d *DB) evalPlan(n *Node, steps []*Field) (any, bool) {
	if steps == nil {
		return nil, false
	}
	cur := n
	for i, f := range steps {
		if f.Link {
			ids := cur.Links[f.Name]
			if len(ids) != 1 {
				return nil, false
			}
			next := d.st.Nodes[ids[0]]
			if next == nil || next.Deleted {
				return nil, false
			}
			if i == len(steps)-1 {
				return next, true
			}
			cur = next
			continue
		}
		v, ok := cur.Fields[f.Name]
		return v, ok
	}
	return cur, true
}

// toScaled converts int/decimal (<=6 fractional digits) to int64 micro-units.
func toScaled(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		if x > math.MaxInt64/1000000-1 || x < math.MinInt64/1000000+1 {
			return 0, false
		}
		return x * 1000000, true
	case Decimal:
		s := string(x)
		neg := false
		if strings.HasPrefix(s, "-") {
			neg = true
			s = s[1:]
		}
		parts := strings.SplitN(s, ".", 2)
		whole, err := strconv.ParseInt(parts[0], 10, 64)
		if err != nil {
			return 0, false
		}
		frac := int64(0)
		if len(parts) == 2 {
			if len(parts[1]) > 6 {
				return 0, false
			}
			f := parts[1] + strings.Repeat("0", 6-len(parts[1]))
			frac, err = strconv.ParseInt(f, 10, 64)
			if err != nil {
				return 0, false
			}
		}
		if whole > math.MaxInt64/1000000-1 || whole < 0 {
			return 0, false // would overflow the scaled representation: exact path
		}
		out := whole*1000000 + frac
		if neg {
			out = -out
		}
		return out, true
	}
	return 0, false
}

// scaledDecimal renders micro-units (v/1e6) in one allocation: digits are
// built in a stack buffer instead of FormatInt+Sprintf+concatenation.
func scaledDecimal(v int64) Decimal {
	var buf [32]byte
	b := buf[:0]
	if v < 0 {
		b = append(b, '-')
		v = -v
	}
	whole, frac := v/1000000, v%1000000
	b = strconv.AppendInt(b, whole, 10)
	if frac != 0 {
		b = append(b, '.')
		var f [6]byte
		for i := 5; i >= 0; i-- {
			f[i] = byte('0' + frac%10)
			frac /= 10
		}
		end := 6
		for f[end-1] == '0' {
			end--
		}
		b = append(b, f[:end]...)
	}
	return Decimal(string(b))
}

// scaledAvgDecimal renders sum/(count*1e6) exactly as
// ratDecimal(big.NewRat(sum, count*1000000)) does, in one allocation for
// the common cases instead of big.Rat arithmetic per group:
//   - an exact scaled quotient is scaledDecimal;
//   - a decimal expansion that terminates within 15 significant digits is
//     the exact string ratDecimal returns (its float round-trip check
//     passes on the exact decimal);
//   - a non-terminating expansion always takes ratDecimal's
//     FloatString(20) branch (a shortest-float string is a terminating
//     decimal, never equal to a non-terminating rational), so the digits
//     are generated directly, rounded half away from zero at 20 places.
//
// Anything else (long terminating expansions, overflow territory) falls
// back to the big.Rat path.
func scaledAvgDecimal(sum, count int64) Decimal {
	if count <= 0 || sum == math.MinInt64 {
		return ratDecimal(big.NewRat(sum, count*1000000))
	}
	if sum%count == 0 {
		return scaledDecimal(sum / count)
	}
	neg := sum < 0
	a := sum
	if neg {
		a = -a
	}
	q, r := a/count, a%count // scaled units and remainder: value = (q + r/count)/1e6
	whole, fracUnits := q/1000000, q%1000000
	// Decimal digits after the point: 6 from fracUnits, then the expansion
	// of r/count. Generate expansion digits 1..15 (decimal places 7..21)
	// plus a sticky bit for anything beyond.
	var exp [15]byte
	rem := r
	terminated := false
	for i := range exp {
		rem *= 10
		exp[i] = byte('0' + rem/count)
		rem %= count
		if rem == 0 {
			terminated = true
			// zero-fill the rest (already zero bytes, not '0')
			for j := i + 1; j < len(exp); j++ {
				exp[j] = '0'
			}
			break
		}
	}
	var buf [64]byte
	b := buf[:0]
	if neg {
		b = append(b, '-')
	}
	if terminated {
		// Exact expansion: whole.fracUnits(6) + exp up to its last non-zero.
		last := len(exp) - 1
		for last >= 0 && exp[last] == '0' {
			last--
		}
		sig := 0
		for w := whole; w > 0; w /= 10 {
			sig++
		}
		fracDigits := 6 + last + 1
		if sig+fracDigits > 15 {
			return ratDecimal(big.NewRat(sum, count*1000000))
		}
		b = strconv.AppendInt(b, whole, 10)
		b = append(b, '.')
		var f [6]byte
		fu := fracUnits
		for i := 5; i >= 0; i-- {
			f[i] = byte('0' + fu%10)
			fu /= 10
		}
		b = append(b, f[:]...)
		if last >= 0 {
			b = append(b, exp[:last+1]...)
		}
		for len(b) > 0 && b[len(b)-1] == '0' {
			b = b[:len(b)-1]
		}
		if len(b) > 0 && b[len(b)-1] == '.' {
			b = b[:len(b)-1]
		}
		return Decimal(string(b))
	}
	// Non-terminating: 20 decimal places, rounded half away from zero.
	// Places 1..6 are fracUnits, 7..20 are exp[0..13]; exp[14] and the
	// sticky remainder decide rounding.
	var digits [20]byte
	fu := fracUnits
	for i := 5; i >= 0; i-- {
		digits[i] = byte('0' + fu%10)
		fu /= 10
	}
	copy(digits[6:], exp[:14])
	roundUp := exp[14] > '5' || (exp[14] == '5' && rem > 0)
	// exp[14]=='5' with rem==0 cannot happen here (that would terminate),
	// but a tie rounds away from zero either way.
	if exp[14] == '5' {
		roundUp = true
	}
	if roundUp {
		i := 19
		for i >= 0 && digits[i] == '9' {
			digits[i] = '0'
			i--
		}
		if i < 0 {
			whole++
		} else {
			digits[i]++
		}
	}
	b = strconv.AppendInt(b, whole, 10)
	b = append(b, '.')
	b = append(b, digits[:]...)
	return Decimal(string(b))
}

// parseCount reads a LIMIT or OFFSET operand: an integer literal or a bound
// parameter (? or :name), never negative.
func (p *parser) parseCount(what string) (int, error) {
	v, err := p.parseValue()
	if err != nil {
		return 0, fmt.Errorf("%s needs a non-negative integer: %w", what, err)
	}
	n, ok := v.(int64)
	if !ok || n < 0 || n > int64(^uint(0)>>1) {
		return 0, fmt.Errorf("%s needs a non-negative integer, got %v", what, v)
	}
	return int(n), nil
}

func slowRat(s string) (*big.Rat, bool) {
	r, ok := new(big.Rat).SetString(s)
	return r, ok
}

// renameGroupKeys applies a select-list alias to a grouped path column:
// SELECT product.name AS product ... GROUP BY product.name must return the
// key as "product", not under the path's last segment. The group paths put the
// key under that last segment, so move it to the name the item asks for.
func renameGroupKeys(rows []map[string]any, items []selectItem, groupBy []pathExpr) {
	for _, it := range items {
		if it.Path == nil || it.Agg != nil {
			continue
		}
		want := itemKey(it)
		for _, g := range groupBy {
			last := g.Parts[len(g.Parts)-1]
			if want == last || strings.Join(g.Parts, ".") != strings.Join(it.Path.Parts, ".") {
				continue
			}
			stillNeeded := false // another select item may use the plain last-segment name
			for _, other := range items {
				if other.Path != nil && itemKey(other) == last {
					stillNeeded = true
				}
			}
			for _, r := range rows {
				if v, ok := r[last]; ok {
					r[want] = v
					if !stillNeeded {
						delete(r, last)
					}
				}
			}
		}
	}
}

// columnNames lists the result keys of a select list in the order written, so a
// client can print columns in that order (result rows are maps).
func columnNames(items []selectItem) []string {
	// Item lists are short: linear dedup beats a map allocation per query.
	cols := make([]string, 0, len(items))
	for _, it := range items {
		k := itemKey(it)
		seen := false
		for _, c := range cols {
			if c == k {
				seen = true
				break
			}
		}
		if !seen {
			cols = append(cols, k)
		}
	}
	return cols
}

// takeSubErr returns and clears an error raised inside an IN (SELECT ...) subquery.
func (d *DB) takeSubErr() error {
	err := d.subErr
	d.subErr = nil
	return err
}
