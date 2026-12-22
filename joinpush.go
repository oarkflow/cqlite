package cqlite

import (
	"sort"

	"github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
)

// Filters pushed into join inputs.
//
// A join used to materialise every row of every table before the WHERE clause
// ran, so `customers JOIN orders WHERE c.id = 7` cost the size of both tables.
// Conjuncts of the WHERE clause that compare one column of one table with
// constants (=, <, <=, >, >=, IN, BETWEEN) are applied while that table's rows
// are read, using an index for equalities. Such a conjunct rejects NULL, so it
// removes the same final rows whether the table is on the preserved or the
// null-extended side of an outer join; the whole WHERE still runs afterwards.
//
// A small left side also narrows the right table: when the ON clause equates a
// left column with an indexed column of the right table, only the right rows
// whose key appears on the left are read (the ON clause still decides each pair).

type leafFilter struct {
	keep         func(rowVersion) bool
	positions    []int
	hasPositions bool
}

type leafCond struct {
	col  string
	op   lexer.TokenType // EQ, LT, LTE, GT, GTE, or IN / BETWEEN marked by vals
	vals []any
	in   bool
	lo   any
	hi   any
	btw  bool
}

func splitConjuncts(e ast.Expr) []ast.Expr {
	if e == nil {
		return nil
	}
	if b, ok := e.(*ast.BinaryExpr); ok && b.Op == lexer.AND {
		return append(splitConjuncts(b.Left), splitConjuncts(b.Right)...)
	}
	return []ast.Expr{e}
}

type joinLeaf struct {
	ref   *ast.SimpleTable
	alias string
	table *catalog.Table
}

func collectLeaves(refs []ast.TableRef, out *[]joinLeaf, s *persistedState, opaque *bool) {
	for _, ref := range refs {
		switch r := ref.(type) {
		case *ast.SimpleTable:
			name := qname(r.Name)
			n := catalog.Normalize(name)
			_, isCTE := s.ctes[n]
			t, ok := s.Catalog.Table(name)
			if _, vt := hasVirtualTables(s, name); isCTE || vt || !ok || isSchemaTableName(name) || s.Tables[n] == nil {
				*opaque = true
				continue
			}
			alias := n
			if r.Alias != nil {
				alias = catalog.Normalize(r.Alias.Unquoted)
			}
			*out = append(*out, joinLeaf{ref: r, alias: alias, table: t})
		case *ast.JoinTable:
			collectLeaves([]ast.TableRef{r.Left, r.Right}, out, s, opaque)
		default:
			*opaque = true
		}
	}
}

// computeLeafFilters installs per-table filters derived from where.
// after holds further conjuncts (ON terms) that filter their table but must not
// seed the propagation below: they are usually unselective, and treating one as
// the reason to collect another table's join keys scans the whole table.
func computeLeafFilters(s *persistedState, refs []ast.TableRef, where ast.Expr, args []any, after ...ast.Expr) {
	s.leafKeep = nil
	s.leafCovered = where == nil && len(after) == 0
	if (where == nil && len(after) == 0) || len(s.outerRows) > 0 {
		return
	}
	var leaves []joinLeaf
	opaque := false
	collectLeaves(refs, &leaves, s, &opaque)
	if len(leaves) == 0 || (len(leaves) == 1 && !opaque) {
		return
	}
	resolve := func(e ast.Expr) (int, string, bool) {
		var qual, col string
		switch x := e.(type) {
		case *ast.Ident:
			col = catalog.Normalize(x.Unquoted)
		case *ast.QualifiedIdent:
			if n := len(x.Parts); n >= 2 {
				qual, col = catalog.Normalize(x.Parts[n-2].Unquoted), catalog.Normalize(x.Parts[n-1].Unquoted)
			} else {
				return 0, "", false
			}
		default:
			return 0, "", false
		}
		if col == "rowid" || col == "_rowid_" || col == "oid" {
			return 0, "", false
		}
		found := -1
		for i, lf := range leaves {
			if qual != "" && lf.alias != qual {
				continue
			}
			if _, _, ok := lf.table.Column(col); !ok {
				continue
			}
			if found >= 0 {
				return 0, "", false // ambiguous
			}
			found = i
		}
		if found < 0 || (qual == "" && opaque) {
			return 0, "", false
		}
		return found, col, true
	}
	constant := func(e ast.Expr) (any, bool) {
		if !isConstantExpr(e) {
			return nil, false
		}
		if _, isNull := e.(*ast.NullLit); isNull {
			return nil, false
		}
		v, err := evalExpr(e, nil, &binder{args: args})
		if err != nil || v == nil {
			return nil, false
		}
		return v, true
	}
	conds := make([][]leafCond, len(leaves))
	handled := 0 // conjuncts turned into leaf conditions
	flip := map[lexer.TokenType]lexer.TokenType{lexer.EQ: lexer.EQ, lexer.LT: lexer.GT, lexer.LTE: lexer.GTE, lexer.GT: lexer.LT, lexer.GTE: lexer.LTE}
	add := func(c ast.Expr) {
		switch x := c.(type) {
		case *ast.BinaryExpr:
			if _, ok := flip[x.Op]; !ok {
				return
			}
			if i, col, ok := resolve(x.Left); ok {
				if v, ok := constant(x.Right); ok {
					conds[i] = append(conds[i], leafCond{col: col, op: x.Op, vals: []any{v}})
					handled++
				}
			} else if i, col, ok := resolve(x.Right); ok {
				if v, ok := constant(x.Left); ok {
					conds[i] = append(conds[i], leafCond{col: col, op: flip[x.Op], vals: []any{v}})
					handled++
				}
			}
		case *ast.InExpr:
			if x.Not || x.Subq != nil || len(x.List) == 0 {
				return
			}
			i, col, ok := resolve(x.Expr)
			if !ok {
				return
			}
			var vals []any
			all := true
			for _, it := range x.List {
				v, ok := constant(it)
				if !ok {
					all = false
					break
				}
				vals = append(vals, v)
			}
			if all {
				conds[i] = append(conds[i], leafCond{col: col, in: true, vals: vals})
				handled++
			}
		case *ast.BetweenExpr:
			if x.Not {
				return
			}
			i, col, ok := resolve(x.Expr)
			if !ok {
				return
			}
			lo, ok1 := constant(x.Lo)
			hi, ok2 := constant(x.Hi)
			if ok1 && ok2 {
				conds[i] = append(conds[i], leafCond{col: col, btw: true, lo: lo, hi: hi})
				handled++
			}
		}
	}
	var whereTerms []ast.Expr
	if where != nil {
		whereTerms = splitConjuncts(where)
	}
	for _, c := range whereTerms {
		add(c)
	}
	// Propagate WHERE filters through plain inner-join equalities before row
	// contexts are built. For example, d.name = ? plus d.id = rx.doctor_id
	// becomes an indexed filter on rx.doctor_id. This prevents materialising a
	// map-backed context for every fact row when only a small subset can match.
	initial := make([]bool, len(leaves))
	derived := make([]bool, len(leaves))
	for i := range conds {
		initial[i] = len(conds[i]) != 0
	}
	type leafJoinEdge struct {
		left, right int
		leftCol     string
		rightCol    string
	}
	var edges []leafJoinEdge
	var collectEdges func(ast.TableRef)
	collectEdges = func(ref ast.TableRef) {
		join, ok := ref.(*ast.JoinTable)
		if !ok {
			return
		}
		collectEdges(join.Left)
		collectEdges(join.Right)
		if join.Kind != ast.InnerJoin || join.On == nil {
			return
		}
		for _, conjunct := range splitConjuncts(join.On) {
			eq, ok := conjunct.(*ast.BinaryExpr)
			if !ok || eq.Op != lexer.EQ {
				continue
			}
			li, lc, lok := resolve(eq.Left)
			ri, rc, rok := resolve(eq.Right)
			if !lok || !rok || li == ri {
				continue
			}
			leftColumn, _, leftOK := leaves[li].table.Column(lc)
			rightColumn, _, rightOK := leaves[ri].table.Column(rc)
			if !leftOK || !rightOK || columnCollation(leaves[li].table, lc) != "BINARY" || columnCollation(leaves[ri].table, rc) != "BINARY" || leftColumn.Type != rightColumn.Type {
				continue
			}
			edges = append(edges, leafJoinEdge{left: li, right: ri, leftCol: lc, rightCol: rc})
		}
	}
	for _, ref := range refs {
		collectEdges(ref)
	}
	for _, edge := range edges {
		if (initial[edge.left] || derived[edge.left]) && !initial[edge.right] {
			if vals := filteredJoinValues(s, leaves[edge.left], conds[edge.left], edge.leftCol, 16384); len(vals) > 0 {
				conds[edge.right] = append(conds[edge.right], leafCond{col: edge.rightCol, in: true, vals: vals})
				derived[edge.right] = true
			}
		}
		if (initial[edge.right] || derived[edge.right]) && !initial[edge.left] {
			if vals := filteredJoinValues(s, leaves[edge.right], conds[edge.right], edge.rightCol, 16384); len(vals) > 0 {
				conds[edge.left] = append(conds[edge.left], leafCond{col: edge.leftCol, in: true, vals: vals})
				derived[edge.left] = true
			}
		}
	}
	for _, c := range after {
		add(c)
	}
	s.leafCovered = handled == len(whereTerms)+len(after)
	for i, lf := range leaves {
		if len(conds[i]) == 0 {
			continue
		}
		f := makeLeafFilter(s, lf, conds[i])
		if s.leafKeep == nil {
			s.leafKeep = map[*ast.SimpleTable]*leafFilter{}
		}
		s.leafKeep[lf.ref] = f
	}
}

func filteredJoinValues(s *persistedState, leaf joinLeaf, conds []leafCond, col string, limit int) []any {
	if len(conds) == 0 || limit <= 0 {
		return nil
	}
	data := s.Tables[catalog.Normalize(leaf.table.Name)]
	if data == nil {
		return nil
	}
	filter := makeLeafFilter(s, leaf, conds)
	values := make([]any, 0, min(limit, 16))
	overflow := false
	add := func(row rowVersion) bool {
		if row.Deleted != 0 || filter.keep != nil && !filter.keep(row) {
			return true
		}
		value := row.value(leaf.table, col)
		if value == nil {
			return true
		}
		values = append(values, value)
		if len(values) > limit {
			overflow = true
			return false
		}
		return true
	}
	if filter.hasPositions {
		for _, pos := range filter.positions {
			if pos >= 0 && pos < data.Rows.Len() && !add(data.Rows.At(pos)) {
				break
			}
		}
	} else {
		for _, row := range data.Rows.All() {
			if !add(row) {
				break
			}
		}
	}
	if overflow {
		return nil // never truncate an IN filter and change query results
	}
	return values
}

func makeLeafFilter(s *persistedState, lf joinLeaf, conds []leafCond) *leafFilter {
	t := lf.table
	inSets := make([]map[any]struct{}, len(conds))
	for i, cond := range conds {
		if !cond.in {
			continue
		}
		set := make(map[any]struct{}, len(cond.vals))
		collation := columnCollation(t, cond.col)
		fast := true
		for _, value := range cond.vals {
			key := coerceForColumn(t, cond.col, value)
			if collation != "BINARY" {
				fast = false
				break
			}
			switch key.(type) {
			case nil, bool, int, int64, float64, string:
				set[key] = struct{}{}
			default:
				fast = false
			}
			if !fast {
				break
			}
		}
		if fast {
			inSets[i] = set
		}
	}
	cmp := func(row rowVersion, col string, v any) (int, bool) {
		return compareSQLite(row.value(t, col), coerceForColumn(t, col, v), columnCollation(t, col))
	}
	f := &leafFilter{keep: func(row rowVersion) bool {
		for i, c := range conds {
			switch {
			case c.in:
				match := false
				if set := inSets[i]; set != nil {
					_, match = set[coerceForColumn(t, c.col, row.value(t, c.col))]
				} else {
					for _, value := range c.vals {
						if k, ok := cmp(row, c.col, value); ok && k == 0 {
							match = true
							break
						}
					}
				}
				if !match {
					return false
				}
			case c.btw:
				lo, ok1 := cmp(row, c.col, c.lo)
				hi, ok2 := cmp(row, c.col, c.hi)
				if !ok1 || !ok2 || lo < 0 || hi > 0 {
					return false
				}
			default:
				k, ok := cmp(row, c.col, c.vals[0])
				if !ok {
					return false
				}
				switch c.op {
				case lexer.EQ:
					if k != 0 {
						return false
					}
				case lexer.LT:
					if k >= 0 {
						return false
					}
				case lexer.LTE:
					if k > 0 {
						return false
					}
				case lexer.GT:
					if k <= 0 {
						return false
					}
				case lexer.GTE:
					if k < 0 {
						return false
					}
				}
			}
		}
		return true
	}}
	// An equality on the primary key or an indexed column narrows the scan.
	data := s.Tables[catalog.Normalize(t.Name)]
	if data == nil || data.runtimeDeferred() {
		return f
	}
	for _, c := range conds {
		if !c.in && c.op != lexer.EQ || c.btw {
			continue
		}
		if pos, ok := equalityPositions(s, t, data, c.col, c.vals); ok {
			f.positions, f.hasPositions = pos, true
			break
		}
	}
	return f
}

// equalityPositions looks up the rows whose col equals one of vals.
func equalityPositions(s *persistedState, t *catalog.Table, data *tableData, col string, vals []any) ([]int, bool) {
	out := make([]int, 0, len(vals))
	if isPrimaryKeyColumn(t, col) {
		for _, v := range vals {
			id, ok := asInt(coerceForColumn(t, col, v))
			if !ok {
				continue
			}
			if pos, ok := data.lookupRowID(id); ok {
				out = append(out, pos)
			}
		}
	} else {
		idx := usableIndexForColumn(s, t.Name, col)
		if idx == "" {
			cidx := compositeLeadingIndex(s, t.Name, col)
			if cidx == "" {
				return nil, false
			}
			for _, v := range vals {
				if v = coerceForColumn(t, col, v); v != nil {
					out = append(out, data.lookupEqualLeading(t, col, cidx, v)...)
				}
			}
		} else {
			for _, v := range vals {
				out = append(out, data.lookupEqual(t, col, idx, coerceForColumn(t, col, v))...)
			}
		}
	}
	sort.Ints(out)
	w := 0
	for i, p := range out { // de-duplicate
		if i == 0 || p != out[i-1] {
			out[w] = p
			w++
		}
	}
	return out[:w], true
}

// narrowRightByKeys restricts the right table of a join to the rows whose key
// matches a left row. It returns false when it cannot do so safely.
func narrowRightByKeys(s *persistedState, r *ast.JoinTable, lr []rowContext, lt []*catalog.Table) bool {
	if hashJoinsDisabled || len(lr) == 0 || r.On == nil || r.Natural || len(r.Using) > 0 {
		return false
	}
	if r.Kind != ast.InnerJoin && r.Kind != ast.LeftJoin {
		return false
	}
	right, ok := r.Right.(*ast.SimpleTable)
	if !ok {
		return false
	}
	var leaves []joinLeaf
	opaque := false
	collectLeaves([]ast.TableRef{right}, &leaves, s, &opaque)
	if opaque || len(leaves) != 1 {
		return false
	}
	lf := leaves[0]
	data := s.Tables[catalog.Normalize(lf.table.Name)]
	if data == nil || data.runtimeDeferred() {
		return false
	}
	// A handful of key probes beats reading the table; many do not. Probing
	// costs about as much as reading eight rows, so go through the index when
	// the left side is under an eighth of the right table (or tiny).
	// The test below runs on distinct keys: many left rows sharing a few keys
	// (fact rows pointing at a dimension) still probe cheaply.
	rightKeys := map[string]any{}
	for _, c := range lf.table.Columns {
		rightKeys[c.Name] = nil
		rightKeys[lf.alias+"."+c.Name] = nil
	}
	pairs := equiConjuncts(r.On, lr[0].Values, rightKeys)
	for _, p := range pairs {
		col := p.right
		for i := len(col) - 1; i >= 0; i-- {
			if col[i] == '.' {
				col = col[i+1:]
				break
			}
		}
		c, _, found := lf.table.Column(col)
		if !found || collationForExpr(append(append([]*catalog.Table{}, lt...), lf.table), p.lexpr) != "BINARY" || collationForExpr(lt, p.lexpr) != "BINARY" || (c.Collation != "" && c.Collation != "BINARY") {
			continue
		}
		if !isPrimaryKeyColumn(lf.table, col) && usableIndexForColumn(s, lf.table.Name, col) == "" && compositeLeadingIndex(s, lf.table.Name, col) == "" {
			continue
		}
		numeric := c.Type == catalog.Integer || c.Type == catalog.Real || c.Type == catalog.Numeric
		var vals []any
		safe := true
		for _, l := range lr {
			v := l.Values[p.left]
			if v == nil {
				continue
			}
			switch v.(type) {
			case int64, int, float64:
				safe = safe && numeric
			case string:
				safe = true
			default:
				safe = false
			}
			if !safe {
				break
			}
			vals = append(vals, v)
		}
		if !safe {
			continue
		}
		if len(vals) > 64 {
			vals = distinctKeyValues(vals)
			if len(vals) > 64 && len(vals)*8 > data.Rows.Len() {
				continue
			}
		}
		pos, ok := equalityPositions(s, lf.table, data, col, vals)
		if !ok {
			continue
		}
		f := &leafFilter{positions: pos, hasPositions: true}
		if old := s.leafKeep[right]; old != nil {
			f.keep = old.keep
			if old.hasPositions { // both narrow: intersect
				f.positions = intersectSorted(old.positions, pos)
			}
		}
		if s.leafKeep == nil {
			s.leafKeep = map[*ast.SimpleTable]*leafFilter{}
		}
		s.leafKeep[right] = f
		return true
	}
	return false
}

func intersectSorted(a, b []int) []int {
	var out []int
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			i++
		case a[i] > b[j]:
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}
	return out
}

// distinctKeyValues drops repeated join keys so each is probed once.
func distinctKeyValues(vals []any) []any {
	seen := make(map[any]struct{}, len(vals))
	out := vals[:0:0]
	for _, v := range vals {
		switch v.(type) {
		case int64, float64, string:
			if _, dup := seen[v]; dup {
				continue
			}
			seen[v] = struct{}{}
		}
		out = append(out, v)
	}
	return out
}
