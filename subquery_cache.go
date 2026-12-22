package cqlite

import (
	"strings"

	"github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
)

// Uncorrelated subqueries run once per statement.
//
// `WHERE x IN (SELECT ...)`, `(SELECT max(v) FROM t)` and `EXISTS (SELECT ...)`
// were re-executed for every candidate row. A subquery that mentions only its
// own tables cannot depend on the outer row, so its result is computed on the
// first use and reused for the rest of the statement. Anything the analysis
// cannot prove independent of the outer query (outer column references, NEW /
// OLD, nested subqueries, set operations, derived tables, non-deterministic
// functions) is executed as before, row by row.

type subqEntry struct {
	cacheable bool
	rows      *Rows
	inSets    map[*ast.InExpr]*inSubqSet
}

// resetSubqueryCache forgets cached results; called when a statement starts
// and ends, and around trigger steps (which change data mid-statement).
func (s *persistedState) resetSubqueryCache() { s.subq = nil }

// runSubquery executes sub with outer as the enclosing row, serving
// uncorrelated subqueries from the per-statement cache.
func (s *persistedState) runSubquery(sub *ast.SelectStmt, outer map[string]any, args []any) (*Rows, error) {
	flat, width, vals, cols, err := s.subqueryData(sub, outer, args)
	if err != nil {
		return nil, err
	}
	return &Rows{Columns: cols, Values: vals, Flat: flat, Width: width}, nil
}

// subqueryData is runSubquery without the *Rows wrapper: IN / EXISTS /
// scalar subqueries evaluate per outer row, and allocating a cursor object
// (plus a candidate slice) for every row dwarfed the actual comparison.
// Exactly one of flat (width > 0) or vals holds the rows; both are borrowed
// from the cache and must not be mutated.
func (s *persistedState) subqueryData(sub *ast.SelectStmt, outer map[string]any, args []any) (flat []any, width int, vals [][]any, cols []string, err error) {
	e := s.subq[sub]
	if e == nil {
		e = &subqEntry{cacheable: s.subqueryIsUncorrelated(sub)}
		if s.subq == nil {
			s.subq = map[*ast.SelectStmt]*subqEntry{}
		}
		s.subq[sub] = e
	}
	if e.cacheable {
		if e.rows == nil {
			rows, err := execSelect(s, sub, args)
			if err != nil {
				return nil, 0, nil, nil, err
			}
			e.rows = &Rows{Columns: rows.Columns, Values: rows.Values, Flat: rows.Flat, Width: rows.Width}
		}
		return e.rows.Flat, e.rows.Width, e.rows.Values, e.rows.Columns, nil
	}
	s.outerRows = append(s.outerRows, outer)
	rows, err := execSelect(s, sub, args)
	s.outerRows = s.outerRows[:len(s.outerRows)-1]
	if err != nil {
		return nil, 0, nil, nil, err
	}
	return rows.Flat, rows.Width, rows.Values, rows.Columns, nil
}

var nondeterministicFuncs = map[string]bool{
	"random": true, "randomblob": true, "uuid": true, "gen_random_uuid": true, "uuid_generate_v4": true,
	"changes": true, "total_changes": true, "last_insert_rowid": true, "raise": true, "now": true,
}

// subqueryIsUncorrelated is the conservative static check described above.
func (s *persistedState) subqueryIsUncorrelated(sub *ast.SelectStmt) bool {
	if sub == nil || sub.With != nil || sub.SetOp != nil || len(sub.From) == 0 {
		return false
	}
	// Names the subquery may legitimately use: its own tables' columns and aliases.
	cols := map[string]bool{"rowid": true, "_rowid_": true, "oid": true}
	quals := map[string]bool{}
	var addSource func(ref ast.TableRef) bool
	addSource = func(ref ast.TableRef) bool {
		switch r := ref.(type) {
		case *ast.SimpleTable:
			name := catalog.Normalize(qname(r.Name))
			// With an alias the table's own name is no longer visible: in
			// `FROM w x WHERE x.parent = w.id`, w.id is the OUTER query's.
			if r.Alias != nil {
				quals[catalog.Normalize(r.Alias.Unquoted)] = true
			} else {
				quals[name] = true
			}
			if m, ok := s.ctes[name]; ok {
				for _, c := range m.cols {
					cols[catalog.Normalize(c)] = true
				}
			} else if t, ok := s.Catalog.Table(qname(r.Name)); ok {
				for _, c := range t.Columns {
					cols[catalog.Normalize(c.Name)] = true
				}
			} else if v, ok := s.Catalog.View(qname(r.Name)); ok {
				for _, c := range v.Columns {
					cols[catalog.Normalize(c.Name)] = true
				}
			} else {
				return false
			}
			for _, c := range r.Columns {
				cols[catalog.Normalize(c.Unquoted)] = true
			}
			return true
		case *ast.JoinTable:
			if !addSource(r.Left) || !addSource(r.Right) {
				return false
			}
			for _, u := range r.Using {
				cols[catalog.Normalize(u.Unquoted)] = true
			}
			return true
		}
		return false // derived tables, table functions: not analysed
	}
	for _, ref := range sub.From {
		if !addSource(ref) {
			return false
		}
	}
	for _, c := range sub.Columns {
		if c.Alias != nil {
			cols[catalog.Normalize(c.Alias.Unquoted)] = true
		}
	}
	ok := true
	check := func(e ast.Expr) {
		switch x := e.(type) {
		case *ast.Ident:
			if !cols[catalog.Normalize(x.Unquoted)] {
				ok = false
			}
		case *ast.QualifiedIdent:
			if len(x.Parts) < 2 || !quals[catalog.Normalize(x.Parts[len(x.Parts)-2].Unquoted)] {
				ok = false
			}
		case *ast.SubqueryExpr, *ast.ExistsExpr, *ast.SelectStmt:
			ok = false
		case *ast.InExpr:
			if x.Subq != nil {
				ok = false
			}
		case *ast.FuncCall:
			if nondeterministicFuncs[funcCallName(x)] {
				ok = false
			}
		case *ast.StarExpr:
			// COUNT(*) and friends: fine.
		}
	}
	for _, c := range sub.Columns {
		if !c.Star && c.Expr != nil {
			walkExprNodes(c.Expr, check)
		}
	}
	walkExprNodes(sub.Where, check)
	walkExprNodes(sub.Having, check)
	for _, g := range sub.GroupBy {
		walkExprNodes(g, check)
	}
	for _, o := range sub.OrderBy {
		walkExprNodes(o.Expr, check)
	}
	walkJoinConditions(sub.From, check)
	if sub.Limit != nil {
		walkExprNodes(sub.Limit.Count, check)
		walkExprNodes(sub.Limit.Offset, check)
	}
	// Unknown qualifiers such as "excluded", "new" or "old" were rejected above
	// because they are not table aliases of the subquery.
	_ = strings.ToLower
	return ok
}

// Hash set for `probe IN (SELECT ...)` over a cached uncorrelated
// subquery. Without it every outer row linearly scans the cached
// candidate values (24k outer x 24k candidates on the shard gather
// shape). The set is built once per IN expression per statement from
// the cached rows, with the same affinity conversion the linear
// comparison applies to candidates, and keyed by a typed struct so
// probing allocates nothing. Shapes the key cannot represent exactly
// (blobs, NaN, TEXT-affinity numeric candidates, exotic types,
// non-BINARY/NOCASE/RTRIM collations) decline to the linear scan.

type inSubqKey struct {
	kind uint8 // 1 int, 2 float, 3 text
	i    int64
	f    float64
	s    string
}

type inSubqSet struct {
	// Integer candidates (the common key shape) get a compact map;
	// float/text candidates the general one. A float probe that is
	// integral keys as int, matching how candidates were stored.
	ints    map[int64]struct{}
	keys    map[inSubqKey]struct{}
	sawNull bool
	count   int
	decline bool
}

func inSubqKeyOf(v any, collate string) (inSubqKey, bool) {
	switch x := v.(type) {
	case int64:
		return inSubqKey{kind: 1, i: x}, true
	case int:
		return inSubqKey{kind: 1, i: int64(x)}, true
	case float64:
		if x != x { // NaN never compares equal
			return inSubqKey{}, false
		}
		if x == float64(int64(x)) && x >= -9223372036854775808.0 && x < 9223372036854775808.0 {
			return inSubqKey{kind: 1, i: int64(x)}, true
		}
		return inSubqKey{kind: 2, f: x}, true
	case string:
		switch collate {
		case "BINARY", "":
		case "NOCASE":
			x = strings.ToLower(x)
		case "RTRIM":
			x = strings.TrimRight(x, " ")
		default:
			return inSubqKey{}, false
		}
		return inSubqKey{kind: 3, s: x}, true
	}
	return inSubqKey{}, false
}

// inSubqueryLookup answers probe IN (subquery) from the cached set.
// ok=false declines to the linear candidate scan.
func (s *persistedState) inSubqueryLookup(e *ast.InExpr, flat []any, width int, vals [][]any, probe any, collate string) (found, sawNull bool, count int, ok bool) {
	entry := s.subq[e.Subq]
	if entry == nil || !entry.cacheable {
		return false, false, 0, false
	}
	set := entry.inSets[e]
	if set == nil {
		set = buildInSubqSet(s, e, flat, width, vals, collate)
		if entry.inSets == nil {
			entry.inSets = map[*ast.InExpr]*inSubqSet{}
		}
		entry.inSets[e] = set
	}
	if set.decline {
		return false, false, 0, false
	}
	if probe == nil {
		return false, set.sawNull, set.count, true
	}
	// Probe key: lower-casing a NOCASE text probe allocates per row;
	// only take the set when it cannot (BINARY/RTRIM probes and
	// numeric probes are allocation-free; RTRIM trims to a substring).
	if collate == "NOCASE" {
		if _, isText := probe.(string); isText {
			return false, false, 0, false
		}
	}
	key, kok := inSubqKeyOf(probe, collate)
	if !kok {
		return false, false, 0, false
	}
	if key.kind == 1 {
		_, found = set.ints[key.i]
	} else {
		_, found = set.keys[key]
	}
	return found, set.sawNull, set.count, true
}

func buildInSubqSet(s *persistedState, e *ast.InExpr, flat []any, width int, vals [][]any, collate string) *inSubqSet {
	set := &inSubqSet{}
	affinity := columnAffinityOf(s.currentTables, e.Expr)
	hint := len(vals)
	if width > 0 {
		hint = len(flat) / width
	}
	add := func(v any) bool {
		set.count++
		if v == nil {
			set.sawNull = true
			return true
		}
		// The linear path applies the probe column's affinity to the
		// candidate (applyComparisonAffinity with no candidate expr).
		switch affinity {
		case "NUMERIC":
			if str, isText := v.(string); isText {
				if n, isNum := wellFormedNumber(str); isNum {
					v = n
				}
			}
		case "TEXT":
			switch v.(type) {
			case int, int64, float64:
				return false // would need a text conversion per candidate
			}
		}
		key, kok := inSubqKeyOf(v, collate)
		if !kok {
			return false
		}
		if key.kind == 1 {
			if set.ints == nil {
				set.ints = make(map[int64]struct{}, hint)
			}
			set.ints[key.i] = struct{}{}
		} else {
			if set.keys == nil {
				set.keys = make(map[inSubqKey]struct{}, 64)
			}
			set.keys[key] = struct{}{}
		}
		return true
	}
	if width > 0 {
		if width != 1 {
			set.decline = true
			return set
		}
		for _, v := range flat {
			if !add(v) {
				set.decline = true
				return set
			}
		}
	} else {
		for _, row := range vals {
			if len(row) != 1 || !add(row[0]) {
				set.decline = true
				return set
			}
		}
	}
	if set.count < 64 {
		set.decline = true // linear scan is cheaper than the set was
	}
	return set
}
