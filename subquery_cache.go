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
