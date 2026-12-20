package cqlite

import (
	"fmt"

	"github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
)

// Ambiguous column detection.
//
// Rows of a join are flat maps, so an unqualified name present in two sources
// silently resolved to one of them. checkAmbiguousColumns finds those names
// statically, once per SELECT, and reports "ambiguous column name" as SQLite
// does. The check only reports collisions it can prove: sources whose columns
// are not known up front (table functions, derived tables) are skipped, so it
// can miss an ambiguity but never invents one.

type joinSource struct {
	alias string
	cols  map[string]bool
}

// joinSources lists the FROM sources of st whose column names are known, and
// the column names that USING / NATURAL joins merge into one.
func joinSources(s *persistedState, refs []ast.TableRef, merged map[string]bool) (srcs []joinSource, total int) {
	for _, ref := range refs {
		switch r := ref.(type) {
		case *ast.JoinTable:
			l, ln := joinSources(s, []ast.TableRef{r.Left}, merged)
			rr, rn := joinSources(s, []ast.TableRef{r.Right}, merged)
			srcs = append(srcs, l...)
			srcs = append(srcs, rr...)
			total += ln + rn
			for _, u := range r.Using {
				merged[catalog.Normalize(u.Unquoted)] = true
			}
			if r.Natural {
				// every name the two sides share is merged
				seen := map[string]bool{}
				for _, a := range l {
					for c := range a.cols {
						seen[c] = true
					}
				}
				for _, b := range rr {
					for c := range b.cols {
						if seen[c] {
							merged[c] = true
						}
					}
				}
			}
		case *ast.SimpleTable:
			total++
			name := qname(r.Name)
			alias := catalog.Normalize(name)
			if r.Alias != nil {
				alias = catalog.Normalize(r.Alias.Unquoted)
			}
			var cols []string
			if m, ok := s.ctes[catalog.Normalize(name)]; ok {
				cols = m.cols
			} else if t, ok := s.Catalog.Table(name); ok {
				for _, c := range t.Columns {
					cols = append(cols, c.Name)
				}
			} else if v, ok := s.Catalog.View(name); ok {
				for _, c := range v.Columns {
					cols = append(cols, c.Name)
				}
			} else {
				continue
			}
			if len(r.Columns) > 0 { // table alias column list renames the columns
				cols = cols[:0]
				for _, c := range r.Columns {
					cols = append(cols, c.Unquoted)
				}
			}
			set := make(map[string]bool, len(cols))
			for _, c := range cols {
				set[catalog.Normalize(c)] = true
			}
			srcs = append(srcs, joinSource{alias: alias, cols: set})
		default:
			total++
		}
	}
	return srcs, total
}

func checkAmbiguousColumns(s *persistedState, st *ast.SelectStmt) error {
	if st == nil || len(st.From) == 0 || (len(st.From) == 1 && !isJoinRef(st.From[0])) {
		return nil
	}
	merged := map[string]bool{}
	srcs, _ := joinSources(s, st.From, merged)
	if len(srcs) < 2 {
		return nil
	}
	count := map[string]int{}
	for _, src := range srcs {
		for c := range src.cols {
			count[c]++
		}
	}
	ambiguous := map[string]bool{}
	for c, n := range count {
		if n > 1 && !merged[c] {
			ambiguous[c] = true
		}
	}
	if len(ambiguous) == 0 {
		return nil
	}
	// A select-list alias wins over a column in GROUP BY / HAVING / ORDER BY.
	aliases := map[string]bool{}
	for _, c := range st.Columns {
		if c.Alias != nil {
			aliases[catalog.Normalize(c.Alias.Unquoted)] = true
		}
	}
	var bad string
	visit := func(skipAliases bool) func(ast.Expr) {
		return func(e ast.Expr) {
			if bad != "" {
				return
			}
			if id, ok := e.(*ast.Ident); ok && !(len(id.Raw) > 0 && id.Raw[0] == '"') {
				n := catalog.Normalize(id.Unquoted)
				if ambiguous[n] && !(skipAliases && aliases[n]) {
					bad = id.Unquoted
				}
			}
		}
	}
	for _, c := range st.Columns {
		if c.Expr != nil && !c.Star {
			walkExprNodes(c.Expr, visit(false))
		}
	}
	walkExprNodes(st.Where, visit(false))
	for _, g := range st.GroupBy {
		walkExprNodes(g, visit(true))
	}
	walkExprNodes(st.Having, visit(true))
	for _, o := range st.OrderBy {
		walkExprNodes(o.Expr, visit(true))
	}
	walkJoinConditions(st.From, visit(false))
	if bad != "" {
		return fmt.Errorf("ambiguous column name: %s", bad)
	}
	return nil
}

func isJoinRef(r ast.TableRef) bool {
	_, ok := r.(*ast.JoinTable)
	return ok
}

func walkJoinConditions(refs []ast.TableRef, fn func(ast.Expr)) {
	for _, ref := range refs {
		if j, ok := ref.(*ast.JoinTable); ok {
			walkJoinConditions([]ast.TableRef{j.Left, j.Right}, fn)
			walkExprNodes(j.On, fn)
		}
	}
}

// walkExprNodes calls fn for every expression node reachable from expr without
// entering subqueries (they have their own scope). Node kinds it does not know
// are not descended into, which only ever makes the ambiguity check more lenient.
func walkExprNodes(expr ast.Expr, fn func(ast.Expr)) {
	if expr == nil {
		return
	}
	fn(expr)
	switch e := expr.(type) {
	case *ast.FuncCall:
		for _, a := range e.Args {
			walkExprNodes(a, fn)
		}
		walkExprNodes(e.Filter, fn)
		for _, o := range e.OrderBy {
			walkExprNodes(o.Expr, fn)
		}
	case *ast.BinaryExpr:
		walkExprNodes(e.Left, fn)
		walkExprNodes(e.Right, fn)
	case *ast.UnaryExpr:
		walkExprNodes(e.Expr, fn)
	case *ast.CastExpr:
		walkExprNodes(e.Expr, fn)
	case *ast.CollateExpr:
		walkExprNodes(e.Expr, fn)
	case *ast.CaseExpr:
		walkExprNodes(e.Operand, fn)
		walkExprNodes(e.Else, fn)
		for _, w := range e.Whens {
			walkExprNodes(w.Cond, fn)
			walkExprNodes(w.Result, fn)
		}
	case *ast.BetweenExpr:
		walkExprNodes(e.Expr, fn)
		walkExprNodes(e.Lo, fn)
		walkExprNodes(e.Hi, fn)
	case *ast.IsNullExpr:
		walkExprNodes(e.Expr, fn)
	case *ast.IsExpr:
		walkExprNodes(e.Left, fn)
		walkExprNodes(e.Right, fn)
	case *ast.RowExpr:
		for _, item := range e.Items {
			walkExprNodes(item, fn)
		}
	case *ast.LikeExpr:
		walkExprNodes(e.Expr, fn)
		walkExprNodes(e.Pattern, fn)
		walkExprNodes(e.Escape, fn)
	case *ast.InExpr:
		walkExprNodes(e.Expr, fn)
		for _, item := range e.List {
			walkExprNodes(item, fn)
		}
	}
}
