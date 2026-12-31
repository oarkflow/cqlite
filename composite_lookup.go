package cqlite

import (
	"sort"

	catalog "github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
)

// maxCompositeKeys bounds the exact probes one lookup may issue: a numeric
// value can be stored as an integer or a real, doubling the keys per column.
const maxCompositeKeys = 16

// compositeCandidatePositions is compositePositions for the equality
// conjuncts of a WHERE expression.
func compositeCandidatePositions(s *persistedState, table string, data *tableData, where ast.Expr, args []any, minColumns int) []int {
	if !hasCompositeIndex(s, table) {
		return nil
	}
	bound := map[string]any{}
	collectEqualities(where, args, bound)
	return compositePositions(s, table, data, bound, minColumns)
}

// simplePlanCompositePositions is compositePositions for the conditions of a
// simple select plan that binds at least two columns of one index.
func simplePlanCompositePositions(s *persistedState, plan simpleSelectPlan, data *tableData, args []any) []int {
	if len(plan.conds) < 2 || data.runtimeDeferred() || !hasCompositeIndex(s, plan.table) {
		return nil
	}
	bound := map[string]any{}
	for _, cond := range plan.conds {
		if cond.op != "=" {
			continue
		}
		if v, ok := simpleSelectCondValue(cond, args); ok {
			if _, seen := bound[cond.col]; !seen {
				bound[cond.col] = v
			}
		}
	}
	return compositePositions(s, plan.table, data, bound, 2)
}

func hasCompositeIndex(s *persistedState, table string) bool {
	t, ok := s.Catalog.Table(table)
	if !ok {
		return false
	}
	for _, idx := range t.Indexes {
		if len(idx.Columns) > 1 {
			return true
		}
	}
	return false
}

// compositePositions returns the rows matching the bound values of the leading
// columns of a multi-column index (which includes table-level PRIMARY KEY and
// UNIQUE constraints). It returns nil unless some index has at least
// minColumns leading columns bound; the result is a superset in table order,
// and the caller still evaluates the whole condition.
func compositePositions(s *persistedState, table string, data *tableData, bound map[string]any, minColumns int) []int {
	t, ok := s.Catalog.Table(table)
	if !ok {
		return nil
	}
	var best catalog.Index
	bestLen := 0
	for _, idx := range t.Indexes {
		if len(idx.Columns) < 2 || idx.Partial || idx.Where != "" || idx.Expression != "" || data.indexes[idx.Name] == nil {
			continue
		}
		n := 0
		for _, name := range idx.Columns {
			col, _, found := t.Column(name)
			// Keys hold raw values, so only binary collation can be probed.
			if _, has := bound[name]; !has || !found || (col.Collation != "" && col.Collation != "BINARY") {
				break
			}
			n++
		}
		if n > bestLen {
			best, bestLen = idx, n
		}
	}
	if bestLen == 0 || bestLen < minColumns {
		return nil
	}

	keys := [][]byte{nil}
	for _, name := range best.Columns[:bestLen] {
		col, _, _ := t.Column(name)
		val := coerceForColumn(t, name, bound[name])
		if val == nil {
			return []int{}
		}
		values := equalityKeys(col, true, val)
		if len(keys)*len(values) > maxCompositeKeys {
			return nil
		}
		next := make([][]byte, 0, len(keys)*len(values))
		for _, prefix := range keys {
			for _, v := range values {
				next = append(next, compositeKeyPart(append([]byte(nil), prefix...), v))
			}
		}
		keys = next
	}

	out := []int{}
	for _, key := range keys {
		visit := func(pos int) bool {
			out = append(out, pos)
			return true
		}
		if bestLen == len(best.Columns) {
			data.eachIndexPositionBytes(best.Name, key, visit)
		} else {
			data.eachIndexPrefix(best.Name, key, visit)
		}
	}
	sort.Ints(out) // the order a table scan would have produced
	return out
}

// collectEqualities gathers the `column = value` conjuncts of an AND tree.
func collectEqualities(where ast.Expr, args []any, out map[string]any) {
	if be, ok := where.(*ast.BinaryExpr); ok && be.Op == lexer.AND {
		collectEqualities(be.Left, args, out)
		collectEqualities(be.Right, args, out)
		return
	}
	if col, val, ok, err := indexedEqualityPredicate(where, args); err == nil && ok {
		if _, seen := out[col]; !seen {
			out[col] = val
		}
	}
}
