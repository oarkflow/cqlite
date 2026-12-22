package cqlite

import (
	"errors"
	"sort"

	"github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
)

// Direct index probes for `pk IN (v1, v2, ...)`.
//
// Without this, a mostly-absent IN list (the replication/sync load shape:
// "which of these 128 keys already exist?") fell back to a full scan that
// re-evaluated every list item for every row. With bind parameters that
// was one allocation per item per row (128 absent ids over a 10k-row
// table: ~1.28M allocs); with literals the list was memoised but the
// scan still compared all 128 values against all 10k rows.
//
// The probe path is deliberately narrow, and declines (ok=false) to the
// general scan for anything it cannot prove equivalent:
//
//   - the IN must be a top-level conjunct (callers only pass conjuncts)
//     and not NOT IN. IN (subquery) probes too when the subquery is
//     provably uncorrelated: it is executed once (and cached for the
//     WHERE re-evaluation) and each returned value probes the key,
//     instead of scanning the outer table against the candidate set;
//   - the probe column must be the rowid, an INTEGER PRIMARY KEY, or a
//     single-column PRIMARY KEY with BINARY collation served by a plain
//     single-column index. Composite primary keys, non-PK columns and
//     non-BINARY collations keep the general path;
//   - every list item must be a deterministic constant (literal, bind
//     parameter, or operators/CAST over those). Function calls decline:
//     the general path evaluates them once per row, so evaluating once
//     here could change side effects or results (random(), user
//     functions). An item that errors when evaluated also declines, so
//     the general path reproduces the error exactly (including the
//     no-rows-no-error case).
//
// Candidates are a superset in scan order: positions are sorted and
// de-duplicated, so result order (and LIMIT without ORDER BY) matches
// the scan exactly, and callers still apply the whole WHERE to each
// candidate. That makes the three-valued cases fall out of the general
// evaluation: a NULL in the list simply probes nothing, duplicates
// probe the same row once, and affinity (1 vs 1.0 vs '1') is handled by
// the same coerceForColumn the equality probe uses, per value.

// inListProbeDisabled forces the general scan (tests compare the two).
var inListProbeDisabled bool

// inListColumn returns the probe column of a `col IN (...)` conjunct
// shape, without evaluating the list.
func inListColumn(expr ast.Expr) (string, *ast.InExpr, bool) {
	in, isIn := expr.(*ast.InExpr)
	if !isIn || in.Not {
		return "", nil, false
	}
	col := exprColumnName(in.Expr)
	if col == "" {
		return "", nil, false // expression probe, COLLATE, row value, ...
	}
	return col, in, true
}

// inListValues evaluates the constant list items once.
func inListValues(s *persistedState, in *ast.InExpr, args []any) ([]any, bool) {
	vals := make([]any, 0, len(in.List))
	bind := binder{args: args, state: s} // share the literal memo with WHERE re-evaluation
	for _, item := range in.List {
		if !isConstantExpr(item) || hasCallOrQualified(item) {
			return nil, false
		}
		v, err := evalExpr(item, nil, &bind)
		if err != nil {
			return nil, false
		}
		vals = append(vals, v)
	}
	return vals, true
}

// pkInListConjunctPositions is the whole probe decision for one WHERE
// conjunct against one table: shape, primary-key gate (checked before
// the list is evaluated, so non-PK IN lists are untouched), constant
// evaluation, then per-value probes.
func pkInListConjunctPositions(s *persistedState, t *catalog.Table, data *tableData, expr ast.Expr, args []any) ([]int, bool) {
	if inListProbeDisabled {
		return nil, false
	}
	col, in, ok := inListColumn(expr)
	if !ok || t == nil || data == nil {
		return nil, false
	}
	if !isPrimaryKeyColumn(t, col) && !isSingleColumnPrimaryKey(t, col) {
		return nil, false
	}
	if in.Subq != nil {
		vals, ok := inSubqueryValues(s, in, data, args)
		if !ok {
			return nil, false
		}
		return pkInListPositions(s, t, data, col, vals)
	}
	vals, ok := inListValues(s, in, args)
	if !ok {
		return nil, false
	}
	return pkInListPositions(s, t, data, col, vals)
}

// hasCallOrQualified reports whether a constant expression contains a
// function call (possibly non-deterministic or user-defined) or a
// qualified identifier (OLD.col/NEW.col in triggers).
func hasCallOrQualified(expr ast.Expr) bool {
	found := false
	walkExprNodes(expr, func(e ast.Expr) {
		switch e.(type) {
		case *ast.FuncCall, *ast.QualifiedIdent, *ast.SubqueryExpr, *ast.ExistsExpr:
			found = true
		}
	})
	return found
}

// pkInListPositions probes the primary key for each value in vals and
// returns candidate positions in scan order (sorted, de-duplicated,
// never nil when ok). ok is false when the shape is not provably a
// primary-key probe; the caller then uses the general scan.
func pkInListPositions(s *persistedState, t *catalog.Table, data *tableData, col string, vals []any) ([]int, bool) {
	if t == nil || data == nil || data.runtimeDeferred() {
		return nil, false
	}
	// A list vastly larger than the table is cheaper to scan against
	// than to probe value by value.
	if len(vals) > 8192 && len(vals) > 8*max(data.Rows.Len(), 1) {
		return nil, false
	}
	if isPrimaryKeyColumn(t, col) {
		// Rowid / INTEGER PRIMARY KEY: lookupRowID per value, exactly
		// as the equality probe does (affinity included).
		pos, ok := equalityPositions(s, t, data, col, vals)
		if !ok {
			return nil, false
		}
		if pos == nil {
			pos = []int{}
		}
		return pos, true
	}
	if !isSingleColumnPrimaryKey(t, col) {
		return nil, false // non-PK and composite-PK columns: general path
	}
	if columnCollation(t, col) != "BINARY" {
		return nil, false // index keys are binary; NOCASE/RTRIM would miss
	}
	if c, _, found := t.Column(col); !found || c.Type == catalog.JSON {
		// JSON has TEXT comparison affinity but coerceForColumn does
		// not apply it, so a numeric probe could miss a stored text
		// key. Decline rather than risk a missing row.
		return nil, false
	}
	// A plain single-column index on the PK column. Partial and
	// expression indexes do not cover every row/value, so they are
	// not usable here even though usableIndexForColumn names them.
	idx := ""
	for _, ix := range t.Indexes {
		if len(ix.Columns) == 1 && ix.Columns[0] == col && !ix.Partial && ix.Where == "" && ix.Expression == "" {
			idx = ix.Name
			break
		}
	}
	if idx == "" {
		return nil, false
	}
	out := make([]int, 0, len(vals))
	for _, v := range vals {
		if v = coerceForColumn(t, col, v); v != nil {
			out = append(out, data.lookupEqual(t, col, idx, v)...)
		}
	}
	out = sortUniquePositions(out)
	if out == nil {
		out = []int{}
	}
	return out, true
}

func sortUniquePositions(pos []int) []int {
	if len(pos) == 0 {
		return pos
	}
	// equalityPositions already sorts/dedups its result; this is the
	// same compaction for the index-probe branch above.
	sort.Ints(pos)
	w := 1
	for i := 1; i < len(pos); i++ {
		if pos[i] != pos[i-1] {
			pos[w] = pos[i]
			w++
		}
	}
	return pos[:w]
}

// buildInListRows is buildIndexedRows for `pk IN (...)`: it feeds the
// scan sink (streaming SELECT/aggregate) or materialises row contexts
// for the probed positions only.
func buildInListRows(s *persistedState, simple *ast.SimpleTable, expr ast.Expr, args []any) ([]rowContext, bool, error) {
	name := qname(simple.Name)
	if _, isCTE := s.ctes[catalog.Normalize(name)]; isCTE {
		return nil, false, nil
	}
	if _, isVT := hasVirtualTables(s, name); isVT {
		return nil, false, nil
	}
	if isSchemaTableName(name) {
		return nil, false, nil
	}
	t, ok := s.Catalog.Table(name)
	if !ok {
		if _, viewOK := s.Catalog.View(name); viewOK {
			return nil, false, nil
		}
		return nil, false, errors.New("table does not exist: " + name)
	}
	data := s.Tables[catalog.Normalize(name)]
	if data == nil {
		return nil, false, nil
	}
	positions, ok := pkInListConjunctPositions(s, t, data, expr, args)
	if !ok {
		return nil, false, nil
	}
	if sink := scanSinkFor(s, simple); sink != nil {
		scratch := make(map[string]any, len(t.Columns)*2+6)
		prevTables := s.currentTables
		s.currentTables = []*catalog.Table{t}
		defer func() { s.currentTables = prevTables }()
		needed := s.leafColumns[simple]
		for _, pos := range positions {
			if pos < 0 || pos >= data.Rows.Len() || data.Rows.Ref(pos).Deleted != 0 {
				continue
			}
			clear(scratch)
			fillRowContext(scratch, name, simple, t, data.Rows.At(pos), needed)
			if err := sink(scratch); err != nil {
				if errors.Is(err, errStopScan) {
					break
				}
				return nil, true, err
			}
		}
		return nil, true, nil
	}
	rows := make([]rowContext, 0, len(positions))
	for _, pos := range positions {
		if pos < 0 || pos >= data.Rows.Len() || data.Rows.Ref(pos).Deleted != 0 {
			continue
		}
		rows = append(rows, rowToContext(name, simple, t, data.Rows.At(pos), s.leafColumns[simple]))
	}
	return rows, true, nil
}

// inSubqueryValues executes an uncorrelated IN subquery once and
// returns its single-column values. It declines when the subquery may
// depend on the outer row, when the outer table has no live row (the
// general path would never evaluate the subquery, so its errors and
// side effects must not surface), or when execution fails (the
// general path then reproduces the error on the first live row).
func inSubqueryValues(s *persistedState, in *ast.InExpr, data *tableData, args []any) ([]any, bool) {
	if !s.subqueryIsUncorrelated(in.Subq) {
		return nil, false
	}
	live := false
	for _, row := range data.Rows.All() {
		if row.Deleted == 0 {
			live = true
			break
		}
	}
	if !live {
		return nil, false
	}
	flat, width, vals, cols, err := s.subqueryData(in.Subq, nil, args)
	if err != nil || len(cols) != 1 {
		return nil, false
	}
	if width > 0 {
		if width != 1 {
			return nil, false
		}
		return flat, true
	}
	out := make([]any, 0, len(vals))
	for _, row := range vals {
		if len(row) != 1 {
			return nil, false
		}
		out = append(out, row[0])
	}
	return out, true
}
