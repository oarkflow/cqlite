package cqlite

import (
	"sort"
	"strings"

	catalog "github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
)

// violation is a unique constraint a row being inserted would break, with the
// position in data.Rows of the existing row it collides with. Single-column
// constraints carry col instead of a one-element cols slice allocation.
type violation struct {
	cols []string
	col  string
	pos  int
}

// violations returns every unique constraint incoming would break, each with the
// row it collides with: the rowid (an INTEGER PRIMARY KEY) first, then the
// remaining unique columns and primary keys, then declared unique indexes.
func violations(s *persistedState, t *catalog.Table, data *tableData, incoming map[string]any) ([]violation, error) {
	var out []violation
	if data.rowids == nil || data.indexes == nil || data.deferRuntime {
		if data.canFoldPending() && len(data.lazyRecords) == 0 && data.lazyPath == "" {
			// Trees already describe Rows: fold staged rows in instead
			// of rebuilding every index from the whole table.
			data.materializePending(t)
			data.deferRuntime = false
			data.treesValid = false
		} else {
			data.rebuildRuntime(t)
		}
	}
	live := func(pos int) (rowVersion, bool) {
		if pos < 0 || pos >= data.Rows.Len() || data.Rows.Ref(pos).Deleted != 0 {
			return rowVersion{}, false
		}
		return data.Rows.At(pos), true
	}
	lowest := func(positions []int, ok func(rowVersion) bool) (int, bool) {
		if len(positions) > 1 {
			sort.Ints(positions)
		}
		for _, p := range positions {
			if r, isLive := live(p); isLive && ok(r) {
				return p, true
			}
		}
		return 0, false
	}

	// 1. The rowid.
	if pk := integerPrimaryKeyColumn(t); pk != "" && !t.WithoutRowID {
		if v := incoming[pk]; v != nil {
			if id, isInt := asInt(v); isInt {
				if pos, found := data.lookupRowID(id); found {
					if _, isLive := live(pos); isLive {
						out = append(out, violation{col: pk, pos: pos})
					}
				}
			}
		}
	}
	// 2. Unique columns and single-column primary keys.
	for _, col := range t.Columns {
		v := incoming[col.Name]
		if !(col.Unique || isSingleColumnPrimaryKey(t, col.Name)) || v == nil {
			continue
		}
		idx, eligible := uniqueColumnIndex(t, col)
		if !eligible {
			continue // the rowid, handled above
		}
		var positions []int
		if data.indexes[idx.Name] != nil {
			data.eachIndexPosition(idx.Name, valueEqualityKey(col.Collation, v), func(p int) bool {
				positions = append(positions, p)
				return true
			})
		} else {
			for i := range data.Rows.Len() {
				positions = append(positions, i)
			}
		}
		if pos, found := lowest(positions, func(r rowVersion) bool {
			return valuesEqual(rowColumn(t, r, col.Name), v, col.Collation)
		}); found {
			out = append(out, violation{col: col.Name, pos: pos})
		}
	}
	// 3. Declared unique indexes.
	for _, idx := range t.Indexes {
		if !idx.Unique || len(idx.Columns) == 0 {
			continue
		}
		pos, found, err := uniqueIndexConflict(s, t, data, idx, incoming, noRow)
		if err != nil {
			return nil, err
		}
		if found && pos >= 0 {
			out = append(out, violation{cols: idx.Columns, pos: pos})
		}
	}
	return out, nil
}

// upsertRow decides which existing row an ON CONFLICT clause acts on, and
// whether it applies at all. It follows SQLite: the clause fires on the row its
// target constraint collides with (the first collision when it has no target),
// whatever else the new row collides with, since the new row is never inserted.
// If the target is not violated but another unique constraint is, the clause
// does not apply and the statement fails. DO NOTHING without a target skips the
// row whatever it collides with.
func upsertRow(vs []violation, target []*ast.Ident) (pos int, ok bool) {
	for _, v := range vs {
		if targetMatches(target, v) {
			return v.pos, true
		}
	}
	return 0, false
}

// targetMatches reports whether an ON CONFLICT target names exactly the columns
// of a violated constraint. An empty target matches every constraint.
func targetMatches(target []*ast.Ident, v violation) bool {
	if len(target) == 0 {
		return true
	}
	cols := v.cols
	if cols == nil {
		if len(target) != 1 {
			return false
		}
		return strings.EqualFold(target[0].Unquoted, v.col)
	}
	if len(target) != len(cols) {
		return false
	}
	// Constraint column lists are short: match without a map allocation.
	for _, id := range target {
		found := false
		for _, c := range cols {
			if strings.EqualFold(id.Unquoted, c) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}
