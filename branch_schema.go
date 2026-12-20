package cqlite

import (
	"context"
	"fmt"
	"sort"
	"strings"

	catalog "github.com/oarkflow/cqlite/internal/catalog"
)

// MergeOptions refines Branch.MergeWith.
type MergeOptions struct {
	// Policy decides what happens when both sides changed the same data.
	Policy ConflictPolicy
	// RowLevel detects conflicts per row instead of per column (see MergeRows).
	RowLevel bool
	// ApplySchema also applies the branch's schema changes to the target, in the
	// same transaction as the row changes, so everything lands or nothing does:
	//
	//   - columns added on the branch are added; columns dropped on the branch
	//     are dropped, unless the branch also added a column to the same table
	//     (a rename looks like that, and applying it would lose the data, so it
	//     is refused);
	//   - indexes created, changed or dropped on the branch are created,
	//     recreated or dropped (indexes of tables new on the branch are created);
	//   - a table dropped on the branch is dropped, but only if the target's rows
	//     have not changed since the fork.
	//
	// Primary-key changes and changes to an existing column's definition are
	// always refused: they cannot be applied without rewriting the table. Without
	// ApplySchema nothing but rows and new tables is merged, and a branch whose
	// columns or primary key differ from the target is refused.
	ApplySchema bool
}

// MergeWith is Merge with options. Merge(ctx, into, p) is MergeWith with only
// Policy set; MergeRows sets RowLevel.
func (b *Branch) MergeWith(ctx context.Context, into *DB, opts MergeOptions) (MergeResult, error) {
	return b.merge(ctx, into, opts)
}

func lowerSet(cols []string) map[string]bool {
	m := make(map[string]bool, len(cols))
	for _, c := range cols {
		m[strings.ToLower(c)] = true
	}
	return m
}

func colNames(t *catalog.Table) []string {
	out := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		out[i] = c.Name
	}
	return out
}

func indexDef(ix catalog.Index) string {
	return fmt.Sprintf("%s|%v|%s", strings.Join(ix.Columns, ","), ix.Unique, ix.Where)
}

func indexMap(t *catalog.Table) map[string]catalog.Index {
	m := make(map[string]catalog.Index, len(t.Indexes))
	for _, ix := range t.Indexes {
		m[strings.ToLower(ix.Name)] = ix
	}
	return m
}

func createIndexSQL(table string, ix catalog.Index, ifNotExists bool) (string, error) {
	if len(ix.Columns) == 0 || ix.Expression != "" {
		return "", fmt.Errorf("index %s on %s is an expression index, which a merge cannot recreate", ix.Name, table)
	}
	cols := make([]string, len(ix.Columns))
	for i, c := range ix.Columns {
		cols[i] = quoteIdent(c)
	}
	q := "CREATE "
	if ix.Unique {
		q += "UNIQUE "
	}
	q += "INDEX "
	if ifNotExists {
		q += "IF NOT EXISTS "
	}
	q += fmt.Sprintf("%s ON %s(%s)", quoteIdent(ix.Name), quoteIdent(table), strings.Join(cols, ", "))
	if ix.Where != "" {
		q += " WHERE " + ix.Where
	}
	return q, nil
}

func addColumnSQL(table string, c catalog.Column) (string, error) {
	if c.PrimaryKey || c.Unique || c.Generated != "" {
		return "", fmt.Errorf("column %s.%s is PRIMARY KEY, UNIQUE or generated, which ALTER TABLE cannot add", table, c.Name)
	}
	q := fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s", quoteIdent(table), quoteIdent(c.Name))
	if c.DeclType != "" {
		q += " " + c.DeclType
	}
	if c.NotNull {
		q += " NOT NULL"
	}
	if c.DefaultSQL != "" {
		q += " DEFAULT " + c.DefaultSQL
	}
	if col := strings.ToUpper(c.Collation); col != "" && col != "BINARY" {
		q += " COLLATE " + c.Collation
	}
	return q, nil
}

// planTableSchema works out the statements that bring the target's schema for
// one table to the branch's, given the schema it had when the branch was
// forked. It returns the statements in the order they must run and a note for
// each change, or an error for anything it cannot do safely.
func planTableSchema(name string, branch, base, target *catalog.Table) (pre, post, notes []string, err error) {
	baseCols, branchCols, targetCols := lowerSet(colNames(base)), lowerSet(colNames(branch)), lowerSet(colNames(target))
	var added, dropped []string
	for _, c := range branch.Columns {
		if !baseCols[strings.ToLower(c.Name)] {
			added = append(added, c.Name)
		}
	}
	for _, c := range base.Columns {
		if !branchCols[strings.ToLower(c.Name)] {
			dropped = append(dropped, c.Name)
		}
	}
	if len(added) > 0 && len(dropped) > 0 {
		return nil, nil, nil, fmt.Errorf("table %s: the branch added %v and dropped %v; that may be a rename, which would lose the data, so it is not applied. Do it on the target yourself (ALTER TABLE ... RENAME COLUMN), then merge", name, added, dropped)
	}
	// An existing column whose definition changed cannot be altered in place.
	for _, bc := range branch.Columns {
		if !baseCols[strings.ToLower(bc.Name)] {
			continue
		}
		oc, _, _ := base.Column(bc.Name)
		if !strings.EqualFold(oc.DeclType, bc.DeclType) || oc.NotNull != bc.NotNull {
			return nil, nil, nil, fmt.Errorf("table %s: column %s changed definition on the branch (%s -> %s); that is not applied automatically", name, bc.Name, oc.DeclType, bc.DeclType)
		}
	}

	baseIdx, branchIdx, targetIdx := indexMap(base), indexMap(branch), indexMap(target)
	var dropIdx, makeIdx, dropCols, addCols []string
	var names []string
	for n := range branchIdx {
		names = append(names, n)
	}
	for n := range baseIdx {
		if _, ok := branchIdx[n]; !ok {
			names = append(names, n)
		}
	}
	sort.Strings(names)
	for _, n := range names {
		bi, inBranch := branchIdx[n]
		oi, inBase := baseIdx[n]
		ti, inTarget := targetIdx[n]
		switch {
		case inBranch && (!inBase || indexDef(bi) != indexDef(oi)): // created or changed on the branch
			if inTarget && indexDef(ti) == indexDef(bi) {
				continue
			}
			q, err := createIndexSQL(name, bi, false)
			if err != nil {
				return nil, nil, nil, err
			}
			if inTarget {
				dropIdx = append(dropIdx, "DROP INDEX IF EXISTS "+quoteIdent(bi.Name))
			}
			makeIdx = append(makeIdx, q)
			notes = append(notes, fmt.Sprintf("index %s on %s: created", bi.Name, name))
		case !inBranch && inBase && inTarget: // dropped on the branch
			dropIdx = append(dropIdx, "DROP INDEX IF EXISTS "+quoteIdent(ti.Name))
			notes = append(notes, fmt.Sprintf("index %s on %s: dropped", ti.Name, name))
		}
	}
	for _, c := range branch.Columns {
		if baseCols[strings.ToLower(c.Name)] || targetCols[strings.ToLower(c.Name)] {
			continue
		}
		q, err := addColumnSQL(name, c)
		if err != nil {
			return nil, nil, nil, err
		}
		addCols = append(addCols, q)
		notes = append(notes, fmt.Sprintf("column %s.%s: added", name, c.Name))
	}
	for _, d := range dropped {
		if targetCols[strings.ToLower(d)] {
			dropCols = append(dropCols, fmt.Sprintf("ALTER TABLE %s DROP COLUMN %s", quoteIdent(name), quoteIdent(d)))
			notes = append(notes, fmt.Sprintf("column %s.%s: dropped", name, d))
		}
	}
	// What is left must make the two tables agree, or rows cannot be merged.
	after := lowerSet(colNames(target))
	for _, c := range added {
		after[strings.ToLower(c)] = true
	}
	for _, d := range dropped {
		delete(after, strings.ToLower(d))
	}
	if missing, extra := columnDiff(sortedKeys(after), colNames(branch)); len(missing)+len(extra) > 0 {
		return nil, nil, nil, fmt.Errorf("table %s: columns still differ after applying the branch's changes (only on the branch: %v, only on the target: %v); the target was changed independently, so migrate it by hand first", name, extra, missing)
	}
	// Dropped indexes go first and columns change next, so nothing refers to a
	// column that is not there. New indexes are built last, after the rows have
	// been merged: a unique index must see the branch's data, not the target's
	// old values (a backfilled column is not unique until it is backfilled).
	pre = append(append(append(pre, dropIdx...), addCols...), dropCols...)
	return pre, makeIdx, notes, nil
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// newTableIndexSQL returns the statements that recreate a new table's indexes.
// Indexes the table definition itself creates already exist, which IF NOT EXISTS
// tolerates.
func newTableIndexSQL(name string, t *catalog.Table) ([]string, error) {
	var out []string
	for _, ix := range t.Indexes {
		q, err := createIndexSQL(name, ix, true)
		if err != nil {
			return nil, err
		}
		out = append(out, q)
	}
	return out, nil
}
