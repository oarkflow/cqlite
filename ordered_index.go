package cqlite

import (
	"bytes"
	"strings"

	"github.com/oarkflow/cqlite/internal/btree"
	"github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
)

// orderedColumnPrefix names the runtime-only index behind a column-level
// PRIMARY KEY or UNIQUE constraint, the counterpart of SQLite's automatic
// index. Its keys are ordinary index keys, so it serves lookups, ranges and
// ORDER BY; the uniqueColumnPrefix twin only answers uniqueness checks.
const orderedColumnPrefix = "\x00or:"

// orderedColumnIndex describes the automatic ordered index of col, if it has
// one. The rowid, columns a declared index already leads alone, non-binary
// collations and booleans get none.
func orderedColumnIndex(t *catalog.Table, col catalog.Column) (catalog.Index, bool) {
	if t == nil || !(col.Unique || isSingleColumnPrimaryKey(t, col.Name)) {
		return catalog.Index{}, false
	}
	if !t.WithoutRowID && col.Name == integerPrimaryKeyColumn(t) {
		return catalog.Index{}, false
	}
	if !binaryCollation(col.Collation) || strings.Contains(strings.ToLower(col.DeclType), "bool") {
		return catalog.Index{}, false
	}
	for _, idx := range t.Indexes {
		if len(idx.Columns) == 1 && idx.Columns[0] == col.Name && !idx.Partial {
			return catalog.Index{}, false
		}
	}
	return catalog.Index{Name: runtimeIndexName(orderedColumnPrefix, col.Name), Columns: singleColumnSlice(col.Name)}, true
}

func binaryCollation(c string) bool { return c == "" || strings.EqualFold(c, "BINARY") }

// equalityIndexForColumn names the index an equality on col may probe. A
// column with another collation is only served by its uniqueness index, whose
// keys are folded; an ordinary index would miss rows that differ in case.
func equalityIndexForColumn(s *persistedState, table, col string) string {
	if t, ok := s.Catalog.Table(table); ok {
		if c, _, found := t.Column(col); found && !binaryCollation(c.Collation) {
			if idx, ok := uniqueColumnIndex(t, c); ok {
				return idx.Name
			}
			return ""
		}
	}
	return usableIndexForColumn(s, table, col)
}

// scanOrder asks the next single-table scan to deliver rows in col order, so
// that ORDER BY col LIMIT n can stop after n rows. apply is called by the scan
// that honours it.
type scanOrder struct {
	col       string
	desc      bool
	nullOrder bool // explicit NULLS FIRST/LAST
	apply     func()
}

// orderPushdown returns the ordering an index scan could provide for h, or nil.
func (h *selectStream) orderPushdown() *scanOrder {
	if len(h.st.OrderBy) != 1 || h.keep < 0 || h.st.Distinct {
		return nil
	}
	item := h.st.OrderBy[0]
	col := exprColumnName(item.Expr)
	if col == "" {
		return nil
	}
	t := h.tables[0]
	// A bare ORDER BY name can mean an output column, which must then be
	// that very table column.
	if _, qualified := item.Expr.(*ast.QualifiedIdent); !qualified {
		if i, ok := h.rank[col]; ok && (h.names[col] > 1 || exprColumnName(h.exprs[i]) != col) {
			return nil
		}
	}
	if _, _, ok := t.Column(col); !ok && !isPrimaryKeyColumn(t, col) {
		return nil
	}
	if !binaryCollation(h.colls[0]) {
		return nil
	}
	return &scanOrder{col: col, desc: item.Desc, nullOrder: item.NullsFirst != nil, apply: func() { h.presorted = true }}
}

// orderedScan returns an iterator over the positions matching the bounds in
// the order of o.col, or false when no index can provide that order.
func orderedScan(s *persistedState, t *catalog.Table, data *tableData, o *scanOrder, start, end *rangeBound) (func(func(int) bool), bool) {
	if data == nil || data.deferRuntime || len(data.Pending) != 0 || data.rowids == nil {
		return nil, false
	}
	if c, _, ok := t.Column(o.col); ok && (!binaryCollation(c.Collation) || storesDecimalText(c)) {
		return nil, false
	}
	start, end = coerceBound(t, o.col, start), coerceBound(t, o.col, end)
	if isPrimaryKeyColumn(t, o.col) {
		lo, hi, ok := rowidRangeBoundsSuperset(start, end)
		if !ok {
			return nil, false
		}
		return func(fn func(int) bool) { data.walkRowIDs(lo, hi, o.desc, fn) }, true
	}
	name := usableIndexForColumn(s, t.Name, o.col)
	if name == "" || !data.indexOrderTrusted(name) {
		return nil, false
	}
	for _, idx := range t.Indexes {
		if idx.Name == name && (idx.Partial || idx.Expression != "") {
			return nil, false
		}
	}
	var segs []keySegment
	if start == nil && end == nil {
		if o.nullOrder {
			return nil, false
		}
		for _, class := range []byte{'n', 'i', 's', 'x'} {
			segs = append(segs, classSegment(class))
		}
	} else {
		var ok bool
		if segs, ok = indexRangeSegments(start, end, "BINARY"); !ok {
			return nil, false
		}
	}
	tree := data.indexes[name]
	return func(fn func(int) bool) {
		for i := range segs {
			seg := segs[i]
			if o.desc {
				seg = segs[len(segs)-1-i]
			}
			// Rows with equal keys keep their ascending order either way,
			// as a stable sort would leave them.
			if !walkPositions(tree, seg.lo, seg.hi, o.desc, appendPostings, fn) {
				return
			}
		}
	}, true
}

func appendPostings(dst []int, raw []byte) []int {
	eachEncodedIndexPosition(raw, func(pos int) bool {
		dst = append(dst, pos)
		return true
	})
	return dst
}

func appendRowIDPosition(dst []int, raw []byte) []int {
	if pos, ok := decodeIntPosition(raw); ok {
		dst = append(dst, pos)
	}
	return dst
}

// walkPositions calls fn for the positions stored under [lo, hi) in key order
// (descending when desc) and reports false once fn asks to stop.
func walkPositions(tr *btree.Tree, lo, hi []byte, desc bool, decode func([]int, []byte) []int, fn func(int) bool) bool {
	scan := tr.ViewScan
	if desc {
		scan = tr.ViewScanReverse
	}
	var batch []int
	for size := 64; ; size = min(size*4, 4096) {
		batch = batch[:0]
		var last []byte
		scan(lo, hi, func(key, raw []byte) bool {
			batch = decode(batch, raw)
			if len(batch) >= size {
				last = bytes.Clone(key)
				return false
			}
			return true
		})
		for _, pos := range batch {
			if !fn(pos) {
				return false
			}
		}
		if last == nil {
			return true
		}
		if desc {
			hi = last
		} else {
			lo = append(last, 0)
		}
	}
}

func (t *tableData) walkRowIDs(start, end *int64, desc bool, fn func(int) bool) {
	if t.rowidsDense {
		lo, hi := t.denseRange(start, end)
		for i := lo; i < hi; i++ {
			p := i
			if desc {
				p = hi - 1 - (i - lo)
			}
			if !fn(p) {
				return
			}
		}
		return
	}
	var startKey, endKey []byte
	if start != nil {
		startKey = encodeInt64Key(*start)
	}
	if end != nil {
		endKey = encodeInt64Key(*end)
	}
	walkPositions(t.rowids, startKey, endKey, desc, appendRowIDPosition, fn)
}
