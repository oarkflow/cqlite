package cqlite

import (
	"container/heap"
	"errors"
	"sort"
	"strconv"
	"strings"

	"github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
)

// Streaming SELECT for a plain single-table scan.
//
// The general path builds one map per table row, filters them, projects every
// survivor and then sorts, so a query over n rows holds n maps however few rows
// it returns. selectStream projects each row as it is read and keeps only what
// the result needs: the rows themselves, or, with ORDER BY ... LIMIT k, the best
// k in a heap. Ordering, collation, NULL placement and tie order (the input
// order, as sort.SliceStable gave) are those of sortProjectedRows.

var errStopScan = errors.New("stop scan")

// streamingDisabled forces the materialising executor (tests compare the two).
var streamingDisabled bool

type streamRow struct {
	out  []any
	keys []any
	seq  int
}

type selectStream struct {
	s          *persistedState
	st         *ast.SelectStmt
	tables     []*catalog.Table
	cols       []string
	exprs      []ast.Expr
	args       []any
	bind       binder
	wb, pb, tb *binder // reused per row; evaluation may advance them
	rank       map[string]int
	names      map[string]int
	colls      []string
	rows       []streamRow
	keep       int64 // rows the result can need (offset+count); -1 = all
	seq        int
	scratch    []any
	keys       []any
	top        bool // rows is a max-heap of the best keep rows
	// flat is the current block result rows are carved from, so keeping
	// a row costs no per-row slice allocation; a new block is allocated
	// when the current one fills. Segments are cap-limited.
	flat     []any
	flatUsed int
}

// carve returns a cap-limited n-value segment of the flat block,
// allocating a fresh block when the current one has no room.
func (h *selectStream) carve(n int) []any {
	if len(h.flat)-h.flatUsed < n {
		size := 8192
		if n > size {
			size = n
		}
		h.flat = make([]any, size)
		h.flatUsed = 0
	}
	seg := h.flat[h.flatUsed : h.flatUsed+n : h.flatUsed+n]
	h.flatUsed += n
	return seg
}

func (h *selectStream) Len() int { return len(h.rows) }
func (h *selectStream) Less(i, j int) bool {
	// worst row at the root
	return h.compare(&h.rows[i], &h.rows[j]) > 0
}
func (h *selectStream) Swap(i, j int) { h.rows[i], h.rows[j] = h.rows[j], h.rows[i] }
func (h *selectStream) Push(x any)    { h.rows = append(h.rows, x.(streamRow)) }
func (h *selectStream) Pop() any {
	n := len(h.rows) - 1
	x := h.rows[n]
	h.rows = h.rows[:n]
	return x
}

func (h *selectStream) compare(a, b *streamRow) int {
	for i, item := range h.st.OrderBy {
		if c := orderCompare(a.keys[i], b.keys[i], item, h.colls[i]); c != 0 {
			return c
		}
	}
	switch {
	case a.seq < b.seq:
		return -1
	case a.seq > b.seq:
		return 1
	}
	return 0
}

// limitBounds evaluates LIMIT/OFFSET. keep is offset+count, or -1 when the
// whole result may be needed.
func limitBounds(lim *ast.LimitClause, args []any, st *ast.SelectStmt) (keep int64, err error) {
	if lim == nil || lim.Count == nil {
		return -1, nil
	}
	start := countPositionalParamsBefore(st, lim.Count.Pos())
	v, err := evalExpr(lim.Count, nil, &binder{args: args, pos: start})
	if err != nil {
		return 0, err
	}
	count, _ := asInt(v)
	if count < 0 {
		return -1, nil
	}
	offset := int64(0)
	if lim.Offset != nil {
		start := countPositionalParamsBefore(st, lim.Offset.Pos())
		v, err := evalExpr(lim.Offset, nil, &binder{args: args, pos: start})
		if err != nil {
			return 0, err
		}
		offset, _ = asInt(v)
		if offset < 0 {
			offset = 0
		}
	}
	if count > (1<<62)-offset {
		return -1, nil
	}
	return offset + count, nil
}

// streamingSelect returns a streaming consumer for a non-aggregate,
// non-window single-table SELECT, or nil.
func streamingSelect(s *persistedState, st *ast.SelectStmt, args []any) (*selectStream, *ast.SimpleTable) {
	if streamingDisabled {
		return nil, nil
	}
	if st.SetOp != nil || len(st.From) != 1 || len(s.outerRows) != 0 || s.compositeRead || st.Having != nil || len(st.GroupBy) > 0 {
		return nil, nil
	}
	simple, ok := st.From[0].(*ast.SimpleTable)
	if !ok {
		return nil, nil
	}
	name := qname(simple.Name)
	n := catalog.Normalize(name)
	if _, isCTE := s.ctes[n]; isCTE || n == "sqlite_schema" || n == "sqlite_master" {
		return nil, nil
	}
	if _, isVT := hasVirtualTables(s, name); isVT {
		return nil, nil
	}
	t, ok := s.Catalog.Table(name)
	if !ok || s.Tables[catalog.Normalize(name)] == nil {
		return nil, nil
	}
	tables := []*catalog.Table{t}
	cols, exprs, err := selectList(tables, st.Columns)
	if err != nil || hasAggregate(exprs) {
		return nil, nil
	}
	if _, winCalls, err := collectWindowCalls(st, exprs); err != nil || len(winCalls) > 0 {
		return nil, nil
	}
	keep, err := limitBounds(st.Limit, args, st)
	if err != nil {
		return nil, nil
	}
	if st.Distinct {
		keep = -1 // DISTINCT runs between the sort and the limit
	}
	h := &selectStream{s: s, st: st, tables: tables, cols: cols, exprs: exprs, args: args,
		bind: binder{args: args}, keep: keep, rank: map[string]int{}, names: map[string]int{}}
	for i := range cols {
		h.rank[strings.ToLower(cols[i])] = i
		h.names[strings.ToLower(cols[i])]++
	}
	for _, item := range st.OrderBy {
		h.colls = append(h.colls, collationForExpr(tables, item.Expr))
	}
	h.top = len(st.OrderBy) > 0 && keep >= 0
	h.wb, h.pb, h.tb = new(binder), new(binder), new(binder)
	h.scratch = make([]any, len(exprs))
	h.keys = make([]any, len(st.OrderBy))
	return h, simple
}

// termValue is sortProjectedRows' termValue for one row.
func (h *selectStream) termValue(item ast.OrderByItem, out []any, ctx map[string]any) any {
	expr := item.Expr
	if lit, ok := expr.(*ast.Literal); ok {
		raw := strings.TrimSpace(string(lit.Raw))
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n >= 1 && int(n) <= len(h.cols) {
			return out[int(n)-1]
		}
	}
	if name := sortTermName(expr); name != "" {
		_, qualified := expr.(*ast.QualifiedIdent)
		if c, ok := h.rank[name]; ok && c < len(out) && !(qualified && h.names[name] > 1) {
			return out[c]
		}
	}
	*h.tb = binder{args: h.args}
	v, _ := evalExprState(h.s, expr, ctx, h.tb)
	return v
}

func (h *selectStream) add(vals map[string]any, _ bool) error {
	*h.wb = h.bind
	ok, err := matchWhereState(h.s, h.st.Where, vals, h.wb)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	for i, expr := range h.exprs {
		*h.pb = h.bind // restart positional binding for every row
		v, err := evalExprState(h.s, expr, vals, h.pb)
		if err != nil {
			return err
		}
		if _, isRow := v.(rowValue); isRow {
			return errRowValueMisused
		}
		h.scratch[i] = v
	}
	seq := h.seq
	h.seq++
	if len(h.st.OrderBy) == 0 {
		out := h.carve(len(h.scratch))
		copy(out, h.scratch)
		h.rows = append(h.rows, streamRow{out: out, seq: seq})
		if h.keep >= 0 && int64(len(h.rows)) >= h.keep {
			return errStopScan // no ORDER BY: the first keep rows are the answer
		}
		return nil
	}
	for i, item := range h.st.OrderBy {
		h.keys[i] = h.termValue(item, h.scratch, vals)
	}
	cand := streamRow{keys: h.keys, seq: seq}
	if h.top && int64(len(h.rows)) >= h.keep {
		if h.keep == 0 {
			return nil
		}
		if h.compare(&cand, &h.rows[0]) >= 0 {
			return nil // not better than the worst kept row
		}
		// The evicted root's slices are reused for the newcomer.
		root := &h.rows[0]
		copy(root.out, h.scratch)
		copy(root.keys, h.keys)
		root.seq = seq
		heap.Fix(h, 0)
		return nil
	}
	out := h.carve(len(h.scratch))
	copy(out, h.scratch)
	keys := h.carve(len(h.keys))
	copy(keys, h.keys)
	row := streamRow{out: out, keys: keys, seq: seq}
	if h.top {
		heap.Push(h, row)
	} else {
		h.rows = append(h.rows, row)
	}
	return nil
}

// finish returns the projected rows in ORDER BY order.
func (h *selectStream) finish() [][]any {
	if len(h.st.OrderBy) > 0 && len(h.rows) > 1 {
		sort.Slice(h.rows, func(i, j int) bool { return h.compare(&h.rows[i], &h.rows[j]) < 0 })
	}
	out := make([][]any, len(h.rows))
	for i := range h.rows {
		out[i] = h.rows[i].out
	}
	return out
}
