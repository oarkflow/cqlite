package cqlite

import (
	"container/heap"
	"errors"
	"sort"
	"strconv"
	"strings"
	"unsafe"

	"github.com/oarkflow/cqlite/internal/catalog"
	isql "github.com/oarkflow/cqlite/internal/sql"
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

// floatArena boxes float64 results into any without a heap allocation
// per value: scores are written into a shared []float64 block and the
// interface value points at its slot in the block. A slot is never
// written again once boxed (the arena only moves forward, into a fresh
// block when full), so a boxed value cannot change under its holder,
// and the interface data word keeps the whole block alive for as long
// as any row referencing it lives — the same retention the flat carve
// blocks already have. This is the standard arena-boxing construction;
// the type word is taken from a prototype float64 interface value.
type floatArena struct {
	block []float64
	used  int
}

type ifaceWords struct {
	typ  unsafe.Pointer
	data unsafe.Pointer
}

var float64IfaceType = func() unsafe.Pointer {
	var proto any = float64(0)
	return (*ifaceWords)(unsafe.Pointer(&proto)).typ
}()

// reserve pre-sizes the first block when the number of scores is
// known up front (a no-WHERE scan evaluates one per table row), so
// the block is exact instead of the next power-of-two-ish chunk.
func (a *floatArena) reserve(n int) {
	if a.block == nil && n > 0 {
		a.block = make([]float64, n)
	}
}

func (a *floatArena) box(f float64) any {
	if a.used == len(a.block) {
		a.block = make([]float64, 4096)
		a.used = 0
	}
	a.block[a.used] = f
	slot := &a.block[a.used]
	a.used++
	var v any
	words := (*ifaceWords)(unsafe.Pointer(&v))
	words.typ = float64IfaceType
	words.data = unsafe.Pointer(slot)
	return v
}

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
	presorted  bool // rows arrive in ORDER BY order: the first keep are the answer
	// flat is the current block result rows are carved from, so keeping
	// a row costs no per-row slice allocation; a new block is allocated
	// when the current one fills. Segments are cap-limited.
	flat      []any
	flatUsed  int
	carveSize int
	// flatAll is the whole result when there is no ORDER BY: rows are
	// appended width values at a time and handed back as one flat
	// block, with no per-row streamRow or [][]any header slice.
	flatAll []any
	// arena boxes typed float scores (search functions) without a
	// per-row heap box.
	arena floatArena
}

// carve returns a cap-limited n-value segment of the flat block,
// allocating a fresh block when the current one has no room. Blocks
// grow geometrically from a small first block (carveSize, set by
// streamingSelect; exact for top-k) up to 8192 values: an indexed
// lookup returning a handful of ORDER BY rows must not allocate a
// full 128KB block, while a large sorted scan still ends up carving
// from full-size blocks with only the last block partly wasted.
func (h *selectStream) carve(n int) []any {
	if len(h.flat)-h.flatUsed < n {
		size := h.carveSize
		if size <= 0 {
			size = 64
		}
		if n > size {
			size = n
		}
		h.flat = make([]any, size)
		h.flatUsed = 0
		h.carveSize = min(size*2, 8192)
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
	// Size the result storage from the table when the result size is
	// predictable: with no WHERE every live row is kept, and a top-k
	// heap never holds more than keep rows. With a WHERE the kept
	// count is unknown, so start small and let append grow.
	tableRows := s.Tables[catalog.Normalize(name)].Rows.Len()
	if len(st.OrderBy) == 0 {
		hint := 0
		if st.Where == nil {
			hint = tableRows
		}
		if keep >= 0 && int64(hint) > keep {
			hint = int(keep)
		}
		if hint > 1<<20 {
			hint = 1 << 20
		}
		h.flatAll = make([]any, 0, hint*len(exprs))
	} else if h.top {
		hint := keep
		if int64(tableRows) < hint {
			hint = int64(tableRows)
		}
		if hint > 0 {
			h.rows = make([]streamRow, 0, hint)
		}
		// Only keep rows are ever carved; a full 8192-value block
		// for a LIMIT 10 result is pure waste.
		h.carveSize = int(min(keep*int64(len(exprs)+len(st.OrderBy)), 8192))
	} else if len(st.OrderBy) > 0 {
		// Kept count unknown (indexed WHERE may match a handful of
		// rows): start with a few rows' worth and let carve grow.
		h.carveSize = min(max((len(exprs)+len(st.OrderBy))*8, 64), 8192)
	}
	if st.Where == nil {
		for _, expr := range exprs {
			if _, _, ok := isSearchFloatCall(expr); ok {
				n := tableRows
				if keep >= 0 && len(st.OrderBy) == 0 && int64(n) > keep {
					n = int(keep)
				}
				h.arena.reserve(n)
				break
			}
		}
	}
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
	if f, isNull, handled, err := evalSearchFloatExpr(h.s, expr, ctx, h.tb); handled && err == nil {
		if isNull {
			return nil
		}
		return h.arena.box(f)
	}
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
		if f, isNull, handled, err := evalSearchFloatExpr(h.s, expr, vals, h.pb); handled {
			if err != nil {
				return err
			}
			if isNull {
				h.scratch[i] = nil
			} else {
				h.scratch[i] = h.arena.box(f)
			}
			continue
		}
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
		// Manual doubling growth: append's ~1.25x growth for large
		// slices allocates ~5x the final result size cumulatively.
		if len(h.flatAll)+len(h.scratch) > cap(h.flatAll) {
			ncap := max(cap(h.flatAll)*2, 256)
			for ncap < len(h.flatAll)+len(h.scratch) {
				ncap *= 2
			}
			grown := make([]any, len(h.flatAll), ncap)
			copy(grown, h.flatAll)
			h.flatAll = grown
		}
		h.flatAll = append(h.flatAll, h.scratch...)
		if h.keep >= 0 && int64(h.seq) >= h.keep {
			return errStopScan // no ORDER BY: the first keep rows are the answer
		}
		return nil
	}
	if h.presorted {
		if int64(len(h.rows)) < h.keep {
			out := h.carve(len(h.scratch))
			copy(out, h.scratch)
			h.rows = append(h.rows, streamRow{out: out, seq: seq})
		}
		if int64(len(h.rows)) >= h.keep {
			return errStopScan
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
	if !h.presorted && len(h.st.OrderBy) > 0 && len(h.rows) > 1 {
		sort.Slice(h.rows, func(i, j int) bool { return h.compare(&h.rows[i], &h.rows[j]) < 0 })
	}
	out := make([][]any, len(h.rows))
	for i := range h.rows {
		out[i] = h.rows[i].out
	}
	return out
}

// finishFlat returns the no-ORDER-BY result as one flat block,
// applying DISTINCT and LIMIT/OFFSET in the same order the [][]any
// path did (distinct first, then limit).
func (h *selectStream) finishFlat() (*Rows, error) {
	flat := h.flatAll
	width := len(h.cols)
	if h.st.Distinct && width > 0 {
		flat = distinctFlatKeepFirst(width, flat)
	}
	flat, err := flatLimitStmt(flat, width, h.st.Limit, h.args, h.st)
	if err != nil {
		return nil, err
	}
	return isql.NewFlatRows(h.cols, flat), nil
}

func distinctFlatKeepFirst(width int, flat []any) []any {
	seen := make(map[string]struct{}, len(flat)/width)
	out := flat[:0]
	for i := 0; i+width <= len(flat); i += width {
		row := flat[i : i+width]
		k := rowKey(width, row)
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, row...)
	}
	return out
}

// flatLimitStmt is applyLimit for a flat block, with positional
// parameters resolved by their place in the statement (applyFlatLimit
// binds from zero, which is wrong when the LIMIT placeholder is not
// the first parameter).
func flatLimitStmt(flat []any, width int, lim *ast.LimitClause, args []any, st *ast.SelectStmt) ([]any, error) {
	if lim == nil || width <= 0 {
		return flat, nil
	}
	rowCount := int64(len(flat) / width)
	count := rowCount
	offset := int64(0)
	if lim.Count != nil {
		start := countPositionalParamsBefore(st, lim.Count.Pos())
		v, err := evalExpr(lim.Count, nil, &binder{args: args, pos: start})
		if err != nil {
			return nil, err
		}
		count, _ = asInt(v)
	}
	if lim.Offset != nil {
		start := countPositionalParamsBefore(st, lim.Offset.Pos())
		v, err := evalExpr(lim.Offset, nil, &binder{args: args, pos: start})
		if err != nil {
			return nil, err
		}
		offset, _ = asInt(v)
	}
	if offset < 0 {
		offset = 0
	}
	if count < 0 {
		count = rowCount
	}
	if offset > rowCount {
		return nil, nil
	}
	end := rowCount
	if count < end-offset {
		end = offset + count
	}
	return flat[int(offset)*width : int(end)*width], nil
}
