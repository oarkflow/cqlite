package cqlite

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"

	catalog "github.com/oarkflow/cqlite/internal/catalog"
	isql "github.com/oarkflow/cqlite/internal/sql"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
)

// cteMaterial is a fully materialized common table expression.
type cteMaterial struct {
	cols []string
	rows [][]any
	// Cached execCTESelect plan for one statement shape. The recursive
	// frontier reuses one cteMaterial across steps, so the step statement
	// plans once instead of rebuilding column lists, qualified keys and
	// the scratch map per step.
	planStmt  *ast.SelectStmt
	planAlias string
	plan      *ctePlan
}

type ctePlan struct {
	outCols    []string
	exprs      []ast.Expr
	qualKeys   []string
	table      *catalog.Table
	aggregated bool
	scratch    map[string]any
	inUse      bool
}

// recursiveCTELimit bounds WITH RECURSIVE iteration so a non-terminating
// definition cannot wedge the process. SQLite itself has no hard limit, but a
// runaway recursion here would never return control to the caller.
const defaultRecursiveCTELimit = 1_000_000

var recursiveCTELimit atomic.Int64

func init() { recursiveCTELimit.Store(defaultRecursiveCTELimit) }

// SetMaxRecursiveCTERows sets the process-wide cap on rows a single WITH
// RECURSIVE may produce before the statement fails (default 1,000,000). A
// recursive CTE is materialised, so a definition that only stops because an
// outer query is shaped beyond a plain LIMIT (ORDER BY, aggregates, joins) needs
// either a termination condition in the
// CTE or a cap that fits the intended output. A plain outer LIMIT bounds the
// CTE by itself (see execWithBudget). n <= 0 restores the default.
func SetMaxRecursiveCTERows(n int) {
	if n <= 0 {
		n = defaultRecursiveCTELimit
	}
	recursiveCTELimit.Store(int64(n))
}

// execSelectExt handles WITH clauses and compound (set-operation) selects.
// It returns ok=false when the statement is a plain SELECT the caller should
// execute normally.
func execSelectExt(s *persistedState, st *ast.SelectStmt, args []any) (*Rows, bool, error) {
	if st.With != nil {
		if name, need, ok := lazyRecursiveDemand(s, st, args); ok {
			rows, err := execWithBudget(s, st, args, name, need)
			return rows, true, err
		}
		rows, err := execWithBody(s, st, args)
		return rows, true, err
	}
	if st.SetOp != nil {
		rows, err := execCompoundSelect(s, st, args)
		return rows, true, err
	}
	return nil, false, nil
}

// execWithBody materialises the CTEs of st and runs its body.
func execWithBody(s *persistedState, st *ast.SelectStmt, args []any) (*Rows, error) {
	restore, err := materializeCTEs(s, st.With, args)
	if err != nil {
		return nil, err
	}
	defer restore()
	body := shallowSelect(st)
	body.With = nil
	if body.SetOp != nil {
		return execCompoundSelect(s, body, args)
	}
	return execSelect(s, body, args)
}

// Lazy recursive CTEs.
//
// A recursive CTE is materialised, so `WITH RECURSIVE r(n) AS (SELECT 1 UNION
// ALL SELECT n+1 FROM r) SELECT n FROM r LIMIT 10` has no end of its own. When
// the outer query is a plain read of that CTE (one source, no ORDER BY,
// aggregate, DISTINCT or join), its first rows depend only on a prefix of the
// CTE, so the CTE is generated under a row budget and the budget grows until
// the outer query has its LIMIT rows or the CTE ends by itself.

// lazyRecursiveDemand reports the recursive CTE an outer LIMIT can bound and
// how many output rows the outer query wants.
func lazyRecursiveDemand(s *persistedState, st *ast.SelectStmt, args []any) (name string, need int, ok bool) {
	if st.With == nil || !st.With.Recursive || st.Limit == nil || st.Limit.Count == nil || st.SetOp != nil ||
		st.Distinct || len(st.DistinctOn) > 0 || len(st.GroupBy) > 0 || st.Having != nil ||
		len(st.OrderBy) > 0 || len(st.Windows) > 0 || len(st.From) != 1 {
		return "", 0, false
	}
	simple, isSimple := st.From[0].(*ast.SimpleTable)
	if !isSimple {
		return "", 0, false
	}
	name = catalog.Normalize(qname(simple.Name))
	recursive := false
	for i := range st.With.CTEs {
		c := &st.With.CTEs[i]
		if c.Name != nil && catalog.Normalize(c.Name.Unquoted) == name && c.Subq != nil && c.Subq.SetOp != nil &&
			c.Subq.SetOp.Right != nil && c.Subq.SetOp.Right.Limit == nil && cteReferences(c.Subq.SetOp.Right, name) {
			recursive = true
		}
	}
	if !recursive {
		return "", 0, false
	}
	unsafe := false
	check := func(e ast.Expr) {
		switch x := e.(type) {
		case *ast.SubqueryExpr, *ast.ExistsExpr, *ast.SelectStmt:
			unsafe = true
		case *ast.InExpr:
			if x.Subq != nil {
				unsafe = true
			}
		case *ast.FuncCall:
			if x.Over != nil || isAggregateCall(x) {
				unsafe = true
			}
		}
	}
	for _, c := range st.Columns {
		if c.Expr != nil {
			walkExprNodes(c.Expr, check)
		}
	}
	walkExprNodes(st.Where, check)
	if unsafe {
		return "", 0, false
	}
	v, err := evalExpr(st.Limit.Count, nil, &binder{args: args, state: s})
	if err != nil {
		return "", 0, false
	}
	n, isInt := asInt(v)
	if !isInt || n < 0 || n > 1<<40 {
		return "", 0, false
	}
	return name, int(n), true
}

func execWithBudget(s *persistedState, st *ast.SelectStmt, args []any, name string, need int) (*Rows, error) {
	limit := int(recursiveCTELimit.Load())
	budget := maxInt(256, need*4)
	prevName, prevBudget, prevTrunc := s.cteBudgetName, s.cteBudget, s.cteTruncated
	defer func() { s.cteBudgetName, s.cteBudget, s.cteTruncated = prevName, prevBudget, prevTrunc }()
	for {
		if budget > limit {
			budget = limit
		}
		s.cteBudgetName, s.cteBudget, s.cteTruncated = name, budget, false
		rows, err := execWithBody(s, st, args)
		truncated := s.cteTruncated
		if err != nil {
			return nil, err
		}
		if !truncated || len(expandRows(rows)) >= need {
			return rows, nil
		}
		if budget >= limit {
			break
		}
		budget *= 8
	}
	// The outer query is still short of rows at the global cap: run unbudgeted
	// so the usual "exceeded N rows" error explains it.
	s.cteBudgetName, s.cteBudget, s.cteTruncated = "", 0, false
	return execWithBody(s, st, args)
}

// expandRows materializes a *Rows into a row slice regardless of whether it is
// stored flat (fast paths) or row-major (generic path).
func expandRows(r *Rows) [][]any {
	if r == nil {
		return nil
	}
	if r.Width > 0 {
		out := make([][]any, 0, len(r.Flat)/maxInt(r.Width, 1))
		for i := 0; i+r.Width <= len(r.Flat); i += r.Width {
			row := make([]any, r.Width)
			copy(row, r.Flat[i:i+r.Width])
			out = append(out, row)
		}
		return out
	}
	return r.Values
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// shallowSelect copies a SelectStmt header so arms of a compound select can be
// evaluated without the parser's SetOp/OrderBy/Limit fields. The parser's AST
// is arena-owned and must not be mutated.
func shallowSelect(st *ast.SelectStmt) *ast.SelectStmt {
	cp := *st
	return &cp
}

// compoundArm is one operand of a compound SELECT. op is the set operator that
// joins this arm to the preceding arms; the first arm has no operator.
type compoundArm struct {
	op   ast.SetOp
	all  bool
	stmt *ast.SelectStmt
}

// flattenCompound breaks a compound SELECT chain into arms in source order.
// The parser nests SetOp right-leaning (a UNION (b EXCEPT c)), but SQL set
// operators are left-associative, so arms are collected in order and folded
// left below. ORDER BY / LIMIT on the rightmost arm govern the whole compound
// result and are lifted out. arms[0].op is unused.
func flattenCompound(st *ast.SelectStmt) ([]compoundArm, []ast.OrderByItem, *ast.LimitClause, error) {
	var arms []compoundArm
	var trailerBy []ast.OrderByItem
	var trailerLimit *ast.LimitClause
	var op ast.SetOp
	var all bool
	cur := st
	for {
		arms = append(arms, compoundArm{op: op, all: all, stmt: cur})
		if cur.SetOp == nil {
			trailerBy = cur.OrderBy
			trailerLimit = cur.Limit
			break
		}
		op, all = cur.SetOp.Op, cur.SetOp.All
		next := cur.SetOp.Right
		if next == nil {
			return nil, nil, nil, errors.New("compound SELECT is missing its right operand")
		}
		cur = next
	}
	return arms, trailerBy, trailerLimit, nil
}

// execCompoundSelect evaluates a compound SELECT (UNION, UNION ALL, INTERSECT,
// EXCEPT) left-associatively, matching SQLite semantics.
func execCompoundSelect(s *persistedState, st *ast.SelectStmt, args []any) (*Rows, error) {
	arms, trailerBy, trailerLimit, err := flattenCompound(st)
	if err != nil {
		return nil, err
	}
	if len(arms) == 0 {
		return nil, errors.New("empty compound SELECT")
	}
	left, err := execCompoundArm(s, arms[0].stmt, args)
	if err != nil {
		return nil, err
	}
	cols := left.Columns
	out := expandRows(left)
	for _, arm := range arms[1:] {
		right, err := execCompoundArm(s, arm.stmt, args)
		if err != nil {
			return nil, err
		}
		out, err = combineSetOp(arm.op, arm.all, cols, out, expandRows(right))
		if err != nil {
			return nil, err
		}
	}
	if len(trailerBy) > 0 {
		sortOutputRows(out, cols, trailerBy, args)
	}
	if trailerLimit != nil {
		out, err = applyLimit(out, trailerLimit, args)
		if err != nil {
			return nil, err
		}
	}
	return isql.NewRows(cols, out), nil
}

// execCompoundArm evaluates one arm of a compound SELECT, including nested
// WITH and nested compound arms.
func execCompoundArm(s *persistedState, st *ast.SelectStmt, args []any) (*Rows, error) {
	arm := shallowSelect(st)
	arm.SetOp = nil
	arm.OrderBy = nil
	arm.Limit = nil
	return execSelectArm(s, arm, args)
}

// execSelectArm evaluates a select that may itself carry a WITH clause.
func execSelectArm(s *persistedState, st *ast.SelectStmt, args []any) (*Rows, error) {
	rows, ext, err := execSelectExt(s, st, args)
	if ext || err != nil {
		return rows, err
	}
	return execSelect(s, st, args)
}

// combineSetOp merges two result sets under a set operator.
func combineSetOp(op ast.SetOp, all bool, cols []string, left, right [][]any) ([][]any, error) {
	width := len(cols)
	switch op {
	case ast.Union:
		if all {
			out := make([][]any, 0, len(left)+len(right))
			out = append(out, left...)
			out = append(out, right...)
			return out, nil
		}
		combined := make([][]any, 0, len(left)+len(right))
		combined = append(combined, left...)
		combined = append(combined, right...)
		return compoundDistinctRows(width, combined), nil
	case ast.Intersect:
		return intersectRows(width, left, right), nil
	case ast.Except:
		return exceptRows(width, left, right), nil
	default:
		return nil, fmt.Errorf("unsupported set operation: %d", op)
	}
}

// rowKey builds a comparable identity for a result row so set operations can
// deduplicate. NULLs compare equal to each other for DISTINCT purposes, and
// INTEGER 1 equals REAL 1.0, matching SQLite's compound-select semantics.
// The encoding is appendGroupKey's: length-prefixed, so values containing
// separators cannot collide across columns.
func rowKey(width int, row []any) string {
	var buf []byte
	for i := 0; i < width; i++ {
		var v any
		if i < len(row) {
			v = row[i]
		}
		buf = appendGroupKey(buf, v)
	}
	return string(buf)
}

// compareSQLValues orders two values the way SQLite's compound-select b-tree
// does: NULLs first, then numbers, then text, then blobs. Numbers compare
// numerically regardless of whether they are stored as INTEGER or REAL.
func compareSQLValues(a, b any) int {
	ca, cb := sqlValueClass(a), sqlValueClass(b)
	if ca != cb {
		if ca < cb {
			return -1
		}
		return 1
	}
	switch ca {
	case 0:
		return 0
	case 1:
		af, _ := asFloat(a)
		bf, _ := asFloat(b)
		switch {
		case af < bf:
			return -1
		case af > bf:
			return 1
		default:
			return 0
		}
	case 2:
		return strings.Compare(fmt.Sprint(a), fmt.Sprint(b))
	case 3:
		return bytes.Compare(toBytes(a), toBytes(b))
	}
	return 0
}

func sqlValueClass(v any) int {
	switch x := v.(type) {
	case nil:
		return 0
	case bool, int, int64, float64, float32:
		return 1
	case string:
		return 2
	case []byte:
		return 3
	case json.Number:
		return 1
	default:
		_ = x
		return 2
	}
}

func toBytes(v any) []byte {
	switch x := v.(type) {
	case []byte:
		return x
	case string:
		return []byte(x)
	}
	return []byte(fmt.Sprint(v))
}

// compareSQLRows orders two result rows column by column.
func compareSQLRows(a, b []any) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if c := compareSQLValues(a[i], b[i]); c != 0 {
			return c
		}
	}
	return len(a) - len(b)
}

// sortSQLRows sorts rows in SQLite compound-select order.
func sortSQLRows(rows [][]any) {
	sort.SliceStable(rows, func(i, j int) bool {
		return compareSQLRows(rows[i], rows[j]) < 0
	})
}

// distinctRowsKeepFirst implements SELECT DISTINCT: the first occurrence wins
// and rows keep their input order. SQLite resolves SELECT DISTINCT with a
// hash/temporary structure rather than a sorter, so the output is not sorted.
func distinctRowsKeepFirst(width int, rows [][]any) [][]any {
	seen := make(map[string]struct{}, len(rows))
	out := make([][]any, 0, len(rows))
	for _, row := range rows {
		k := rowKey(width, row)
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, row)
	}
	return out
}

// compoundDistinctRows implements the distinct form of UNION: rows are
// deduplicated with the *last* arm's value winning, and the result is sorted
// the way SQLite's compound-select temporary b-tree emits it.
func compoundDistinctRows(width int, rows [][]any) [][]any {
	order := make([]string, 0, len(rows))
	byKey := make(map[string][]any, len(rows))
	for _, row := range rows {
		k := rowKey(width, row)
		if _, dup := byKey[k]; !dup {
			order = append(order, k)
		}
		byKey[k] = row
	}
	out := make([][]any, 0, len(order))
	for _, k := range order {
		out = append(out, byKey[k])
	}
	sortSQLRows(out)
	return out
}

// distinctRows is retained for callers that want first-wins, input-order
// deduplication.
func distinctRows(width int, sets ...[][]any) [][]any {
	var all [][]any
	for _, set := range sets {
		all = append(all, set...)
	}
	return distinctRowsKeepFirst(width, all)
}

// intersectRows returns rows present in both sets. INTERSECT is always
// distinct in SQLite, including INTERSECT ALL.
func intersectRows(width int, left, right [][]any) [][]any {
	present := make(map[string]struct{}, len(right))
	for _, row := range right {
		present[rowKey(width, row)] = struct{}{}
	}
	seen := make(map[string]struct{})
	var out [][]any
	for _, row := range left {
		k := rowKey(width, row)
		if _, ok := present[k]; !ok {
			continue
		}
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, row)
	}
	sortSQLRows(out)
	return out
}

// exceptRows returns rows present in left but not in right. EXCEPT is always
// distinct in SQLite, including EXCEPT ALL.
func exceptRows(width int, left, right [][]any) [][]any {
	dropped := make(map[string]struct{}, len(right))
	for _, row := range right {
		dropped[rowKey(width, row)] = struct{}{}
	}
	seen := make(map[string]struct{})
	var out [][]any
	for _, row := range left {
		k := rowKey(width, row)
		if _, ok := dropped[k]; ok {
			continue
		}
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, row)
	}
	sortSQLRows(out)
	return out
}

// sortOutputRows orders already-projected output rows by ORDER BY terms that
// may reference output column names, ordinals, or expressions.
func sortOutputRows(rows [][]any, cols []string, order []ast.OrderByItem, args []any) {
	if len(rows) < 2 {
		return
	}
	rank := map[string]int{}
	for i, c := range cols {
		rank[strings.ToLower(c)] = i + 1
	}
	evalTerm := func(item ast.OrderByItem, row []any) any {
		if lit, ok := item.Expr.(*ast.Literal); ok {
			raw := strings.TrimSpace(string(lit.Raw))
			if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n >= 1 && int(n) <= len(cols) {
				return row[int(n)-1]
			}
		}
		name := ""
		switch e := item.Expr.(type) {
		case *ast.Ident:
			name = strings.ToLower(e.Unquoted)
		case *ast.QualifiedIdent:
			if len(e.Parts) > 0 {
				name = strings.ToLower(e.Parts[len(e.Parts)-1].Unquoted)
			}
		}
		if name != "" {
			if idx, ok := rank[name]; ok && idx <= len(row) {
				return row[idx-1]
			}
		}
		m := make(map[string]any, len(cols))
		for i, c := range cols {
			if i < len(row) {
				m[strings.ToLower(c)] = row[i]
			}
		}
		v, _ := evalExpr(item.Expr, m, &binder{args: args})
		return v
	}
	sort.SliceStable(rows, func(i, j int) bool {
		for _, item := range order {
			lv := evalTerm(item, rows[i])
			rv := evalTerm(item, rows[j])
			c := orderCompare(lv, rv, item, "BINARY")
			if c == 0 {
				continue
			}
			return c < 0
		}
		return false
	})
}

// materializeCTEs evaluates every CTE in a WITH clause and installs it in the
// query scope. The returned function restores the previous scope. Later CTEs
// in the same clause can reference earlier ones, and the outer statement sees
// all of them.
func materializeCTEs(s *persistedState, with *ast.WithClause, args []any) (func(), error) {
	prev := s.ctes
	restore := func() { s.ctes = prev }
	if with == nil || len(with.CTEs) == 0 {
		return restore, nil
	}
	scope := make(map[string]*cteMaterial, len(with.CTEs)+len(prev))
	for k, v := range prev {
		scope[k] = v
	}
	for i := range with.CTEs {
		cte := &with.CTEs[i]
		if cte.Name == nil {
			return restore, errors.New("CTE is missing a name")
		}
		name := catalog.Normalize(cte.Name.Unquoted)
		mat, err := materializeCTE(s, scope, with.Recursive, cte, args)
		if err != nil {
			return restore, err
		}
		if len(cte.Columns) > 0 {
			cols := make([]string, len(cte.Columns))
			for i, c := range cte.Columns {
				cols[i] = catalog.Normalize(c.Unquoted)
			}
			mat.cols = cols
		}
		scope[name] = mat
	}
	s.ctes = scope
	return restore, nil
}

// materializeCTE evaluates a single CTE definition into a row set.
func materializeCTE(s *persistedState, scope map[string]*cteMaterial, recursive bool, cte *ast.CTE, args []any) (*cteMaterial, error) {
	if cte.Subq == nil {
		return nil, errors.New("CTE body is empty")
	}
	name := ""
	if cte.Name != nil {
		name = catalog.Normalize(cte.Name.Unquoted)
	}
	selfRef := recursive && cteReferences(cte.Subq, name)
	if !selfRef {
		saved := s.ctes
		s.ctes = scope
		rows, err := execSelectArm(s, cte.Subq, args)
		s.ctes = saved
		if err != nil {
			return nil, err
		}
		if len(cte.Columns) > 0 && len(cte.Columns) != len(rows.Columns) {
			return nil, fmt.Errorf("table %s has %d values for %d columns", name, len(rows.Columns), len(cte.Columns))
		}
		return &cteMaterial{cols: rows.Columns, rows: expandRows(rows)}, nil
	}
	return materializeRecursiveCTE(s, scope, name, cte, args)
}

// materializeRecursiveCTE evaluates `anchor UNION [ALL] recursive` the way
// SQLite does: the recursive reference resolves to the *working table*, the
// rows produced by the immediately preceding iteration, not the whole
// accumulated result. The result table accumulates every working row, which is
// what keeps `UNION ALL` recursion linear rather than quadratic.
func materializeRecursiveCTE(s *persistedState, scope map[string]*cteMaterial, name string, cte *ast.CTE, args []any) (*cteMaterial, error) {
	sub := cte.Subq
	if sub.SetOp == nil {
		return nil, errors.New("recursive CTE must be an anchor UNION [ALL] recursive-select")
	}
	if sub.SetOp.Op != ast.Union {
		return nil, errors.New("recursive CTE must use UNION or UNION ALL between anchor and recursive part")
	}
	all := sub.SetOp.All
	anchor := shallowSelect(sub)
	anchor.SetOp = nil
	anchor.OrderBy = nil
	anchor.Limit = nil
	recursive := sub.SetOp.Right
	if recursive == nil {
		return nil, errors.New("recursive CTE is missing its recursive part")
	}
	// LIMIT written after the recursive select bounds the whole CTE (SQLite
	// stops generating rows once it is reached) rather than one step.
	rowCap, rowSkip := -1, 0
	if recursive.Limit != nil && recursive.Limit.Count != nil {
		v, err := evalExpr(recursive.Limit.Count, nil, &binder{args: args, state: s})
		if err != nil {
			return nil, err
		}
		n, ok := asInt(v)
		if !ok {
			return nil, errors.New("recursive CTE LIMIT must be an integer")
		}
		if n >= 0 { // a negative LIMIT means no limit
			rowCap = int(n)
		}
		if recursive.Limit.Offset != nil {
			ov, err := evalExpr(recursive.Limit.Offset, nil, &binder{args: args, state: s})
			if err != nil {
				return nil, err
			}
			if off, ok := asInt(ov); ok && off > 0 {
				rowSkip = int(off)
				if rowCap >= 0 {
					rowCap += rowSkip
				}
			}
		}
		stepStmt := shallowSelect(recursive)
		stepStmt.Limit = nil
		recursive = stepStmt
	}

	saved := s.ctes
	s.ctes = scope
	defer func() { s.ctes = saved }()

	anchorRows, err := execSelectArm(s, anchor, args)
	if err != nil {
		return nil, fmt.Errorf("recursive CTE anchor: %w", err)
	}
	cols := anchorRows.Columns
	if len(cte.Columns) > 0 && len(cte.Columns) != len(cols) {
		return nil, fmt.Errorf("table %s has %d values for %d columns", name, len(cols), len(cte.Columns))
	}
	if len(cte.Columns) > 0 {
		cols = make([]string, len(cte.Columns))
		for i, c := range cte.Columns {
			cols[i] = catalog.Normalize(c.Unquoted)
		}
	}
	result := &cteMaterial{cols: cols, rows: expandRows(anchorRows)}
	if len(result.rows) == 0 {
		return result, nil
	}
	budgeted := false
	if rowCap < 0 && s.cteBudget > 0 && catalog.Normalize(name) == s.cteBudgetName {
		// The outer query only needs a prefix of this CTE (see execWithBudget).
		rowCap, budgeted = s.cteBudget, true
	}
	capped := func() bool {
		if rowCap >= 0 && len(result.rows) >= rowCap {
			if budgeted {
				s.cteTruncated = true
			}
			return true
		}
		return false
	}
	defer func() {
		if rowCap >= 0 && len(result.rows) > rowCap {
			result.rows = result.rows[:rowCap]
		}
		if rowSkip > 0 {
			if rowSkip > len(result.rows) {
				rowSkip = len(result.rows)
			}
			result.rows = result.rows[rowSkip:]
		}
	}()

	var seen map[string]struct{}
	if !all {
		seen = make(map[string]struct{}, len(result.rows))
		for _, r := range result.rows {
			seen[rowKey(len(cols), r)] = struct{}{}
		}
	}
	if cap(result.rows) < 256 {
		grown := make([][]any, len(result.rows), 256)
		copy(grown, result.rows)
		result.rows = grown
	}
	// frontier is the working table: only the rows produced by the previous
	// step. It is what the recursive reference resolves to. One frontier
	// object and one row-header buffer are reused across steps: the step
	// has finished reading the old frontier before the new one is built,
	// and result.rows holds its own copies of the row headers.
	frontier := &cteMaterial{cols: cols, rows: result.rows}
	scope[name] = frontier
	var nextBuf [][]any
	for {
		if capped() {
			break
		}
		if limit := recursiveCTELimit.Load(); int64(len(result.rows)) > limit {
			return nil, fmt.Errorf("recursive CTE %q exceeded %d rows (add a termination condition or a LIMIT inside the CTE, or raise SetMaxRecursiveCTERows)", name, limit)
		}
		step, err := execSelectArm(s, recursive, args)
		if err != nil {
			return nil, fmt.Errorf("recursive CTE step: %w", err)
		}
		next := nextBuf[:0]
		visit := func(r []any) {
			if !all {
				k := rowKey(len(cols), r)
				if _, dup := seen[k]; dup {
					return
				}
				seen[k] = struct{}{}
			}
			result.rows = append(result.rows, r)
			next = append(next, r)
		}
		if step.Width > 0 {
			for i := 0; i+step.Width <= len(step.Flat); i += step.Width {
				visit(step.Flat[i : i+step.Width])
			}
		} else {
			for _, r := range step.Values {
				visit(r)
			}
		}
		nextBuf = next
		if len(next) == 0 {
			break
		}
		frontier.rows = next
		scope[name] = frontier
	}
	return result, nil
}

// cteReferences reports whether a statement reads from the named CTE,
// including through a nested compound arm.
func cteReferences(st *ast.SelectStmt, name string) bool {
	if st == nil {
		return false
	}
	target := strings.ToLower(name)
	found := false
	walkTableRefs(st, func(ref ast.TableRef) {
		simple, ok := ref.(*ast.SimpleTable)
		if !ok {
			return
		}
		if strings.ToLower(qname(simple.Name)) == target {
			found = true
		}
	})
	if found {
		return true
	}
	if st.SetOp != nil && st.SetOp.Right != nil {
		return cteReferences(st.SetOp.Right, name)
	}
	return false
}

// walkTableRefs visits every FROM item of a select, including nested joins.
func walkTableRefs(st *ast.SelectStmt, fn func(ast.TableRef)) {
	if st == nil {
		return
	}
	for _, ref := range st.From {
		walkTableRef(ref, fn)
	}
}

func walkTableRef(ref ast.TableRef, fn func(ast.TableRef)) {
	if ref == nil {
		return
	}
	fn(ref)
	if j, ok := ref.(*ast.JoinTable); ok {
		walkTableRef(j.Left, fn)
		walkTableRef(j.Right, fn)
	}
}

// execCTESelect runs a plain SELECT over one materialised CTE by scanning
// its rows with one reused scratch map, instead of building a context map
// per row (the generic path). It declines anything it cannot reproduce
// exactly — outer joins are impossible with one source, but ORDER BY /
// DISTINCT / window functions / correlated references go to the generic
// executor. Aggregates fold through the streaming aggregator.
func execCTESelect(s *persistedState, st *ast.SelectStmt, args []any) (*Rows, bool, error) {
	if st.SetOp != nil || len(st.From) != 1 || len(s.outerRows) != 0 || len(st.DistinctOn) > 0 || len(st.Windows) > 0 {
		return nil, false, nil
	}
	simple, ok := st.From[0].(*ast.SimpleTable)
	if !ok || len(simple.Columns) > 0 {
		return nil, false, nil
	}
	mat, ok := s.ctes[catalog.Normalize(qname(simple.Name))]
	if !ok {
		return nil, false, nil
	}
	tableName := qname(simple.Name)
	if tableName == "" {
		tableName = "cte"
	}
	alias := tableName
	if simple.Alias != nil {
		alias = catalog.Normalize(simple.Alias.Unquoted)
	}
	plan := mat.plan
	if mat.planStmt != st || mat.planAlias != alias || plan == nil {
		cols := make([]catalog.Column, len(mat.cols))
		for i, name := range mat.cols {
			cols[i] = catalog.Column{Name: name, Type: catalog.Any, DeclType: "ANY"}
		}
		table := &catalog.Table{Name: tableName, Columns: cols}
		outCols, exprs, err := selectList([]*catalog.Table{table}, st.Columns)
		if err != nil {
			return nil, false, nil
		}
		if _, winCalls, err := collectWindowCalls(st, exprs); err != nil || len(winCalls) > 0 {
			return nil, false, nil
		}
		aggregated := len(st.GroupBy) > 0 || hasAggregate(exprs)
		if !aggregated && (len(st.OrderBy) > 0 || st.Distinct || st.Having != nil) {
			return nil, false, nil
		}
		qualKeys := make([]string, len(mat.cols))
		for i, c := range mat.cols {
			qualKeys[i] = alias + "." + c
		}
		plan = &ctePlan{
			outCols: outCols, exprs: exprs, qualKeys: qualKeys, table: table,
			aggregated: aggregated, scratch: make(map[string]any, len(mat.cols)*2),
		}
		mat.planStmt, mat.planAlias, mat.plan = st, alias, plan
	}
	if plan.inUse {
		// Re-entrant scan of the same CTE (subquery in WHERE/projection):
		// the generic path builds its own contexts.
		return nil, false, nil
	}
	plan.inUse = true
	defer func() { plan.inUse = false }()
	outCols, exprs, table := plan.outCols, plan.exprs, plan.table
	var agg *aggState
	if plan.aggregated {
		agg = newAggState(s, st, outCols, exprs, nil, args)
		if agg == nil {
			return nil, false, nil
		}
	}
	keep := int64(-1)
	if !plan.aggregated && st.Limit != nil {
		k, err := limitBounds(st.Limit, args, st)
		if err != nil {
			return nil, false, nil
		}
		keep = k
	}
	qualKeys := plan.qualKeys
	scratch := plan.scratch
	prevTables := s.currentTables
	s.currentTables = []*catalog.Table{table}
	defer func() { s.currentTables = prevTables }()
	width := len(exprs)
	var flat []any
	if !plan.aggregated {
		capHint := len(mat.rows)
		if keep >= 0 && keep < int64(capHint) {
			capHint = int(keep)
		}
		if capHint > 1024 {
			capHint = 1024
		}
		flat = make([]any, 0, capHint*width)
	}
	produced := int64(0)
	for _, row := range mat.rows {
		clear(scratch)
		for i, c := range mat.cols {
			var v any
			if i < len(row) {
				v = row[i]
			}
			scratch[c] = v
			scratch[qualKeys[i]] = v
		}
		if plan.aggregated {
			if err := agg.add(scratch, false); err != nil {
				return nil, true, err
			}
			continue
		}
		whereBind := binder{args: args}
		ok, err := matchWhereState(s, st.Where, scratch, &whereBind)
		if err != nil {
			return nil, true, err
		}
		if !ok {
			continue
		}
		rowBind := binder{args: args}
		for _, expr := range exprs {
			v, err := evalExprState(s, expr, scratch, &rowBind)
			if err != nil {
				return nil, true, err
			}
			if _, isRow := v.(rowValue); isRow {
				return nil, true, errRowValueMisused
			}
			flat = append(flat, v)
		}
		produced++
		if keep >= 0 && produced >= keep {
			break
		}
	}
	if plan.aggregated {
		out, aggCols, _, err := agg.finish()
		if err != nil {
			return nil, true, err
		}
		rows, err := finishAggregated(s, st, []*catalog.Table{table}, aggCols, out, args)
		return rows, true, err
	}
	flat, err := applyFlatLimit(flat, width, st.Limit, args, st)
	if err != nil {
		return nil, true, err
	}
	return isql.NewFlatRows(outCols, flat), true, nil
}

// buildCTERows expands a materialized CTE into row contexts, matching the
// shape produced by buildSimpleRows so joins and WHERE work unchanged.
// needed (from selectedLeafColumns) narrows each context to the key forms
// the statement references; nil means every column, both forms.
func buildCTERows(r *ast.SimpleTable, mat *cteMaterial, needed map[string]uint8) ([]*catalog.Table, []rowContext, error) {
	cols := make([]catalog.Column, len(mat.cols))
	for i, name := range mat.cols {
		cols[i] = catalog.Column{Name: name, Type: catalog.Any, DeclType: "ANY"}
	}
	tableName := qname(r.Name)
	if tableName == "" {
		tableName = "cte"
	}
	alias := tableName
	if r.Alias != nil {
		alias = catalog.Normalize(r.Alias.Unquoted)
	}
	t := &catalog.Table{Name: tableName, Columns: cols}
	// Qualified keys built once, not per row.
	qualKeys := make([]string, len(cols))
	entryCount := 0
	for i, col := range cols {
		qualKeys[i] = alias + "." + col.Name
		use := uint8(leafBareKey | leafQualifiedKey)
		if needed != nil {
			use = needed[col.Name]
		}
		if use&leafBareKey != 0 {
			entryCount++
		}
		if use&leafQualifiedKey != 0 {
			entryCount++
		}
	}
	contexts := make([]rowContext, 0, len(mat.rows))
	for _, row := range mat.rows {
		vals := make(map[string]any, entryCount)
		for i, col := range cols {
			use := uint8(leafBareKey | leafQualifiedKey)
			if needed != nil {
				use = needed[col.Name]
				if use == 0 {
					continue
				}
			}
			var v any
			if i < len(row) {
				v = row[i]
			}
			if use&leafBareKey != 0 {
				vals[col.Name] = v
			}
			// Once aliased, the CTE's own name is no longer visible; emitting
			// it would let a second reference (t JOIN t u) overwrite the first.
			if use&leafQualifiedKey != 0 {
				vals[qualKeys[i]] = v
			}
		}
		contexts = append(contexts, rowContext{Values: vals})
	}
	return []*catalog.Table{t}, contexts, nil
}
