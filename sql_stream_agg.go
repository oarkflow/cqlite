package cqlite

import (
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
)

// Streaming aggregation.
//
// aggregateRows used to keep every input row (a map each) until its group was
// evaluated, so GROUP BY over n rows held n maps. aggState folds each row into
// per-group accumulators as it arrives and keeps one row per group (the "first
// row" that bare columns and wrapper expressions read), so memory is
// O(groups). The arithmetic is the same as evalAggregateExpr's, which still
// evaluates the select list: aggregate calls are answered from the
// accumulators through persistedState.aggPre.

// streamableCall reports whether an aggregate call can be accumulated one row
// at a time with the semantics of evalAggregateExpr.
func streamableCall(fn *ast.FuncCall) bool {
	if fn.Filter != nil || len(fn.OrderBy) > 0 || fn.Distinct {
		return false
	}
	switch funcCallName(fn) {
	case "count":
		return fn.Star || len(fn.Args) == 1
	case "sum", "avg", "total", "min", "max":
		return len(fn.Args) == 1
	}
	return false
}

// streamableAggregates collects the aggregate calls of the expressions and
// reports whether every one can be streamed.
func streamableAggregates(exprs ...[]ast.Expr) ([]*ast.FuncCall, bool) {
	var calls []*ast.FuncCall
	for _, list := range exprs {
		for _, e := range list {
			for _, c := range collectAggregateCalls(e) {
				if !streamableCall(c) {
					return nil, false
				}
				calls = append(calls, c)
			}
		}
	}
	return calls, true
}

type aggAcc struct {
	n       int64
	sumF    float64
	sumI    int64
	allInt  bool
	overflw bool
	best    any
}

type streamGroup struct {
	first rowContext
	accs  []aggAcc
}

type aggState struct {
	s          *persistedState
	st         *ast.SelectStmt
	cols       []string
	exprs      []ast.Expr
	extra      []ast.Expr
	args       []any
	calls      []*ast.FuncCall
	index      map[*ast.FuncCall]int
	groups     map[string]*streamGroup
	order      []*streamGroup
	keybuf     []byte
	wb, gb, fb *binder // reused per row
}

// newAggState returns nil when some aggregate cannot be streamed.
func newAggState(s *persistedState, st *ast.SelectStmt, cols []string, exprs, extra []ast.Expr, args []any) *aggState {
	var having []ast.Expr
	if st.Having != nil {
		having = []ast.Expr{st.Having}
	}
	calls, ok := streamableAggregates(exprs, extra, having)
	if !ok {
		return nil
	}
	a := &aggState{s: s, st: st, cols: cols, exprs: exprs, extra: extra, args: args,
		index: make(map[*ast.FuncCall]int, len(calls)), groups: map[string]*streamGroup{},
		wb: new(binder), gb: new(binder), fb: new(binder)}
	for _, c := range calls {
		if _, dup := a.index[c]; !dup {
			a.index[c] = len(a.calls)
			a.calls = append(a.calls, c)
		}
	}
	return a
}

func appendGroupKey(buf []byte, v any) []byte {
	switch x := v.(type) {
	case nil:
		return append(buf, 'n')
	case int64:
		u := uint64(x)
		return append(buf, 'i', byte(u), byte(u>>8), byte(u>>16), byte(u>>24), byte(u>>32), byte(u>>40), byte(u>>48), byte(u>>56))
	case float64:
		u := math.Float64bits(x)
		return append(buf, 'f', byte(u), byte(u>>8), byte(u>>16), byte(u>>24), byte(u>>32), byte(u>>40), byte(u>>48), byte(u>>56))
	case string:
		n := uint32(len(x))
		buf = append(buf, 's', byte(n), byte(n>>8), byte(n>>16), byte(n>>24))
		return append(buf, x...)
	case bool:
		if x {
			return append(buf, 'T')
		}
		return append(buf, 'F')
	}
	k := groupKeyPart(v)
	n := uint32(len(k))
	buf = append(buf, 'x', byte(n), byte(n>>8), byte(n>>16), byte(n>>24))
	return append(buf, k...)
}

// add folds one input row into its group. owned reports that vals will not be
// reused by the caller, so it can be kept as the group's first row.
func (a *aggState) add(vals map[string]any, owned bool) error {
	*a.wb = binder{args: a.args}
	ok, err := matchWhereState(a.s, a.st.Where, vals, a.wb)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	a.keybuf = a.keybuf[:0]
	if len(a.st.GroupBy) == 0 {
		a.keybuf = append(a.keybuf, '*')
	}
	for _, g := range a.st.GroupBy {
		g = resolveGroupAlias(g, vals, a.cols, a.exprs)
		*a.gb = binder{args: a.args}
		v, err := evalExprState(a.s, g, vals, a.gb)
		if err != nil {
			return err
		}
		a.keybuf = appendGroupKey(a.keybuf, v)
	}
	g := a.groups[string(a.keybuf)]
	if g == nil {
		first := vals
		if !owned {
			first = make(map[string]any, len(vals))
			for k, v := range vals {
				first[k] = v
			}
		}
		g = &streamGroup{first: rowContext{Values: first}, accs: make([]aggAcc, len(a.calls))}
		for i := range g.accs {
			g.accs[i].allInt = true
		}
		a.groups[string(a.keybuf)] = g
		a.order = append(a.order, g)
	}
	for i, c := range a.calls {
		if err := a.fold(&g.accs[i], c, vals); err != nil {
			return err
		}
	}
	return nil
}

func (a *aggState) fold(acc *aggAcc, fn *ast.FuncCall, vals map[string]any) error {
	name := funcCallName(fn)
	if name == "count" && fn.Star {
		acc.n++
		return nil
	}
	*a.fb = binder{args: a.args, state: a.s}
	v, err := evalExpr(fn.Args[0], vals, a.fb)
	if err != nil {
		return err
	}
	return foldValue(acc, name, v)
}

// foldValue folds one evaluated aggregate argument into acc.
func foldValue(acc *aggAcc, name string, v any) error {
	if v == nil {
		return nil
	}
	switch name {
	case "count":
		acc.n++
	case "sum", "avg", "total":
		f, ok := sumFloatValue(v)
		if !ok {
			return nil
		}
		if !isIntegerValue(v) {
			acc.allInt = false
		}
		if acc.allInt {
			iv, iok := asInt(v)
			if !iok {
				acc.allInt = false
			} else if (iv > 0 && acc.sumI > math.MaxInt64-iv) || (iv < 0 && acc.sumI < math.MinInt64-iv) {
				acc.overflw = true
			} else {
				acc.sumI += iv
			}
		}
		acc.sumF += f
		acc.n++
	case "min", "max":
		if acc.best == nil {
			acc.best = v
			return nil
		}
		c, ok := compareValues(v, acc.best, "BINARY")
		if ok && ((name == "min" && c < 0) || (name == "max" && c > 0)) {
			acc.best = v
		}
	}
	return nil
}

func (a *aggState) result(acc *aggAcc, fn *ast.FuncCall) (any, error) {
	switch funcCallName(fn) {
	case "count":
		return acc.n, nil
	case "sum", "avg", "total":
		if acc.overflw {
			return nil, errors.New("integer overflow")
		}
		switch funcCallName(fn) {
		case "total":
			return acc.sumF, nil
		case "avg":
			if acc.n == 0 {
				return nil, nil
			}
			return acc.sumF / float64(acc.n), nil
		}
		if acc.n == 0 {
			return nil, nil
		}
		if acc.allInt {
			return acc.sumI, nil
		}
		return acc.sumF, nil
	case "min", "max":
		return acc.best, nil
	}
	return nil, fmt.Errorf("unsupported streamed aggregate %s", funcCallName(fn))
}

// finish evaluates the select list, HAVING and extra expressions per group.
func (a *aggState) finish() ([][]any, []string, [][]any, error) {
	if len(a.order) == 0 && len(a.st.GroupBy) == 0 && hasAggregate(a.exprs) {
		empty := &streamGroup{accs: make([]aggAcc, len(a.calls))}
		for i := range empty.accs {
			empty.accs[i].allInt = true
		}
		a.order = append(a.order, empty)
	}
	prev := a.s.aggPre
	defer func() { a.s.aggPre = prev }()
	var out, extraOut [][]any
	for _, g := range a.order {
		pre := make(map[*ast.FuncCall]any, len(a.calls))
		for i, c := range a.calls {
			v, err := a.result(&g.accs[i], c)
			if err != nil {
				return nil, nil, nil, err
			}
			pre[c] = v
		}
		a.s.aggPre = pre
		var group []rowContext
		if g.first.Values != nil {
			group = []rowContext{g.first}
		}
		values := make([]any, 0, len(a.exprs))
		for _, expr := range a.exprs {
			v, err := evalAggregateExpr(a.s, expr, group, a.args)
			if err != nil {
				return nil, nil, nil, err
			}
			values = append(values, v)
		}
		if a.st.Having != nil {
			// HAVING may reference output aliases (HAVING s > 10).
			if g.first.Values != nil {
				for i, col := range a.cols {
					if i < len(values) {
						if _, exists := g.first.Values[catalog.Normalize(col)]; !exists {
							g.first.Values[catalog.Normalize(col)] = values[i]
						}
					}
				}
			}
			hv, err := evalAggregateExpr(a.s, a.st.Having, group, a.args)
			if err != nil {
				return nil, nil, nil, err
			}
			if !truthy(hv) {
				continue
			}
		}
		var extraVals []any
		for _, expr := range a.extra {
			v, err := evalAggregateExpr(a.s, expr, group, a.args)
			if err != nil {
				return nil, nil, nil, err
			}
			extraVals = append(extraVals, v)
		}
		out = append(out, values)
		extraOut = append(extraOut, extraVals)
	}
	return out, a.cols, extraOut, nil
}

var _ = strings.TrimSpace
