package columnar

import (
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strconv"
	"strings"

	isql "github.com/oarkflow/cqlite/internal/sql"
	"github.com/oarkflow/cqlite/internal/sqlparser"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
)

// Query runs a SELECT over the table. The table name in FROM is ignored (a
// Table is one table); see the package comment for the supported subset.
func (t *Table) Query(sql string, args ...any) (*isql.Rows, error) {
	res, err := t.QueryResult(sql, args...)
	if err != nil {
		return nil, err
	}
	return isql.NewRows(res.Columns, res.Rows), nil
}

// QueryResult is Query with the scan statistics.
func (t *Table) QueryResult(sql string, args ...any) (*Result, error) {
	// Arg-free statements compile to an immutable plan (constants are baked
	// in), so cache it by SQL text; statements with arguments compile fresh
	// because their predicate constants come from the arguments.
	if len(args) == 0 {
		t.plansMu.RLock()
		p := t.plans[sql]
		t.plansMu.RUnlock()
		if p != nil {
			return t.run(p)
		}
		p, err := t.compile(sql, args)
		if err != nil {
			return nil, err
		}
		t.plansMu.Lock()
		if t.plans == nil {
			t.plans = map[string]*plan{}
		}
		if len(t.plans) >= 256 {
			t.plans = map[string]*plan{}
		}
		t.plans[sql] = p
		t.plansMu.Unlock()
		return t.run(p)
	}
	p, err := t.compile(sql, args)
	if err != nil {
		return nil, err
	}
	return t.run(p)
}

// Evaluator turns a constant expression (a literal or a parameter) into a value.
type Evaluator func(ast.Expr) (any, bool)

// argEvaluator evaluates against positional and named arguments.
func argEvaluator(args []any) Evaluator {
	return func(e ast.Expr) (any, bool) { return constant(e, args) }
}

// namedArg reports a cqlite.NamedArg without importing the package that
// imports this one: any struct with Name and Value fields.
func namedArg(a any) (string, any, bool) {
	rv := reflect.ValueOf(a)
	if rv.Kind() != reflect.Struct || rv.NumField() != 2 {
		return "", nil, false
	}
	n, v := rv.FieldByName("Name"), rv.FieldByName("Value")
	if !n.IsValid() || !v.IsValid() || n.Kind() != reflect.String {
		return "", nil, false
	}
	return n.String(), v.Interface(), true
}

// namedSource looks a :name up in a string-keyed map or a struct (or a pointer to
// one), the other ways a caller supplies named parameters. Struct fields match by
// db, sql or json tag, then by field name, ignoring case.
func namedSource(a any, name string) (any, bool) {
	rv := reflect.ValueOf(a)
	for rv.IsValid() && rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil, false
		}
		rv = rv.Elem()
	}
	if !rv.IsValid() {
		return nil, false
	}
	switch rv.Kind() {
	case reflect.Map:
		if rv.Type().Key().Kind() != reflect.String {
			return nil, false
		}
		iter := rv.MapRange()
		for iter.Next() {
			if strings.EqualFold(iter.Key().String(), name) {
				return iter.Value().Interface(), true
			}
		}
	case reflect.Struct:
		t := rv.Type()
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			if f.PkgPath != "" {
				continue
			}
			bound := f.Name
			for _, tag := range []string{"db", "sql", "json"} {
				if v := strings.Split(f.Tag.Get(tag), ",")[0]; v != "" {
					bound = v
					break
				}
			}
			if bound != "-" && strings.EqualFold(bound, name) {
				return rv.Field(i).Interface(), true
			}
		}
	}
	return nil, false
}

func constant(e ast.Expr, args []any) (any, bool) {
	switch x := e.(type) {
	case *ast.Literal:
		raw := string(x.Raw)
		switch x.Kind {
		case lexer.INT:
			if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
				return n, true
			}
			f, err := strconv.ParseFloat(raw, 64)
			return f, err == nil
		case lexer.FLOAT:
			f, err := strconv.ParseFloat(raw, 64)
			return f, err == nil
		case lexer.STRING:
			if len(raw) >= 2 {
				return strings.ReplaceAll(raw[1:len(raw)-1], "''", "'"), true
			}
		}
	case *ast.Param:
		if x.Index > 0 && int(x.Index) <= len(args) {
			return normArg(args[x.Index-1]), true
		}
		if len(x.Raw) > 1 {
			want := string(x.Raw[1:])
			for _, a := range args {
				if name, val, ok := namedArg(a); ok {
					if strings.EqualFold(name, want) {
						return normArg(val), true
					}
				} else if val, ok := namedSource(a, want); ok {
					return normArg(val), true
				}
			}
		}
	case *ast.UnaryExpr:
		if x.Op == lexer.MINUS {
			if v, ok := constant(x.Expr, args); ok {
				switch n := v.(type) {
				case int64:
					return -n, true
				case float64:
					return -n, true
				}
			}
		}
	}
	return nil, false
}

func normArg(v any) any {
	switch x := v.(type) {
	case int:
		return int64(x)
	case int32:
		return int64(x)
	case bool:
		return x
	}
	return v
}

func colName(e ast.Expr) (string, bool) {
	switch x := e.(type) {
	case *ast.Ident:
		return x.Unquoted, true
	case *ast.QualifiedIdent:
		return x.Parts[len(x.Parts)-1].Unquoted, true
	}
	return "", false
}

var flip = map[lexer.TokenType]cmpOp{lexer.EQ: opEq, lexer.NEQ: opNe, lexer.LT: opLt, lexer.LTE: opLe, lexer.GT: opGt, lexer.GTE: opGe}
var mirror = map[cmpOp]cmpOp{opEq: opEq, opNe: opNe, opLt: opGt, opLe: opGe, opGt: opLt, opGe: opLe}

// fit converts a constant for comparison with a column of type typ, kept
// unboxed for the typed filter loops.
func fit(typ Type, v any) (typedVal, error) {
	switch typ {
	case Int, Float:
		switch x := v.(type) {
		case int64:
			return typedVal{kind: 0, i: x}, nil
		case float64:
			return typedVal{kind: 1, f: x}, nil
		}
	case Text:
		if s, ok := v.(string); ok {
			return typedVal{kind: 2, s: s}, nil
		}
	case Bool:
		switch x := v.(type) {
		case bool:
			return typedVal{kind: 3, b: x}, nil
		case int64:
			return typedVal{kind: 3, b: x != 0}, nil
		}
	}
	return typedVal{}, fmt.Errorf("columnar: cannot compare a %s column with %v", typ, v)
}

func (t *Table) compile(sql string, args []any) (*plan, error) {
	return t.compileWith(sql, argEvaluator(args))
}

// QueryStmt runs an already-parsed SELECT; ev supplies the values of constants
// and parameters. An error means the statement is outside the supported subset
// (callers may then run it some other way).
func (t *Table) QueryStmt(st *ast.SelectStmt, ev Evaluator) (*Result, error) {
	p, err := t.compileStmt(st, ev)
	if err != nil {
		return nil, err
	}
	return t.run(p)
}

func (t *Table) compileWith(sql string, ev Evaluator) (*plan, error) {
	owned, err := sqlparser.ParseStatementsOwned(sql)
	if err != nil {
		return nil, err
	}
	defer runtime.KeepAlive(owned)
	stmts := owned.Stmts()
	if len(stmts) != 1 {
		return nil, errors.New("columnar: one statement at a time")
	}
	st, ok := stmts[0].(*ast.SelectStmt)
	if !ok {
		return nil, errors.New("columnar: only a plain single-table SELECT is supported")
	}
	return t.compileStmt(st, ev)
}

func (t *Table) compileStmt(st *ast.SelectStmt, ev Evaluator) (*plan, error) {
	if st.With != nil || st.SetOp != nil || st.Having != nil || st.Distinct || len(st.From) > 1 {
		return nil, errors.New("columnar: only a plain single-table SELECT is supported")
	}
	if len(st.From) == 1 {
		if _, ok := st.From[0].(*ast.SimpleTable); !ok {
			return nil, errors.New("columnar: a column store is one table; no joins or subqueries")
		}
	}
	p := &plan{limit: -1}
	for _, c := range st.Columns {
		if c.Star {
			for i, col := range t.cols {
				p.out = append(p.out, outCol{name: col.Name, col: i, agg: -1})
			}
			continue
		}
		name := ""
		if c.Alias != nil {
			name = c.Alias.Unquoted
		}
		if n, ok := colName(c.Expr); ok {
			ci := t.colIndex(n)
			if ci < 0 {
				return nil, fmt.Errorf("columnar: no column %s", n)
			}
			if name == "" {
				name = t.cols[ci].Name
			}
			p.out = append(p.out, outCol{name: name, col: ci, agg: -1})
			continue
		}
		fc, ok := c.Expr.(*ast.FuncCall)
		if !ok || fc.Name == nil || fc.Distinct || fc.Over != nil || fc.Filter != nil {
			return nil, errors.New("columnar: select columns or count/sum/avg/min/max")
		}
		fn := strings.ToLower(fc.Name.Parts[len(fc.Name.Parts)-1].Unquoted)
		spec := aggSpec{fn: fn, col: -1}
		switch {
		case fn == "count" && fc.Star:
		case fn == "count" || fn == "sum" || fn == "avg" || fn == "min" || fn == "max":
			if len(fc.Args) != 1 {
				return nil, fmt.Errorf("columnar: %s takes one argument", fn)
			}
			n, ok := colName(fc.Args[0])
			if !ok || t.colIndex(n) < 0 {
				return nil, fmt.Errorf("columnar: %s needs a column", fn)
			}
			spec.col = t.colIndex(n)
			spec.typ = t.cols[spec.col].Type
			if (fn == "sum" || fn == "avg") && t.cols[spec.col].Type != Int && t.cols[spec.col].Type != Float {
				return nil, fmt.Errorf("columnar: %s of a %s column", fn, t.cols[spec.col].Type)
			}
		default:
			return nil, fmt.Errorf("columnar: unsupported function %s", fn)
		}
		if name == "" {
			if spec.col < 0 {
				name = fn + "(*)"
			} else {
				name = fn + "(" + t.cols[spec.col].Name + ")"
			}
		}
		p.aggs = append(p.aggs, spec)
		p.out = append(p.out, outCol{name: name, col: -1, agg: len(p.aggs) - 1})
	}
	for _, g := range st.GroupBy {
		n, ok := colName(g)
		if !ok || t.colIndex(n) < 0 {
			return nil, errors.New("columnar: GROUP BY takes columns")
		}
		p.groupBy = append(p.groupBy, t.colIndex(n))
	}
	if len(p.aggs) > 0 || len(p.groupBy) > 0 {
		for _, o := range p.out {
			if o.agg < 0 {
				found := false
				for _, g := range p.groupBy {
					found = found || g == o.col
				}
				if !found {
					return nil, fmt.Errorf("columnar: %s must be in GROUP BY or inside an aggregate", o.name)
				}
			}
		}
	}
	// WHERE: a conjunction of simple column predicates.
	var conj []ast.Expr
	var split func(e ast.Expr)
	split = func(e ast.Expr) {
		if b, ok := e.(*ast.BinaryExpr); ok && b.Op == lexer.AND {
			split(b.Left)
			split(b.Right)
		} else if e != nil {
			conj = append(conj, e)
		}
	}
	split(st.Where)
	for _, c := range conj {
		pr, err := t.predicate(c, ev)
		if err != nil {
			return nil, err
		}
		p.where = append(p.where, pr)
	}
	for _, o := range st.OrderBy {
		idx := -1
		if lit, ok := o.Expr.(*ast.Literal); ok {
			n, _ := strconv.Atoi(string(lit.Raw))
			idx = n - 1
		} else if n, ok := colName(o.Expr); ok {
			for i, oc := range p.out {
				if strings.EqualFold(oc.name, n) {
					idx = i
					break
				}
			}
			if idx < 0 { // a table column that is also selected under its own name
				ci := t.colIndex(n)
				for i, oc := range p.out {
					if oc.col == ci && ci >= 0 {
						idx = i
					}
				}
			}
		}
		if idx < 0 {
			// Ordering by a column that is not selected: carry it as a hidden column.
			if n, ok := colName(o.Expr); ok && len(p.aggs) == 0 && len(p.groupBy) == 0 && t.colIndex(n) >= 0 {
				p.out = append(p.out, outCol{name: n, col: t.colIndex(n), agg: -1})
				p.hidden++
				idx = len(p.out) - 1
			}
		}
		if idx < 0 || idx >= len(p.out) {
			return nil, errors.New("columnar: ORDER BY must name a selected column (or, without aggregates, any column)")
		}
		p.order = append(p.order, orderKey{out: idx, desc: o.Desc})
	}
	if st.Limit != nil {
		if st.Limit.Count != nil {
			v, ok := ev(st.Limit.Count)
			n, isInt := v.(int64)
			if !ok || !isInt {
				return nil, errors.New("columnar: LIMIT must be a constant")
			}
			p.limit = int(n)
		}
		if st.Limit.Offset != nil {
			v, ok := ev(st.Limit.Offset)
			n, isInt := v.(int64)
			if !ok || !isInt {
				return nil, errors.New("columnar: OFFSET must be a constant")
			}
			p.offset = int(n)
		}
	}
	return p, nil
}

func (t *Table) predicate(e ast.Expr, ev Evaluator) (pred, error) {
	unsupported := func() (pred, error) {
		return pred{}, errors.New("columnar: WHERE supports column comparisons, BETWEEN, IN and IS [NOT] NULL joined by AND")
	}
	column := func(e ast.Expr) (int, error) {
		n, ok := colName(e)
		if !ok {
			return 0, errors.New("unsupported")
		}
		ci := t.colIndex(n)
		if ci < 0 {
			return 0, fmt.Errorf("columnar: no column %s", n)
		}
		return ci, nil
	}
	switch x := e.(type) {
	case *ast.BinaryExpr:
		op, ok := flip[x.Op]
		if !ok {
			return unsupported()
		}
		ci, err := column(x.Left)
		val, vok := ev(x.Right)
		if err != nil || !vok {
			ci2, err2 := column(x.Right)
			val2, vok2 := ev(x.Left)
			if err2 != nil || !vok2 {
				if err != nil && strings.Contains(err.Error(), "no column") {
					return pred{}, err
				}
				return unsupported()
			}
			ci, val, op = ci2, val2, mirror[op]
		}
		v, err := fit(t.cols[ci].Type, val)
		return pred{col: ci, kind: pCmp, op: op, val: v}, err
	case *ast.BetweenExpr:
		ci, err := column(x.Expr)
		lo, ok1 := ev(x.Lo)
		hi, ok2 := ev(x.Hi)
		if err != nil || !ok1 || !ok2 || x.Not {
			return unsupported()
		}
		l, err := fit(t.cols[ci].Type, lo)
		if err != nil {
			return pred{}, err
		}
		h, err := fit(t.cols[ci].Type, hi)
		return pred{col: ci, kind: pBetween, lo: l, hi: h}, err
	case *ast.InExpr:
		ci, err := column(x.Expr)
		if err != nil || x.Not || x.Subq != nil {
			return unsupported()
		}
		pr := pred{col: ci, kind: pIn}
		for _, it := range x.List {
			v, ok := ev(it)
			if !ok {
				return unsupported()
			}
			f, err := fit(t.cols[ci].Type, v)
			if err != nil {
				return pred{}, err
			}
			pr.vals = append(pr.vals, f)
		}
		return pr, nil
	case *ast.IsNullExpr:
		ci, err := column(x.Expr)
		if err != nil {
			return unsupported()
		}
		if x.Not {
			return pred{col: ci, kind: pNotNull}, nil
		}
		return pred{col: ci, kind: pIsNull}, nil
	}
	return unsupported()
}

// Import appends the rows a query on a cqlite database returns. The query's
// columns must match the table's in number and order.
func (t *Table) Import(rows interface{ Next() ([]any, bool) }) (int, error) {
	n := 0
	// Batch rows in one flat arena: Next may reuse its slice, so values are
	// copied, but into a single reused backing array rather than a fresh
	// []any per row.
	var batch [][]any
	var flat []any
	width := -1
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := t.Append(batch...); err != nil {
			return err
		}
		n += len(batch)
		batch = batch[:0]
		return nil
	}
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		if width < 0 {
			width = len(r)
			flat = make([]any, 1024*max(width, 1))
			batch = make([][]any, 0, 1024)
		}
		if len(r) != width {
			// Let Append report the width error against the real row.
			if err := flush(); err != nil {
				return n, err
			}
			if err := t.Append(r); err != nil {
				return n, err
			}
			n++
			continue
		}
		row := flat[len(batch)*width : (len(batch)+1)*width : (len(batch)+1)*width]
		copy(row, r)
		batch = append(batch, row)
		if len(batch) == cap(batch) {
			if err := flush(); err != nil {
				return n, err
			}
		}
	}
	if err := flush(); err != nil {
		return n, err
	}
	return n, nil
}
