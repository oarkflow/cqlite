package cqlite

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
)

// Join, subquery, VALUES and table-valued-function row sources.

func refColumnNames(tables []*catalog.Table) []string {
	var cols []string
	seen := map[string]bool{}
	for _, t := range tables {
		for _, c := range t.Columns {
			if !seen[c.Name] {
				seen[c.Name] = true
				cols = append(cols, c.Name)
			}
		}
	}
	return cols
}

// nullExtend returns row plus NULLs for every key the other side would have
// contributed, so outer-join projections read NULL instead of falling back
// to a same-named column from the preserved side.
func nullExtend(row rowContext, tables []*catalog.Table, sample []rowContext) rowContext {
	vals := cloneValues(row.Values)
	if len(sample) > 0 {
		for k := range sample[0].Values {
			if _, ok := vals[k]; !ok {
				vals[k] = nil
			}
		}
	}
	for _, t := range tables {
		for _, c := range t.Columns {
			if _, ok := vals[c.Name]; !ok {
				vals[c.Name] = nil
			}
			if _, ok := vals[t.Name+"."+c.Name]; !ok {
				vals[t.Name+"."+c.Name] = nil
			}
		}
	}
	return rowContext{Values: vals}
}

// addAliasNulls sets NULL for alias.column of every table in ref. A sample row
// supplies those keys when the other side has rows; when it is empty nothing
// does, and without them o.id would fall back to a bare "id" of the preserved
// side.
func addAliasNulls(vals map[string]any, ref ast.TableRef, tables []*catalog.Table) {
	switch x := ref.(type) {
	case *ast.SimpleTable:
		name := catalog.Normalize(qname(x.Name))
		alias := name
		if x.Alias != nil {
			alias = catalog.Normalize(x.Alias.Unquoted)
		}
		for _, t := range tables {
			if t.Name != name && catalog.Normalize(t.Name) != name {
				continue
			}
			for _, c := range t.Columns {
				if _, ok := vals[alias+"."+c.Name]; !ok {
					vals[alias+"."+c.Name] = nil
				}
			}
			for _, rid := range []string{"rowid", "_rowid_", "oid"} {
				if _, ok := vals[alias+"."+rid]; !ok {
					vals[alias+"."+rid] = nil
				}
			}
		}
	case *ast.JoinTable:
		addAliasNulls(vals, x.Left, tables)
		addAliasNulls(vals, x.Right, tables)
	}
}

func buildJoinRows(s *persistedState, r *ast.JoinTable) ([]*catalog.Table, []rowContext, error) {
	lt, lr, err := buildRefRows(s, r.Left)
	if err != nil {
		return nil, nil, err
	}
	narrowRightByKeys(s, r, lr, lt)
	rt, rr, err := buildRefRows(s, r.Right)
	if err != nil {
		return nil, nil, err
	}
	// USING / NATURAL equality columns.
	var eqCols []string
	for _, u := range r.Using {
		eqCols = append(eqCols, catalog.Normalize(u.Unquoted))
	}
	if r.Natural || r.Kind == ast.NaturalJoin {
		rightCols := map[string]bool{}
		for _, c := range refColumnNames(rt) {
			rightCols[c] = true
		}
		for _, c := range refColumnNames(lt) {
			if rightCols[c] {
				eqCols = append(eqCols, c)
			}
		}
	}
	kind := r.Kind
	if kind == ast.NaturalJoin {
		kind = ast.InnerJoin
	}
	// The ON condition compares columns of both sides, so their declared
	// collations (COLLATE NOCASE) and affinities must be visible to it.
	prevTables := s.currentTables
	s.currentTables = append(append([]*catalog.Table{}, lt...), rt...)
	defer func() { s.currentTables = prevTables }()
	var index *joinIndex
	// When ON is exactly one plain column equality, a successful hash lookup
	// proves the predicate. Avoid building a merged map and evaluating the same
	// equality again for every result row.
	exactEqui := false
	var eqLeft, eqRight string
	twoKeys := false
	scratch := map[string]any{}
	if be, ok := r.On.(*ast.BinaryExpr); ok && be.Op == lexer.EQ {
		var leftOK, rightOK bool
		eqLeft, leftOK = joinKey(be.Left)
		eqRight, rightOK = joinKey(be.Right)
		exactEqui = leftOK && rightOK
		// Schema-qualified names (main.t.id) collapse onto the same key, so
		// the two sides cannot be told apart without the full row.
		twoKeys = leftOK && rightOK && eqLeft != eqRight && !deepIdent(be.Left) && !deepIdent(be.Right)
	}
	match := func(l, right rowContext) (bool, error) {
		for _, c := range eqCols {
			lv, lok := l.Values[c]
			rv, rok := right.Values[c]
			if !lok || !rok || lv == nil || rv == nil {
				return false, nil
			}
			cmp, ok := compareSQLite(lv, rv, "BINARY")
			if !ok || cmp != 0 {
				return false, nil
			}
		}
		if r.On != nil {
			if exactEqui && index != nil {
				return true, nil
			}
			vals := map[string]any(nil)
			if twoKeys {
				// A plain `a = b` reads two keys: evaluate it on those two
				// (right side wins, as in a merge) instead of cloning the row.
				clear(scratch)
				for _, k := range [2]string{eqLeft, eqRight} {
					if v, ok := right.Values[k]; ok {
						scratch[k] = v
					} else if v, ok := l.Values[k]; ok {
						scratch[k] = v
					}
				}
				vals = scratch
			} else {
				vals = mergeRows(l, right).Values
			}
			v, err := evalExprState(s, r.On, vals, &binder{args: s.stmtArgs, state: s})
			if err != nil {
				return false, err
			}
			return truthy(v), nil
		}
		return true, nil
	}
	merge := func(l, right rowContext) rowContext {
		row := mergeRows(l, right)
		// USING/NATURAL columns coalesce: the merged value is the
		// non-NULL side (matters for outer joins).
		for _, c := range eqCols {
			if row.Values[c] == nil {
				if lv := l.Values[c]; lv != nil {
					row.Values[c] = lv
				}
			}
		}
		return row
	}
	mergeSingle := func(l, right rowContext) rowContext {
		// Each left row is consumed once by this join. When there is only one
		// indexed candidate, extend its map in place instead of cloning every
		// qualified and unqualified value into a second map.
		for k, v := range right.Values {
			l.Values[k] = v
		}
		for _, c := range eqCols {
			if l.Values[c] == nil {
				l.Values[c] = right.Values[c]
			}
		}
		return l
	}
	var out []rowContext
	rightMatched := make([]bool, len(rr))
	// Hash only the equality conjuncts of ON (USING / NATURAL columns are
	// equalities too); the full predicate still decides every candidate pair.
	if len(rr) > 8 && len(lr) > 0 {
		pairs := equiConjuncts(r.On, sampleKeys(lr), sampleKeys(rr))
		for _, c := range eqCols {
			pairs = append(pairs, equiPair{left: c, right: c})
		}
		index = buildJoinIndexNamed(append(append([]*catalog.Table{}, lt...), rt...), pairs, lr, rr)
	}
	allRight := make([]int, len(rr))
	for i := range allRight {
		allRight[i] = i
	}
	for _, l := range lr {
		matched := false
		cands := allRight
		if index != nil {
			cands = index.candidates(l)
		}
		for _, i := range cands {
			right := rr[i]
			ok, err := match(l, right)
			if err != nil {
				return nil, nil, err
			}
			if ok {
				matched = true
				rightMatched[i] = true
				if len(cands) == 1 {
					out = append(out, mergeSingle(l, right))
				} else {
					out = append(out, merge(l, right))
				}
			}
		}
		if !matched && (kind == ast.LeftJoin || kind == ast.FullJoin) {
			row := nullExtend(l, rt, rr)
			addAliasNulls(row.Values, r.Right, rt)
			for _, c := range eqCols {
				row.Values[c] = l.Values[c]
			}
			out = append(out, row)
		}
	}
	if kind == ast.RightJoin || kind == ast.FullJoin {
		for i, right := range rr {
			if !rightMatched[i] {
				row := nullExtend(right, lt, lr)
				addAliasNulls(row.Values, r.Left, lt)
				// Right values win for unqualified names.
				for k, v := range right.Values {
					row.Values[k] = v
				}
				out = append(out, row)
			}
		}
	}
	return append(lt, rt...), out, nil
}

func rowsToContexts(cols []string, alias string, rows [][]any) []rowContext {
	var out []rowContext
	for _, row := range rows {
		vals := make(map[string]any, len(cols)*2)
		for i, c := range cols {
			var v any
			if i < len(row) {
				v = row[i]
			}
			vals[c] = v
			if alias != "" {
				vals[alias+"."+c] = v
			}
		}
		out = append(out, rowContext{Values: vals})
	}
	return out
}

func drainRows(rows *Rows) [][]any {
	var out [][]any
	for {
		row, ok := rows.Next()
		if !ok {
			return out
		}
		cp := make([]any, len(row))
		copy(cp, row)
		out = append(out, cp)
	}
}

func buildSubqueryRows(s *persistedState, r *ast.SubqueryTable) ([]*catalog.Table, []rowContext, error) {
	rows, err := execSelect(s, r.Subq, nil)
	if err != nil {
		return nil, nil, err
	}
	cols := make([]string, len(rows.Columns))
	for i, c := range rows.Columns {
		cols[i] = catalog.Normalize(c)
	}
	for i, c := range r.Columns {
		if i < len(cols) {
			cols[i] = catalog.Normalize(c.Unquoted)
		}
	}
	alias := ""
	if r.Alias != nil {
		alias = catalog.Normalize(r.Alias.Unquoted)
	}
	t := &catalog.Table{Name: alias}
	for _, c := range cols {
		t.Columns = append(t.Columns, catalog.Column{Name: c, Type: catalog.Any, DeclType: "ANY"})
	}
	return []*catalog.Table{t}, rowsToContexts(cols, alias, drainRows(rows)), nil
}

func buildValuesRows(s *persistedState, r *ast.ValuesTable) ([]*catalog.Table, []rowContext, error) {
	width := 0
	var data [][]any
	for _, exprs := range r.Rows {
		if len(exprs) > width {
			width = len(exprs)
		}
		row := make([]any, len(exprs))
		for i, e := range exprs {
			v, err := evalExprState(s, e, nil, &binder{args: s.stmtArgs, state: s})
			if err != nil {
				return nil, nil, err
			}
			row[i] = v
		}
		data = append(data, row)
	}
	cols := make([]string, width)
	for i := range cols {
		cols[i] = fmt.Sprintf("column%d", i+1)
	}
	for i, c := range r.Columns {
		if i < width {
			cols[i] = catalog.Normalize(c.Unquoted)
		}
	}
	alias := ""
	if r.Alias != nil {
		alias = catalog.Normalize(r.Alias.Unquoted)
	}
	t := &catalog.Table{Name: alias}
	for _, c := range cols {
		t.Columns = append(t.Columns, catalog.Column{Name: c, Type: catalog.Any, DeclType: "ANY"})
	}
	return []*catalog.Table{t}, rowsToContexts(cols, alias, data), nil
}

// buildFuncTableRows implements table-valued functions: json_each,
// json_tree, generate_series and the pragma_* introspection functions.
func buildFuncTableRows(s *persistedState, r *ast.FuncTable) ([]*catalog.Table, []rowContext, error) {
	name := ""
	if r.Name != nil && len(r.Name.Parts) > 0 {
		name = strings.ToLower(r.Name.Parts[len(r.Name.Parts)-1].Unquoted)
	}
	args := make([]any, len(r.Args))
	for i, e := range r.Args {
		v, err := evalExprState(s, e, nil, &binder{args: s.stmtArgs, state: s})
		if err != nil {
			return nil, nil, err
		}
		args[i] = v
	}
	var cols []string
	var data [][]any
	var err error
	switch name {
	case "json_each":
		cols, data, err = jsonEachRows(args, false)
	case "json_tree":
		cols, data, err = jsonEachRows(args, true)
	case "generate_series":
		cols, data, err = generateSeriesRows(args)
	case "pragma_table_info", "pragma_table_xinfo":
		cols, data, err = pragmaTableInfoRows(s, args, name == "pragma_table_xinfo")
	case "pragma_index_list":
		cols, data, err = pragmaIndexListRows(s, args)
	case "pragma_index_info", "pragma_index_xinfo":
		cols, data, err = pragmaIndexInfoRows(s, args)
	case "pragma_foreign_key_list":
		cols, data, err = pragmaFKListRows(s, args)
	case "pragma_function_list":
		cols, data, err = pragmaFunctionListRows()
	case "pragma_module_list":
		cols = []string{"name"}
		data = [][]any{{"fts5"}, {"rtree"}, {"json_each"}, {"json_tree"}, {"generate_series"}}
	case "pragma_list":
		cols, data = pragmaListRows()
	case "pragma_database_list":
		cols = []string{"seq", "name", "file"}
		data = [][]any{{int64(0), "main", ""}}
	case "pragma_compile_options":
		cols = []string{"compile_options"}
		data = [][]any{{"ENABLE_FTS5"}, {"ENABLE_RTREE"}, {"ENABLE_JSON1"}}
	default:
		return nil, nil, fmt.Errorf("no such table-valued function: %s", name)
	}
	if err != nil {
		return nil, nil, err
	}
	for i, c := range r.Columns {
		if i < len(cols) {
			cols[i] = catalog.Normalize(c.Unquoted)
		}
	}
	alias := name
	if r.Alias != nil {
		alias = catalog.Normalize(r.Alias.Unquoted)
	}
	t := &catalog.Table{Name: alias}
	for _, c := range cols {
		t.Columns = append(t.Columns, catalog.Column{Name: c, Type: catalog.Any, DeclType: "ANY"})
	}
	return []*catalog.Table{t}, rowsToContexts(cols, alias, data), nil
}

func generateSeriesRows(args []any) ([]string, [][]any, error) {
	if len(args) < 1 {
		return nil, nil, fmt.Errorf("generate_series requires at least 1 argument")
	}
	start, stop, step := int64(0), int64(0), int64(1)
	toI := func(v any) int64 {
		i, _ := asInt(castValue(v, "INTEGER"))
		return i
	}
	if len(args) == 1 {
		stop = toI(args[0])
	} else {
		start, stop = toI(args[0]), toI(args[1])
	}
	if len(args) >= 3 {
		step = toI(args[2])
		if step == 0 {
			return nil, nil, fmt.Errorf("generate_series step cannot be zero")
		}
	}
	var data [][]any
	for v := start; ; v += step {
		if step > 0 && v > stop {
			break
		}
		if step < 0 && v < stop {
			break
		}
		data = append(data, []any{v})
		if len(data) > 10_000_000 {
			return nil, nil, fmt.Errorf("generate_series result too large")
		}
	}
	return []string{"value"}, data, nil
}

var jsonEachCols = []string{"key", "value", "type", "atom", "id", "parent", "fullkey", "path"}

func jsonEachRows(args []any, tree bool) ([]string, [][]any, error) {
	if len(args) < 1 || args[0] == nil {
		return jsonEachCols, nil, nil
	}
	var doc any
	dec := json.NewDecoder(strings.NewReader(sqliteText(args[0])))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil {
		return nil, nil, fmt.Errorf("malformed JSON")
	}
	root := doc
	path := "$"
	if len(args) >= 2 && args[1] != nil {
		path = sqliteText(args[1])
		v, ok := jsonPathGet(doc, path)
		if !ok {
			return jsonEachCols, nil, nil
		}
		root = v
	}
	var data [][]any
	id := int64(0)
	var walk func(key any, val any, parent int64, fullkey, p string, top bool)
	emit := func(key any, val any, parent int64, fullkey, p string) int64 {
		myID := id
		id++
		typ, atom := jsonTypeAtom(val)
		var value any
		switch val.(type) {
		case map[string]any, []any:
			value = jsonRender(val)
		default:
			value = atom
		}
		data = append(data, []any{key, value, typ, atom, myID, parent, fullkey, p})
		return myID
	}
	walk = func(key any, val any, parent int64, fullkey, p string, top bool) {
		myID := emit(key, val, parent, fullkey, p)
		if !tree && !top {
			return
		}
		switch x := val.(type) {
		case map[string]any:
			for _, k := range sortedJSONKeys(x) {
				walk(k, x[k], myID, fullkey+"."+k, fullkey, false)
			}
		case []any:
			for i, el := range x {
				walk(int64(i), el, myID, fmt.Sprintf("%s[%d]", fullkey, i), fullkey, false)
			}
		}
	}
	if tree {
		walk(nil, root, -1, path, "$", true)
	} else {
		switch x := root.(type) {
		case map[string]any:
			for _, k := range sortedJSONKeys(x) {
				emit(k, x[k], 0, path+"."+k, path)
			}
		case []any:
			for i, el := range x {
				emit(int64(i), el, 0, fmt.Sprintf("%s[%d]", path, i), path)
			}
		default:
			emit(nil, root, 0, path, "$")
		}
	}
	return jsonEachCols, data, nil
}

func jsonTypeAtom(val any) (string, any) {
	switch x := val.(type) {
	case nil:
		return "null", nil
	case bool:
		if x {
			return "true", int64(1)
		}
		return "false", int64(0)
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return "integer", i
		}
		f, _ := x.Float64()
		return "real", f
	case string:
		return "text", x
	case map[string]any:
		return "object", nil
	case []any:
		return "array", nil
	}
	return "null", nil
}

func sortedJSONKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	// SQLite json_each preserves document order; Go maps lose it, so sort
	// for determinism (documented divergence for multi-key objects).
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j] < keys[j-1]; j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
	return keys
}

// deepIdent reports a schema-qualified column (db.table.col).
func deepIdent(e ast.Expr) bool {
	q, ok := e.(*ast.QualifiedIdent)
	return ok && len(q.Parts) > 2
}
