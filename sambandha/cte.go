package sambandha

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
)

// Compound queries, common table expressions and subqueries.
//
//	SELECT ... UNION [ALL] | INTERSECT | EXCEPT SELECT ...
//
//	WITH [RECURSIVE] name [(col, ...)] AS (SELECT ...), other AS (...)
//	SELECT ... FROM name WHERE ...
//
//	SELECT ... FROM Kind WHERE path [NOT] IN (SELECT col FROM ...)
//
// A CTE is evaluated once into a small private state holding one kind (named
// after the CTE) with one node per result row, so everything that works on a
// thing works on a CTE: paths, WHERE, GROUP BY, HAVING, ORDER BY, LIMIT,
// aggregates, and further CTEs and subqueries over it. CTE rows are values, not
// links: they relate to the rest of the database by value (natural keys), for
// example through IN (SELECT ...).
//
// A recursive CTE is "base UNION [ALL] step" where step reads the CTE (FROM it,
// or IN (SELECT ... FROM it)) and sees only the rows the previous round added
// (the working table). The named parameter :round is 1 in the first step, 2 in
// the next, and so on, so a depth can be carried: SELECT name, :round AS depth.
// UNION removes rows already seen, which also stops cycles; UNION ALL runs
// until a round adds nothing. Both are bounded (maxRecursionRounds,
// maxRecursionRows) and fail with an error instead of running away.

const (
	maxRecursionRounds = 10000
	maxRecursionRows   = 1000000
)

// cteTable is a materialized CTE: a private state with a single kind.
type cteTable struct {
	name string
	st   *state
	cols []string
}

func (d *DB) cteFor(name string) *cteTable {
	if len(d.ctes) == 0 {
		return nil
	}
	return d.ctes[strings.ToLower(name)]
}

// withLocked runs WITH [RECURSIVE] ... <compound select>.
func (d *DB) withLocked(p *parser) (*Result, bool, error) {
	p.pos++ // WITH
	recursive := p.eatKw("RECURSIVE")
	outer := d.ctes
	scope := make(map[string]*cteTable, len(outer)+2)
	for k, v := range outer {
		scope[k] = v
	}
	d.ctes = scope
	defer func() { d.ctes = outer }()

	for {
		name, err := p.ident()
		if err != nil {
			return nil, false, fmt.Errorf("WITH needs a name: %w", err)
		}
		var colNames []string
		if p.eatSym("(") {
			for {
				c, err := p.ident()
				if err != nil {
					return nil, false, err
				}
				colNames = append(colNames, c)
				if !p.eatSym(",") {
					break
				}
			}
			if err := p.expectSym(")"); err != nil {
				return nil, false, err
			}
		}
		if !p.eatKw("AS") {
			return nil, false, fmt.Errorf("WITH %s needs AS (SELECT ...)", name)
		}
		body, err := p.captureParens()
		if err != nil {
			return nil, false, err
		}
		rows, cols, err := d.evalCTE(p, name, colNames, body, recursive)
		if err != nil {
			return nil, false, fmt.Errorf("WITH %s: %w", name, err)
		}
		d.ctes[strings.ToLower(name)] = newCTETable(name, cols, rows)
		if !p.eatSym(",") {
			break
		}
	}
	if !p.kw("SELECT") && !p.kw("WITH") {
		return nil, false, fmt.Errorf("WITH ... must be followed by SELECT")
	}
	rows, cols, err := d.runCompound(p)
	if err != nil {
		return nil, false, err
	}
	return &Result{Rows: rows, Columns: cols}, false, nil
}

// captureParens consumes "( ... )" and returns the tokens between the
// parentheses. A positional ? inside is bound now, in textual order, so the
// body can be run later (or repeatedly) without disturbing the outer count.
func (p *parser) captureParens() ([]tok, error) {
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	depth, start := 1, p.pos
	for p.pos < len(p.toks) {
		t := p.toks[p.pos]
		if t.kind == "sym" {
			switch t.val {
			case "(":
				depth++
			case ")":
				depth--
			}
		}
		if depth == 0 {
			body := p.toks[start:p.pos]
			p.pos++
			return body, nil
		}
		p.pos++
	}
	return nil, fmt.Errorf("missing ) after subquery")
}

// subParser runs tokens as a statement of its own while sharing the outer
// statement's positional parameters (starting at the outer index).
func (p *parser) subParser(toks []tok) *parser {
	return &parser{toks: toks, params: p.params, pi: p.pi}
}

// evalCTE evaluates one CTE body to rows and their column names.
func (d *DB) evalCTE(p *parser, name string, colNames []string, body []tok, recursive bool) ([]map[string]any, []string, error) {
	if recursive {
		if i, all, ok := splitTopLevelUnion(body); ok && tokensMention(body[i:], name) {
			return d.evalRecursive(p, name, colNames, body[:i], body[i+1+boolInt(all):], all)
		}
	}
	sp := p.subParser(body)
	rows, cols, err := d.runCompound(sp)
	if err != nil {
		return nil, nil, err
	}
	if sp.pos < len(sp.toks) {
		return nil, nil, fmt.Errorf("unexpected %q in CTE body", sp.toks[sp.pos].val)
	}
	p.pi = sp.pi
	return renameColumns(rows, cols, colNames)
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// splitTopLevelUnion finds the first UNION outside parentheses; all reports a
// following ALL (so the step starts after it).
func splitTopLevelUnion(toks []tok) (index int, all, ok bool) {
	depth := 0
	for i, t := range toks {
		switch {
		case t.kind == "sym" && t.val == "(":
			depth++
		case t.kind == "sym" && t.val == ")":
			depth--
		case depth == 0 && t.kind == "ident" && strings.EqualFold(t.val, "UNION"):
			if i+1 < len(toks) && toks[i+1].kind == "ident" && strings.EqualFold(toks[i+1].val, "ALL") {
				return i, true, true
			}
			return i, false, true
		}
	}
	return 0, false, false
}

func tokensMention(toks []tok, name string) bool {
	for _, t := range toks {
		if t.kind == "ident" && strings.EqualFold(t.val, name) {
			return true
		}
	}
	return false
}

func (d *DB) evalRecursive(p *parser, name string, colNames []string, base, step []tok, all bool) ([]map[string]any, []string, error) {
	bp := p.subParser(base)
	baseRows, baseCols, err := d.runCompound(bp)
	if err != nil {
		return nil, nil, fmt.Errorf("base case: %w", err)
	}
	stepStart := bp.pi
	baseRows, cols, err := renameColumns(baseRows, baseCols, colNames)
	if err != nil {
		return nil, nil, err
	}
	seen := map[string]bool{}
	var out []map[string]any
	add := func(rs []map[string]any) []map[string]any {
		var fresh []map[string]any
		for _, r := range rs {
			if !all {
				k := rowKey(r, cols)
				if seen[k] {
					continue
				}
				seen[k] = true
			}
			fresh = append(fresh, r)
		}
		out = append(out, fresh...)
		return fresh
	}
	working := add(baseRows)
	endPi := stepStart
	for round := 0; len(working) > 0; round++ {
		if round >= maxRecursionRounds {
			return nil, nil, fmt.Errorf("recursion did not finish after %d rounds (use UNION to stop cycles)", maxRecursionRounds)
		}
		if len(out) > maxRecursionRows {
			return nil, nil, fmt.Errorf("recursion produced more than %d rows", maxRecursionRows)
		}
		// the step sees only the previous round's rows under the CTE's own name
		d.ctes[strings.ToLower(name)] = newCTETable(name, cols, working)
		// :round (1 for the first step) is available inside the step, so a
		// depth can be carried: SELECT name, :round AS depth ...
		sp := &parser{toks: step, params: append(append([]any{}, p.params...), map[string]any{"round": int64(round + 1)}), pi: stepStart}
		stepRows, stepCols, err := d.runCompound(sp)
		if err != nil {
			return nil, nil, fmt.Errorf("recursive step: %w", err)
		}
		endPi = sp.pi
		aligned, _, err := renameColumns(stepRows, stepCols, cols)
		if err != nil {
			return nil, nil, fmt.Errorf("recursive step: %w", err)
		}
		working = add(aligned)
	}
	p.pi = endPi
	return out, cols, nil
}

// renameColumns re-keys rows by position: the CTE's declared column list, when
// given, replaces the select list's names. Without one the select list's names
// are kept. The returned rows are copies.
func renameColumns(rows []map[string]any, have, want []string) ([]map[string]any, []string, error) {
	if len(want) == 0 {
		want = have
	}
	if len(have) != len(want) {
		return nil, nil, fmt.Errorf("the query returns %d column(s) but %d are expected", len(have), len(want))
	}
	out := make([]map[string]any, len(rows))
	for i, r := range rows {
		nr := make(map[string]any, len(want))
		for j, c := range have {
			if v, ok := r[c]; ok {
				nr[want[j]] = v
			}
		}
		out[i] = nr
	}
	return out, want, nil
}

// rowKey is a canonical identity for a row, so 1, 1.0 and "1" count as equal
// in UNION / INTERSECT / EXCEPT the way equal numbers do elsewhere.
func rowKey(r map[string]any, cols []string) string {
	var b strings.Builder
	for _, c := range cols {
		v, ok := r[c]
		switch {
		case !ok || v == nil:
			b.WriteString("\x00null")
		default:
			if rat, isNum := toRat(v); isNum {
				b.WriteString("n:" + rat.RatString())
			} else {
				b.WriteString("s:" + fmt.Sprint(v))
			}
		}
		b.WriteByte(0x1f)
	}
	return b.String()
}

// newCTETable materializes rows as a private state with one kind.
func newCTETable(name string, cols []string, rows []map[string]any) *cteTable {
	st := newState()
	k := &Kind{Name: name}
	for _, c := range cols {
		k.Fields = append(k.Fields, &Field{Name: c, Type: inferColumnType(c, rows), Optional: true})
	}
	st.Kinds[name] = k
	for i, r := range rows {
		n := &Node{ID: int64(i + 1), Kind: name, Gen: 1, Fields: make(map[string]any, len(cols)), Links: map[string][]int64{}}
		for _, c := range cols {
			if v, ok := r[c]; ok && v != nil {
				n.Fields[c] = v
			}
		}
		st.Nodes[n.ID] = n
	}
	st.NextID = int64(len(rows) + 1)
	return &cteTable{name: name, st: st, cols: cols}
}

// inferColumnType picks the narrowest type that holds every value of a column.
func inferColumnType(col string, rows []map[string]any) string {
	typ := ""
	for _, r := range rows {
		var t string
		switch r[col].(type) {
		case nil:
			continue
		case int64, int:
			t = "int"
		case Decimal, float64:
			t = "decimal"
		case bool:
			t = "bool"
		default:
			t = "text"
		}
		switch {
		case typ == "":
			typ = t
		case typ == t:
		case (typ == "int" && t == "decimal") || (typ == "decimal" && t == "int"):
			typ = "decimal"
		default:
			return "text"
		}
	}
	if typ == "" {
		return "text"
	}
	return typ
}

// ---------- compound selects ----------

// runCompound runs SELECT [UNION | INTERSECT | EXCEPT [ALL] SELECT]... and
// returns the rows with their column names (the first select's names).
func (d *DB) runCompound(p *parser) ([]map[string]any, []string, error) {
	if p.kw("WITH") { // a nested WITH inside a body or subquery
		res, _, err := d.withLocked(p)
		if err != nil {
			return nil, nil, err
		}
		return res.Rows, res.Columns, nil
	}
	rows, err := d.selectLocked(p, d.st)
	if err != nil {
		return nil, nil, err
	}
	cols := d.takeColumns()
	compound := false
	for {
		var op string
		switch {
		case p.eatKw("UNION"):
			op = "UNION"
		case p.eatKw("INTERSECT"):
			op = "INTERSECT"
		case p.eatKw("EXCEPT"):
			op = "EXCEPT"
		default:
			if compound {
				return d.applyCompoundTail(p, rows, cols)
			}
			return rows, cols, nil
		}
		all := op == "UNION" && p.eatKw("ALL")
		if !p.kw("SELECT") {
			return nil, nil, fmt.Errorf("%s must be followed by SELECT", op)
		}
		compound = true
		d.deferTail = true // a trailing ORDER BY / LIMIT applies to the whole result
		right, err := d.selectLocked(p, d.st)
		if err != nil {
			return nil, nil, err
		}
		rcols := d.takeColumns()
		aligned, _, err := renameColumns(right, rcols, cols)
		if err != nil {
			return nil, nil, fmt.Errorf("%s: %w", op, err)
		}
		rows = combineRows(op, all, rows, aligned, cols)
	}
}

func combineRows(op string, all bool, left, right []map[string]any, cols []string) []map[string]any {
	switch op {
	case "UNION":
		if all {
			return append(append([]map[string]any{}, left...), right...)
		}
		seen := map[string]bool{}
		var out []map[string]any
		for _, r := range append(append([]map[string]any{}, left...), right...) {
			if k := rowKey(r, cols); !seen[k] {
				seen[k] = true
				out = append(out, r)
			}
		}
		return out
	case "INTERSECT", "EXCEPT":
		inRight := map[string]bool{}
		for _, r := range right {
			inRight[rowKey(r, cols)] = true
		}
		seen := map[string]bool{}
		var out []map[string]any
		for _, r := range left {
			k := rowKey(r, cols)
			if seen[k] || inRight[k] != (op == "INTERSECT") {
				continue
			}
			seen[k] = true
			out = append(out, r)
		}
		return out
	}
	return left
}

// ---------- subqueries in WHERE ----------

// subqueryExpr is the right side of IN (SELECT ...): evaluated once, the first
// time it is needed, and cached for the rest of the statement. It cannot refer
// to the outer row.
type subqueryExpr struct {
	toks   []tok
	params []any
	scalar bool // used as a value: must yield at most one row
	done   bool
	vals   []any
	err    error
}

func (d *DB) subqueryValues(sq *subqueryExpr) []any {
	if sq.done {
		return sq.vals
	}
	sq.done = true
	sp := &parser{toks: sq.toks, params: sq.params}
	rows, cols, err := d.runCompound(sp)
	if err == nil && len(cols) != 1 {
		err = fmt.Errorf("a subquery in IN must select exactly one column, it selects %d", len(cols))
	}
	if err != nil {
		sq.err = err
		return nil
	}
	if sq.scalar && len(rows) > 1 {
		sq.err = fmt.Errorf("a scalar subquery returned %d rows; it may return at most one", len(rows))
		return nil
	}
	for _, r := range rows {
		if v, ok := r[cols[0]]; ok && v != nil {
			sq.vals = append(sq.vals, v)
		}
	}
	return sq.vals
}

// bindSubquery captures "( SELECT ... )" after IN, binding its positional ?
// now (in textual order) and keeping the outer parameters for :name lookups.
func (p *parser) bindSubquery() (*subqueryExpr, error) {
	body, err := p.captureParens()
	if err != nil {
		return nil, err
	}
	var positional []any
	for _, t := range body {
		if t.kind == "param" {
			v, err := p.nextPositional()
			if err != nil {
				return nil, err
			}
			positional = append(positional, v)
		}
	}
	return &subqueryExpr{toks: body, params: append(positional, p.params...)}, nil
}

// expandListValue flattens a bound slice (IN (:ids)) into its elements.
func expandListValue(v any) []any {
	rv := reflect.ValueOf(v)
	if !rv.IsValid() || (rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array) || rv.Type().Elem().Kind() == reflect.Uint8 {
		return []any{v}
	}
	out := make([]any, rv.Len())
	for i := range out {
		out[i] = normalize(rv.Index(i).Interface())
	}
	return out
}

// applyCompoundTail parses and applies an ORDER BY / LIMIT / OFFSET that follows a
// set operation: it sorts and pages the combined rows, and may name only result
// columns (the first select's names).
func (d *DB) applyCompoundTail(p *parser, rows []map[string]any, cols []string) ([]map[string]any, []string, error) {
	type key struct {
		col  string
		desc bool
	}
	var keys []key
	if p.eatKw("ORDER") {
		if !p.eatKw("BY") {
			return nil, nil, fmt.Errorf("expected BY")
		}
		for {
			path, err := p.parsePath()
			if err != nil {
				return nil, nil, fmt.Errorf("ORDER BY after a set operation names a result column: %w", err)
			}
			col := path.Parts[len(path.Parts)-1]
			found := false
			for _, c := range cols {
				if strings.EqualFold(c, col) {
					col, found = c, true
				}
			}
			if !found {
				return nil, nil, fmt.Errorf("ORDER BY %s: not a column of the result (%s)", col, strings.Join(cols, ", "))
			}
			k := key{col: col}
			if p.eatKw("DESC") {
				k.desc = true
			} else {
				p.eatKw("ASC")
			}
			keys = append(keys, k)
			if !p.eatSym(",") {
				break
			}
		}
	}
	limit, offset := -1, 0
	var err error
	if p.eatKw("LIMIT") {
		if limit, err = p.parseCount("LIMIT"); err != nil {
			return nil, nil, err
		}
	}
	if p.eatKw("OFFSET") {
		if offset, err = p.parseCount("OFFSET"); err != nil {
			return nil, nil, err
		}
	}
	if len(keys) > 0 {
		sort.SliceStable(rows, func(i, j int) bool {
			for _, k := range keys {
				a, b := rows[i][k.col], rows[j][k.col]
				if equalVal(a, b) {
					continue
				}
				less := compareVals(a, b, "<")
				if k.desc {
					return !less
				}
				return less
			}
			return false
		})
	}
	if offset > 0 {
		if offset >= len(rows) {
			rows = nil
		} else {
			rows = rows[offset:]
		}
	}
	if limit >= 0 && limit < len(rows) {
		rows = rows[:limit]
	}
	if rows == nil {
		rows = []map[string]any{}
	}
	return rows, cols, nil
}
