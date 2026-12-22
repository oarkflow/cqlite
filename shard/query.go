package shard

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/cluster"
	isql "github.com/oarkflow/cqlite/internal/sql"
	"github.com/oarkflow/cqlite/internal/sqlparser"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
)

type orderItem struct {
	ordinal int // 1-based output column, or 0 to look the name up
	name    string
	desc    bool
}

type aggCol struct {
	kind  string // key, count, sum, total, min, max, avg
	extra int    // for avg: index of its appended count column (sum follows)
}

type plan struct {
	kind     string // single, scatter, aggregate, gather
	shards   []int
	sql      string
	args     []any
	limit    int64 // -1: none
	offset   int64
	order    []orderItem
	distinct bool
	agg      []aggCol
	refs     []*TableSpec
	why      string
}

type fromEntry struct {
	alias string
	spec  *TableSpec
}

// Query runs a read. See the package documentation for how it is executed.
func (r *Router) Query(ctx context.Context, sql string, args ...any) (*cqlite.Rows, error) {
	sql, args, err := normalizeParams(sql, args)
	if err != nil {
		return nil, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.queryLocked(ctx, sql, args)
}

// Explain describes how a statement would be executed.
func (r *Router) Explain(sql string, args ...any) (string, error) {
	sql, args, err := normalizeParams(sql, args)
	if err != nil {
		return "", err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	p, err := r.planQuery(sql, args)
	if err != nil {
		return "", err
	}
	switch p.kind {
	case "single":
		return fmt.Sprintf("single shard %d", p.shards[0]), nil
	case "gather":
		return "gather: " + p.why, nil
	}
	s := fmt.Sprintf("%s over %d shards", p.kind, len(p.shards))
	if len(p.order) > 0 {
		s += ", merge order"
	}
	if p.limit >= 0 {
		s += ", limit"
	}
	if p.distinct {
		s += ", distinct"
	}
	return s, nil
}

func (r *Router) queryLocked(ctx context.Context, sql string, args []any) (*cqlite.Rows, error) {
	p, err := r.planQuery(sql, args)
	if err != nil {
		return nil, err
	}
	switch p.kind {
	case "single":
		return r.shards[p.shards[0]].Query(ctx, p.sql, p.args...)
	case "gather":
		return r.gather(ctx, sql, args, p.refs)
	}
	rows, err := r.scatter(ctx, p)
	if errors.Is(err, errNeedGather) {
		return r.gather(ctx, sql, args, p.refs)
	}
	return rows, err
}

var errNeedGather = errors.New("needs gather")

func singlePlan(shard int, sql string, args []any) *plan {
	return &plan{kind: "single", shards: []int{shard}, sql: sql, args: args, limit: -1}
}

func (r *Router) planQuery(sql string, args []any) (*plan, error) {
	var refs []*TableSpec
	allRef := true
	for _, name := range cluster.TablesOf(sql) {
		if spec := r.st.Tables[name]; spec != nil {
			refs = append(refs, spec)
			if !spec.Reference {
				allRef = false
			}
		}
	}
	if len(refs) == 0 {
		return singlePlan(0, sql, args), nil
	}
	gather := func(why string) (*plan, error) {
		return &plan{kind: "gather", why: why, refs: refs, limit: -1}, nil
	}
	toks := lexAll(sql)
	selects := 0
	named := false
	complexQ := false
	for _, t := range toks {
		if tokIs(t, "select") {
			selects++
		}
		if t.Type == lexer.NAMEDPARAM {
			named = true
		}
		for _, kw := range [...]string{"with", "union", "intersect", "except", "over", "window", "values"} {
			if tokIs(t, kw) {
				complexQ = true
				break
			}
		}
	}
	complexQ = complexQ || selects != 1
	if complexQ {
		if allRef {
			return singlePlan(r.anyShard(), sql, args), nil
		}
		return gather("subquery, CTE, set operation or window")
	}
	owned, err := sqlparser.ParseStatementsOwned(sql)
	if err != nil {
		return nil, err
	}
	defer runtime.KeepAlive(owned)
	stmts := owned.Stmts()
	if len(stmts) != 1 {
		return gather("not a single statement")
	}
	st, ok := stmts[0].(*ast.SelectStmt)
	if !ok {
		return gather("not a plain SELECT")
	}
	var entries []fromEntry
	var onConj []ast.Expr
	var unions [][2]string // alias pairs from USING
	okFrom, outerBad := true, false
	var flatten func(t ast.TableRef) []fromEntry
	flatten = func(t ast.TableRef) []fromEntry {
		switch x := t.(type) {
		case *ast.SimpleTable:
			name := strings.ToLower(x.Name.Parts[len(x.Name.Parts)-1].Unquoted)
			alias := name
			if x.Alias != nil {
				alias = strings.ToLower(x.Alias.Unquoted)
			}
			return []fromEntry{{alias: alias, spec: r.st.Tables[name]}}
		case *ast.JoinTable:
			l, rr := flatten(x.Left), flatten(x.Right)
			onConj = append(onConj, splitAnd(x.On)...)
			if x.Natural {
				okFrom = false
			}
			hasRef := func(es []fromEntry) bool {
				for _, e := range es {
					if e.spec != nil && e.spec.Reference {
						return true
					}
				}
				return false
			}
			hasSharded := func(es []fromEntry) bool {
				for _, e := range es {
					if e.spec != nil && !e.spec.Reference {
						return true
					}
				}
				return false
			}
			switch x.Kind {
			case ast.InnerJoin, ast.CrossJoin:
			case ast.LeftJoin:
				if hasRef(l) && !hasSharded(l) && hasSharded(rr) {
					outerBad = true
				}
			default:
				if hasRef(l) || hasRef(rr) {
					outerBad = true
				}
			}
			for _, u := range x.Using {
				for _, a := range l {
					for _, b := range rr {
						if a.spec != nil && b.spec != nil && !a.spec.Reference && !b.spec.Reference &&
							strings.EqualFold(a.spec.Key, u.Unquoted) && strings.EqualFold(b.spec.Key, u.Unquoted) {
							unions = append(unions, [2]string{a.alias, b.alias})
						}
					}
				}
			}
			return append(l, rr...)
		default:
			okFrom = false
			return nil
		}
	}
	for _, t := range st.From {
		entries = append(entries, flatten(t)...)
	}
	if !okFrom {
		return gather("derived table, table function or NATURAL join")
	}
	var sharded []fromEntry
	for _, e := range entries {
		if e.spec == nil {
			return nil, errors.New("shard: a table in the query is not registered; create it with CreateTable")
		}
		if !e.spec.Reference {
			sharded = append(sharded, e)
		}
	}
	if len(sharded) == 0 {
		return singlePlan(r.anyShard(), sql, args), nil
	}
	if outerBad {
		return gather("outer join with a reference table")
	}
	// Co-location: every sharded table is linked to the others by key equality.
	idx := map[string]int{}
	parent := make([]int, len(sharded))
	for i, e := range sharded {
		idx[e.alias] = i
		parent[i] = i
	}
	var find func(int) int
	find = func(i int) int {
		for parent[i] != i {
			parent[i] = parent[parent[i]]
			i = parent[i]
		}
		return i
	}
	union := func(a, b string) {
		i, ok1 := idx[a]
		j, ok2 := idx[b]
		if ok1 && ok2 {
			parent[find(i)] = find(j)
		}
	}
	for _, u := range unions {
		union(u[0], u[1])
	}
	conj := splitAnd(st.Where)
	for _, c := range append(append([]ast.Expr{}, conj...), onConj...) {
		b, ok := c.(*ast.BinaryExpr)
		if !ok || b.Op != lexer.EQ {
			continue
		}
		lq, ln, lok := colRef(b.Left)
		rq, rn, rok := colRef(b.Right)
		if !lok || !rok || lq == "" || rq == "" {
			continue
		}
		li, lin := idx[lq]
		ri, rin := idx[rq]
		if lin && rin && strings.EqualFold(sharded[li].spec.Key, ln) && strings.EqualFold(sharded[ri].spec.Key, rn) {
			union(lq, rq)
		}
	}
	root := find(0)
	for i := range sharded {
		if find(i) != root {
			return gather("join is not on the shard keys")
		}
		if sameDomain(sharded[0].spec, sharded[i].spec) == false {
			return gather("tables are placed differently")
		}
	}
	// Pins narrow the shards.
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.alias
	}
	targets := r.allShards()
	var pinnedAny bool
	allowed := map[int]bool{}
	for _, e := range sharded {
		vals, ok := pinned(conj, e.alias, e.spec, names, args)
		if !ok {
			continue
		}
		set := map[int]bool{}
		for _, v := range vals {
			s, err := r.shardFor(e.spec, v)
			if err != nil {
				return nil, err
			}
			set[s] = true
		}
		if !pinnedAny {
			allowed, pinnedAny = set, true
		} else {
			for s := range allowed {
				if !set[s] {
					delete(allowed, s)
				}
			}
		}
	}
	if pinnedAny {
		targets = targets[:0]
		for s := range allowed {
			targets = append(targets, s)
		}
		sort.Ints(targets)
		if len(targets) == 0 {
			return singlePlan(r.anyShard(), sql, args), nil // contradictory pins: no rows
		}
	}
	if len(targets) == 1 {
		return singlePlan(targets[0], sql, args), nil
	}
	collated := false
	for _, e := range sharded {
		collated = collated || e.spec.Collated
	}
	if named {
		return gather("named parameters")
	}
	// Scatter: describe the merge.
	p := &plan{kind: "scatter", shards: targets, sql: sql, args: args, limit: -1, refs: refs}
	if st.Limit != nil {
		if st.Limit.Count != nil {
			v, ok := constOf(st.Limit.Count, args)
			n, isInt := toInt(v)
			if !ok || !isInt {
				return gather("non-constant LIMIT")
			}
			p.limit = n
		}
		if st.Limit.Offset != nil {
			v, ok := constOf(st.Limit.Offset, args)
			n, isInt := toInt(v)
			if !ok || !isInt {
				return gather("non-constant OFFSET")
			}
			p.offset = n
		}
	}
	for _, o := range st.OrderBy {
		if o.NullsFirst != nil {
			return gather("NULLS FIRST/LAST")
		}
		item := orderItem{desc: o.Desc}
		if lit, ok := o.Expr.(*ast.Literal); ok {
			v, _ := unquoteLiteral(lexer.Token{Raw: lit.Raw, Type: lit.Kind})
			n, isInt := toInt(v)
			if !isInt || n < 1 {
				return gather("ORDER BY expression")
			}
			item.ordinal = int(n)
		} else if _, n, ok := colRef(o.Expr); ok {
			item.name = n
		} else {
			return gather("ORDER BY expression")
		}
		p.order = append(p.order, item)
	}
	aggLike := len(st.GroupBy) > 0 || st.Having != nil
	for i, t := range toks {
		if i+1 < len(toks) && len(toks[i+1].Raw) == 1 && toks[i+1].Raw[0] == '(' {
			for _, fn := range [...]string{"count", "sum", "avg", "total", "group_concat", "min", "max", "json_group_array", "json_group_object"} {
				if tokIs(t, fn) {
					aggLike = true
					break
				}
			}
		}
	}
	if collated && (aggLike || len(p.order) > 0 || st.Distinct) {
		return gather("ordering or grouping on a column with a non-default collation")
	}
	cut := limitCut(toks)
	if aggLike {
		return r.planAggregate(p, st, sql, args, toks, cut)
	}
	if st.Distinct {
		if p.limit >= 0 {
			return gather("DISTINCT with LIMIT")
		}
		p.distinct = true
	}
	if p.limit >= 0 {
		if cut < 0 {
			return gather("cannot locate LIMIT")
		}
		p.sql = sql[:toks[cut].Pos] + fmt.Sprintf("LIMIT %d", p.limit+max(p.offset, 0))
		p.args = args[:min(len(args), paramsBefore(toks, cut))]
	}
	return p, nil
}

func sameDomain(a, b *TableSpec) bool {
	if len(a.Bounds) != len(b.Bounds) || len(a.Lists) != len(b.Lists) {
		return false
	}
	for k, v := range a.Lists {
		if w, ok := b.Lists[k]; !ok || w != v {
			return false
		}
	}
	for i := range a.Bounds {
		if a.Bounds[i] != b.Bounds[i] {
			return false
		}
	}
	return a.KeyAff == b.KeyAff
}

// limitCut finds the top-level LIMIT token (or -1).
func limitCut(toks []lexer.Token) int {
	depth, cut := 0, -1
	for i, t := range toks {
		switch {
		case len(t.Raw) == 1 && t.Raw[0] == '(':
			depth++
		case len(t.Raw) == 1 && t.Raw[0] == ')':
			depth--
		default:
			if depth == 0 && tokIs(t, "limit") {
				cut = i
			}
		}
	}
	return cut
}

func paramsBefore(toks []lexer.Token, at int) int {
	n := 0
	for _, t := range toks[:at] {
		if len(t.Raw) == 1 && t.Raw[0] == '?' {
			n++
		}
	}
	return n
}

var aggNames = map[string]bool{"count": true, "sum": true, "total": true, "min": true, "max": true, "avg": true}

func (r *Router) planAggregate(p *plan, st *ast.SelectStmt, sql string, args []any, toks []lexer.Token, cut int) (*plan, error) {
	why := func(s string) (*plan, error) { return &plan{kind: "gather", why: s, refs: p.refs, limit: -1}, nil }
	if st.Distinct || st.Having != nil {
		return why("DISTINCT or HAVING with aggregates")
	}
	group := map[string]bool{}
	for _, g := range st.GroupBy {
		_, n, ok := colRef(g)
		if !ok {
			return why("GROUP BY expression")
		}
		group[n] = true
	}
	var cols []aggCol
	nAvg := 0
	for _, c := range st.Columns {
		if c.Star {
			return why("* with aggregates")
		}
		if fc, ok := c.Expr.(*ast.FuncCall); ok && fc.Name != nil && len(fc.Name.Parts) == 1 && aggNames[strings.ToLower(fc.Name.Parts[0].Unquoted)] {
			name := strings.ToLower(fc.Name.Parts[0].Unquoted)
			if fc.Distinct || fc.Over != nil || fc.Filter != nil || len(fc.OrderBy) > 0 {
				return why("DISTINCT, FILTER or window aggregate")
			}
			if (name == "count" && !fc.Star && len(fc.Args) != 1) || (name != "count" && len(fc.Args) != 1) {
				return why("aggregate arguments")
			}
			ac := aggCol{kind: name}
			if name == "avg" {
				ac.extra = nAvg
				nAvg++
			}
			cols = append(cols, ac)
			continue
		}
		if _, n, ok := colRef(c.Expr); ok && group[n] {
			cols = append(cols, aggCol{kind: "key"})
			continue
		}
		return why("expression over aggregates or a non-grouped column")
	}
	if len(st.GroupBy) == 0 {
		for _, c := range cols {
			if c.kind == "key" {
				return why("bare column without GROUP BY")
			}
		}
	}
	// Build the shard query: add count/sum for every avg, drop LIMIT.
	from := -1
	depth := 0
	for i, t := range toks {
		switch {
		case len(t.Raw) == 1 && t.Raw[0] == '(':
			depth++
		case len(t.Raw) == 1 && t.Raw[0] == ')':
			depth--
		default:
			if depth == 0 && from < 0 && tokIs(t, "from") {
				from = i
			}
		}
	}
	if from < 0 {
		return why("cannot locate FROM")
	}
	var extra strings.Builder
	for i := 0; i < len(toks[:from]); i++ {
		if tokIs(toks[i], "avg") && i+1 < from && len(toks[i+1].Raw) == 1 && toks[i+1].Raw[0] == '(' {
			d, j := 0, i+1
			for ; j < from; j++ {
				if len(toks[j].Raw) == 1 && toks[j].Raw[0] == '(' {
					d++
				} else if len(toks[j].Raw) == 1 && toks[j].Raw[0] == ')' {
					d--
					if d == 0 {
						break
					}
				}
			}
			if j >= from {
				return why("cannot read avg()")
			}
			arg := sql[toks[i+1].Pos+1 : toks[j].Pos]
			if strings.Contains(arg, "?") {
				return why("parameter inside avg()") // the appended copies would shift the parameters
			}
			fmt.Fprintf(&extra, ", count(%s), sum(%s)", arg, arg)
		}
	}
	end := len(sql)
	keep := len(args)
	if cut >= 0 {
		end = int(toks[cut].Pos)
		keep = min(len(args), paramsBefore(toks, cut))
	}
	p.kind = "aggregate"
	p.sql = strings.TrimRight(sql[:toks[from].Pos], " \t\n") + extra.String() + " " + sql[toks[from].Pos:end]
	p.args = args[:keep]
	p.agg = cols
	return p, nil
}

// ---- executing ----

func (r *Router) scatter(ctx context.Context, p *plan) (*cqlite.Rows, error) {
	results := make([]*cqlite.Rows, len(p.shards))
	errs := make([]error, len(p.shards))
	var wg sync.WaitGroup
	for i, s := range p.shards {
		wg.Add(1)
		go func(i, s int) {
			defer wg.Done()
			results[i], errs[i] = r.shards[s].Query(ctx, p.sql, p.args...)
		}(i, s)
	}
	wg.Wait()
	for _, e := range errs {
		if e != nil {
			return nil, e
		}
	}
	cols := results[0].Columns
	total := 0
	for _, rs := range results {
		total += len(rs.Values)
	}
	rows := make([][]any, 0, total)
	for _, rs := range results {
		if rs.Width > 0 { // flat layout: materialize row slices
			for row, ok := rs.Next(); ok; row, ok = rs.Next() {
				rows = append(rows, append([]any(nil), row...))
			}
			continue
		}
		// Rows are already materialized per shard and discarded after this;
		// share the row slices instead of copying every row.
		rows = append(rows, rs.Values...)
	}
	if p.kind == "aggregate" {
		var err error
		if rows, cols, err = mergeAggregates(p, rows, cols); err != nil {
			return nil, err
		}
	}
	if p.distinct {
		seen := map[string]bool{}
		out := rows[:0]
		for _, row := range rows {
			k := rowKey(row)
			if !seen[k] {
				seen[k] = true
				out = append(out, row)
			}
		}
		rows = out
	}
	if len(p.order) > 0 {
		keys := make([]int, len(p.order))
		for i, o := range p.order {
			keys[i] = -1
			if o.ordinal > 0 {
				if o.ordinal <= len(cols) {
					keys[i] = o.ordinal - 1
				}
				continue
			}
			matches := 0
			for j, c := range cols {
				if strings.EqualFold(c, o.name) {
					if keys[i] < 0 {
						keys[i] = j
					}
					matches++
				}
			}
			if matches != 1 {
				return nil, errNeedGather // unknown or ambiguous output column
			}
		}
		for _, k := range keys {
			if k < 0 {
				return nil, errNeedGather
			}
		}
		sort.SliceStable(rows, func(a, b int) bool {
			for i, o := range p.order {
				c := compareSQL(rows[a][keys[i]], rows[b][keys[i]])
				if c == 0 {
					continue
				}
				if o.desc {
					return c > 0
				}
				return c < 0
			}
			return false
		})
	}
	if p.offset > 0 {
		if int(p.offset) >= len(rows) {
			rows = nil
		} else {
			rows = rows[p.offset:]
		}
	}
	if p.limit >= 0 && int(p.limit) < len(rows) {
		rows = rows[:p.limit]
	}
	return isql.NewRows(cols, rows), nil
}

func mergeAggregates(p *plan, rows [][]any, cols []string) ([][]any, []string, error) {
	n := len(p.agg)
	nAvg := 0
	for _, a := range p.agg {
		if a.kind == "avg" {
			nAvg++
		}
	}
	if len(cols) != n+2*nAvg {
		return nil, nil, fmt.Errorf("shard: unexpected aggregate shape (%d columns)", len(cols))
	}
	type acc struct {
		key   []any
		vals  []any
		count []int64
		any   []bool
		isF   []bool
		isum  []int64
		fsum  []float64
	}
	groups := map[string]*acc{}
	var order []*acc
	for _, row := range rows {
		var keyVals []any
		for i, a := range p.agg {
			if a.kind == "key" {
				keyVals = append(keyVals, row[i])
			}
		}
		k := rowKey(keyVals)
		g := groups[k]
		if g == nil {
			g = &acc{key: keyVals, vals: make([]any, n+2*nAvg), count: make([]int64, n+2*nAvg), any: make([]bool, n+2*nAvg), isF: make([]bool, n+2*nAvg), isum: make([]int64, n+2*nAvg), fsum: make([]float64, n+2*nAvg)}
			groups[k] = g
			order = append(order, g)
		}
		add := func(i int, v any) {
			switch x := v.(type) {
			case nil:
			case int64:
				g.any[i] = true
				g.isum[i] += x
				g.fsum[i] += float64(x)
			case float64:
				g.any[i], g.isF[i] = true, true
				g.fsum[i] += x
			}
		}
		for i, a := range p.agg {
			switch a.kind {
			case "key":
				g.vals[i] = row[i]
			case "count", "sum", "total":
				add(i, row[i])
			case "min", "max":
				v := row[i]
				if v == nil {
					continue
				}
				if !g.any[i] || (a.kind == "min" && compareSQL(v, g.vals[i]) < 0) || (a.kind == "max" && compareSQL(v, g.vals[i]) > 0) {
					g.vals[i], g.any[i] = v, true
				}
			case "avg":
				add(n+2*a.extra, row[n+2*a.extra])     // count
				add(n+2*a.extra+1, row[n+2*a.extra+1]) // sum
			}
		}
	}
	if len(groups) == 0 && !hasKey(p.agg) {
		// No shard returned a row: an aggregate over nothing is one row.
		order = append(order, &acc{vals: make([]any, n+2*nAvg), count: make([]int64, n+2*nAvg), any: make([]bool, n+2*nAvg), isF: make([]bool, n+2*nAvg), isum: make([]int64, n+2*nAvg), fsum: make([]float64, n+2*nAvg)})
	}
	out := make([][]any, 0, len(order))
	for _, g := range order {
		row := make([]any, n)
		for i, a := range p.agg {
			switch a.kind {
			case "key", "min", "max":
				row[i] = g.vals[i]
			case "count":
				row[i] = g.isum[i]
			case "sum":
				switch {
				case !g.any[i]:
					row[i] = nil
				case g.isF[i]:
					row[i] = g.fsum[i]
				default:
					row[i] = g.isum[i]
				}
			case "total":
				row[i] = g.fsum[i]
			case "avg":
				c, s := n+2*a.extra, n+2*a.extra+1
				if g.isum[c] == 0 {
					row[i] = nil
				} else {
					row[i] = g.fsum[s] / float64(g.isum[c])
				}
			}
		}
		out = append(out, row)
	}
	return out, cols[:n], nil
}

func hasKey(cols []aggCol) bool {
	for _, c := range cols {
		if c.kind == "key" {
			return true
		}
	}
	return false
}

// ---- comparison ----

func class(v any) int {
	switch v.(type) {
	case nil:
		return 0
	case int64, int, float64, bool:
		return 1
	case string:
		return 2
	}
	return 3
}

func asFloat(v any) float64 {
	switch x := v.(type) {
	case int64:
		return float64(x)
	case int:
		return float64(x)
	case float64:
		return x
	case bool:
		if x {
			return 1
		}
	}
	return 0
}

// compareSQL orders values the way SQLite does: NULL, numbers, text, blobs.
func compareSQL(a, b any) int {
	ca, cb := class(a), class(b)
	if ca != cb {
		if ca < cb {
			return -1
		}
		return 1
	}
	switch ca {
	case 1:
		if x, ok := a.(int64); ok {
			if y, ok := b.(int64); ok {
				switch {
				case x < y:
					return -1
				case x > y:
					return 1
				}
				return 0
			}
		}
		fa, fb := asFloat(a), asFloat(b)
		switch {
		case fa < fb:
			return -1
		case fa > fb:
			return 1
		}
		return 0
	case 2:
		return strings.Compare(a.(string), b.(string))
	case 3:
		x, _ := a.([]byte)
		y, _ := b.([]byte)
		return bytes.Compare(x, y)
	}
	return 0
}

// rowKey is a canonical key for grouping and de-duplication (1 and 1.0 match).
// One allocation: the key string itself.
func rowKey(row []any) string {
	var buf []byte
	for _, v := range row {
		switch x := v.(type) {
		case nil:
			buf = append(buf, "n|"...)
		case int64:
			buf = append(buf, 'i')
			buf = strconv.AppendInt(buf, x, 10)
			buf = append(buf, '|')
		case float64:
			if x == math.Trunc(x) && math.Abs(x) < 9e15 {
				buf = append(buf, 'i')
				buf = strconv.AppendInt(buf, int64(x), 10)
				buf = append(buf, '|')
			} else {
				buf = append(buf, 'f')
				buf = append(buf, fmt.Sprint(x)...)
				buf = append(buf, '|')
			}
		case string:
			buf = append(buf, 's')
			buf = strconv.AppendInt(buf, int64(len(x)), 10)
			buf = append(buf, ':')
			buf = append(buf, x...)
			buf = append(buf, '|')
		case []byte:
			buf = append(buf, 'b')
			buf = strconv.AppendInt(buf, int64(len(x)), 10)
			buf = append(buf, ':')
			buf = append(buf, x...)
			buf = append(buf, '|')
		default:
			buf = append(buf, 'o')
			buf = append(buf, fmt.Sprint(x)...)
			buf = append(buf, '|')
		}
	}
	return string(buf)
}

// ---- gather fallback ----

// bareIdent reports whether name can be written unquoted in an INSERT and
// still parse as that table: a plain ASCII identifier that is not a keyword.
// The unquoted form matters for speed (see gather); anything else is quoted
// and takes the general insert path, with identical results.
func bareIdent(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c == '_' || 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || i > 0 && '0' <= c && c <= '9' {
			continue
		}
		return false
	}
	toks := lexAll(name)
	return len(toks) == 1 && toks[0].Type == lexer.IDENT && string(toks[0].Raw) == name
}

func (r *Router) gather(ctx context.Context, sql string, args []any, refs []*TableSpec) (*cqlite.Rows, error) {
	scratch, err := cqlite.Open(":memory:", cqlite.Options{Synchronous: "OFF"}) // throwaway: no durability needed
	if err != nil {
		return nil, err
	}
	defer scratch.Close()
	for _, spec := range refs {
		if _, err := scratch.Exec(ctx, "CREATE TABLE "+quoteIdent(spec.Name)+" ("+strings.Join(spec.ColDefs, ", ")+")"); err != nil {
			return nil, err
		}
	}
	// The gathered rows live in one transaction that is never committed:
	// the query runs inside it and rollback discards it. Committing (the
	// old shape) paid WAL encoding of every row plus a checkpoint of the
	// whole scratch database on Close, all for a database that is thrown
	// away. Rows go in one simple INSERT at a time: a multi-row VALUES
	// list takes the core's general insert path (a row map, validation
	// and expression evaluation per row, ~9 allocs/row), while
	// INSERT INTO t VALUES (?, ...) takes its fast positioned path
	// (~2 allocs/row) and its transaction log coalesces the run. The
	// scratch schema carries no constraints beyond an INTEGER PRIMARY
	// KEY (see CreateTable), so both paths store exactly the same rows,
	// in the same pulled order, with the same coercion and the same
	// duplicate-key errors. A table whose name needs quoting, or with
	// no integer primary key, still inserts row by row through the
	// general path, which measured cheaper than multi-row VALUES too.
	tx, err := scratch.Begin(ctx, cqlite.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	total := 0
	for _, spec := range refs {
		sources := r.allShards()
		if spec.Reference {
			sources = []int{r.anyShard()}
		}
		pulled := make([][][]any, len(sources))
		errs := make([]error, len(sources))
		var wg sync.WaitGroup
		for i, s := range sources {
			wg.Add(1)
			go func(i, s int) {
				defer wg.Done()
				rows, err := r.shards[s].Query(ctx, "SELECT * FROM "+quoteIdent(spec.Name))
				if err != nil {
					errs[i] = err
					return
				}
				if rows.Width > 0 { // flat layout: materialize row slices
					for row, ok := rows.Next(); ok; row, ok = rows.Next() {
						pulled[i] = append(pulled[i], append([]any(nil), row...))
					}
					return
				}
				// Already materialized; share the row slices (read-only here).
				pulled[i] = rows.Values
			}(i, s)
		}
		wg.Wait()
		for _, e := range errs {
			if e != nil {
				return nil, e
			}
		}
		name := quoteIdent(spec.Name)
		if bareIdent(spec.Name) {
			name = spec.Name
		}
		insert := "INSERT INTO " + name + " VALUES (" +
			strings.TrimSuffix(strings.Repeat("?, ", len(spec.Columns)), ", ") + ")"
		for _, rows := range pulled {
			for _, row := range rows {
				if total++; total > r.cfg.GatherLimit {
					return nil, fmt.Errorf("shard: the query needs more than %d rows gathered to the router; add a shard-key predicate or raise GatherLimit", r.cfg.GatherLimit)
				}
				if total&0xFFF == 0 {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
				}
				if _, err := tx.Exec(ctx, insert, row...); err != nil {
					return nil, err
				}
			}
		}
	}
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	if rows.Width == 0 {
		out := rows.Values
		if out == nil {
			out = [][]any{}
		}
		return isql.NewRows(append([]string(nil), rows.Columns...), out), nil
	}
	var out [][]any
	for row, ok := rows.Next(); ok; row, ok = rows.Next() {
		out = append(out, append([]any(nil), row...))
	}
	return isql.NewRows(append([]string(nil), rows.Columns...), out), nil
}
