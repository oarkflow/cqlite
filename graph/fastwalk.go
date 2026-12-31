package graph

import (
	"context"
	"fmt"
	"math"

	cqlite "github.com/oarkflow/cqlite"
)

// Fast path for reachability:
//
//	MATCH (a:L)-[:T*1..n]->(b:M) WHERE id(a) = $s RETURN DISTINCT b.key
//
// The general SQL enumerates paths in a recursive query that scans the edge
// table. Here the answer is found breadth-first through the edge index: the
// nodes on a path without repeats of length 1..n from a are exactly those at
// shortest distance 1..n (a shortest path never repeats a node), plus a
// itself only when it has a loop edge. Anything outside this shape, or ids
// that are not integers, runs the general SQL.

type walkPlan struct {
	aLabel, bLabel string
	types          []string
	dir, max       int
	start          expr
	key, column    string
}

// walkPlanFor returns the cached plan for query; nil means the general path.
func (g *Graph) walkPlanFor(query string) *walkPlan {
	g.mu.RLock()
	plan, seen := g.walkCache[query]
	g.mu.RUnlock()
	if seen {
		return plan
	}
	if q, err := parseQuery(query); err == nil {
		plan = g.planWalk(q)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.walkCache == nil || len(g.walkCache) >= 256 {
		g.walkCache = map[string]*walkPlan{}
	}
	g.walkCache[query] = plan
	return plan
}

func (g *Graph) planWalk(q *query) *walkPlan {
	if len(q.patterns) != 1 || !q.distinct || len(q.items) != 1 || len(q.order) > 0 || q.skip != nil || q.limit != nil || q.where == nil {
		return nil
	}
	pt := q.patterns[0]
	if pt.pathVar != "" || len(pt.nodes) != 2 || len(pt.rels) != 1 {
		return nil
	}
	a, b, r := pt.nodes[0], pt.nodes[1], pt.rels[0]
	if !r.varLen || r.dir == 0 || r.min != 1 || r.v != "" || len(r.props) > 0 ||
		a.v == "" || b.v == "" || a.v == b.v || len(a.props) > 0 || len(b.props) > 0 {
		return nil
	}
	v, start, ok := idEquality(q.where)
	if !ok || v != a.v {
		return nil
	}
	prop, ok := q.items[0].e.(*propExpr)
	if !ok || prop.base != b.v {
		return nil
	}
	p := &walkPlan{aLabel: a.label, bLabel: b.label, types: r.types, dir: r.dir, max: r.max, start: start, key: prop.key, column: q.items[0].alias}
	if p.column == "" {
		p.column = q.items[0].text
	}
	if p.max < 0 {
		p.max = g.opts.MaxDepth
	}
	return p
}

// distinctKey makes values that SQL treats as equal compare equal.
func distinctKey(v any) any {
	switch x := v.(type) {
	case float64:
		if x == math.Trunc(x) && math.Abs(x) < 1<<53 {
			return int64(x)
		}
	case []byte:
		return "b" + string(x)
	case string:
		return "s" + x
	case int:
		return int64(x)
	}
	return v
}

func toID(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case int32:
		return int64(x), true
	}
	return 0, false
}

// execWalk answers p, or reports false to leave the query to the SQL path.
func (g *Graph) execWalk(ctx context.Context, p *walkPlan, params map[string]any) (*cqlite.Rows, bool) {
	var start int64
	switch x := p.start.(type) {
	case *paramExpr:
		id, ok := toID(params[x.name])
		if !ok {
			return nil, false
		}
		start = id
	case *litExpr:
		id, ok := toID(x.v)
		if !ok {
			return nil, false
		}
		start = id
	default:
		return nil, false
	}
	// One snapshot for every step of the walk.
	tx, err := g.db.Begin(ctx, cqlite.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, false
	}
	defer tx.Rollback()

	node := fmt.Sprintf(`SELECT label, json_extract(props, '$.%s') FROM %s WHERE id = ?`, jsonKey(p.key), g.nodes)
	out := &cqlite.Rows{Columns: []string{p.column}}
	rows, err := tx.Query(ctx, node, start)
	if err != nil {
		return nil, false
	}
	first, ok := rows.Next()
	if !ok || p.aLabel != "" && first[0] != p.aLabel {
		return out, true
	}

	from, to := "src", "dst"
	if p.dir < 0 {
		from, to = "dst", "src"
	}
	step := fmt.Sprintf(`SELECT %s, type FROM %s WHERE %s = ?`, to, g.edges, from)
	wanted := make(map[string]bool, len(p.types))
	for _, t := range p.types {
		wanted[t] = true
	}
	seen := map[int64]bool{start: true}
	var reached []int64
	looped := false
	frontier := []int64{start}
	for depth := 0; depth < p.max && len(frontier) > 0; depth++ {
		var next []int64
		for _, id := range frontier {
			if ctx.Err() != nil {
				return nil, false
			}
			rows, err := tx.Query(ctx, step, id)
			if err != nil {
				return nil, false
			}
			for row, ok := rows.Next(); ok; row, ok = rows.Next() {
				if typ, _ := row[1].(string); len(wanted) > 0 && !wanted[typ] {
					continue
				}
				dst, ok := toID(row[0])
				if !ok {
					return nil, false
				}
				if dst == start && id == start && !looped {
					looped = true
					reached = append(reached, start)
				}
				if !seen[dst] {
					seen[dst] = true
					next = append(next, dst)
					reached = append(reached, dst)
				}
			}
		}
		frontier = next
	}

	values := make(map[any]bool, len(reached))
	for _, id := range reached {
		rows, err := tx.Query(ctx, node, id)
		if err != nil {
			return nil, false
		}
		row, ok := rows.Next()
		if !ok || p.bLabel != "" && row[0] != p.bLabel {
			continue
		}
		if k := distinctKey(row[1]); !values[k] {
			values[k] = true
			out.Values = append(out.Values, []any{row[1]})
		}
	}
	return out, true
}
