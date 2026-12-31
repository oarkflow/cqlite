// Package graph stores a property graph in two ordinary tables (nodes and
// edges) and answers Cypher-style MATCH queries by compiling them to SQL.
//
// Nodes have one label and a JSON property object; edges have a type, a source,
// a destination and properties. Both tables are indexed (edges by source and
// destination with the type), so a traversal is a series of index joins that
// the SQL engine plans like any other join, and every other cqlite feature
// (transactions, replication, change log, row policies) applies to graph data.
//
// Supported Cypher:
//
//	MATCH (a:Person {name: $n})-[:KNOWS]->(b)<-[:WORKS_AT]-(c), (b)-[r:LIKES*1..3]-(d)
//	WHERE b.age > 30 AND NOT c.name STARTS WITH 'x' AND d.id IN $ids
//	RETURN DISTINCT b.name AS who, count(*) AS n, collect(c.name)
//	ORDER BY n DESC, who SKIP 5 LIMIT 10
//
// Patterns are chains of nodes and relationships (->, <-, -, with [:A|B], properties,
// and *min..max variable length), several patterns per MATCH sharing variables,
// named paths with length(p), and the functions id, label, type, length,
// exists, size, coalesce, abs, round, toLower, toUpper, toString, toInteger,
// toFloat and the aggregates count, sum, avg, min, max, collect.
//
// Semantics worth knowing: a relationship is matched once per MATCH; a variable-
// length path never visits a node twice (a stricter rule than Cypher's trails)
// and is capped at Options.MaxDepth when unbounded; there is one label per node;
// OPTIONAL MATCH, WITH, CREATE/SET/DELETE clauses are not part of the language
// (use AddNode, AddEdge and so on, or SQL).
package graph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"sync"

	cqlite "github.com/oarkflow/cqlite"
)

// Options tune a Graph.
type Options struct {
	// MaxDepth caps unbounded variable-length relationships (default 12).
	MaxDepth int
}

// Graph is a property graph in a cqlite database.
type Graph struct {
	db           *cqlite.DB
	name         string
	nodes, edges string
	opts         Options

	// Compiled MATCH queries by text. A compiled query is immutable: its
	// SQL is fixed and each argument slot is either a fixed value from the
	// query text or a named parameter substituted per call. A call whose
	// parameter shape (presence, list-ness, IN-list length) differs from
	// the shape the query was compiled with bypasses the cache and compiles
	// fresh, so errors and semantics are exactly the uncached ones.
	mu    sync.RWMutex
	cache map[string]*compiledQuery
	// Compiled count/filter fast-path plans by query text (see
	// fastcount.go); a nil plan means the general SQL path handles it.
	fastCache map[string]*fastPlan
	walkCache map[string]*walkPlan
}

type argSlot struct {
	name    string // named-parameter name in the SQL
	fixed   any    // value from the query text (param == "")
	param   string // user parameter supplying the value
	listIdx int    // index into a list parameter, or -1
}

type paramReq struct {
	name    string
	list    bool
	listLen int
}

type compiledQuery struct {
	sql   string
	slots []argSlot
	reqs  []paramReq
}

// instantiate validates the parameter shape and builds the argument list.
func (cq *compiledQuery) instantiate(params map[string]any) ([]any, bool) {
	for _, r := range cq.reqs {
		v, ok := params[r.name]
		if !ok {
			return nil, false
		}
		if r.list {
			if !isList(v) || reflect.ValueOf(v).Len() != r.listLen {
				return nil, false
			}
		} else if isList(v) {
			return nil, false
		}
	}
	args := make([]any, len(cq.slots))
	for i, s := range cq.slots {
		v := s.fixed
		if s.param != "" {
			v = params[s.param]
			if s.listIdx >= 0 {
				v = reflect.ValueOf(v).Index(s.listIdx).Interface()
			}
		}
		args[i] = cqlite.Named(s.name, v)
	}
	return args, true
}

var nameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// Open creates the graph's tables if they do not exist.
func Open(ctx context.Context, db *cqlite.DB, name string, opts ...Options) (*Graph, error) {
	if !nameRe.MatchString(name) {
		return nil, fmt.Errorf("graph: invalid name %q", name)
	}
	g := &Graph{db: db, name: name, nodes: name + "_nodes", edges: name + "_edges"}
	if len(opts) > 0 {
		g.opts = opts[0]
	}
	if g.opts.MaxDepth <= 0 {
		g.opts.MaxDepth = 12
	}
	for _, ddl := range []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (id INTEGER PRIMARY KEY, label TEXT NOT NULL, props TEXT NOT NULL DEFAULT '{}')`, g.nodes),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s_label ON %s(label)`, g.nodes, g.nodes),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (id INTEGER PRIMARY KEY, src INTEGER NOT NULL, dst INTEGER NOT NULL, type TEXT NOT NULL, props TEXT NOT NULL DEFAULT '{}')`, g.edges),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s_src ON %s(src)`, g.edges, g.edges),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s_dst ON %s(dst)`, g.edges, g.edges),
	} {
		if _, err := db.Exec(ctx, ddl); err != nil {
			return nil, err
		}
	}
	return g, nil
}

func encodeProps(p map[string]any) (string, error) {
	if len(p) == 0 {
		return "{}", nil
	}
	b, err := json.Marshal(p)
	return string(b), err
}

// AddNode inserts a node and returns its id.
func (g *Graph) AddNode(ctx context.Context, label string, props map[string]any) (int64, error) {
	pj, err := encodeProps(props)
	if err != nil {
		return 0, err
	}
	res, err := g.db.Exec(ctx, fmt.Sprintf(`INSERT INTO %s(label, props) VALUES (?, ?)`, g.nodes), label, pj)
	return res.LastInsertID, err
}

// PutNode inserts or replaces the node with the given id.
func (g *Graph) PutNode(ctx context.Context, id int64, label string, props map[string]any) error {
	pj, err := encodeProps(props)
	if err != nil {
		return err
	}
	_, err = g.db.Exec(ctx, fmt.Sprintf(`INSERT OR REPLACE INTO %s(id, label, props) VALUES (?, ?, ?)`, g.nodes), id, label, pj)
	return err
}

// AddEdge connects two existing nodes and returns the edge id.
func (g *Graph) AddEdge(ctx context.Context, src, dst int64, typ string, props map[string]any) (int64, error) {
	pj, err := encodeProps(props)
	if err != nil {
		return 0, err
	}
	res, err := g.db.Exec(ctx, fmt.Sprintf(`INSERT INTO %[1]s(src, dst, type, props) SELECT ?, ?, ?, ?
		WHERE EXISTS (SELECT 1 FROM %[2]s WHERE id = ?) AND EXISTS (SELECT 1 FROM %[2]s WHERE id = ?)`, g.edges, g.nodes), src, dst, typ, pj, src, dst)
	if err != nil {
		return 0, err
	}
	if res.RowsAffected == 0 {
		return 0, fmt.Errorf("graph: both endpoints must exist (%d -> %d)", src, dst)
	}
	return res.LastInsertID, nil
}

// DeleteNode removes a node and every edge touching it.
func (g *Graph) DeleteNode(ctx context.Context, id int64) error {
	tx, err := g.db.Begin(ctx, cqlite.TxOptions{})
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE src = ? OR dst = ?`, g.edges), id, id); err != nil {
		tx.Rollback()
		return err
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE id = ?`, g.nodes), id); err != nil {
		tx.Rollback()
		return err
	}
	return tx.Commit()
}

// DeleteEdge removes one edge.
func (g *Graph) DeleteEdge(ctx context.Context, id int64) error {
	_, err := g.db.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE id = ?`, g.edges), id)
	return err
}

// Compile returns the SQL and named arguments a MATCH query runs as, for
// inspection (and for running it inside your own transaction).
func (g *Graph) Compile(query string, params map[string]any) (string, []any, error) {
	g.mu.RLock()
	cq := g.cache[query]
	g.mu.RUnlock()
	if cq != nil {
		if args, ok := cq.instantiate(params); ok {
			return cq.sql, args, nil
		}
		// Parameter shape differs: compile fresh (exact errors/semantics)
		// and leave the cached entry for the shape it was built with.
		return g.compileFresh(query, params, false)
	}
	return g.compileFresh(query, params, true)
}

func (g *Graph) compileFresh(query string, params map[string]any, store bool) (string, []any, error) {
	q, err := parseQuery(query)
	if err != nil {
		return "", nil, err
	}
	c := &compiler{g: g, params: params, named: map[string]string{}, vars: map[string]binding{}, pathLen: map[string]string{}, maxDepth: g.opts.MaxDepth, reqSeen: map[string]int{}}
	sql, err := c.compile(q)
	if err != nil {
		return sql, c.args, err
	}
	if store {
		cq := &compiledQuery{sql: sql, slots: c.slots, reqs: c.reqs}
		g.mu.Lock()
		if g.cache == nil {
			g.cache = map[string]*compiledQuery{}
		}
		if len(g.cache) >= 256 {
			g.cache = map[string]*compiledQuery{}
		}
		g.cache[query] = cq
		g.mu.Unlock()
	}
	return sql, c.args, nil
}

// Match runs a Cypher MATCH ... RETURN query. A node or relationship returned
// whole is a JSON object ({"id", "label"/"type", "properties"}).
func (g *Graph) Match(ctx context.Context, query string, params map[string]any) (*cqlite.Rows, error) {
	// Count/filter shapes run from two plain table scans instead of the
	// general join when provably equivalent (see fastcount.go); anything
	// else, and any data the fast path cannot prove equivalent, falls
	// through to the compiled SQL below.
	if plan := g.fastPlanFor(query); plan != nil {
		if rows, ok := g.execFastCount(ctx, plan, params); ok {
			return rows, nil
		}
	}
	// Likewise "distinct nodes within n hops" (see fastwalk.go).
	if plan := g.walkPlanFor(query); plan != nil {
		if rows, ok := g.execWalk(ctx, plan, params); ok {
			return rows, nil
		}
	}
	sql, args, err := g.Compile(query, params)
	if err != nil {
		return nil, err
	}
	return g.db.Query(ctx, sql, args...)
}

// ShortestPath returns the node ids of a shortest path from one node to another
// following edges of the given types (all types if none are given) in the
// direction src -> dst, or in either direction when undirected is set. It
// returns nil when no path of at most maxDepth edges exists.
func (g *Graph) ShortestPath(ctx context.Context, from, to int64, maxDepth int, undirected bool, types ...string) ([]int64, error) {
	if from == to {
		return []int64{from}, nil
	}
	if maxDepth <= 0 {
		maxDepth = g.opts.MaxDepth
	}
	prev := make(map[int64]int64, 256)
	prev[from] = from
	frontier := []int64{from}
	var next []int64
	path := func() []int64 {
		var rev []int64
		for at := to; ; at = prev[at] {
			rev = append(rev, at)
			if at == from {
				break
			}
		}
		for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
			rev[i], rev[j] = rev[j], rev[i]
		}
		return rev
	}
	// visit records a newly reached node; it reports whether it is the target.
	visit := func(id, b int64) bool {
		if _, seen := prev[b]; seen {
			return false
		}
		prev[b] = id
		if b == to {
			return true
		}
		next = append(next, b)
		return false
	}
	dirs := [][2]string{{"src", "dst"}}
	if undirected {
		dirs = append(dirs, [2]string{"dst", "src"})
	}
	typeIn := ""
	if len(types) > 0 {
		typeIn = " AND type IN (" + strings.TrimSuffix(strings.Repeat("?, ", len(types)), ", ") + ")"
	}
	// Neighbour visit order is chunked, direction-outer, as it always has
	// been, so tie-breaking between equal shortest paths is unchanged in
	// both modes below.
	//
	// Small searches probe the edge index once per frontier node, with each
	// direction's SQL and argument slice built once. Once a search has
	// visited enough nodes that per-node queries dominate, the edge list is
	// loaded once into adjacency slices (one streaming scan, neighbours in
	// edge order per node, matching the index probe order) and the walk
	// continues in memory.
	const loadThreshold = 256
	depth := 0
	for depth < maxDepth && len(frontier) > 0 && len(prev) <= loadThreshold {
		next = next[:0]
		for lo := 0; lo < len(frontier); lo += 200 {
			batch := frontier[lo:min(lo+200, len(frontier))]
			for _, d := range dirs {
				q := fmt.Sprintf(`SELECT %s FROM %s WHERE %s = ?`, d[1], g.edges, d[0]) + typeIn
				args := make([]any, 1, 1+len(types))
				for _, t := range types {
					args = append(args, t)
				}
				for _, id := range batch {
					args[0] = id
					rows, err := g.db.Query(ctx, q, args...)
					if err != nil {
						return nil, err
					}
					for r, ok := rows.Next(); ok; r, ok = rows.Next() {
						b, _ := r[0].(int64)
						if visit(id, b) {
							return path(), nil
						}
					}
				}
			}
		}
		frontier, next = next, frontier
		depth++
	}
	if depth >= maxDepth || len(frontier) == 0 {
		return nil, nil
	}
	adj := make([]map[int64][]int64, len(dirs))
	for i := range adj {
		adj[i] = map[int64][]int64{}
	}
	{
		q := fmt.Sprintf(`SELECT src, dst FROM %s WHERE 1 = 1`, g.edges) + typeIn
		args := make([]any, 0, len(types))
		for _, t := range types {
			args = append(args, t)
		}
		rows, err := g.db.Query(ctx, q, args...)
		if err != nil {
			return nil, err
		}
		for r, ok := rows.Next(); ok; r, ok = rows.Next() {
			src, _ := r[0].(int64)
			dst, _ := r[1].(int64)
			adj[0][src] = append(adj[0][src], dst)
			if undirected {
				adj[1][dst] = append(adj[1][dst], src)
			}
		}
	}
	for depth < maxDepth && len(frontier) > 0 {
		next = next[:0]
		for lo := 0; lo < len(frontier); lo += 200 {
			batch := frontier[lo:min(lo+200, len(frontier))]
			for di := range dirs {
				for _, id := range batch {
					for _, b := range adj[di][id] {
						if visit(id, b) {
							return path(), nil
						}
					}
				}
			}
		}
		frontier, next = next, frontier
		depth++
	}
	return nil, nil
}

var _ = errors.New
