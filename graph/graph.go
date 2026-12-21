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
	"regexp"
	"strings"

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
	q, err := parseQuery(query)
	if err != nil {
		return "", nil, err
	}
	c := &compiler{g: g, params: params, named: map[string]string{}, vars: map[string]binding{}, pathLen: map[string]string{}, maxDepth: g.opts.MaxDepth}
	sql, err := c.compile(q)
	return sql, c.args, err
}

// Match runs a Cypher MATCH ... RETURN query. A node or relationship returned
// whole is a JSON object ({"id", "label"/"type", "properties"}).
func (g *Graph) Match(ctx context.Context, query string, params map[string]any) (*cqlite.Rows, error) {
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
	prev := map[int64]int64{from: from}
	frontier := []int64{from}
	for depth := 0; depth < maxDepth && len(frontier) > 0; depth++ {
		var next []int64
		for len(frontier) > 0 {
			n := min(len(frontier), 200)
			batch := frontier[:n]
			frontier = frontier[n:]
			neighbours, err := g.neighbours(ctx, batch, undirected, types)
			if err != nil {
				return nil, err
			}
			for _, pair := range neighbours {
				if _, seen := prev[pair[1]]; seen {
					continue
				}
				prev[pair[1]] = pair[0]
				if pair[1] == to {
					path := []int64{to}
					for at := to; at != from; {
						at = prev[at]
						path = append([]int64{at}, path...)
					}
					return path, nil
				}
				next = append(next, pair[1])
			}
		}
		frontier = next
	}
	return nil, nil
}

func (g *Graph) neighbours(ctx context.Context, ids []int64, undirected bool, types []string) ([][2]int64, error) {
	var out [][2]int64
	dirs := [][2]string{{"src", "dst"}}
	if undirected {
		dirs = append(dirs, [2]string{"dst", "src"})
	}
	// One indexed lookup per node: much cheaper than scanning the edges for an IN list.
	for _, d := range dirs {
		q := fmt.Sprintf(`SELECT %s FROM %s WHERE %s = ?`, d[1], g.edges, d[0])
		if len(types) > 0 {
			q += " AND type IN (" + strings.TrimSuffix(strings.Repeat("?, ", len(types)), ", ") + ")"
		}
		for _, id := range ids {
			args := []any{id}
			for _, t := range types {
				args = append(args, t)
			}
			rows, err := g.db.Query(ctx, q, args...)
			if err != nil {
				return nil, err
			}
			for r, ok := rows.Next(); ok; r, ok = rows.Next() {
				b, _ := r[0].(int64)
				out = append(out, [2]int64{id, b})
			}
		}
	}
	return out, nil
}

var _ = errors.New
