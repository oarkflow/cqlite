// A social and org graph queried with Cypher MATCH.
//
// Scenario: people, the firms they work at and who knows whom. Questions like
// "friends of friends", "everyone reachable in up to three hops" and "who are
// the best-connected people at Acme" are awkward as SQL joins and natural as
// graph patterns. The graph lives in two ordinary cqlite tables, MATCH is
// compiled to SQL (recursive CTEs for variable-length paths), so it is
// transactional, indexed and joinable with the rest of your data.
//
// Shows:    graph.Open, AddNode/AddEdge, Match with $parameters (named
//
//	parameters), fixed and variable-length paths, aggregation, ORDER BY,
//	ShortestPath, the compiled SQL, and mixing MATCH with a SQL query.
//
// Run:      go run ./examples/graph
// Expect:   friends-of-friends, reachability within three hops, a degree
//
//	ranking, a shortest path ann -> dan, and the same graph read with SQL.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"

	db "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/graph"
)

func check(ok bool, format string, args ...any) {
	if !ok {
		fmt.Fprintf(os.Stderr, "CHECK FAILED: "+format+"\n", args...)
		os.Exit(1)
	}
}

func must[T any](v T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return v
}

func column(rows *db.Rows) string {
	var out []string
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		parts := make([]string, len(r))
		for i, v := range r {
			parts[i] = fmt.Sprint(v)
		}
		out = append(out, strings.Join(parts, " "))
	}
	return strings.Join(out, ", ")
}

func main() {
	ctx := context.Background()
	d := must(db.Open(":memory:", db.Options{}))
	defer d.Close()
	g := must(graph.Open(ctx, d, "social"))

	ids := map[string]int64{}
	for _, p := range []struct {
		name string
		age  int
	}{{"ann", 30}, {"bob", 25}, {"cat", 41}, {"dan", 19}, {"eve", 35}, {"fay", 52}} {
		ids[p.name] = must(g.AddNode(ctx, "Person", map[string]any{"name": p.name, "age": p.age}))
	}
	for _, f := range []string{"acme", "globex"} {
		ids[f] = must(g.AddNode(ctx, "Firm", map[string]any{"name": f}))
	}
	for _, k := range [][2]string{{"ann", "bob"}, {"bob", "cat"}, {"cat", "dan"}, {"ann", "cat"}, {"eve", "ann"}, {"fay", "ann"}, {"fay", "bob"}} {
		must(g.AddEdge(ctx, ids[k[0]], ids[k[1]], "KNOWS", nil))
	}
	for p, f := range map[string]string{"ann": "acme", "bob": "acme", "cat": "globex", "fay": "acme"} {
		must(g.AddEdge(ctx, ids[p], ids[f], "WORKS_AT", nil))
	}

	q := func(cypher string, params map[string]any) string {
		return column(must(g.Match(ctx, cypher, params)))
	}

	fof := q(`MATCH (a:Person {name: $who})-[:KNOWS]->(b)-[:KNOWS]->(c)
	          WHERE c.name <> a.name RETURN DISTINCT c.name ORDER BY c.name`, map[string]any{"who": "ann"})
	fmt.Println("friends of ann's friends:", fof)
	check(fof == "cat, dan", "friends of friends: %s", fof)

	reach := q(`MATCH (a:Person {name: $who})-[:KNOWS*1..3]->(b:Person) RETURN DISTINCT b.name ORDER BY b.name`, map[string]any{"who": "fay"})
	fmt.Println("reachable from fay in 1-3 hops:", reach)
	check(reach == "ann, bob, cat, dan", "reach: %s", reach)

	incoming := q(`MATCH (a:Person)<-[:KNOWS]-(b:Person {name: 'fay'}) RETURN a.name ORDER BY a.name`, nil)
	fmt.Println("people fay knows:", incoming)

	acme := q(`MATCH (p:Person)-[:WORKS_AT]->(f:Firm {name: $firm}), (p)-[:KNOWS]->(q)
	           RETURN p.name AS who, count(*) AS knows ORDER BY knows DESC, who`, map[string]any{"firm": "acme"})
	fmt.Println("best connected at acme (name, people known):", acme)
	check(acme == "ann 2, fay 2, bob 1", "acme ranking: %s", acme)

	older := q(`MATCH (p:Person) WHERE p.age > $min AND p.name STARTS WITH 'c' OR p.name IN $names
	            RETURN p.name ORDER BY p.age DESC`, map[string]any{"min": 40, "names": []string{"dan", "eve"}})
	fmt.Println("filtered with AND/OR/IN/STARTS WITH:", older)
	check(older == "cat, eve, dan", "filter: %s", older)

	path := must(g.ShortestPath(ctx, ids["fay"], ids["dan"], 6, false, "KNOWS"))
	names := make([]string, len(path))
	for i, id := range path {
		for n, v := range ids {
			if v == id {
				names[i] = n
			}
		}
	}
	fmt.Println("shortest KNOWS path fay -> dan:", strings.Join(names, " -> "))
	check(len(path) == 4, "shortest path has %d nodes", len(path))

	sql, _, err := g.Compile(`MATCH (a:Person {name:'ann'})-[:KNOWS*1..2]->(b) RETURN b.name`, nil)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("\nvariable-length MATCH compiles to a recursive CTE:", strings.HasPrefix(sql, "WITH RECURSIVE"))
	check(strings.HasPrefix(sql, "WITH RECURSIVE"), "no recursive CTE: %s", sql)

	// The graph is two plain tables: use SQL when it is the better tool.
	rows := must(d.Query(ctx, `SELECT json_extract(n.props, '$.name'), count(e.id)
		FROM social_nodes n LEFT JOIN social_edges e ON e.dst = n.id AND e.type = :t
		WHERE n.label = 'Person' GROUP BY n.id ORDER BY 2 DESC, 1 LIMIT 2`, map[string]any{"t": "KNOWS"}))
	top := column(rows)
	fmt.Println("most followed (SQL over the same tables):", top)
	check(top == "ann 2, bob 2", "followed: %s", top)
	fmt.Println("\nok")
}
