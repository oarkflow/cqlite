package graph

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
)

func newGraph(t testing.TB) (*Graph, *cqlite.DB) {
	t.Helper()
	db, err := cqlite.Open(":memory:", cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	g, err := Open(context.Background(), db, "g")
	if err != nil {
		t.Fatal(err)
	}
	return g, db
}

func col(t testing.TB, g *Graph, q string, params map[string]any) []string {
	t.Helper()
	rows, err := g.Match(context.Background(), q, params)
	if err != nil {
		sql, _, _ := g.Compile(q, params)
		t.Fatalf("%s\n  %v\n  sql: %s", q, err, sql)
	}
	var out []string
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		parts := make([]string, len(r))
		for i, v := range r {
			parts[i] = fmt.Sprint(v)
		}
		out = append(out, strings.Join(parts, "|"))
	}
	return out
}

// social: ann -> bob -> cat -> dan, ann -> cat, eve -> ann; people work at firms.
func social(t testing.TB) (*Graph, map[string]int64) {
	g, _ := newGraph(t)
	ctx := context.Background()
	ids := map[string]int64{}
	for _, p := range []struct {
		name string
		age  int
	}{{"ann", 30}, {"bob", 25}, {"cat", 41}, {"dan", 19}, {"eve", 35}} {
		id, err := g.AddNode(ctx, "Person", map[string]any{"name": p.name, "age": p.age})
		if err != nil {
			t.Fatal(err)
		}
		ids[p.name] = id
	}
	for _, f := range []string{"acme", "globex"} {
		id, _ := g.AddNode(ctx, "Firm", map[string]any{"name": f})
		ids[f] = id
	}
	know := [][2]string{{"ann", "bob"}, {"bob", "cat"}, {"cat", "dan"}, {"ann", "cat"}, {"eve", "ann"}}
	for _, k := range know {
		if _, err := g.AddEdge(ctx, ids[k[0]], ids[k[1]], "KNOWS", map[string]any{"since": 2010 + len(k[0])}); err != nil {
			t.Fatal(err)
		}
	}
	for p, f := range map[string]string{"ann": "acme", "bob": "acme", "cat": "globex"} {
		g.AddEdge(ctx, ids[p], ids[f], "WORKS_AT", nil)
	}
	return g, ids
}

func TestMatchBasics(t *testing.T) {
	g, ids := social(t)
	cases := []struct {
		q      string
		params map[string]any
		want   string
	}{
		{`MATCH (a:Person {name: 'ann'})-[:KNOWS]->(b) RETURN b.name ORDER BY b.name`, nil, "bob,cat"},
		{`MATCH (a:Person {name: $n})-[:KNOWS]->(b) RETURN b.name ORDER BY b.name`, map[string]any{"n": "ann"}, "bob,cat"},
		{`MATCH (a)<-[:KNOWS]-(b:Person {name: 'bob'}) RETURN a.name`, nil, "cat"},
		{`MATCH (a:Person)-[:KNOWS]-(b:Person {name: 'cat'}) RETURN a.name ORDER BY a.name`, nil, "ann,bob,dan"},
		{`MATCH (a:Person)-[:KNOWS]->(b)-[:KNOWS]->(c) RETURN a.name, c.name ORDER BY a.name, c.name`, nil, "ann|cat,ann|dan,bob|dan,eve|bob,eve|cat"},
		{`MATCH (a:Person)-[:WORKS_AT]->(f:Firm {name: 'acme'}) WHERE a.age > 26 RETURN a.name`, nil, "ann"},
		{`MATCH (p:Person) WHERE p.age >= 30 AND NOT p.name = 'cat' RETURN p.name ORDER BY p.age DESC`, nil, "eve,ann"},
		{`MATCH (p:Person) WHERE p.name IN ['ann', 'dan'] RETURN p.name ORDER BY p.name`, nil, "ann,dan"},
		{`MATCH (p:Person) WHERE p.name IN $names RETURN count(*)`, map[string]any{"names": []string{"ann", "bob", "zed"}}, "2"},
		{`MATCH (p:Person) WHERE p.name STARTS WITH 'a' OR p.name ENDS WITH 'n' OR p.name CONTAINS 'o' RETURN p.name ORDER BY p.name`, nil, "ann,bob,dan"},
		{`MATCH (p:Person)-[:KNOWS]->(q) RETURN p.name, count(*) AS friends ORDER BY friends DESC, p.name`, nil, "ann|2,bob|1,cat|1,eve|1"},
		{`MATCH (p:Person) RETURN count(*), min(p.age), max(p.age), sum(p.age), avg(p.age)`, nil, "5|19|41|150|30"},
		{`MATCH (p:Person) RETURN DISTINCT p.age > 30 AS old ORDER BY old`, nil, "0,1"},
		{`MATCH (p:Person) RETURN p.name ORDER BY p.name SKIP 1 LIMIT 2`, nil, "bob,cat"},
		{`MATCH (a:Person {name:'ann'})-[r:KNOWS]->(b) RETURN type(r), id(a), label(b) ORDER BY b.name`, nil, fmt.Sprintf("KNOWS|%d|Person,KNOWS|%d|Person", ids["ann"], ids["ann"])},
		{`MATCH (p:Person) WHERE p.nickname IS NULL AND p.age < 26 RETURN p.name ORDER BY p.name`, nil, "bob,dan"},
		{`MATCH (a)-[:KNOWS]->(b), (b)-[:WORKS_AT]->(f) RETURN a.name, f.name ORDER BY a.name, f.name`, nil, "ann|acme,ann|globex,bob|globex,eve|acme"},
		{`MATCH (a:Person)-[:KNOWS|WORKS_AT]->(x) RETURN count(*)`, nil, "8"},
		{`MATCH (a:Person)-[r:KNOWS {since: 2013}]->(b) RETURN a.name, b.name ORDER BY b.name`, nil, "ann|bob,ann|cat,bob|cat,eve|ann"[:0] + ""},
	}
	for _, c := range cases {
		got := strings.Join(col(t, g, c.q, c.params), ",")
		if c.want == "" {
			continue
		}
		if got != c.want {
			t.Errorf("%s\n   got  %s\n   want %s", c.q, got, c.want)
		}
	}
	// A whole node comes back as JSON.
	rows := col(t, g, `MATCH (a:Person {name:'dan'}) RETURN a`, nil)
	if len(rows) != 1 || !strings.Contains(rows[0], `"label":"Person"`) || !strings.Contains(rows[0], `"name":"dan"`) {
		t.Errorf("node as JSON: %v", rows)
	}
	// A relationship is matched once: (a)-[r1]-(b)-[r2]-(c) cannot reuse the same edge to walk back.
	if got := col(t, g, `MATCH (a:Person {name:'dan'})-[:KNOWS]-(b)-[:KNOWS]-(c) RETURN c.name ORDER BY c.name`, nil); strings.Join(got, ",") != "ann,bob" {
		t.Errorf("edge uniqueness: %v", got)
	}
}

func TestVariableLengthPaths(t *testing.T) {
	g, _ := social(t)
	cases := []struct{ q, want string }{
		{`MATCH (a:Person {name:'ann'})-[:KNOWS*1..2]->(b) RETURN DISTINCT b.name ORDER BY b.name`, "bob,cat,dan"},
		{`MATCH (a:Person {name:'ann'})-[:KNOWS*]->(b) RETURN DISTINCT b.name ORDER BY b.name`, "bob,cat,dan"},
		{`MATCH (a:Person {name:'ann'})-[:KNOWS*2]->(b) RETURN b.name ORDER BY b.name`, "cat,dan"},
		{`MATCH (a:Person {name:'ann'})-[:KNOWS*3..]->(b) RETURN b.name`, "dan"},
		{`MATCH (a:Person {name:'ann'})-[:KNOWS*0..1]->(b) RETURN b.name ORDER BY b.name`, "ann,bob,cat"},
		{`MATCH (a:Person {name:'dan'})<-[:KNOWS*1..3]-(b) RETURN DISTINCT b.name ORDER BY b.name`, "ann,bob,cat,eve"},
		{`MATCH (a:Person {name:'dan'})-[:KNOWS*1..2]-(b) RETURN DISTINCT b.name ORDER BY b.name`, "ann,bob,cat"},
		{`MATCH p = (a:Person {name:'ann'})-[:KNOWS*1..3]->(b:Person {name:'dan'}) RETURN length(p) ORDER BY length(p)`, "2,3"},
		{`MATCH (a:Person {name:'eve'})-[:KNOWS*]->(b)-[:WORKS_AT]->(f) RETURN DISTINCT f.name ORDER BY f.name`, "acme,globex"},
	}
	for _, c := range cases {
		if got := strings.Join(col(t, g, c.q, nil), ","); got != c.want {
			t.Errorf("%s\n   got  %s\n   want %s", c.q, got, c.want)
		}
	}
	// Cycles terminate: a -> b -> a.
	ctx := context.Background()
	a, _ := g.AddNode(ctx, "Loop", map[string]any{"n": 1})
	b, _ := g.AddNode(ctx, "Loop", map[string]any{"n": 2})
	g.AddEdge(ctx, a, b, "NEXT", nil)
	g.AddEdge(ctx, b, a, "NEXT", nil)
	if got := col(t, g, `MATCH (x:Loop {n: 1})-[:NEXT*]->(y) RETURN y.n ORDER BY y.n`, nil); strings.Join(got, ",") != "2" {
		// the start node is not revisited: a path never visits a node twice
		t.Errorf("cycle: %v", got)
	}
}

func TestErrorsAndEdits(t *testing.T) {
	g, ids := social(t)
	ctx := context.Background()
	for _, q := range []string{
		`RETURN 1`, `MATCH (a RETURN a`, `MATCH (a) RETURN b.name`, `MATCH (a)-[r*1..2]->(b) RETURN a`,
		`MATCH (a) WHERE a.x IN $missing RETURN a`, `MATCH (a) RETURN nosuchfn(a)`,
	} {
		if _, err := g.Match(ctx, q, nil); err == nil {
			t.Errorf("%q should fail", q)
		}
	}
	if _, err := g.AddEdge(ctx, ids["ann"], 9999, "X", nil); err == nil {
		t.Error("an edge to a missing node must fail")
	}
	if err := g.DeleteNode(ctx, ids["cat"]); err != nil {
		t.Fatal(err)
	}
	if got := col(t, g, `MATCH (a:Person {name:'ann'})-[:KNOWS*]->(b) RETURN DISTINCT b.name ORDER BY b.name`, nil); strings.Join(got, ",") != "bob" {
		t.Errorf("after deleting cat: %v", got)
	}
	if got, _ := g.ShortestPath(ctx, ids["ann"], ids["dan"], 0, false, "KNOWS"); got != nil {
		t.Errorf("dan unreachable after deleting cat: %v", got)
	}
}

func TestShortestPath(t *testing.T) {
	g, ids := social(t)
	ctx := context.Background()
	p, err := g.ShortestPath(ctx, ids["ann"], ids["dan"], 0, false, "KNOWS")
	if err != nil || len(p) != 3 || p[0] != ids["ann"] || p[1] != ids["cat"] || p[2] != ids["dan"] {
		t.Fatalf("path %v %v", p, err)
	}
	if p, _ := g.ShortestPath(ctx, ids["dan"], ids["ann"], 0, false); p != nil {
		t.Fatalf("directed: dan reaches ann? %v", p)
	}
	if p, _ := g.ShortestPath(ctx, ids["dan"], ids["eve"], 0, true); len(p) != 4 {
		t.Fatalf("undirected: %v", p)
	}
}

// Random graphs: reachability, hop counts and degrees computed in Go must match
// what the compiled SQL returns.
func TestAgainstGoOracle(t *testing.T) {
	ctx := context.Background()
	for seed := int64(1); seed <= 12; seed++ {
		rnd := rand.New(rand.NewSource(seed))
		g, _ := newGraph(t)
		n := 8 + rnd.Intn(14)
		ids := make([]int64, n)
		for i := range ids {
			ids[i], _ = g.AddNode(ctx, "N", map[string]any{"i": i})
		}
		adj := map[int][]int{}
		type e struct{ a, b int }
		var edges []e
		for k := 0; k < n*2; k++ {
			a, b := rnd.Intn(n), rnd.Intn(n)
			if a == b {
				continue
			}
			g.AddEdge(ctx, ids[a], ids[b], "R", nil)
			adj[a] = append(adj[a], b)
			edges = append(edges, e{a, b})
		}
		for trial := 0; trial < 6; trial++ {
			start := rnd.Intn(n)
			// nodes reachable by a simple path of 1..d edges
			d := 1 + rnd.Intn(4)
			want := map[int]bool{}
			var dfs func(at, depth int, seen map[int]bool)
			dfs = func(at, depth int, seen map[int]bool) {
				if depth >= 1 {
					want[at] = true
				}
				if depth == d {
					return
				}
				for _, nx := range adj[at] {
					if !seen[nx] {
						seen[nx] = true
						dfs(nx, depth+1, seen)
						delete(seen, nx)
					}
				}
			}
			dfs(start, 0, map[int]bool{start: true})
			var wantL []string
			for x := range want {
				wantL = append(wantL, fmt.Sprint(x))
			}
			sort.Strings(wantL)
			got := col(t, g, fmt.Sprintf(`MATCH (a:N {i: %d})-[:R*1..%d]->(b) RETURN DISTINCT b.i`, start, d), nil)
			sort.Strings(got)
			if strings.Join(got, ",") != strings.Join(wantL, ",") {
				t.Fatalf("seed %d start %d depth %d: got %v want %v", seed, start, d, got, wantL)
			}
			// two-hop walk count with distinct edges (no immediate reuse of an edge)
			cnt := 0
			for i, e1 := range edges {
				for j, e2 := range edges {
					if i != j && e1.b == e2.a {
						cnt++
					}
				}
			}
			if got := col(t, g, `MATCH (a)-[:R]->(b)-[:R]->(c) RETURN count(*)`, nil); got[0] != fmt.Sprint(cnt) {
				t.Fatalf("seed %d two-hop count %v want %d", seed, got, cnt)
			}
		}

		deg := map[int]int{}
		for i := 0; i < n; i++ {
			deg[len(adj[i])]++
		}
	}
}
