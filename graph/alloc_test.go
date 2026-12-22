package graph

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"
)

// Node-join elision and count-by-identity must not change results, including
// for orphan edges written directly in SQL (the EXISTS probe is what keeps
// those out), labelled/property-patterned elided nodes, and whole-node or
// property references that must keep the join.
func TestElisionEquivalence(t *testing.T) {
	g, ids := social(t)
	ctx := context.Background()
	// Orphan edges: endpoints that do not exist as nodes.
	for _, e := range [][2]int64{{ids["ann"], 9999}, {8888, ids["bob"]}, {ids["bob"], 9999}} {
		if _, err := g.db.Exec(ctx, `INSERT INTO g_edges(src, dst, type, props) VALUES (?, ?, 'KNOWS', '{}')`, e[0], e[1]); err != nil {
			t.Fatal(err)
		}
	}
	cases := []struct {
		q      string
		params map[string]any
		want   string
	}{
		// two-hop from ann: bob->cat, cat->dan (orphan bob->9999 excluded)
		{`MATCH (a)-[:KNOWS]->(b)-[:KNOWS]->(c) WHERE id(a) = $id RETURN count(DISTINCT c)`, map[string]any{"id": ids["ann"]}, "2"},
		{`MATCH (a)-[:KNOWS]->(b) WHERE id(a) = $id RETURN count(b), count(DISTINCT b)`, map[string]any{"id": ids["ann"]}, "2|2"},
		{`MATCH (a)-[:KNOWS]->(b:Person) WHERE id(a) = $id RETURN id(b) ORDER BY id(b)`, map[string]any{"id": ids["ann"]}, fmt.Sprintf("%d,%d", ids["bob"], ids["cat"])},
		{`MATCH (a)-[:KNOWS]->(b:Firm) WHERE id(a) = $id RETURN count(*)`, map[string]any{"id": ids["ann"]}, "0"},
		{`MATCH (a)-[:KNOWS]->(b {name: 'bob'}) WHERE id(a) = $id RETURN count(*)`, map[string]any{"id": ids["ann"]}, "1"},
		{`MATCH (a)-[:KNOWS*1..3]->(b) WHERE id(a) = $id RETURN count(DISTINCT b)`, map[string]any{"id": ids["ann"]}, "3"},
		{`MATCH (a)-[:KNOWS]->(b) WHERE id(a) = $id RETURN b.name ORDER BY b.name`, map[string]any{"id": ids["ann"]}, "bob,cat"},
		{`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > 30 RETURN count(*)`, nil, "2"},
		{`MATCH (a)-[r:KNOWS]->(b) WHERE id(a) = $id RETURN count(r), count(DISTINCT r)`, map[string]any{"id": ids["ann"]}, "2|2"},
		// Derived-table property pushdown (scan-shaped, no id equality).
		{`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > $age RETURN count(*)`, map[string]any{"age": 30}, "2"},
		{`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > $age RETURN count(*)`, map[string]any{"age": 50}, "0"},
		{`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > 20 AND b.age < 40 RETURN count(*)`, nil, "2"},
		{`MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE b.age > 30 RETURN count(*)`, nil, "2"},
		// Selective traversal: no derived transform, still exact.
		{`MATCH (a)-[:KNOWS]->(b) WHERE id(a) = $id AND b.age > 30 RETURN count(*)`, map[string]any{"id": ids["ann"]}, "1"},
		// Property also returned: join kept.
		{`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > 30 RETURN b.name ORDER BY b.name`, nil, "cat,cat"},
	}
	for _, c := range cases {
		got := strings.Join(col(t, g, c.q, c.params), ",")
		if got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
	// Whole-node return still works (join kept), length(node) too.
	rows := col(t, g, `MATCH (a)-[:KNOWS]->(b) WHERE id(a) = $id RETURN b ORDER BY b.name`, map[string]any{"id": ids["ann"]})
	if len(rows) != 2 || !strings.Contains(rows[0], `"name":"bob"`) {
		t.Errorf("whole node: %v", rows)
	}
	rows = col(t, g, `MATCH (a)-[:KNOWS]->(b) WHERE id(a) = $id RETURN length(b) > 0 ORDER BY b.name`, map[string]any{"id": ids["ann"]})
	if strings.Join(rows, ",") != "1,1" {
		t.Errorf("length(node): %v", rows)
	}
}

// The compile cache substitutes parameters per call and falls back to a
// fresh compile (with the exact original errors) when the parameter shape
// changes.
func TestCompileCache(t *testing.T) {
	g, ids := social(t)
	q := `MATCH (a)-[:KNOWS]->(b) WHERE id(a) = $id RETURN b.name ORDER BY b.name`
	for _, tc := range []struct {
		id   int64
		want string
	}{{ids["ann"], "bob,cat"}, {ids["bob"], "cat"}, {ids["ann"], "bob,cat"}} {
		if got := strings.Join(col(t, g, q, map[string]any{"id": tc.id}), ","); got != tc.want {
			t.Errorf("id=%d got %s want %s", tc.id, got, tc.want)
		}
	}
	// Missing parameter after the query is cached: same error as uncached.
	if _, err := g.Match(context.Background(), q, nil); err == nil {
		t.Error("missing $id should fail")
	}
	// List parameter where a scalar was compiled: same error as uncached.
	if _, err := g.Match(context.Background(), q, map[string]any{"id": []int64{1}}); err == nil {
		t.Error("list $id should fail")
	}
	// IN list length changes recompile correctly.
	qi := `MATCH (p:Person) WHERE p.name IN $names RETURN count(*)`
	for _, tc := range []struct {
		names []string
		want  string
	}{{[]string{"ann", "bob"}, "2"}, {[]string{"ann"}, "1"}, {[]string{}, "0"}, {[]string{"ann", "bob", "cat"}, "3"}, {[]string{"ann", "bob"}, "2"}} {
		if got := col(t, g, qi, map[string]any{"names": tc.names}); len(got) != 1 || got[0] != tc.want {
			t.Errorf("names=%v got %v want %s", tc.names, got, tc.want)
		}
	}
	// Concurrent use of one cached query.
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				if got := col(t, g, q, map[string]any{"id": ids["ann"]}); strings.Join(got, ",") != "bob,cat" {
					t.Errorf("concurrent: %v", got)
					return
				}
			}
		}()
	}
	wg.Wait()
}

// Random-graph oracle for the benchmark-shaped queries.
func TestBenchShapeOracle(t *testing.T) {
	ctx := context.Background()
	g, _ := newGraph(t)
	const n = 60
	ids := make([]int64, n)
	ages := make([]int, n)
	for i := range ids {
		ages[i] = (i * 37) % 90
		ids[i], _ = g.AddNode(ctx, "Person", map[string]any{"name": fmt.Sprint("p", i), "age": ages[i]})
	}
	type edge struct{ a, b int }
	var edges []edge
	adj := map[int][]int{}
	for i := 0; i < n; i++ {
		for k := 0; k < 3; k++ {
			j := (i*7 + k*13 + 5) % n
			g.AddEdge(ctx, ids[i], ids[j], "KNOWS", nil)
			edges = append(edges, edge{i, j})
			adj[i] = append(adj[i], j)
		}
	}
	// filter-count
	want := 0
	for _, e := range edges {
		if ages[e.b] > 70 {
			want++
		}
	}
	if got := col(t, g, `MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > 70 RETURN count(*)`, nil); got[0] != fmt.Sprint(want) {
		t.Errorf("filter-count got %v want %d", got, want)
	}
	for _, start := range []int{0, 3, 17, 59} {
		// neighbours
		var names []string
		for _, j := range adj[start] {
			names = append(names, fmt.Sprint("p", j))
		}
		sort.Strings(names)
		got := col(t, g, `MATCH (a)-[:KNOWS]->(b) WHERE id(a) = $id RETURN b.name ORDER BY b.name`, map[string]any{"id": ids[start]})
		if strings.Join(got, ",") != strings.Join(names, ",") {
			t.Errorf("neighbours %d got %v want %v", start, got, names)
		}
		// two-hop distinct (edge uniqueness: distinct edges, but counting
		// distinct c only cares that some pair of distinct edges reaches c)
		two := map[int]bool{}
		for i, e1 := range edges {
			if e1.a != start {
				continue
			}
			for j, e2 := range edges {
				if i != j && e2.a == e1.b {
					two[e2.b] = true
				}
			}
		}
		if got := col(t, g, `MATCH (a)-[:KNOWS]->(b)-[:KNOWS]->(c) WHERE id(a) = $id RETURN count(DISTINCT c)`, map[string]any{"id": ids[start]}); got[0] != fmt.Sprint(len(two)) {
			t.Errorf("two-hop %d got %v want %d", start, got, len(two))
		}
		// reach 1..3 by simple paths
		reach := map[int]bool{}
		var dfs func(at, depth int, seen map[int]bool)
		dfs = func(at, depth int, seen map[int]bool) {
			if depth >= 1 {
				reach[at] = true
			}
			if depth == 3 {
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
		for _, j := range adj[start] {
			if j == start {
				reach[start] = true // a self-loop reaches the start at depth 1
			}
		}
		if got := col(t, g, `MATCH (a)-[:KNOWS*1..3]->(b) WHERE id(a) = $id RETURN count(DISTINCT b)`, map[string]any{"id": ids[start]}); got[0] != fmt.Sprint(len(reach)) {
			t.Errorf("reach %d got %v want %d", start, got, len(reach))
		}
		// shortest path length by BFS oracle
		dist := map[int]int{start: 0}
		front := []int{start}
		for len(front) > 0 {
			var nx []int
			for _, at := range front {
				for _, j := range adj[at] {
					if _, ok := dist[j]; !ok {
						dist[j] = dist[at] + 1
						nx = append(nx, j)
					}
				}
			}
			front = nx
		}
		for _, target := range []int{1, 30, 59} {
			p, err := g.ShortestPath(ctx, ids[start], ids[target], 8, false, "KNOWS")
			if err != nil {
				t.Fatal(err)
			}
			d, ok := dist[target]
			if !ok || d > 8 {
				if p != nil {
					t.Errorf("sp %d->%d got %v, want nil (dist %d)", start, target, p, d)
				}
				continue
			}
			if len(p) != d+1 || p[0] != ids[start] || p[len(p)-1] != ids[target] {
				t.Errorf("sp %d->%d got %v, want length %d", start, target, p, d+1)
			}
		}
	}
}

// Allocation regression on a 1k-node/5k-edge graph: the benchmark-shaped
// queries must stay orders of magnitude below their old per-row costs
// (filter-count was ~65 allocs per edge row, reach ~23 per scanned edge).
// Thresholds are generous because core-engine allocation counts drift;
// the point is catching a shape regression (EXISTS probes, IN-seeded
// recursion, per-row JSON counting, uncached compilation).
func TestMatchAllocations(t *testing.T) {
	if testing.Short() {
		t.Skip("alloc regression")
	}
	g, _ := newGraph(t)
	ctx := context.Background()
	ids := make([]int64, 1000)
	for i := range ids {
		ids[i], _ = g.AddNode(ctx, "Person", map[string]any{"name": fmt.Sprint("p", i), "age": i % 80})
	}
	rnd := rand.New(rand.NewSource(1))
	for i := range ids {
		for k := 0; k < 5; k++ {
			g.AddEdge(ctx, ids[i], ids[rnd.Intn(1000)], "KNOWS", nil)
		}
	}
	for _, tc := range []struct {
		name string
		max  float64
		fn   func()
	}{
		{"neighbours", 1500, func() {
			rows, err := g.Match(ctx, `MATCH (a)-[:KNOWS]->(b) WHERE id(a) = $id RETURN b.name`, map[string]any{"id": ids[123]})
			if err != nil {
				t.Fatal(err)
			}
			for _, ok := rows.Next(); ok; _, ok = rows.Next() {
			}
		}},
		{"two-hop", 6000, func() {
			rows, err := g.Match(ctx, `MATCH (a)-[:KNOWS]->(b)-[:KNOWS]->(c) WHERE id(a) = $id RETURN count(DISTINCT c)`, map[string]any{"id": ids[123]})
			if err != nil {
				t.Fatal(err)
			}
			for _, ok := rows.Next(); ok; _, ok = rows.Next() {
			}
		}},
		{"reach", 90000, func() {
			rows, err := g.Match(ctx, `MATCH (a)-[:KNOWS*1..3]->(b) WHERE id(a) = $id RETURN count(DISTINCT b)`, map[string]any{"id": ids[123]})
			if err != nil {
				t.Fatal(err)
			}
			for _, ok := rows.Next(); ok; _, ok = rows.Next() {
			}
		}},
		// Fast count path (fastcount.go): two flat table scans, ~27 allocs
		// at any scale; the threshold catches a fall back to the join.
		{"filter-count", 2000, func() {
			rows, err := g.Match(ctx, `MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > 70 RETURN count(*)`, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, ok := rows.Next(); ok; _, ok = rows.Next() {
			}
		}},
		{"shortest-path", 60000, func() {
			if _, err := g.ShortestPath(ctx, ids[0], ids[500], 8, false, "KNOWS"); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		tc.fn() // warm compile cache
		allocs := testing.AllocsPerRun(3, tc.fn)
		t.Logf("%s: %.0f allocs/run", tc.name, allocs)
		if allocs > tc.max {
			t.Errorf("%s: %.0f allocs/run, want < %.0f", tc.name, allocs, tc.max)
		}
	}
}
