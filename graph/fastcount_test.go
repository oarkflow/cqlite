package graph

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
)

// generalResult runs a query through the compiled SQL, bypassing the fast
// path, and renders columns + rows for comparison.
func generalResult(t testing.TB, g *Graph, db *cqlite.DB, q string, params map[string]any) string {
	t.Helper()
	sql, args, err := g.Compile(q, params)
	if err != nil {
		return "compile-error: " + err.Error()
	}
	rows, err := db.Query(context.Background(), sql, args...)
	if err != nil {
		return "query-error: " + err.Error()
	}
	return renderRows(rows)
}

func renderRows(rows *cqlite.Rows) string {
	var sb strings.Builder
	sb.WriteString(strings.Join(rows.Columns, ","))
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		sb.WriteString("\n")
		for i, v := range r {
			if i > 0 {
				sb.WriteString("|")
			}
			fmt.Fprintf(&sb, "%#v", v)
		}
	}
	return sb.String()
}

func fastResult(t testing.TB, g *Graph, q string, params map[string]any) string {
	t.Helper()
	rows, err := g.Match(context.Background(), q, params)
	if err != nil {
		return "match-error: " + err.Error()
	}
	return renderRows(rows)
}

// The fast count path must agree with the general compiled SQL on data
// covering every property type, missing/null properties, orphan and
// duplicate edges, self-loops, and direct-SQL rows the scanner must fall
// back on (complex values, duplicate keys, malformed props).
func TestFastCountEquivalence(t *testing.T) {
	g, db := newGraph(t)
	ctx := context.Background()
	type node struct {
		label string
		props map[string]any
	}
	nodes := []node{
		{"Person", map[string]any{"name": "ann", "age": 30, "score": 9.5, "vip": true}},
		{"Person", map[string]any{"name": "bob", "age": 71}},
		{"Person", map[string]any{"name": "cat", "age": 70.5}},
		{"Person", map[string]any{"name": "dan", "age": "80"}},  // text age: > any number in SQLite order
		{"Person", map[string]any{"name": "eve"}},               // missing age
		{"Person", map[string]any{"name": "fin", "age": nil}},   // null age
		{"Person", map[string]any{"name": "gil", "age": false}}, // age = 0
		{"Person", map[string]any{"name": "hal", "age": -5}},
		{"Firm", map[string]any{"name": "acme", "age": 99}},
		{"Person", map[string]any{"name": "ivy", "age": 10000000000}}, // > int32
		{"Person", map[string]any{"name": "jay \"q\" \\ é", "age": 72, "tag": "a\nb"}},
	}
	ids := make([]int64, len(nodes))
	for i, n := range nodes {
		id, err := g.AddNode(ctx, n.label, n.props)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	// Direct-SQL nodes: complex compared value, duplicate key, escaped key,
	// malformed props. Each forces (or exercises) the fallback decision.
	direct := []string{
		`{"name":"kim","age":{"years":80}}`,
		`{"name":"leo","age":10,"age":90}`,
		`{"name":"mia","ag\u0065":85}`,
		`not json`,
		`{"name":"ned","age":1e2}`,
		`{"name":"ora","age":9223372036854775807}`,
		`{"name":"pam","age":9223372036854775808}`,
		`{"name":"que","age":1e999}`,
		`{"name":"rob","age":-0.0}`,
	}
	for _, props := range direct {
		res, err := db.Exec(ctx, `INSERT INTO g_nodes(label, props) VALUES ('Person', ?)`, props)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, res.LastInsertID)
	}
	edge := func(a, b int, typ string, props map[string]any) {
		if _, err := g.AddEdge(ctx, ids[a], ids[b], typ, props); err != nil {
			t.Fatal(err)
		}
	}
	edge(0, 1, "KNOWS", map[string]any{"since": 2013})
	edge(0, 2, "KNOWS", nil)
	edge(0, 1, "KNOWS", nil) // duplicate edge
	edge(1, 1, "KNOWS", nil) // self-loop
	edge(1, 3, "KNOWS", nil)
	edge(2, 4, "KNOWS", nil)
	edge(3, 5, "LIKES", nil)
	edge(4, 6, "KNOWS", map[string]any{"since": 1999})
	edge(8, 1, "KNOWS", nil) // Firm source
	edge(0, 8, "WORKS_AT", nil)
	for i := 9; i < len(ids); i++ {
		edge(0, i, "KNOWS", nil)
	}
	// Orphan edges written directly in SQL.
	for _, e := range [][2]int64{{ids[0], 9999}, {8888, ids[1]}, {7777, 9999}} {
		if _, err := db.Exec(ctx, `INSERT INTO g_edges(src, dst, type, props) VALUES (?, ?, 'KNOWS', '{}')`, e[0], e[1]); err != nil {
			t.Fatal(err)
		}
	}

	cases := []struct {
		q      string
		params map[string]any
	}{
		{`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > 70 RETURN count(*)`, nil},
		{`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > $age RETURN count(*)`, map[string]any{"age": 70}},
		{`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > $age RETURN count(*)`, map[string]any{"age": "70"}},
		{`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > $age RETURN count(*)`, map[string]any{"age": 70.5}},
		{`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > $age RETURN count(*)`, map[string]any{"age": nil}},
		{`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > $age RETURN count(*)`, map[string]any{"age": true}},
		{`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > $age RETURN count(*)`, map[string]any{"age": math.Inf(1)}},
		{`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age < $age RETURN count(*)`, map[string]any{"age": uint64(80)}},
		{`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > $age RETURN count(*)`, map[string]any{"age": []byte("70")}},
		{`MATCH (a)-[:KNOWS]->(b) WHERE b.age >= 70 AND b.age < 100 RETURN count(*), count(b), count(DISTINCT b), count(DISTINCT a)`, nil},
		{`MATCH (a)-[:KNOWS]->(b) WHERE b.age = 71 RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS]->(b) WHERE b.age <> 71 RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS]->(b) WHERE b.age IS NULL RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS]->(b) WHERE b.age IS NOT NULL RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS]->(b) WHERE exists(b.age) RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS]->(b) WHERE b.name > 'c' RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS]->(b) WHERE b.name = $n RETURN count(*)`, map[string]any{"n": "bob"}},
		{`MATCH (a)-[:KNOWS]->(b) WHERE b.vip = true RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS]->(b) WHERE b.score > 9 RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS]->(b) WHERE a.age < 40 AND b.age > 70 RETURN count(*)`, nil},
		{`MATCH (a)-[r:KNOWS]->(b) WHERE r.since > 2000 RETURN count(*), count(r), count(DISTINCT r)`, nil},
		{`MATCH (a:Person {name: 'ann'})-[:KNOWS]->(b) RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS {since: 2013}]->(b) RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS|LIKES]->(b) RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS|LIKES]->(b) WHERE b.age > 70 RETURN count(*) AS n`, nil},
		{`MATCH (a)<-[:KNOWS]-(b) WHERE b.age > 70 RETURN count(*)`, nil},
		{`MATCH (a)-[]->(b) RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS]->(b) WHERE 70 < b.age RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS]->(b) WHERE b.age > -10 RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS]->(b) WHERE b.age > -$x RETURN count(*)`, map[string]any{"x": 10}},
		{`MATCH (a:Person) WHERE a.age > 70 RETURN count(*), count(a), count(DISTINCT a)`, nil},
		{`MATCH (a:Person) WHERE a.name = 'ann' RETURN count(*)`, nil},
		{`MATCH (:Person)-[:KNOWS]->(b) WHERE b.age > 70 RETURN count(*)`, nil},
		{`MATCH (a:Person)-[:KNOWS]->(:Person) RETURN count(*)`, nil},
		// Fallback shapes: still equal, via the general path.
		{`MATCH (a)-[:KNOWS]-(b) WHERE b.age > 70 RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS]->(b) WHERE b.age > 70 OR b.age < 0 RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS]->(b) WHERE b.name STARTS WITH 'a' RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS]->(b) WHERE b.age > 70 RETURN count(*) ORDER BY count(*)`, nil},
		{`MATCH (a)-[:KNOWS]->(b) WHERE b.age > 70 RETURN DISTINCT count(*)`, nil},
		{`MATCH (a)-[:KNOWS]->(b) WHERE b.age > 70 RETURN b.name`, nil},
		{`MATCH (a)-[:KNOWS*1..2]->(b) RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS]->(b)-[:KNOWS]->(c) RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS]->(b) WHERE b.age > $missing RETURN count(*)`, nil},
		{`MATCH (a)-[:KNOWS]->(b) WHERE b.age IN [71, 72] RETURN count(*)`, nil},
	}
	for _, c := range cases {
		want := generalResult(t, g, db, c.q, c.params)
		got := fastResult(t, g, c.q, c.params)
		// Error wording may differ between compile-time and match-time
		// prefixes; compare only that both failed in that case.
		if strings.Contains(want, "-error:") || strings.Contains(got, "-error:") {
			if !(strings.Contains(want, "-error:") && strings.Contains(got, "-error:")) {
				t.Errorf("%s params=%v\n fast    %s\n general %s", c.q, c.params, got, want)
			}
			continue
		}
		if got != want {
			t.Errorf("%s params=%v\n fast    %s\n general %s", c.q, c.params, got, want)
		}
	}

	// The bench shape takes the fast path; fallback shapes do not.
	if g.fastPlanFor(`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > 70 RETURN count(*)`) == nil {
		t.Error("filter-count shape should have a fast plan")
	}
	for _, q := range []string{
		`MATCH (a)-[:KNOWS]-(b) RETURN count(*)`,
		`MATCH (a)-[:KNOWS]->(b) RETURN b.name`,
		`MATCH (a)-[:KNOWS*1..2]->(b) RETURN count(*)`,
		`MATCH (a)-[:KNOWS]->(b) WHERE b.age > 70 OR b.age < 0 RETURN count(*)`,
		`MATCH (a)-[:KNOWS]->(b) RETURN count(*) LIMIT 1`,
		`MATCH (a)-[:KNOWS]->(a) RETURN count(*)`,
	} {
		if g.fastPlanFor(q) != nil {
			t.Errorf("%s should not have a fast plan", q)
		}
	}
}

// Clean data (no malformed/complex props to force fallback): the fast
// path itself, not the fallback, must produce the general answer for
// string/bool/null/numeric comparisons.
func TestFastCountCleanEquivalence(t *testing.T) {
	g, db := newGraph(t)
	ctx := context.Background()
	props := []map[string]any{
		{"name": "ann", "age": 30, "vip": true, "score": 1.5},
		{"name": "Bob", "age": "71", "vip": false},
		{"name": "cat", "age": 71.0},
		{"name": "dan", "age": nil},
		{"name": "eve"},
		{"name": "fin", "age": 0, "vip": 1},
	}
	ids := make([]int64, len(props))
	for i, pr := range props {
		ids[i], _ = g.AddNode(ctx, "Person", pr)
	}
	for i := range ids {
		for _, j := range []int{(i + 1) % len(ids), (i + 2) % len(ids)} {
			if _, err := g.AddEdge(ctx, ids[i], ids[j], "KNOWS", map[string]any{"w": i}); err != nil {
				t.Fatal(err)
			}
		}
	}
	queries := []string{
		`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > 70 RETURN count(*)`,
		`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age = '71' RETURN count(*)`,
		`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age = 71 RETURN count(*)`,
		`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.vip = true RETURN count(*)`,
		`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.vip = 1 RETURN count(*)`,
		`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.name < 'c' RETURN count(*)`,
		`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age IS NULL RETURN count(*)`,
		`MATCH (a:Person)-[:KNOWS]->(b) WHERE b.score >= 1.5 RETURN count(*)`,
		`MATCH (a)-[r:KNOWS]->(b) WHERE r.w >= 3 RETURN count(*), count(DISTINCT a), count(DISTINCT b)`,
		`MATCH (a:Person) WHERE a.age <= 71 RETURN count(*)`,
	}
	for _, q := range queries {
		if g.fastPlanFor(q) == nil {
			t.Errorf("%s should have a fast plan", q)
		}
		if got, want := fastResult(t, g, q, nil), generalResult(t, g, db, q, nil); got != want {
			t.Errorf("%s\n fast    %s\n general %s", q, got, want)
		}
	}
	// Concurrent use of one cached plan.
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				rows, err := g.Match(ctx, `MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > 70 RETURN count(*)`, nil)
				if err != nil {
					t.Error(err)
					return
				}
				for _, ok := rows.Next(); ok; _, ok = rows.Next() {
				}
			}
		}()
	}
	wg.Wait()
}
