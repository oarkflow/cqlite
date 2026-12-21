package graph

import (
	"context"
	"fmt"
	"math/rand"
	"testing"
)

func benchGraph(b *testing.B, n, deg int) (*Graph, []int64) {
	g, _ := newGraph(b)
	ctx := context.Background()
	ids := make([]int64, n)
	for i := range ids {
		ids[i], _ = g.AddNode(ctx, "Person", map[string]any{"name": fmt.Sprint("p", i), "age": i % 80})
	}
	rnd := rand.New(rand.NewSource(1))
	for i := range ids {
		for k := 0; k < deg; k++ {
			g.AddEdge(ctx, ids[i], ids[rnd.Intn(n)], "KNOWS", nil)
		}
	}
	return g, ids
}

func BenchmarkMatch(b *testing.B) {
	g, ids := benchGraph(b, 5000, 5)
	ctx := context.Background()
	run := func(name, q string, params func(i int) map[string]any) {
		b.Run(name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				rows, err := g.Match(ctx, q, params(i))
				if err != nil {
					b.Fatal(err)
				}
				for _, ok := rows.Next(); ok; _, ok = rows.Next() {
				}
			}
		})
	}
	pick := func(i int) map[string]any { return map[string]any{"id": ids[(i*7919)%len(ids)]} }
	run("neighbours-by-id", `MATCH (a)-[:KNOWS]->(b) WHERE id(a) = $id RETURN b.name`, pick)
	run("two-hop-by-id", `MATCH (a)-[:KNOWS]->(b)-[:KNOWS]->(c) WHERE id(a) = $id RETURN count(DISTINCT c)`, pick)
	run("reach-1..3", `MATCH (a)-[:KNOWS*1..3]->(b) WHERE id(a) = $id RETURN count(DISTINCT b)`, pick)
	run("filter-count", `MATCH (a:Person)-[:KNOWS]->(b) WHERE b.age > 70 RETURN count(*)`, func(int) map[string]any { return nil })
	b.Run("shortest-path", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			g.ShortestPath(ctx, ids[i%len(ids)], ids[(i*31+7)%len(ids)], 8, false, "KNOWS")
		}
	})
}
