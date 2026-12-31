package graph

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"slices"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
)

// The walk must return what the compiled SQL returns, including with loops,
// cycles, mixed types, both directions, labels and missing nodes.
func TestWalkMatchesSQL(t *testing.T) {
	ctx := context.Background()
	db, err := cqlite.Open(filepath.Join(t.TempDir(), "g.cq"), cqlite.Options{SyncPolicy: cqlite.SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	g, err := Open(ctx, db, "g")
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(11))
	const n = 40
	for i := 1; i <= n; i++ {
		label := []string{"A", "B"}[rng.Intn(2)]
		props := map[string]any{"name": fmt.Sprint("n", i%30), "w": i % 3}
		if _, err := db.Exec(ctx, fmt.Sprintf(`INSERT INTO %s (id, label, props) VALUES (?, ?, ?)`, g.nodes),
			int64(i), label, fmt.Sprintf(`{"name":%q,"w":%d}`, props["name"], props["w"])); err != nil {
			t.Fatal(err)
		}
	}
	for range 90 {
		src, dst := int64(1+rng.Intn(n)), int64(1+rng.Intn(n))
		if rng.Intn(8) == 0 {
			dst = src
		}
		if _, err := g.AddEdge(ctx, src, dst, []string{"E", "F"}[rng.Intn(2)], nil); err != nil {
			t.Fatal(err)
		}
	}
	values := func(rows *cqlite.Rows) []string {
		var out []string
		for row, ok := rows.Next(); ok; row, ok = rows.Next() {
			out = append(out, fmt.Sprint(row[0]))
		}
		slices.Sort(out)
		return out
	}
	queries := []string{
		"MATCH (a)-[:E*1..1]->(b) WHERE id(a) = $s RETURN DISTINCT b.name",
		"MATCH (a)-[:E*1..3]->(b) WHERE id(a) = $s RETURN DISTINCT b.name",
		"MATCH (a:A)-[:E|F*1..2]->(b:B) WHERE id(a) = $s RETURN DISTINCT b.w",
		"MATCH (a)<-[*1..3]-(b) WHERE id(a) = $s RETURN DISTINCT b.name AS who",
	}
	for _, q := range queries {
		plan := g.walkPlanFor(q)
		if plan == nil {
			t.Fatalf("no walk plan for %s", q)
		}
		for s := 0; s <= n+1; s++ {
			params := map[string]any{"s": int64(s)}
			fast, ok := g.execWalk(ctx, plan, params)
			if !ok {
				t.Fatalf("walk declined %s", q)
			}
			sql, args, err := g.Compile(q, params)
			if err != nil {
				t.Fatal(err)
			}
			slow, err := db.Query(ctx, sql, args...)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(fast.Columns, slow.Columns) {
				t.Fatalf("columns %v, want %v", fast.Columns, slow.Columns)
			}
			if a, b := values(fast), values(slow); !slices.Equal(a, b) {
				t.Fatalf("%s from %d: walk %v, sql %v", q, s, a, b)
			}
		}
	}
}
