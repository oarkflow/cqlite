package cqlite

import (
	"context"
	"testing"
)

// The engine's internal tables are queried constantly (workflow and event
// pollers), so they always look like hot, unindexed tables. The advisor must
// not recommend (or auto-create) indexes on them.
func TestAdvisorIgnoresInternalTables(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	d.EnableQueryStats(0)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, c INTEGER)`)
	if err := d.EnableEvents(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		d.Query(ctx, `SELECT * FROM t WHERE c = 1`)
		d.Query(ctx, `SELECT * FROM _cq_deliveries WHERE grp = 'g' AND done = 0`)
		d.Query(ctx, `SELECT * FROM _cq_events WHERE topic = 'x' AND available_at < 5`)
	}
	recs, err := d.RecommendIndexes(ctx, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 || recs[0].Table != "t" {
		t.Fatalf("recommendations = %+v, want only an index on t", recs)
	}
}
