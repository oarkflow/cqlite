package replica

import (
	"context"
	"testing"
	"time"

	cqlite "github.com/oarkflow/cqlite"
)

// buildSet opens a Set for one member of an in-process replica.Network and
// returns it along with its DB, for router tests that need several.
func buildSet(t *testing.T, net *Network, id string, members []string) (*Set, *cqlite.DB) {
	t.Helper()
	d := mustDB(t)
	d.Exec(context.Background(), `CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)`)
	d.EnableChangeLog(context.Background(), "items")
	lt := &lateTransport{}
	s, err := Open(Config{ID: id, Members: members, DB: d, Transport: lt, HeartbeatInterval: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	lt.set(net.Join(id, s))
	s.Start()
	t.Cleanup(s.Close)
	return s, d
}

// Query is load-balanced across replicas within MaxLag; Exec always goes
// to the primary.
func TestRouterSplitsReadsAndWrites(t *testing.T) {
	ctx := context.Background()
	net := NewNetwork()
	ids := []string{"primary", "r1", "r2"}
	sets := map[string]*Set{}
	dbs := map[string]*cqlite.DB{}
	for _, id := range ids {
		sets[id], dbs[id] = buildSet(t, net, id, ids)
	}

	members := map[string]Writer{}
	for id, d := range dbs {
		members[id] = d
	}
	r, err := NewRouter(RouterConfig{Set: sets["primary"], Members: members, RefreshInterval: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	r.Start()
	defer r.Close()

	if _, err := r.Exec(ctx, `INSERT INTO items VALUES (1, 'a')`); err != nil {
		t.Fatal(err)
	}
	waitFor(t, time.Second, func() bool { return count(t, dbs["r1"]) == 1 && count(t, dbs["r2"]) == 1 })
	r.Refresh(ctx)

	seen := map[string]bool{}
	for i := 0; i < 20; i++ {
		if id := r.pick(); id != "" {
			seen[id] = true
		}
	}
	if !seen["r1"] || !seen["r2"] {
		t.Fatalf("round robin should have used both replicas, saw %v", seen)
	}
	if rows, err := r.Query(ctx, `SELECT 1`); err != nil {
		t.Fatal(err)
	} else if _, ok := rows.Next(); !ok {
		t.Fatal("expected a row from SELECT 1")
	}

	// Exec must never land on a replica: insert through the router again
	// and confirm the primary (not a replica) got the direct write.
	if _, err := r.Exec(ctx, `INSERT INTO items VALUES (2, 'b')`); err != nil {
		t.Fatal(err)
	}
	if n := count(t, dbs["primary"]); n != 2 {
		t.Fatalf("primary has %d rows, want 2", n)
	}
}

// MaxLag excludes a replica that has fallen too far behind.
func TestRouterRespectsMaxLag(t *testing.T) {
	ctx := context.Background()
	net := NewNetwork()
	ids := []string{"primary", "fresh", "stale"}
	sets := map[string]*Set{}
	dbs := map[string]*cqlite.DB{}
	for _, id := range ids {
		sets[id], dbs[id] = buildSet(t, net, id, ids)
	}

	for i := 1; i <= 20; i++ {
		if _, err := dbs["primary"].Exec(ctx, `INSERT INTO items VALUES (?, 'x')`, int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, time.Second, func() bool { return count(t, dbs["fresh"]) == 20 && count(t, dbs["stale"]) == 20 })

	// Force "stale"'s reported cursor far behind the primary's: deterministic,
	// rather than racing a real partition against the heartbeat that would
	// otherwise catch it back up.
	if err := dbs["stale"].SetLogCursor(ctx, "sync:primary", 1); err != nil {
		t.Fatal(err)
	}

	members := map[string]Writer{"primary": dbs["primary"], "fresh": dbs["fresh"], "stale": dbs["stale"]}
	r, err := NewRouter(RouterConfig{Set: sets["primary"], Members: members, MaxLag: 5})
	if err != nil {
		t.Fatal(err)
	}
	r.Refresh(ctx)

	for i := 0; i < 10; i++ {
		id := r.pick()
		if id == "stale" {
			t.Fatalf("router picked the stale replica despite MaxLag=%d", r.cfg.MaxLag)
		}
	}
}
