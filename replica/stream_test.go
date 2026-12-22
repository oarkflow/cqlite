package replica

import (
	"context"
	"sync"
	"testing"
	"time"

	cqlite "github.com/oarkflow/cqlite"
)

// lateTransport lets a Set be opened before the Network it will join
// exists (Join needs the Set as a Handler, so there's a chicken-and-egg
// problem otherwise): it forwards to whatever Transport is set later.
type lateTransport struct {
	mu sync.Mutex
	t  Transport
}

func (l *lateTransport) set(t Transport) { l.mu.Lock(); l.t = t; l.mu.Unlock() }
func (l *lateTransport) get() Transport  { l.mu.Lock(); defer l.mu.Unlock(); return l.t }
func (l *lateTransport) Push(ctx context.Context, to string, req PushRequest) (PushResponse, error) {
	return l.get().Push(ctx, to, req)
}
func (l *lateTransport) Status(ctx context.Context, to string) (StatusResponse, error) {
	return l.get().Status(ctx, to)
}

func mustDB(t *testing.T) *cqlite.DB {
	t.Helper()
	d, err := cqlite.Open(":memory:", cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

func count(t *testing.T, d *cqlite.DB) int64 {
	t.Helper()
	rows, err := d.Query(context.Background(), `SELECT count(*) FROM items`)
	if err != nil {
		t.Fatal(err)
	}
	r, ok := rows.Next()
	if !ok {
		t.Fatal("no row")
	}
	return r[0].(int64)
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("condition not met within %s", timeout)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Basic master-slave replication, no automatic failover: a primary and two
// replicas, writes on the primary show up on both, and Status reports lag.
func TestMasterSlaveReplication(t *testing.T) {
	ctx := context.Background()
	net := NewNetwork()
	ids := []string{"primary", "r1", "r2"}
	dbs := map[string]*cqlite.DB{}
	sets := map[string]*Set{}

	for _, id := range ids {
		d := mustDB(t)
		d.Exec(ctx, `CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)`)
		if err := d.EnableChangeLog(ctx, "items"); err != nil {
			t.Fatal(err)
		}
		dbs[id] = d
	}
	for _, id := range ids {
		lt := &lateTransport{}
		s, err := Open(Config{ID: id, Members: ids, DB: dbs[id], Transport: lt, HeartbeatInterval: 20 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		lt.set(net.Join(id, s))
		sets[id] = s
		s.Start()
	}
	defer func() {
		for _, s := range sets {
			s.Close()
		}
	}()

	if sets["primary"].Role() != "primary" {
		t.Fatalf("expected primary to be primary, got %s", sets["primary"].Role())
	}
	if sets["r1"].Role() != "replica" {
		t.Fatalf("expected r1 to be replica, got %s", sets["r1"].Role())
	}

	for i := 1; i <= 50; i++ {
		if _, err := dbs["primary"].Exec(ctx, `INSERT INTO items VALUES (?, ?)`, int64(i), "v"); err != nil {
			t.Fatal(err)
		}
	}

	waitFor(t, 2*time.Second, func() bool { return count(t, dbs["r1"]) == 50 && count(t, dbs["r2"]) == 50 })

	waitFor(t, 2*time.Second, func() bool {
		st := sets["primary"].Status()
		if len(st.Replicas) != 2 {
			return false
		}
		for _, rs := range st.Replicas {
			if rs.Cursor == 0 || !rs.Reachable {
				return false
			}
		}
		return true
	})
}

// A replica configured with no EpochSource never promotes itself; it waits
// for the operator to call Promote.
func TestManualPromotion(t *testing.T) {
	ctx := context.Background()
	net := NewNetwork()
	ids := []string{"primary", "r1"}
	dbs := map[string]*cqlite.DB{}
	sets := map[string]*Set{}
	for _, id := range ids {
		d := mustDB(t)
		d.Exec(ctx, `CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)`)
		d.EnableChangeLog(ctx, "items")
		dbs[id] = d
	}
	for _, id := range ids {
		lt := &lateTransport{}
		s, err := Open(Config{ID: id, Members: ids, DB: dbs[id], Transport: lt, HeartbeatInterval: 20 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		lt.set(net.Join(id, s))
		sets[id] = s
		s.Start()
	}
	defer func() {
		for _, s := range sets {
			s.Close()
		}
	}()

	dbs["primary"].Exec(ctx, `INSERT INTO items VALUES (1, 'v')`)
	waitFor(t, time.Second, func() bool { return count(t, dbs["r1"]) == 1 })

	net.Leave("primary")
	time.Sleep(100 * time.Millisecond)
	if sets["r1"].Role() != "replica" {
		t.Fatalf("replica should not auto-promote without an EpochSource, got %s", sets["r1"].Role())
	}

	sets["r1"].Promote()
	if sets["r1"].Role() != "primary" {
		t.Fatalf("expected r1 to be primary after manual Promote, got %s", sets["r1"].Role())
	}
	if _, err := dbs["r1"].Exec(ctx, `INSERT INTO items VALUES (2, 'v')`); err != nil {
		t.Fatal(err)
	}
}
