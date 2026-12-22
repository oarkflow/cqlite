package replica

import (
	"context"
	"testing"
	"time"

	cqlite "github.com/oarkflow/cqlite"
)

// A delayed replica acknowledges a pushed batch right away (so the primary
// doesn't keep resending it) but only applies it, and so only shows it to
// queries, once Config.ApplyDelay has passed.
func TestDelayedReplicaAppliesLate(t *testing.T) {
	ctx := context.Background()
	net := NewNetwork()
	ids := []string{"primary", "delayed"}
	dbs := map[string]*cqlite.DB{}
	sets := map[string]*Set{}
	for _, id := range ids {
		d := mustDB(t)
		d.Exec(ctx, `CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)`)
		d.EnableChangeLog(ctx, "items")
		dbs[id] = d
	}
	for _, id := range ids {
		delay := time.Duration(0)
		if id == "delayed" {
			delay = 300 * time.Millisecond
		}
		lt := &lateTransport{}
		s, err := Open(Config{ID: id, Members: ids, DB: dbs[id], Transport: lt, HeartbeatInterval: 20 * time.Millisecond, ApplyDelay: delay})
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

	start := time.Now()
	if _, err := dbs["primary"].Exec(ctx, `INSERT INTO items VALUES (1, 'v')`); err != nil {
		t.Fatal(err)
	}

	// The primary must stop resending once the delayed replica has
	// acknowledged receipt, well before the delay elapses.
	waitFor(t, 200*time.Millisecond, func() bool {
		st := sets["primary"].Status()
		for _, rs := range st.Replicas {
			if rs.ID == "delayed" && rs.Cursor > 0 {
				return true
			}
		}
		return false
	})
	if count(t, dbs["delayed"]) != 0 {
		t.Fatalf("delayed replica applied the row before ApplyDelay elapsed (after %s)", time.Since(start))
	}

	waitFor(t, 2*time.Second, func() bool { return count(t, dbs["delayed"]) == 1 })
	if elapsed := time.Since(start); elapsed < 300*time.Millisecond {
		t.Fatalf("delayed replica applied after only %s, want >= 300ms", elapsed)
	}
}

// A mid-tier member can forward what it receives from the root primary to
// its own sub-replicas by running a second Set, scoped to {itself, its
// sub-replicas}, over the same DB: entries applied via ApplyRemote are
// themselves logged (with their original origin preserved), so the mid-tier
// member's own Streamer picks them up and cascades them on. This bounds the
// root primary's fan-out to however many mid-tier members it has, however
// deep the tree grows below them.
func TestCascadingReplication(t *testing.T) {
	ctx := context.Background()
	rootNet := NewNetwork()
	leafNet := NewNetwork()

	rootIDs := []string{"root", "mid"}
	leafIDs := []string{"mid", "leaf"}

	dbs := map[string]*cqlite.DB{}
	for _, id := range []string{"root", "mid", "leaf"} {
		d := mustDB(t)
		d.Exec(ctx, `CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)`)
		d.EnableChangeLog(ctx, "items")
		dbs[id] = d
	}

	var sets []*Set
	closeAll := func() {
		for _, s := range sets {
			s.Close()
		}
	}
	defer closeAll()

	// Root tier: root -> mid.
	for _, id := range rootIDs {
		lt := &lateTransport{}
		s, err := Open(Config{ID: id, Members: rootIDs, DB: dbs[id], Transport: lt, HeartbeatInterval: 20 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		lt.set(rootNet.Join(id, s))
		sets = append(sets, s)
		s.Start()
	}
	// Leaf tier: mid -> leaf, over a second Set bound to the same mid DB,
	// on its own network. mid is cfg.Members[0] and there's no EpochSource,
	// so it starts (and stays) primary of this sub-group.
	for _, id := range leafIDs {
		lt := &lateTransport{}
		s, err := Open(Config{ID: id, Members: leafIDs, DB: dbs[id], Transport: lt, HeartbeatInterval: 20 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		lt.set(leafNet.Join(id, s))
		sets = append(sets, s)
		s.Start()
	}

	if _, err := dbs["root"].Exec(ctx, `INSERT INTO items VALUES (1, 'a'), (2, 'b')`); err != nil {
		t.Fatal(err)
	}

	waitFor(t, 2*time.Second, func() bool { return count(t, dbs["mid"]) == 2 })
	waitFor(t, 2*time.Second, func() bool { return count(t, dbs["leaf"]) == 2 })
}
