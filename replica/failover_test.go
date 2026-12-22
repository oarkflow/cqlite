package replica

import (
	"context"
	"testing"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/cluster"
	"github.com/oarkflow/cqlite/cluster/raft"
)

// newWitnessGroup starts a 3-node in-process cluster.Node group that holds
// nothing but the fencing epoch, and wraps it as an EpochSource.
func newWitnessGroup(t *testing.T) *WitnessGroup {
	t.Helper()
	net := raft.NewNetwork()
	ids := []string{"w0", "w1", "w2"}
	var nodes []*cluster.Node
	for _, id := range ids {
		d, err := cqlite.Open(":memory:", cqlite.Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { d.Close() })
		lt := &witnessLateTransport{}
		n, err := cluster.Open(cluster.Config{
			ID: id, Peers: ids, DB: d, Storage: raft.NewMemoryStorage(), Transport: lt,
			ElectionTimeout: 100 * time.Millisecond, SnapshotThreshold: 500,
		})
		if err != nil {
			t.Fatal(err)
		}
		lt.set(net.Join(id, n.RaftHandler()))
		t.Cleanup(n.Close)
		n.Start()
		nodes = append(nodes, n)
	}
	g, err := NewWitnessGroup(nodes...)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

type witnessLateTransport struct {
	t raft.Transport
}

func (l *witnessLateTransport) set(t raft.Transport) { l.t = t }
func (l *witnessLateTransport) RequestVote(ctx context.Context, to string, r raft.VoteRequest) (raft.VoteResponse, error) {
	return l.t.RequestVote(ctx, to, r)
}
func (l *witnessLateTransport) AppendEntries(ctx context.Context, to string, r raft.AppendRequest) (raft.AppendResponse, error) {
	return l.t.AppendEntries(ctx, to, r)
}
func (l *witnessLateTransport) InstallSnapshot(ctx context.Context, to string, r raft.SnapshotRequest) (raft.SnapshotResponse, error) {
	return l.t.InstallSnapshot(ctx, to, r)
}

// Killing the primary promotes the most caught-up replica, and the old
// primary, if it comes back, is fenced off rather than accepted again.
func TestAutomaticFailover(t *testing.T) {
	ctx := context.Background()
	witness := newWitnessGroup(t)

	net := NewNetwork()
	ids := []string{"primary", "r1", "r2"}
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
		s, err := Open(Config{
			ID: id, Members: ids, DB: dbs[id], Transport: lt, Epoch: witness,
			HeartbeatInterval: 20 * time.Millisecond, FailoverAfter: 100 * time.Millisecond,
		})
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

	for i := 1; i <= 20; i++ {
		if _, err := dbs["primary"].Exec(ctx, `INSERT INTO items VALUES (?, ?)`, int64(i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, time.Second, func() bool { return count(t, dbs["r1"]) == 20 && count(t, dbs["r2"]) == 20 })

	oldPrimary := sets["primary"]
	oldEpoch := oldPrimary.Epoch()
	oldPrimary.Close() // stop it outright: Leave alone wouldn't stop its own goroutine from still pushing
	net.Leave("primary")

	var newPrimaryID string
	waitFor(t, 3*time.Second, func() bool {
		for _, id := range []string{"r1", "r2"} {
			if sets[id].Role() == "primary" {
				newPrimaryID = id
				return true
			}
		}
		return false
	})
	t.Logf("promoted: %s", newPrimaryID)

	// The acknowledged writes (all 20) must have survived onto whichever
	// replica won promotion.
	if got := count(t, dbs[newPrimaryID]); got != 20 {
		t.Fatalf("new primary %s has %d rows, want 20", newPrimaryID, got)
	}

	// New writes go to the new primary and reach the surviving replica.
	if _, err := dbs[newPrimaryID].Exec(ctx, `INSERT INTO items VALUES (21, 'v')`); err != nil {
		t.Fatal(err)
	}
	survivor := "r1"
	if newPrimaryID == "r1" {
		survivor = "r2"
	}
	waitFor(t, time.Second, func() bool { return count(t, dbs[survivor]) == 21 })

	// If the old primary came back and pushed at its old (now stale) epoch,
	// the new primary must reject it rather than apply it, and tell it the
	// epoch has moved on.
	resp := sets[newPrimaryID].HandlePush(PushRequest{From: "primary", Epoch: oldEpoch, UpTo: 999, Entries: nil})
	if resp.Err == "" {
		t.Fatalf("expected the new primary to reject a push at the stale epoch %d", oldEpoch)
	}
	if resp.Epoch <= oldEpoch {
		t.Fatalf("expected the rejection to report a newer epoch than %d, got %d", oldEpoch, resp.Epoch)
	}
}
