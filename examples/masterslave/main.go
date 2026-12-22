// A classic master-slave deployment: one primary, two read replicas, and
// automatic, fenced failover when the primary dies.
//
// Scenario: an order-processing service wants to scale reads across two
// replicas without paying Raft's write-quorum cost for every insert, but
// still wants failover if the primary machine dies. A tiny 3-node witness
// group (cluster.Node, holding nothing but one row) arbitrates who is
// primary; the data itself streams over package replica's push-based log
// shipping, built on the same durable change log EnableChangeLog uses.
//
// Shows:    replica.Set, replica.WitnessGroup, Set.Status (lag per
//
//	replica), killing the primary, automatic promotion of the most
//	caught-up replica with no acknowledged write lost, and the old
//	primary coming back to find itself fenced into a replica.
//
// Run:      go run ./examples/masterslave
package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	db "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/cluster"
	"github.com/oarkflow/cqlite/cluster/raft"
	"github.com/oarkflow/cqlite/replica"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

// lateTransport lets a replica.Set be opened before the in-process Network
// it will join exists: Network.Join needs the Set as a replica.Handler, so
// the Transport has to be filled in just after.
type lateTransport struct {
	mu sync.Mutex
	t  replica.Transport
}

func (l *lateTransport) set(t replica.Transport) { l.mu.Lock(); l.t = t; l.mu.Unlock() }
func (l *lateTransport) get() replica.Transport  { l.mu.Lock(); defer l.mu.Unlock(); return l.t }
func (l *lateTransport) Push(ctx context.Context, to string, req replica.PushRequest) (replica.PushResponse, error) {
	return l.get().Push(ctx, to, req)
}
func (l *lateTransport) Status(ctx context.Context, to string) (replica.StatusResponse, error) {
	return l.get().Status(ctx, to)
}

// raftLateTransport is the same trick, one level down, for the witness
// group's own Raft RPCs (see examples/cluster for the identical pattern).
type raftLateTransport struct{ t raft.Transport }

func (l *raftLateTransport) RequestVote(ctx context.Context, to string, r raft.VoteRequest) (raft.VoteResponse, error) {
	return l.t.RequestVote(ctx, to, r)
}
func (l *raftLateTransport) AppendEntries(ctx context.Context, to string, r raft.AppendRequest) (raft.AppendResponse, error) {
	return l.t.AppendEntries(ctx, to, r)
}
func (l *raftLateTransport) InstallSnapshot(ctx context.Context, to string, r raft.SnapshotRequest) (raft.SnapshotResponse, error) {
	return l.t.InstallSnapshot(ctx, to, r)
}

func count(d *db.DB) int64 {
	rows, err := d.Query(context.Background(), `SELECT count(*) FROM orders`)
	must(err)
	r, _ := rows.Next()
	return r[0].(int64)
}

func main() {
	ctx := context.Background()

	// ---- A 3-node witness group: just the fencing epoch, no data --------
	wnet := raft.NewNetwork()
	wIDs := []string{"w0", "w1", "w2"}
	var witnessNodes []*cluster.Node
	for _, id := range wIDs {
		wd, err := db.Open(":memory:", db.Options{})
		must(err)
		lt := &raftLateTransport{}
		n, err := cluster.Open(cluster.Config{
			ID: id, Peers: wIDs, DB: wd, Storage: raft.NewMemoryStorage(), Transport: lt,
			ElectionTimeout: 100 * time.Millisecond, SnapshotThreshold: 500,
		})
		must(err)
		lt.t = wnet.Join(id, n.RaftHandler())
		n.Start()
		witnessNodes = append(witnessNodes, n)
	}
	witness, err := replica.NewWitnessGroup(witnessNodes...)
	must(err)
	fmt.Println("witness group elected a leader; ready to arbitrate failover")

	// ---- The data plane: one primary, two replicas -----------------------
	net := replica.NewNetwork()
	ids := []string{"primary", "replica-a", "replica-b"}
	dbs := map[string]*db.DB{}
	sets := map[string]*replica.Set{}
	for _, id := range ids {
		d, err := db.Open(":memory:", db.Options{})
		must(err)
		_, err = d.Exec(ctx, `CREATE TABLE orders (id INTEGER PRIMARY KEY, customer TEXT, total_cents INTEGER)`)
		must(err)
		must(d.EnableChangeLog(ctx, "orders"))
		dbs[id] = d

		lt := &lateTransport{}
		s, err := replica.Open(replica.Config{
			ID: id, Members: ids, DB: d, Transport: lt, Epoch: witness,
			HeartbeatInterval: 50 * time.Millisecond, FailoverAfter: 300 * time.Millisecond,
		})
		must(err)
		lt.set(net.Join(id, s))
		sets[id] = s
		s.Start()
	}

	fmt.Printf("primary is %q, replicas are %q and %q\n", sets["primary"].Primary(), ids[1], ids[2])

	for i := 1; i <= 30; i++ {
		_, err := dbs["primary"].Exec(ctx, `INSERT INTO orders VALUES (?, ?, ?)`, int64(i), "customer", int64(i*100))
		must(err)
	}
	time.Sleep(300 * time.Millisecond)
	fmt.Printf("wrote 30 orders to the primary\n")
	fmt.Printf("  primary:   %d rows\n", count(dbs["primary"]))
	fmt.Printf("  replica-a: %d rows\n", count(dbs["replica-a"]))
	fmt.Printf("  replica-b: %d rows\n", count(dbs["replica-b"]))

	st := sets["primary"].Status()
	fmt.Println("replication lag as the primary sees it:")
	for _, rs := range st.Replicas {
		fmt.Printf("  %-10s cursor %d, lag %d entries, reachable %v\n", rs.ID, rs.Cursor, rs.Lag, rs.Reachable)
	}

	// ---- Kill the primary --------------------------------------------------
	fmt.Println("\ncrashing the primary...")
	sets["primary"].Close()
	net.Leave("primary")

	var newPrimary string
	for {
		for _, id := range []string{"replica-a", "replica-b"} {
			if sets[id].Role() == "primary" {
				newPrimary = id
			}
		}
		if newPrimary != "" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	fmt.Printf("%s was promoted to primary\n", newPrimary)
	fmt.Printf("  %s has %d rows (all 30 acknowledged orders survived)\n", newPrimary, count(dbs[newPrimary]))

	survivor := "replica-a"
	if newPrimary == "replica-a" {
		survivor = "replica-b"
	}
	_, err = dbs[newPrimary].Exec(ctx, `INSERT INTO orders VALUES (31, 'customer', 3100)`)
	must(err)
	time.Sleep(300 * time.Millisecond)
	fmt.Printf("wrote order 31 to the new primary %s; %s now has %d rows\n", newPrimary, survivor, count(dbs[survivor]))

	// ---- The old primary comes back: it must find itself fenced -----------
	fmt.Println("\nold primary rejoins the network as a fresh process would...")
	lt := &lateTransport{}
	oldPrimary, err := replica.Open(replica.Config{
		ID: "primary", Members: ids, DB: dbs["primary"], Transport: lt, Epoch: witness,
		HeartbeatInterval: 50 * time.Millisecond, FailoverAfter: 300 * time.Millisecond,
	})
	must(err)
	lt.set(net.Join("primary", oldPrimary))
	oldPrimary.Start()
	defer oldPrimary.Close()
	fmt.Printf("old primary's role on rejoining: %s (defers to %s)\n", oldPrimary.Role(), oldPrimary.Primary())

	for _, s := range sets {
		s.Close()
	}
	for _, n := range witnessNodes {
		n.Close()
	}
}
