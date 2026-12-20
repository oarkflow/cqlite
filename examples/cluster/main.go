// A three-node replicated database that survives losing a machine.
//
// Scenario: a single database file is a single point of failure. Here three
// nodes replicate every write through Raft consensus: a write is acknowledged
// only once a majority has it, so when the leader dies nothing that was
// acknowledged is lost, and a new leader takes over. The whole cluster runs
// in-process over an in-memory network so you can watch it.
//
// Shows:    cluster.Node, leader election, replicated writes visible on every
//
//	node, crashing the leader, automatic failover, linearizable reads,
//	and the refusal of non-deterministic statements (random()) that
//	would make replicas diverge.
//
// Run:      go run ./examples/cluster
// Expect:   the same count and sum on all three nodes, a new leader after the
//
//	crash with every acknowledged row still present, and an error for
//	random() in a replicated statement.
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	db "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/cluster"
	"github.com/oarkflow/cqlite/cluster/raft"
)

type member struct {
	node *cluster.Node
	db   *db.DB
	lt   *lateT
}

type lateT struct{ t raft.Transport }

func (l *lateT) RequestVote(c context.Context, to string, r raft.VoteRequest) (raft.VoteResponse, error) {
	return l.t.RequestVote(c, to, r)
}
func (l *lateT) AppendEntries(c context.Context, to string, r raft.AppendRequest) (raft.AppendResponse, error) {
	return l.t.AppendEntries(c, to, r)
}
func (l *lateT) InstallSnapshot(c context.Context, to string, r raft.SnapshotRequest) (raft.SnapshotResponse, error) {
	return l.t.InstallSnapshot(c, to, r)
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	ctx := context.Background()
	net := raft.NewNetwork() // in one process; use cluster.HTTPTransport across machines
	ids := []string{"alpha", "beta", "gamma"}
	members := map[string]*member{}
	for _, id := range ids {
		d, err := db.Open(":memory:", db.Options{})
		must(err)
		lt := &lateT{}
		n, err := cluster.Open(cluster.Config{ID: id, Peers: ids, DB: d, Storage: raft.NewMemoryStorage(), Transport: lt,
			ElectionTimeout: 200 * time.Millisecond, SnapshotThreshold: 50})
		must(err)
		lt.t = net.Join(id, n.RaftHandler())
		members[id] = &member{node: n, db: d, lt: lt}
		n.Start()
	}
	leader := func() (string, *cluster.Node) {
		for {
			for id, m := range members {
				if m.node.Raft().IsLeader() {
					return id, m.node
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	exec := func(sql string, args ...any) {
		for {
			_, l := leader()
			_, err := l.Exec(ctx, sql, args...)
			var nl *raft.NotLeaderError
			if err == nil {
				return
			}
			if !errors.As(err, &nl) {
				panic(err)
			}
		}
	}
	count := func(id string) any {
		rows, _ := members[id].node.Query(ctx, cluster.Stale, `SELECT count(*), sum(amount) FROM payments`)
		r, _ := rows.Next()
		return r
	}

	id, _ := leader()
	fmt.Println("leader:", id)
	exec(`CREATE TABLE payments (id INTEGER PRIMARY KEY, amount INTEGER)`)
	for i := 1; i <= 100; i++ {
		exec(`INSERT INTO payments VALUES (?, ?)`, int64(i), int64(i))
	}
	time.Sleep(200 * time.Millisecond)
	for _, id := range ids {
		fmt.Printf("  %-5s count, sum = %v\n", id, count(id))
	}

	// Kill the leader: the other two elect a new one and keep accepting writes.
	old, _ := leader()
	fmt.Println("crashing", old)
	members[old].node.Close()
	net.Leave(old)
	delete(members, old)
	for i := 101; i <= 150; i++ {
		exec(`INSERT INTO payments VALUES (?, ?)`, int64(i), int64(i))
	}
	nid, _ := leader()
	fmt.Println("new leader:", nid)
	time.Sleep(200 * time.Millisecond)
	for id := range members {
		fmt.Printf("  %-5s count, sum = %v\n", id, count(id))
	}

	// A linearizable read goes to the leader; a stale read can be served by any node.
	_, l := leader()
	rows, err := l.Query(ctx, cluster.Linearizable, `SELECT max(id) FROM payments`)
	must(err)
	r, _ := rows.Next()
	fmt.Println("linearizable max(id) on the leader:", r[0])

	// Non-deterministic statements are refused, not replicated.
	_, err = l.Exec(ctx, `INSERT INTO payments VALUES (random(), 1)`)
	fmt.Println("random() in a replicated statement:", err)
	for _, m := range members {
		m.node.Close()
	}
}
