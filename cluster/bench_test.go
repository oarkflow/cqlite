package cluster

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/cluster/raft"
)

func benchGroup(b *testing.B, n int, durable bool) []*Node {
	net := raft.NewNetwork()
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprint("n", i+1)
	}
	var nodes []*Node
	for _, id := range ids {
		db, err := cqlite.Open(":memory:", cqlite.Options{})
		if err != nil {
			b.Fatal(err)
		}
		var st raft.Storage = raft.NewMemoryStorage()
		var rdb *cqlite.DB
		if durable {
			rdb, err = cqlite.Open(filepath.Join(b.TempDir(), "raft"), cqlite.Options{})
			if err != nil {
				b.Fatal(err)
			}
			if st, err = NewDBStorage(rdb); err != nil {
				b.Fatal(err)
			}
		}
		lt := &lateTransport{}
		nd, err := Open(Config{ID: id, Peers: ids, DB: db, Storage: st, Transport: lt, ElectionTimeout: 150 * time.Millisecond, SnapshotThreshold: -1})
		if err != nil {
			b.Fatal(err)
		}
		lt.set(net.Join(id, nd.RaftHandler()))
		nodes = append(nodes, nd)
		b.Cleanup(func() {
			nd.Close()
			db.Close()
			if rdb != nil {
				rdb.Close()
			}
		})
	}
	for _, nd := range nodes {
		nd.Start()
	}
	return nodes
}

func leaderOf(b *testing.B, nodes []*Node) *Node {
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		for _, n := range nodes {
			if n.Raft().IsLeader() {
				return n
			}
		}
	}
	b.Fatal("no leader")
	return nil
}

func benchExec(b *testing.B, size int, durable bool) {
	nodes := benchGroup(b, size, durable)
	l := leaderOf(b, nodes)
	ctx := context.Background()
	if _, err := l.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := l.Exec(ctx, `INSERT INTO t VALUES (?, ?)`, int64(i+1), int64(i)); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "writes/s")
}

func BenchmarkClusterExecSingleNode(b *testing.B)       { benchExec(b, 1, false) }
func BenchmarkClusterExec3NodesMemoryLog(b *testing.B)  { benchExec(b, 3, false) }
func BenchmarkClusterExec3NodesDurableLog(b *testing.B) { benchExec(b, 3, true) }
func BenchmarkClusterExec5NodesMemoryLog(b *testing.B)  { benchExec(b, 5, false) }

func BenchmarkClusterLinearizableRead(b *testing.B) {
	nodes := benchGroup(b, 3, false)
	l := leaderOf(b, nodes)
	ctx := context.Background()
	l.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY)`)
	l.Exec(ctx, `INSERT INTO t VALUES (1)`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := l.Query(ctx, Linearizable, `SELECT id FROM t`)
		if err != nil {
			b.Fatal(err)
		}
		rows.Next()
	}
}

func BenchmarkClusterStaleRead(b *testing.B) {
	nodes := benchGroup(b, 3, false)
	l := leaderOf(b, nodes)
	ctx := context.Background()
	l.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY)`)
	l.Exec(ctx, `INSERT INTO t VALUES (1)`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, _ := l.Query(ctx, Stale, `SELECT id FROM t`)
		rows.Next()
	}
}
