package shard

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/cluster"
	"github.com/oarkflow/cqlite/cluster/raft"
)

func fill(t testing.TB, r *Router, customers int) {
	t.Helper()
	mustExec(t, r, `INSERT INTO regions VALUES ('eu', 'Europe'), ('us', 'United States')`)
	var vals []string
	var args []any
	for i := 1; i <= customers; i++ {
		vals = append(vals, "(?, ?, ?)")
		args = append(args, i, fmt.Sprint("c", i), []string{"eu", "us"}[i%2])
	}
	mustExec(t, r, `INSERT INTO customers VALUES `+strings.Join(vals, ", "), args...)
	vals, args = nil, nil
	for i := 1; i <= customers*4; i++ {
		vals = append(vals, "(?, ?, ?, ?)")
		args = append(args, i, 1+i%customers, i%97, []string{"open", "paid", "void"}[i%3])
	}
	mustExec(t, r, `INSERT INTO orders VALUES `+strings.Join(vals, ", "), args...)
}

func dump(t testing.TB, r *Router) string {
	var sb strings.Builder
	for _, qq := range []string{
		`SELECT * FROM customers ORDER BY id`, `SELECT * FROM orders ORDER BY id`, `SELECT * FROM regions ORDER BY code`,
		`SELECT status, count(*), sum(amount) FROM orders GROUP BY status ORDER BY 1`,
		`SELECT c.region, count(*) FROM customers c JOIN orders o ON o.customer_id = c.id GROUP BY c.region ORDER BY 1`,
	} {
		fmt.Fprintln(&sb, q(t, r, qq))
	}
	return sb.String()
}

func TestAddShardRebalances(t *testing.T) {
	ctx := context.Background()
	locals := newLocals(t, 4)
	r := newRouter(t, locals[:3])
	fill(t, r, 200)
	before := dump(t, r)

	moved, err := r.AddShard(ctx, locals[3])
	if err != nil {
		t.Fatal(err)
	}
	if moved == 0 || r.Shards() != 4 {
		t.Fatalf("moved %d rows, %d shards", moved, r.Shards())
	}
	if after := dump(t, r); after != before {
		t.Fatalf("data changed by the rebalance")
	}
	// Every row lives on exactly the shard that owns its bucket; none are duplicated.
	var total int64
	for i, s := range locals {
		n := countOn(t, s, "customers")
		if n == 0 {
			t.Errorf("shard %d got no customers", i)
		}
		total += n
	}
	if total != 200 {
		t.Fatalf("customers over shards = %d, want 200 (duplicates or losses)", total)
	}
	if n := countOn(t, locals[3], "regions"); n != 2 {
		t.Errorf("reference table not copied to the new shard: %d rows", n)
	}
	// The new layout is persisted: a fresh router sees it, and the old shard list is refused.
	r2, err := Open(ctx, Config{Shards: locals, Buckets: 64})
	if err != nil {
		t.Fatal(err)
	}
	if dump(t, r2) != before {
		t.Fatal("a reopened router sees different data")
	}
	if _, err := Open(ctx, Config{Shards: locals[:3]}); err == nil {
		t.Fatal("opening with too few shards must fail")
	}
	// Writes keep landing on the right shard.
	mustExec(t, r2, `INSERT INTO customers VALUES (1000, 'new', 'eu')`)
	s, _ := r2.ShardFor("customers", 1000)
	if n := countOn(t, locals[s], "customers"); n == 0 {
		t.Fatal("row not on the owning shard")
	}
	if got := fmt.Sprint(q(t, r2, `SELECT name FROM customers WHERE id = 1000`)); got != "[[new]]" {
		t.Fatalf("got %s", got)
	}
}

// failingBackend fails Batch after n successful calls.
type failingBackend struct {
	Backend
	left atomic.Int64
}

func (f *failingBackend) Batch(ctx context.Context, s []cluster.Stmt) ([]cqlite.Result, error) {
	if strings.HasPrefix(s[0].SQL, "INSERT") && f.left.Add(-1) < 0 {
		return nil, fmt.Errorf("injected failure")
	}
	return f.Backend.Batch(ctx, s)
}

func TestAddShardFailureLeavesTheClusterIntact(t *testing.T) {
	ctx := context.Background()
	locals := newLocals(t, 4)
	r := newRouter(t, locals[:3])
	fill(t, r, 120)
	before := dump(t, r)

	bad := &failingBackend{Backend: locals[3]}
	bad.left.Store(2) // a couple of batches get through, then the copy breaks
	if _, err := r.AddShard(ctx, bad); err == nil {
		t.Fatal("expected the injected failure")
	}
	if r.Shards() != 3 {
		t.Fatalf("failed AddShard left %d shards", r.Shards())
	}
	if dump(t, r) != before {
		t.Fatal("a failed rebalance changed the data")
	}
	if n := countOn(t, locals[3], "customers") + countOn(t, locals[3], "orders"); n != 0 {
		t.Fatalf("partial copy left %d rows on the new shard", n)
	}
	// Try again with a healthy shard.
	if _, err := r.AddShard(ctx, locals[3]); err != nil {
		t.Fatal(err)
	}
	if dump(t, r) != before {
		t.Fatal("data changed by the second attempt")
	}
}

// A router that died between copying and cleaning up is finished by the next one.
func TestInterruptedRebalanceIsRecovered(t *testing.T) {
	ctx := context.Background()
	locals := newLocals(t, 4)
	r := newRouter(t, locals[:3])
	fill(t, r, 120)
	before := dump(t, r)

	// Do the first half of AddShard by hand: copy and flip, then "crash" before cleanup.
	r.mu.Lock()
	n := len(r.shards)
	for _, spec := range r.st.Tables {
		rows, _ := locals[0].Query(ctx, `SELECT sql FROM sqlite_schema WHERE tbl_name = ? AND sql IS NOT NULL`, spec.Name)
		for row, ok := rows.Next(); ok; row, ok = rows.Next() {
			locals[3].Exec(ctx, fmt.Sprint(row[0]))
		}
	}
	r.shards = append(r.shards, locals[3])
	var moving []int
	for b := 0; b < 8; b++ {
		moving = append(moving, b)
	}
	r.st.Moving = &moveState{To: n, Buckets: moving}
	r.persist(ctx)
	if _, err := r.copyBuckets(ctx, n, moving); err != nil {
		t.Fatal(err)
	}
	for _, b := range moving {
		r.st.Owner[b] = n
	}
	r.st.Shards = n + 1
	r.st.Moving.Flipped = true
	r.persist(ctx)
	r.mu.Unlock()
	// Duplicates exist now: originals not yet deleted.
	var total int64
	for _, s := range locals {
		total += countOn(t, s, "customers")
	}
	if total <= 120 {
		t.Fatalf("expected duplicates before cleanup, have %d rows", total)
	}
	r2, err := Open(ctx, Config{Shards: locals, Buckets: 64})
	if err != nil {
		t.Fatal(err)
	}
	if dump(t, r2) != before {
		t.Fatal("recovery did not restore a consistent database")
	}
	total = 0
	for _, s := range locals {
		total += countOn(t, s, "customers")
	}
	if total != 120 {
		t.Fatalf("after recovery %d customers, want 120", total)
	}
}

func TestTrafficDuringRebalance(t *testing.T) {
	ctx := context.Background()
	locals := newLocals(t, 3)
	r := newRouter(t, locals[:2])
	fill(t, r, 100)

	var wg sync.WaitGroup
	var inserted atomic.Int64
	stop := make(chan struct{})
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				id := 10000 + w*100000 + i
				if _, err := r.Exec(ctx, `INSERT INTO customers VALUES (?, 'x', 'eu')`, id); err != nil {
					t.Errorf("insert during rebalance: %v", err)
					return
				}
				inserted.Add(1)
				if _, err := r.Query(ctx, `SELECT count(*) FROM customers`); err != nil {
					t.Errorf("read during rebalance: %v", err)
					return
				}
			}
		}(w)
	}
	time.Sleep(50 * time.Millisecond)
	if _, err := r.AddShard(ctx, locals[2]); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	close(stop)
	wg.Wait()
	want := 100 + inserted.Load()
	if got := q(t, r, `SELECT count(*) FROM customers`)[0][0].(int64); got != want {
		t.Fatalf("count = %d, want %d (rows lost or duplicated by the rebalance)", got, want)
	}
	var sum int64
	for _, s := range locals {
		sum += countOn(t, s, "customers")
	}
	if sum != want {
		t.Fatalf("shards hold %d rows, want %d", sum, want)
	}
}

// ---- replicated shards ----

type lateTransport struct {
	mu sync.Mutex
	t  raft.Transport
}

func (l *lateTransport) get() raft.Transport  { l.mu.Lock(); defer l.mu.Unlock(); return l.t }
func (l *lateTransport) set(t raft.Transport) { l.mu.Lock(); l.t = t; l.mu.Unlock() }
func (l *lateTransport) RequestVote(ctx context.Context, to string, r raft.VoteRequest) (raft.VoteResponse, error) {
	return l.get().RequestVote(ctx, to, r)
}
func (l *lateTransport) AppendEntries(ctx context.Context, to string, r raft.AppendRequest) (raft.AppendResponse, error) {
	return l.get().AppendEntries(ctx, to, r)
}
func (l *lateTransport) InstallSnapshot(ctx context.Context, to string, r raft.SnapshotRequest) (raft.SnapshotResponse, error) {
	return l.get().InstallSnapshot(ctx, to, r)
}

func newReplicatedShard(t testing.TB, name string, size int) (*Replicated, []*cluster.Node) {
	t.Helper()
	net := raft.NewNetwork()
	var ids []string
	for i := 1; i <= size; i++ {
		ids = append(ids, fmt.Sprintf("%s-%d", name, i))
	}
	var nodes []*cluster.Node
	for _, id := range ids {
		db, err := cqlite.Open(":memory:", cqlite.Options{})
		if err != nil {
			t.Fatal(err)
		}
		lt := &lateTransport{}
		n, err := cluster.Open(cluster.Config{ID: id, Peers: ids, DB: db, Storage: raft.NewMemoryStorage(), Transport: lt, ElectionTimeout: 150 * time.Millisecond, SnapshotThreshold: -1})
		if err != nil {
			t.Fatal(err)
		}
		lt.set(net.Join(id, n.RaftHandler()))
		n.Start()
		nodes = append(nodes, n)
		t.Cleanup(func() { n.Close(); db.Close() })
	}
	return NewReplicated(nodes...), nodes
}

func TestReplicatedShardsSurviveALeaderCrash(t *testing.T) {
	ctx := context.Background()
	g1, n1 := newReplicatedShard(t, "a", 3)
	g2, _ := newReplicatedShard(t, "b", 3)
	r := newRouter(t, []Backend{g1, g2})
	fill(t, r, 60)
	before := dump(t, r)

	// Multi-shard transaction over two replicated groups.
	err := r.Atomic(ctx, func(tx *Tx) error {
		if err := tx.Exec(ctx, `UPDATE orders SET amount = amount + 1 WHERE customer_id = 1`); err != nil {
			return err
		}
		return tx.Exec(ctx, `UPDATE orders SET amount = amount + 1 WHERE customer_id = 2`)
	})
	if err != nil {
		t.Fatal(err)
	}
	// Crash the current leader of the first group; the router follows the new one.
	for _, n := range n1 {
		if n.Raft().IsLeader() {
			n.Close()
			break
		}
	}
	mustExec(t, r, `INSERT INTO customers VALUES (500, 'after-crash', 'eu')`)
	mustExec(t, r, `UPDATE customers SET region = 'us' WHERE id < 20`)
	if got := q(t, r, `SELECT count(*) FROM customers`)[0][0].(int64); got != 61 {
		t.Fatalf("count = %d, want 61", got)
	}
	if got := q(t, r, `SELECT count(*) FROM customers WHERE region = 'us' AND id < 20`)[0][0].(int64); got != 19 {
		t.Fatalf("update across replicated shards: %d rows", got)
	}
	_ = before
}
