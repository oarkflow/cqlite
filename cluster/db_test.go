package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/cluster/raft"
)

func TestDBStoragePersistsSnapshotVoters(t *testing.T) {
	db, err := cqlite.Open(filepath.Join(t.TempDir(), "raft"), cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	st, err := NewDBStorage(db)
	if err != nil {
		t.Fatal(err)
	}
	want := raft.Snapshot{Index: 11, Term: 4, Data: []byte("state"), Voters: []string{"n1", "n3"}}
	wantHard := raft.HardState{Term: 4, VotedFor: "n1", CommitIndex: 11}
	if err := st.SaveHardState(wantHard); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveSnapshot(want); err != nil {
		t.Fatal(err)
	}
	gotHard, got, _, err := st.Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.Index != want.Index || got.Term != want.Term || !bytes.Equal(got.Data, want.Data) || !slices.Equal(got.Voters, want.Voters) {
		t.Fatalf("loaded snapshot = %+v, want %+v", got, want)
	}
	if gotHard != wantHard {
		t.Fatalf("loaded hard state = %+v, want %+v", gotHard, wantHard)
	}
}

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

type testNode struct {
	n       *Node
	db      *cqlite.DB
	rdb     *cqlite.DB
	dataDir string
}

type testGroup struct {
	t     *testing.T
	net   *raft.Network
	ids   []string
	dir   string
	nodes map[string]*testNode
	snap  int
}

func newGroup(t *testing.T, n, snap int) *testGroup {
	g := &testGroup{t: t, net: raft.NewNetwork(), dir: t.TempDir(), nodes: map[string]*testNode{}, snap: snap}
	for i := 1; i <= n; i++ {
		g.ids = append(g.ids, fmt.Sprint("n", i))
	}
	for _, id := range g.ids {
		g.start(id)
	}
	t.Cleanup(func() {
		for id := range g.nodes {
			g.stop(id)
		}
	})
	return g
}

func (g *testGroup) start(id string) {
	dataDir := filepath.Join(g.dir, id, "data")
	db, err := cqlite.Open(dataDir, cqlite.Options{})
	if err != nil {
		g.t.Fatal(err)
	}
	rdb, err := cqlite.Open(filepath.Join(g.dir, id, "raft"), cqlite.Options{})
	if err != nil {
		g.t.Fatal(err)
	}
	st, err := NewDBStorage(rdb)
	if err != nil {
		g.t.Fatal(err)
	}
	lt := &lateTransport{}
	n, err := Open(Config{ID: id, Peers: g.ids, DB: db, Storage: st, Transport: lt, ElectionTimeout: 200 * time.Millisecond, SnapshotThreshold: g.snap})
	if err != nil {
		g.t.Fatal(err)
	}
	lt.set(g.net.Join(id, n.RaftHandler()))
	g.nodes[id] = &testNode{n: n, db: db, rdb: rdb, dataDir: dataDir}
	n.Start()
}

func (g *testGroup) stop(id string) {
	tn := g.nodes[id]
	tn.n.Close()
	g.net.Leave(id)
	tn.db.Close()
	tn.rdb.Close()
	delete(g.nodes, id)
}

func (g *testGroup) leader() *Node {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, tn := range g.nodes {
			if tn.n.Raft().IsLeader() {
				return tn.n
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	g.t.Fatal("no leader")
	return nil
}

func (g *testGroup) exec(sql string, args ...any) error {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_, err := g.leader().Exec(ctx, sql, args...)
		cancel()
		var nl *raft.NotLeaderError
		if err == nil || !errors.As(err, &nl) {
			return err
		}
		time.Sleep(10 * time.Millisecond)
	}
	return raft.ErrTimeout
}

// scalar reads one value from a node's own copy (a stale read).
func (g *testGroup) scalar(id, sql string) any {
	rows, err := g.nodes[id].n.Query(context.Background(), Stale, sql)
	if err != nil {
		return "ERR " + err.Error()
	}
	r, ok := rows.Next()
	if !ok {
		return nil
	}
	return r[0]
}

func (g *testGroup) waitScalar(id, sql string, want any) {
	g.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if fmt.Sprint(g.scalar(id, sql)) == fmt.Sprint(want) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	g.t.Fatalf("%s: %q = %v, want %v", id, sql, g.scalar(id, sql), want)
}

func TestReplicatedDatabase(t *testing.T) {
	g := newGroup(t, 3, -1)
	if err := g.exec(`CREATE TABLE acct (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if err := g.exec(`INSERT INTO acct VALUES (1, 100), (2, 50)`); err != nil {
		t.Fatal(err)
	}
	for _, id := range g.ids {
		g.waitScalar(id, `SELECT sum(bal) FROM acct`, 150)
	}
	// Arguments of every type survive replication.
	if err := g.exec(`CREATE TABLE t (i INTEGER, f REAL, s TEXT, b BLOB, n TEXT)`); err != nil {
		t.Fatal(err)
	}
	if err := g.exec(`INSERT INTO t VALUES (?, ?, ?, ?, ?)`, int64(7), 2.5, "héllo", []byte{0, 1, 2}, nil); err != nil {
		t.Fatal(err)
	}
	for _, id := range g.ids {
		g.waitScalar(id, `SELECT i || '|' || f || '|' || s || '|' || hex(b) || '|' || ifnull(n, 'NULL') FROM t`, "7|2.5|héllo|000102|NULL")
	}
	// A failing statement fails identically and does not break the log.
	err := g.exec(`INSERT INTO acct VALUES (1, 1)`)
	var se *SQLError
	if !errors.As(err, &se) {
		t.Fatalf("want a SQL error, got %v", err)
	}
	if err := g.exec(`UPDATE acct SET bal = bal + 1 WHERE id = 2`); err != nil {
		t.Fatal(err)
	}
	for _, id := range g.ids {
		g.waitScalar(id, `SELECT bal FROM acct WHERE id = 2`, 51)
	}
	// Followers refuse writes and name the leader.
	l := g.leader()
	for id, tn := range g.nodes {
		if tn.n == l {
			continue
		}
		_, err := tn.n.Exec(context.Background(), `INSERT INTO acct VALUES (9, 9)`)
		var nl *raft.NotLeaderError
		if !errors.As(err, &nl) || nl.Leader == "" {
			t.Fatalf("%s: %v", id, err)
		}
	}
	// Linearizable reads on the leader see the latest write; a follower refuses.
	if rows, err := l.Query(context.Background(), Linearizable, `SELECT bal FROM acct WHERE id = 2`); err != nil {
		t.Fatal(err)
	} else if r, _ := rows.Next(); r[0] != int64(51) {
		t.Fatalf("linearizable read saw %v", r[0])
	}
	// Non-deterministic statements are refused before they reach the log.
	for _, q := range []string{`INSERT INTO acct VALUES (random(), 1)`, `SELECT now()`, `UPDATE t SET s = datetime('now')`, `PRAGMA foreign_keys = ON`, `INSERT INTO t(s) VALUES (uuid())`} {
		if _, err := l.Exec(context.Background(), q); err == nil {
			t.Errorf("%s was accepted", q)
		}
	}
	if err := Check(`INSERT INTO t(s) VALUES ('this random now text')`); err != nil {
		t.Errorf("text containing those words is fine: %v", err)
	}
}

// Transfers keep the total constant and nothing is applied twice, across a
// leader crash and restarts of every node (the applied index lives in the
// database, so a replay cannot repeat a statement).
func TestFailoverRestartsAndExactlyOnce(t *testing.T) {
	g := newGroup(t, 3, 20)
	g.exec(`CREATE TABLE ctr (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)`)
	g.exec(`INSERT INTO ctr VALUES (1, 0)`)
	total := 0
	bump := func(k int) {
		for i := 0; i < k; i++ {
			if err := g.exec(`UPDATE ctr SET n = n + 1 WHERE id = 1`); err != nil {
				if errors.Is(err, raft.ErrLeadershipLost) || errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("outcome unknown during a calm phase: %v", err)
				}
				t.Fatal(err)
			}
			total++
		}
	}
	bump(30)
	// Crash the leader.
	old := g.leader()
	var oldID string
	for id, tn := range g.nodes {
		if tn.n == old {
			oldID = id
		}
	}
	g.stop(oldID)
	bump(30)
	// Restart it, then restart every node in turn.
	g.start(oldID)
	bump(10)
	for _, id := range g.ids {
		g.stop(id)
		g.start(id)
		g.leader()
		bump(5)
	}
	for _, id := range g.ids {
		g.waitScalar(id, `SELECT n FROM ctr WHERE id = 1`, total)
	}
}

func TestSnapshotCatchUp(t *testing.T) {
	g := newGroup(t, 3, 10)
	g.exec(`CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)`)
	l := g.leader()
	var lag string
	for id, tn := range g.nodes {
		if tn.n != l {
			lag = id
			break
		}
	}
	g.net.Isolate(lag)
	for i := 1; i <= 60; i++ {
		if err := g.exec(`INSERT INTO kv VALUES (?, ?)`, int64(i), fmt.Sprint("v", i)); err != nil {
			t.Fatal(err)
		}
	}
	g.net.Heal()
	if st := g.leader().Status(); st.SnapIndex == 0 {
		t.Fatalf("the leader never compacted its log: %+v", st)
	}
	g.waitScalar(lag, `SELECT count(*) FROM kv`, 60)
	g.waitScalar(lag, `SELECT v FROM kv WHERE k = 60`, "v60")
	// It keeps following afterwards.
	g.exec(`INSERT INTO kv VALUES (61, 'last')`)
	g.waitScalar(lag, `SELECT count(*) FROM kv`, 61)
}

func TestOverHTTP(t *testing.T) {
	ids := []string{"a", "b", "c"}
	urls := map[string]string{}
	servers := map[string]*httptest.Server{}
	handlers := map[string]*http.Handler{}
	for _, id := range ids {
		var h http.Handler
		hp := &h
		handlers[id] = hp
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { (*hp).ServeHTTP(w, r) }))
		servers[id], urls[id] = s, s.URL
		defer s.Close()
	}
	nodes := map[string]*Node{}
	for _, id := range ids {
		db, _ := cqlite.Open(":memory:", cqlite.Options{})
		defer db.Close()
		n, err := Open(Config{ID: id, Peers: ids, DB: db, Storage: raft.NewMemoryStorage(),
			Transport: &HTTPTransport{Peers: urls, Token: "secret"}, ElectionTimeout: 300 * time.Millisecond, SnapshotThreshold: -1})
		if err != nil {
			t.Fatal(err)
		}
		*handlers[id] = RaftHandler(n.RaftHandler(), "secret")
		nodes[id] = n
	}
	for _, n := range nodes {
		n.Start()
		defer n.Close()
	}
	var l *Node
	for deadline := time.Now().Add(10 * time.Second); l == nil && time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		for _, n := range nodes {
			if n.Raft().IsLeader() {
				l = n
			}
		}
	}
	if l == nil {
		t.Fatal("no leader over HTTP")
	}
	if _, err := l.Exec(context.Background(), `CREATE TABLE h (x INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Exec(context.Background(), `INSERT INTO h VALUES (42)`); err != nil {
		t.Fatal(err)
	}
	for id, n := range nodes {
		var got any
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
			if rows, err := n.Query(context.Background(), Stale, `SELECT x FROM h`); err == nil {
				if r, ok := rows.Next(); ok {
					got = r[0]
					break
				}
			}
		}
		if got != int64(42) {
			t.Fatalf("%s: %v", id, got)
		}
	}
	// A request without the token is refused.
	resp, err := http.Post(urls["a"]+"/raft/vote", "application/json", nil)
	if err != nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated raft rpc: %v %v", resp, err)
	}
	resp.Body.Close()
}

func TestEncodeArgsCoversGoNumericTypes(t *testing.T) {
	in := []any{int8(-3), int16(300), int32(7), uint8(200), uint16(60000), uint32(4000000000), uint(5), uint64(6), float32(1.5), nil, "s", []byte{1}, true}
	enc, err := encodeArgs(in)
	if err != nil {
		t.Fatal(err)
	}
	out, err := decodeArgs(enc)
	if err != nil {
		t.Fatal(err)
	}
	want := []any{int64(-3), int64(300), int64(7), int64(200), int64(60000), int64(4000000000), int64(5), int64(6), 1.5, nil, "s", []byte{1}, int64(1)}
	if fmt.Sprint(out) != fmt.Sprint(want) {
		t.Fatalf("got %v want %v", out, want)
	}
	if _, err := encodeArgs([]any{uint64(1) << 63}); err == nil {
		t.Fatal("a uint64 above MaxInt64 must be rejected, not wrapped negative")
	}
}

// A learner node inside a cluster.Node group applies every write (so it can
// serve Stale reads) but never becomes leader and always refuses a
// Linearizable read.
func TestLearnerNode(t *testing.T) {
	ctx := context.Background()
	net := raft.NewNetwork()
	voters := []string{"v1", "v2"}
	learners := []string{"l1"}
	nodes := map[string]*Node{}
	for _, id := range append(append([]string(nil), voters...), learners...) {
		d, err := cqlite.Open(":memory:", cqlite.Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { d.Close() })
		lt := &lateTransport{}
		n, err := Open(Config{
			ID: id, Peers: voters, Learners: learners, DB: d, Storage: raft.NewMemoryStorage(), Transport: lt,
			ElectionTimeout: 150 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		lt.set(net.Join(id, n.RaftHandler()))
		nodes[id] = n
		n.Start()
		t.Cleanup(n.Close)
	}

	var leader *Node
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && leader == nil {
		for _, id := range voters {
			if nodes[id].Raft().IsLeader() {
				leader = nodes[id]
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if leader == nil {
		t.Fatal("no leader elected among voters")
	}

	if _, err := leader.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := leader.Exec(ctx, `INSERT INTO t VALUES (1, 'x')`); err != nil {
		t.Fatal(err)
	}

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		rows, err := nodes["l1"].Query(ctx, Stale, `SELECT count(*) FROM t`)
		if err == nil {
			if r, ok := rows.Next(); ok && r[0] == int64(1) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	rows, err := nodes["l1"].Query(ctx, Stale, `SELECT count(*) FROM t`)
	if err != nil {
		t.Fatal(err)
	}
	if r, _ := rows.Next(); r[0] != int64(1) {
		t.Fatalf("learner has %v rows, want 1", r[0])
	}

	if _, err := nodes["l1"].Query(ctx, Linearizable, `SELECT 1`); err == nil {
		t.Fatal("expected a learner to refuse a linearizable read (it is never the leader)")
	} else {
		var nl *raft.NotLeaderError
		if !errors.As(err, &nl) {
			t.Fatalf("expected *raft.NotLeaderError, got %v", err)
		}
	}

	if status := nodes["l1"].Status(); status.Role == raft.Leader {
		t.Fatal("learner reports itself as leader")
	}
	status := leader.Status()
	for _, v := range voters {
		if !slices.Contains(status.Peers, v) {
			t.Fatalf("leader's Peers should list every voter, got %v", status.Peers)
		}
	}
	if slices.Contains(status.Peers, "l1") {
		t.Fatalf("l1 should not be a voter yet, Peers = %v", status.Peers)
	}
}
