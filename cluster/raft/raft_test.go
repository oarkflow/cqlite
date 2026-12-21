package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// listMachine records the order in which entries were applied.
type listMachine struct {
	mu   sync.Mutex
	list []string
}

func (m *listMachine) Apply(e Entry) any {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.list = append(m.list, string(e.Data))
	return len(m.list)
}

func (m *listMachine) Snapshot() ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return json.Marshal(m.list)
}

func (m *listMachine) Restore(data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.list = nil
	return json.Unmarshal(data, &m.list)
}

func (m *listMachine) get() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.list...)
}

type testCluster struct {
	mu       sync.RWMutex
	t        *testing.T
	net      *Network
	ids      []string
	nodes    map[string]*Node
	machines map[string]*listMachine
	stores   map[string]*MemoryStorage
	opts     func(*Config)
}

func newTestCluster(t *testing.T, n int, opts func(*Config)) *testCluster {
	c := &testCluster{t: t, net: NewNetwork(), nodes: map[string]*Node{}, machines: map[string]*listMachine{}, stores: map[string]*MemoryStorage{}, opts: opts}
	for i := 1; i <= n; i++ {
		c.ids = append(c.ids, fmt.Sprint("n", i))
	}
	for _, id := range c.ids {
		c.stores[id] = NewMemoryStorage()
		c.start(id)
	}
	t.Cleanup(func() {
		for _, nd := range c.nodeList() {
			nd.Stop()
		}
	})
	return c
}

func (c *testCluster) start(id string) {
	m := &listMachine{}
	cfg := Config{ID: id, Peers: c.ids, Storage: c.stores[id], Machine: m, ElectionTimeout: 150 * time.Millisecond, SnapshotThreshold: -1}
	if c.opts != nil {
		c.opts(&cfg)
	}
	nd, err := NewNodeWithNetwork(cfg, c.net)
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.machines[id], c.nodes[id] = m, nd
	c.mu.Unlock()
	nd.Start()
}

// NewNodeWithNetwork builds a node attached to an in-memory network.
func NewNodeWithNetwork(cfg Config, net *Network) (*Node, error) {
	n, err := NewNode(cfg)
	if err != nil {
		return nil, err
	}
	n.cfg.Transport = net.Join(cfg.ID, n)
	return n, nil
}

func (c *testCluster) nodeList() []*Node {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]*Node, 0, len(c.nodes))
	for _, nd := range c.nodes {
		out = append(out, nd)
	}
	return out
}

func (c *testCluster) node(id string) *Node {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.nodes[id]
}

func (c *testCluster) machine(id string) *listMachine {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.machines[id]
}

func (c *testCluster) crash(id string) {
	c.mu.Lock()
	nd := c.nodes[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	nd.Stop()
	c.net.Leave(id)
}

func (c *testCluster) leader() *Node {
	var found *Node
	for _, nd := range c.nodeList() {
		st := nd.Status()
		if st.Role == Leader {
			if found != nil && nd.Status().Term == found.Status().Term {
				c.t.Fatalf("two leaders in term %d", st.Term)
			}
			if found == nil || st.Term > found.Status().Term {
				found = nd
			}
		}
	}
	return found
}

func (c *testCluster) waitLeader(exclude ...string) *Node {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if l := c.leader(); l != nil {
			skip := false
			for _, e := range exclude {
				if l.id == e {
					skip = true
				}
			}
			if !skip {
				return l
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatal("no leader elected")
	return nil
}

// propose retries through leader changes until the entry is acknowledged.
func (c *testCluster) propose(data string) error {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		l := c.leader()
		if l == nil {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := l.Propose(ctx, []byte(data))
		cancel()
		if err == nil {
			return nil
		}
		if errors.Is(err, ErrLeadershipLost) || errors.Is(err, ErrStopped) || errors.Is(err, context.DeadlineExceeded) {
			return err // outcome unknown: the caller decides
		}
		time.Sleep(10 * time.Millisecond)
	}
	return ErrTimeout
}

func (c *testCluster) waitApplied(n int, ids ...string) {
	c.t.Helper()
	if len(ids) == 0 {
		for _, nd := range c.nodeList() {
			ids = append(ids, nd.id)
		}
	}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		ok := true
		for _, id := range ids {
			if len(c.machine(id).get()) < n {
				ok = false
			}
		}
		if ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, id := range ids {
		c.t.Logf("%s applied %d entries; %+v", id, len(c.machine(id).get()), c.node(id).Status())
	}
	c.t.Fatalf("not every node applied %d entries", n)
}

func (c *testCluster) assertSameLogs(ids ...string) {
	c.t.Helper()
	if len(ids) == 0 {
		for _, nd := range c.nodeList() {
			ids = append(ids, nd.id)
		}
	}
	ref := c.machine(ids[0]).get()
	for _, id := range ids[1:] {
		got := c.machine(id).get()
		if len(got) != len(ref) {
			c.t.Fatalf("%s applied %d entries, %s applied %d", ids[0], len(ref), id, len(got))
		}
		for i := range ref {
			if got[i] != ref[i] {
				c.t.Fatalf("entry %d differs: %s=%q %s=%q", i, ids[0], ref[i], id, got[i])
			}
		}
	}
}

func TestElectsOneLeaderAndReplicates(t *testing.T) {
	c := newTestCluster(t, 3, nil)
	l := c.waitLeader()
	for i := 0; i < 20; i++ {
		if _, err := l.Propose(context.Background(), []byte(fmt.Sprint("e", i))); err != nil {
			t.Fatal(err)
		}
	}
	c.waitApplied(20)
	c.assertSameLogs()
	if got := c.machine(l.id).get()[5]; got != "e5" {
		t.Fatalf("order: %s", got)
	}
	// Followers refuse proposals and name the leader.
	for _, nd := range c.nodeList() {
		id := nd.id
		if id == l.id {
			continue
		}
		_, err := nd.Propose(context.Background(), []byte("x"))
		var nl *NotLeaderError
		if !errors.As(err, &nl) || nl.Leader != l.id {
			t.Fatalf("follower %s: %v", id, err)
		}
	}
}

func TestSingleNodeGroup(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	l := c.waitLeader()
	if res, err := l.Propose(context.Background(), []byte("solo")); err != nil || res != 1 {
		t.Fatalf("%v %v", res, err)
	}
}

func TestLeaderCrashKeepsCommittedEntries(t *testing.T) {
	c := newTestCluster(t, 3, nil)
	for i := 0; i < 10; i++ {
		if err := c.propose(fmt.Sprint("a", i)); err != nil {
			t.Fatal(err)
		}
	}
	old := c.waitLeader()
	c.waitApplied(10)
	c.crash(old.id)
	nl := c.waitLeader(old.id)
	if nl.id == old.id {
		t.Fatal("crashed node still leader")
	}
	for i := 0; i < 10; i++ {
		if err := c.propose(fmt.Sprint("b", i)); err != nil {
			t.Fatal(err)
		}
	}
	c.waitApplied(20)
	c.assertSameLogs()
	// The old leader returns and catches up.
	c.start(old.id)
	c.waitApplied(20, old.id)
	c.assertSameLogs()
}

func TestMinorityLeaderCannotCommitAndLosesEntries(t *testing.T) {
	c := newTestCluster(t, 5, nil)
	l := c.waitLeader()
	if err := c.propose("committed"); err != nil {
		t.Fatal(err)
	}
	c.waitApplied(1)
	// Cut the leader (and one follower) off from the other three.
	var other string
	for _, id := range c.ids {
		if id != l.id {
			other = id
			break
		}
	}
	var majority []string
	for _, id := range c.ids {
		if id != l.id && id != other {
			majority = append(majority, id)
		}
	}
	c.net.Partition([]string{l.id, other}, majority)

	// The old leader accepts a proposal but can never commit it.
	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	_, err := l.Propose(ctx, []byte("doomed"))
	cancel()
	if err == nil {
		t.Fatal("a minority leader committed an entry")
	}
	// The majority elects a new leader and makes progress.
	var nl *Node
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && nl == nil {
		for _, id := range majority {
			if c.node(id).IsLeader() {
				nl = c.nodes[id]
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if nl == nil {
		t.Fatal("majority did not elect a leader")
	}
	for i := 0; i < 5; i++ {
		if _, err := nl.Propose(context.Background(), []byte(fmt.Sprint("m", i))); err != nil {
			t.Fatal(err)
		}
	}
	// Heal: the old leader steps down, discards "doomed" and converges.
	c.net.Heal()
	c.waitApplied(6)
	c.assertSameLogs()
	for _, e := range c.machine(l.id).get() {
		if e == "doomed" {
			t.Fatal("an entry that was never committed was applied")
		}
	}
}

func TestPreVotePreventsTermInflation(t *testing.T) {
	c := newTestCluster(t, 3, nil)
	l := c.waitLeader()
	var victim string
	for _, id := range c.ids {
		if id != l.id {
			victim = id
			break
		}
	}
	before := l.Status().Term
	c.net.Isolate(victim)
	time.Sleep(2 * time.Second) // many election timeouts pass
	c.net.Heal()
	time.Sleep(500 * time.Millisecond)
	st := c.waitLeader().Status()
	if st.Term > before+1 {
		t.Fatalf("an isolated node inflated the term from %d to %d", before, st.Term)
	}
	if !l.IsLeader() {
		t.Fatalf("the healthy leader was deposed by a rejoining node")
	}
}

func TestRestartFromStorage(t *testing.T) {
	c := newTestCluster(t, 3, nil)
	for i := 0; i < 15; i++ {
		if err := c.propose(fmt.Sprint("x", i)); err != nil {
			t.Fatal(err)
		}
	}
	c.waitApplied(15)
	// Restart every node, one at a time.
	for _, id := range c.ids {
		c.crash(id)
		c.start(id)
		c.waitLeader()
		if err := c.propose("after-" + id); err != nil {
			t.Fatal(err)
		}
	}
	c.waitApplied(18)
	c.assertSameLogs()
}

func TestSnapshotsCompactTheLogAndCatchUpLaggards(t *testing.T) {
	c := newTestCluster(t, 3, func(cfg *Config) { cfg.SnapshotThreshold = 10 })
	l := c.waitLeader()
	var lag string
	for _, id := range c.ids {
		if id != l.id {
			lag = id
			break
		}
	}
	c.net.Isolate(lag)
	for i := 0; i < 60; i++ {
		if err := c.propose(fmt.Sprint("s", i)); err != nil {
			t.Fatal(err)
		}
	}
	var live []string
	for _, id := range c.ids {
		if id != lag {
			live = append(live, id)
		}
	}
	c.waitApplied(60, live...)
	// The leader's log was compacted past what the laggard has.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && c.leader().Status().SnapIndex == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if c.leader().Status().SnapIndex == 0 {
		t.Fatal("log was never compacted")
	}
	c.net.Heal()
	c.waitApplied(60, lag)
	c.assertSameLogs()
	// A fresh restart of a compacted node restores from its snapshot.
	c.crash(lag)
	c.start(lag)
	c.waitApplied(60, lag)
	if err := c.propose("tail"); err != nil {
		t.Fatal(err)
	}
	c.waitApplied(61)
	c.assertSameLogs()
}

func TestBarrierGivesLinearizableReads(t *testing.T) {
	c := newTestCluster(t, 3, nil)
	l := c.waitLeader()
	for i := 0; i < 5; i++ {
		l.Propose(context.Background(), []byte(fmt.Sprint(i)))
	}
	if err := l.Barrier(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := len(c.machine(l.id).get()); got != 5 {
		t.Fatalf("after Barrier the leader applied %d of 5", got)
	}
	// A leader cut off from its quorum must not pass a barrier.
	c.net.Isolate(l.id)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if err := l.Barrier(ctx); err == nil {
		t.Fatal("an isolated leader passed a barrier")
	}
}

// Under random crashes, partitions and message loss no acknowledged write is
// lost, and every node ends with the same log.
func TestChaos(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	c := newTestCluster(t, 5, func(cfg *Config) { cfg.SnapshotThreshold = 25 })
	c.net.SetLoss(0.05)
	c.net.SetDelay(5 * time.Millisecond)
	stop := make(chan struct{})
	var acked sync.Map
	var seq atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				v := fmt.Sprint("v", seq.Add(1))
				if err := c.propose(v); err == nil {
					acked.Store(v, true)
				}
			}
		}()
	}
	rng := rand.New(rand.NewSource(7))
	var down string
	end := time.Now().Add(8 * time.Second)
	for time.Now().Before(end) {
		time.Sleep(300 * time.Millisecond)
		switch rng.Intn(4) {
		case 0: // isolate a random node
			c.net.Heal()
			c.net.Isolate(c.ids[rng.Intn(len(c.ids))])
		case 1: // split 2/3
			c.net.Heal()
			c.net.Partition(c.ids[:2], c.ids[2:])
		case 2: // crash or restart a node (never more than one down)
			if down == "" {
				down = c.ids[rng.Intn(len(c.ids))]
				c.crash(down)
			} else {
				c.start(down)
				down = ""
			}
		default:
			c.net.Heal()
		}
	}
	close(stop)
	wg.Wait()
	c.net.Heal()
	c.net.SetLoss(0)
	c.net.SetDelay(0)
	if down != "" {
		c.start(down)
	}
	c.waitLeader()
	if err := c.propose("final"); err != nil {
		t.Fatal(err)
	}
	// Every node converges to the same log, which contains every acknowledged write.
	deadline := time.Now().Add(20 * time.Second)
	var ref []string
	for time.Now().Before(deadline) {
		ref = c.machine(c.ids[0]).get()
		same := len(ref) > 0
		for _, id := range c.ids[1:] {
			if len(c.machine(id).get()) != len(ref) {
				same = false
			}
		}
		if same {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.assertSameLogs()
	have := map[string]bool{}
	for _, e := range ref {
		if have[e] {
			t.Fatalf("entry %q applied twice", e)
		}
		have[e] = true
	}
	n, lost := 0, 0
	acked.Range(func(k, _ any) bool {
		n++
		if !have[k.(string)] {
			lost++
			t.Errorf("acknowledged write %v is missing", k)
		}
		return true
	})
	t.Logf("%d writes acknowledged, %d lost, %d entries in the log", n, lost, len(ref))
}

type nullMachine struct{}

func (nullMachine) Apply(Entry) any           { return nil }
func (nullMachine) Snapshot() ([]byte, error) { return nil, nil }
func (nullMachine) Restore([]byte) error      { return nil }

// A delayed duplicate AppendEntries (older PrevLogIndex, no entries) carries a
// LeaderCommit the follower has already passed; it must not pull the commit
// index back.
func TestStaleAppendDoesNotLowerCommitIndex(t *testing.T) {
	n, err := NewNode(Config{ID: "b", Peers: []string{"a", "b", "c"}, Storage: NewMemoryStorage(), Machine: nullMachine{}, SnapshotThreshold: -1})
	if err != nil {
		t.Fatal(err)
	}
	var entries []Entry
	for i := uint64(1); i <= 5; i++ {
		entries = append(entries, Entry{Index: i, Term: 1, Kind: KindNormal, Data: []byte("x")})
	}
	if r := n.HandleAppend(AppendRequest{Term: 1, Leader: "a", Entries: entries, LeaderCommit: 3}); !r.Success {
		t.Fatalf("append rejected: %+v", r)
	}
	if c := n.Status().CommitIndex; c != 3 {
		t.Fatalf("commit = %d, want 3", c)
	}
	// An older retransmission (prev 1, nothing new) that carries a newer commit.
	if r := n.HandleAppend(AppendRequest{Term: 1, Leader: "a", PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 5}); !r.Success {
		t.Fatalf("stale append rejected: %+v", r)
	}
	if c := n.Status().CommitIndex; c < 3 {
		t.Fatalf("commit moved backwards to %d", c)
	}
}
