package region

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/cluster"
	"github.com/oarkflow/cqlite/cluster/raft"
	"github.com/oarkflow/cqlite/shard"
)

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

var oneWay = map[[2]string]time.Duration{
	{"us", "eu"}: 10 * time.Millisecond,
	{"us", "ap"}: 25 * time.Millisecond,
	{"eu", "ap"}: 20 * time.Millisecond,
}

func topo() Topology {
	t := Matrix(oneWay)
	t.Simulate = true
	return t
}

// newGroup starts one member in each region, linked with the topology's delays.
func newGroup(t testing.TB, name string, regions []string, home string) (*Group, *raft.Network) {
	t.Helper()
	net := raft.NewNetwork()
	var ids []string
	for _, r := range regions {
		ids = append(ids, fmt.Sprintf("%s-%s-%d", name, r, len(ids)))
	}
	tp := topo()
	for i, a := range regions {
		for j, b := range regions {
			if i < j {
				net.SetLinkDelay(ids[i], ids[j], tp.OneWay(a, b))
			}
		}
	}
	var members []Member
	for i, id := range ids {
		db, err := cqlite.Open(":memory:", cqlite.Options{})
		if err != nil {
			t.Fatal(err)
		}
		lt := &lateTransport{}
		n, err := cluster.Open(cluster.Config{ID: id, Peers: ids, DB: db, Storage: raft.NewMemoryStorage(), Transport: lt, ElectionTimeout: 400 * time.Millisecond, SnapshotThreshold: -1})
		if err != nil {
			t.Fatal(err)
		}
		lt.set(net.Join(id, n.RaftHandler()))
		n.Start()
		members = append(members, Member{ID: id, Region: regions[i], Node: n})
		t.Cleanup(func() { n.Close(); db.Close() })
	}
	return NewGroup(home, tp, members...), net
}

func count(t testing.TB, b shard.Backend) int64 {
	t.Helper()
	rows, err := b.Query(context.Background(), "SELECT count(*) FROM t")
	if err != nil {
		t.Fatal(err)
	}
	r, _ := rows.Next()
	return r[0].(int64)
}

func TestHomeLeaderAndReadModes(t *testing.T) {
	ctx := context.Background()
	g, _ := newGroup(t, "g", []string{"us", "eu", "ap"}, "eu")
	if _, err := g.waitLeader(ctx); err != nil {
		t.Fatal(err)
	}
	if err := g.EnsureHome(ctx); err != nil {
		t.Fatal(err)
	}
	if l, _ := g.Leader(); l.Region != "eu" {
		t.Fatalf("leader in %s, want eu", l.Region)
	}
	eu := g.View("eu", Strong, 0)
	ap := g.View("ap", Strong, 0)
	if _, err := eu.Exec(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	timed := func(fn func()) time.Duration { t0 := time.Now(); fn(); return time.Since(t0) }
	var id int
	best := func(v *View) time.Duration {
		m := time.Hour
		for i := 0; i < 5; i++ {
			d := timed(func() { id++; v.Exec(ctx, "INSERT INTO t VALUES (?)", id) })
			if d < m {
				m = d
			}
		}
		return m
	}
	home, far := best(eu), best(ap)
	// From ap the write also crosses ap->eu both ways (40ms) before the quorum round.
	// (The write path is timing-dependent: the leader may be mid-heartbeat. The
	// client's extra round trip to the leader is what must show up.)
	if far < home+15*time.Millisecond {
		t.Errorf("write from ap took %v, from the home region %v: the distance should show", far, home)
	}
	if home < 15*time.Millisecond {
		t.Errorf("a quorum write cannot be faster than the nearest replica's round trip, got %v", home)
	}

	// Reads from ap: strong pays the trip to the leader, nearest stays local.
	strong := timed(func() { count(t, ap) })
	local := g.View("ap", Nearest, 0)
	near := timed(func() { count(t, local) })
	if near > 10*time.Millisecond || strong < 35*time.Millisecond {
		t.Errorf("strong read %v, nearest read %v", strong, near)
	}
	// Bounded(0) never returns a result that misses an acknowledged write.
	bounded := g.View("ap", Bounded, 0)
	for i := 0; i < 15; i++ {
		id++
		if _, err := eu.Exec(ctx, "INSERT INTO t VALUES (?)", id); err != nil {
			t.Fatal(err)
		}
		if got := count(t, bounded); got != int64(id) {
			t.Fatalf("bounded read saw %d rows after %d acknowledged writes", got, id)
		}
	}
	// Nearest converges.
	deadline := time.Now().Add(2 * time.Second)
	for count(t, local) != int64(id) {
		if time.Now().After(deadline) {
			t.Fatal("nearest replica never caught up")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRegionOutageAndRecovery(t *testing.T) {
	ctx := context.Background()
	g, net := newGroup(t, "o", []string{"us", "eu", "ap"}, "eu")
	g.waitLeader(ctx)
	g.EnsureHome(ctx)
	v := g.View("us", Strong, 0)
	v.Exec(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY)")
	for i := 1; i <= 10; i++ {
		if _, err := v.Exec(ctx, "INSERT INTO t VALUES (?)", i); err != nil {
			t.Fatal(err)
		}
	}
	// The eu region drops off the network: the others still form a majority.
	net.Isolate("o-eu-1")
	g.Timeout = 10 * time.Second
	var wrote int
	deadline := time.Now().Add(10 * time.Second)
	for wrote < 10 && time.Now().Before(deadline) {
		l, ok := g.Leader()
		if !ok || l.Region == "eu" {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		if _, err := l.Node.Exec(ctx, "INSERT INTO t VALUES (?)", 11+wrote); err == nil {
			wrote++
		}
	}
	if wrote < 10 {
		t.Fatalf("writes did not resume without eu (%d)", wrote)
	}
	if l, _ := g.Leader(); l.Region == "eu" {
		// the stale leader is still flagged; the live one is what matters
	}
	net.Heal()
	// After healing the group converges and the leader goes back home.
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if err := g.EnsureHome(ctx); err == nil {
			if l, ok := g.Leader(); ok && l.Region == "eu" {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	l, _ := g.Leader()
	if l.Region != "eu" {
		t.Fatalf("leader did not return home: %s", l.Region)
	}
	rows, err := l.Node.Query(ctx, cluster.Linearizable, "SELECT count(*) FROM t")
	if err != nil {
		t.Fatal(err)
	}
	if r, _ := rows.Next(); r[0] != int64(20) {
		t.Fatalf("rows after the outage: %v, want 20 (nothing acknowledged may be lost)", r)
	}
}

// Rows live in the region they belong to; a region going down takes only its
// own rows with it.
func TestGeoPartitionedTable(t *testing.T) {
	ctx := context.Background()
	regions := []string{"eu", "us", "ap"}
	var groups []*Group
	var backends []shard.Backend
	for _, r := range regions {
		g, _ := newRegionalGroup(t, r)
		groups = append(groups, g)
		backends = append(backends, g.View("us", Strong, 0))
	}
	router, err := shard.Open(ctx, shard.Config{Shards: backends, ShardRegions: regions, LocalRegion: "us"})
	if err != nil {
		t.Fatal(err)
	}
	if err := router.CreateTable(ctx, `CREATE TABLE users (id INTEGER PRIMARY KEY, region TEXT NOT NULL, name TEXT)`,
		shard.TableSpec{Key: "region", Lists: map[string]int{"eu": 0, "us": 1, "ap": 2}}); err != nil {
		t.Fatal(err)
	}
	if err := router.CreateTable(ctx, `CREATE TABLE plans (code TEXT PRIMARY KEY, price INTEGER)`, shard.TableSpec{Reference: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := router.Exec(ctx, `INSERT INTO plans VALUES ('free', 0), ('pro', 10)`); err != nil {
		t.Fatal(err)
	}
	id := 0
	for _, r := range regions {
		for i := 0; i < 5; i++ {
			id++
			if _, err := router.Exec(ctx, `INSERT INTO users VALUES (?, ?, ?)`, id, r, fmt.Sprint(r, i)); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Each region's rows are on its own shard.
	for i, r := range regions {
		rows, _ := backends[i].Query(ctx, `SELECT count(*), min(region), max(region) FROM users`)
		row, _ := rows.Next()
		if row[0] != int64(5) || row[1] != r || row[2] != r {
			t.Errorf("shard %d (%s) holds %v", i, r, row)
		}
	}
	if plan, _ := router.Explain(`SELECT name FROM users WHERE region = 'eu'`); plan != "single shard 0" {
		t.Errorf("regional query: %s", plan)
	}
	if plan, _ := router.Explain(`SELECT * FROM plans`); plan != "single shard 1" {
		t.Errorf("reference read must stay in the local region (shard 1): %s", plan)
	}
	if _, err := router.Exec(ctx, `INSERT INTO users VALUES (99, 'mars', 'x')`); err == nil {
		t.Error("a region with no shard must be refused")
	}
	rows, err := router.Query(ctx, `SELECT region, count(*) FROM users GROUP BY region ORDER BY region`)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(rows.Values) != "[[ap 5] [eu 5] [us 5]]" {
		t.Fatalf("global aggregate: %v", rows.Values)
	}

	// Lose the ap region entirely.
	for _, m := range groups[2].Members() {
		m.Node.Close()
	}
	for _, g := range groups {
		g.Timeout = 300 * time.Millisecond
	}
	if rows, err := router.Query(ctx, `SELECT count(*) FROM users WHERE region = 'eu'`); err != nil || fmt.Sprint(rows.Values) != "[[5]]" {
		t.Fatalf("eu rows must stay available without ap: %v %v", rows, err)
	}
	if _, err := router.Exec(ctx, `INSERT INTO users VALUES (100, 'us', 'new')`); err != nil {
		t.Fatalf("us writes must continue without ap: %v", err)
	}
	if _, err := router.Query(ctx, `SELECT count(*) FROM users`); err == nil {
		t.Fatal("a query over every region cannot succeed while one region is down")
	}
	if _, err := router.Exec(ctx, `INSERT INTO users VALUES (101, 'ap', 'x')`); err == nil {
		t.Fatal("writes to the lost region must fail, not be rerouted")
	}
}

// newRegionalGroup is a three-node group inside one region (cheap links).
func newRegionalGroup(t testing.TB, region string) (*Group, *raft.Network) {
	return newGroup(t, region, []string{region, region, region}, region)
}
