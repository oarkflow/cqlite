// A database across three regions: where the leader lives, what a read costs,
// surviving a region, and keeping each region's rows in that region.
//
// Scenario: users in Europe, the US and Asia. A replicated group with one replica
// per region keeps the data safe if a whole region goes dark, but every write
// must reach a majority, so distance matters. The example puts the leader in
// the busiest region, compares strong, nearest and bounded reads from far away,
// cuts a region off and shows writes continuing, then partitions a users table
// by region so each region's rows live on that region's own group.
// Latencies are simulated (scaled down) so the run takes seconds.
//
// Shows:    region.Group, EnsureHome (leader placement), region.View read modes
//
//	(Strong, Nearest, Bounded), losing and regaining a region, and a
//	geo-partitioned table (shard.TableSpec.Lists) with a local reference table.
//
// Run:      go run ./examples/multiregion
// Expect:   the leader in eu; a write from ap slower than from eu; a nearest read
//
//	far faster than a strong one; writes continuing with eu cut off and the
//	leader returning to eu afterwards; each region's users on its own shard
//	and an aggregate over all of them.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	db "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/cluster"
	"github.com/oarkflow/cqlite/cluster/raft"
	"github.com/oarkflow/cqlite/region"
	"github.com/oarkflow/cqlite/shard"
)

func check(ok bool, format string, args ...any) {
	if !ok {
		fmt.Fprintf(os.Stderr, "CHECK FAILED: "+format+"\n", args...)
		os.Exit(1)
	}
}

func must[T any](v T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return v
}

type late struct {
	mu sync.Mutex
	t  raft.Transport
}

func (l *late) get() raft.Transport { l.mu.Lock(); defer l.mu.Unlock(); return l.t }
func (l *late) RequestVote(c context.Context, to string, r raft.VoteRequest) (raft.VoteResponse, error) {
	return l.get().RequestVote(c, to, r)
}
func (l *late) AppendEntries(c context.Context, to string, r raft.AppendRequest) (raft.AppendResponse, error) {
	return l.get().AppendEntries(c, to, r)
}
func (l *late) InstallSnapshot(c context.Context, to string, r raft.SnapshotRequest) (raft.SnapshotResponse, error) {
	return l.get().InstallSnapshot(c, to, r)
}

var topo = func() region.Topology {
	t := region.Matrix(map[[2]string]time.Duration{
		{"us", "eu"}: 10 * time.Millisecond, {"us", "ap"}: 25 * time.Millisecond, {"eu", "ap"}: 20 * time.Millisecond,
	})
	t.Simulate = true
	return t
}()

// group starts one replica per given region.
func group(name string, regions []string, home string) (*region.Group, *raft.Network) {
	net := raft.NewNetwork()
	var ids []string
	for i, r := range regions {
		ids = append(ids, fmt.Sprintf("%s-%s-%d", name, r, i))
	}
	for i := range regions {
		for j := i + 1; j < len(regions); j++ {
			net.SetLinkDelay(ids[i], ids[j], topo.OneWay(regions[i], regions[j]))
		}
	}
	var members []region.Member
	for i, id := range ids {
		d := must(db.Open(":memory:", db.Options{}))
		lt := &late{}
		n := must(cluster.Open(cluster.Config{ID: id, Peers: ids, DB: d, Storage: raft.NewMemoryStorage(), Transport: lt, ElectionTimeout: 400 * time.Millisecond, SnapshotThreshold: -1}))
		lt.t = net.Join(id, n.RaftHandler())
		n.Start()
		members = append(members, region.Member{ID: id, Region: regions[i], Node: n})
	}
	return region.NewGroup(home, topo, members...), net
}

func scalar(ctx context.Context, b shard.Backend, sql string) any {
	rows := must(b.Query(ctx, sql))
	row, _ := rows.Next()
	return row[0]
}

func main() {
	ctx := context.Background()
	g, net := group("main", []string{"us", "eu", "ap"}, "eu")
	for { // wait for a first leader
		if _, ok := g.Leader(); ok {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	must0 := func(err error) {
		if err != nil {
			log.Fatal(err)
		}
	}
	must0(g.EnsureHome(ctx))
	l, _ := g.Leader()
	fmt.Println("leader placed in region:", l.Region)
	check(l.Region == "eu", "leader is in %s", l.Region)

	eu, ap := g.View("eu", region.Strong, 0), g.View("ap", region.Strong, 0)
	must(eu.Exec(ctx, `CREATE TABLE events (id INTEGER PRIMARY KEY, what TEXT)`))
	id := 0
	write := func(v *region.View) time.Duration {
		best := time.Hour
		for i := 0; i < 5; i++ {
			id++
			t0 := time.Now()
			must(v.Exec(ctx, `INSERT INTO events VALUES (:id, 'x')`, map[string]any{"id": id}))
			if d := time.Since(t0); d < best {
				best = d
			}
		}
		return best.Round(time.Millisecond)
	}
	wEU, wAP := write(eu), write(ap)
	fmt.Printf("write from eu (leader's region): %v   from ap: %v\n", wEU, wAP)
	check(wAP > wEU+15*time.Millisecond, "distance did not show: eu %v ap %v", wEU, wAP)

	// the fastest of several reads: the simulated distance is a floor every read pays, and
	// a pause from the scheduler or the garbage collector (the machine is busy) only ever adds
	read := func(v *region.View) time.Duration {
		best := time.Hour
		for i := 0; i < 7; i++ {
			t0 := time.Now()
			scalar(ctx, v, `SELECT count(*) FROM events`)
			if d := time.Since(t0); d < best {
				best = d
			}
		}
		return best.Round(time.Millisecond)
	}
	strong, nearest := read(ap), read(g.View("ap", region.Nearest, 0))
	fmt.Printf("read from ap: strong %v, nearest replica %v\n", strong, nearest)
	check(nearest < 10*time.Millisecond && strong > 30*time.Millisecond, "read modes: %v %v", strong, nearest)
	bounded := g.View("ap", region.Bounded, 0)
	id++
	must(eu.Exec(ctx, `INSERT INTO events VALUES (?, 'y')`, id))
	got := scalar(ctx, bounded, `SELECT count(*) FROM events`)
	fmt.Println("bounded read right after a write sees every acknowledged row:", got == int64(id))
	check(got == int64(id), "bounded read missed a write: %v of %d", got, id)

	// Cut eu off: the us and ap replicas are a majority and carry on.
	net.Isolate(g.Members()[1].ID)
	deadline := time.Now().Add(10 * time.Second)
	wrote := false
	for time.Now().Before(deadline) && !wrote {
		if ld, ok := g.Leader(); ok && ld.Region != "eu" {
			id++
			_, err := ld.Node.Exec(ctx, `INSERT INTO events VALUES (?, 'during outage')`, id)
			wrote = err == nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	ld, _ := g.Leader()
	fmt.Println("with eu cut off, writes continue; leader now in:", ld.Region)
	check(wrote, "no write succeeded while eu was down")
	net.Heal()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if g.EnsureHome(ctx) == nil {
			if ld, ok := g.Leader(); ok && ld.Region == "eu" {
				break
			}
		}
	}
	ld, _ = g.Leader()
	fmt.Println("after healing the leader is back in:", ld.Region)
	check(ld.Region == "eu", "leader did not return home")
	check(scalar(ctx, eu, `SELECT count(*) FROM events`) == int64(id), "rows lost in the outage")

	// Geo-partitioning: each region's users live on that region's own group.
	regions := []string{"eu", "us", "ap"}
	var backends []shard.Backend
	for _, r := range regions {
		rg, _ := group("users-"+r, []string{r, r, r}, r)
		for {
			if _, ok := rg.Leader(); ok {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		backends = append(backends, rg.View("us", region.Strong, 0))
	}
	router := must(shard.Open(ctx, shard.Config{Shards: backends, ShardRegions: regions, LocalRegion: "us"}))
	must0(router.CreateTable(ctx, `CREATE TABLE users (id INTEGER PRIMARY KEY, region TEXT NOT NULL, name TEXT)`,
		shard.TableSpec{Key: "region", Lists: map[string]int{"eu": 0, "us": 1, "ap": 2}}))
	must0(router.CreateTable(ctx, `CREATE TABLE plans (code TEXT PRIMARY KEY, price INTEGER)`, shard.TableSpec{Reference: true}))
	must(router.Exec(ctx, `INSERT INTO plans VALUES ('free', 0), ('pro', 10)`))
	n := 0
	for _, r := range regions {
		for i := 0; i < 4; i++ {
			n++
			must(router.Exec(ctx, `INSERT INTO users VALUES (:id, :region, :name)`, map[string]any{"id": n, "region": r, "name": fmt.Sprint(r, "-user-", i)}))
		}
	}
	for i, r := range regions {
		fmt.Printf("users stored in %s: %v\n", r, scalar(ctx, backends[i], `SELECT count(*) FROM users`))
		check(scalar(ctx, backends[i], `SELECT count(*) FROM users`) == int64(4), "region %s holds the wrong rows", r)
	}
	plan := must(router.Explain(`SELECT name FROM users WHERE region = :r`, map[string]any{"r": "eu"}))
	fmt.Println("a regional query runs on one region's group:", plan)
	check(plan == "single shard 0", "plan %s", plan)
	plan = must(router.Explain(`SELECT * FROM plans`))
	fmt.Println("the reference table is read in the local region (us):", plan)
	check(plan == "single shard 1", "plan %s", plan)
	rows := must(router.Query(ctx, `SELECT region, count(*) FROM users GROUP BY region ORDER BY region`))
	fmt.Println("all regions merged:", rows.Values)
	check(fmt.Sprint(rows.Values) == "[[ap 4] [eu 4] [us 4]]", "aggregate %v", rows.Values)
	fmt.Println("\nok")
}
