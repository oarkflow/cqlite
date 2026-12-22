// A two-tier cascading topology with one delayed replica mixed in.
//
// Scenario: a region ("eu") has its own two local readers that should never
// need a round trip to the home region, so the home primary streams to one
// "eu-hub" replica, which re-streams to "eu-reader-1" and "eu-reader-2" over
// a second replica.Set bound to the hub's own DB; the primary's fan-out
// stays at one connection no matter how many readers the region grows. A
// separate "archive" replica applies everything it receives 1 second late
// on purpose: an operator watching the primary has that whole second to
// catch and stop a bad write (say, a mistaken DELETE) before archive would
// have replicated it too.
//
// Shows:    cascading replication (a replica.Set forwarding what it
//
//	receives to its own sub-replicas) and Config.ApplyDelay (a
//	replica that holds back what it receives before applying it).
//
// Run:      go run ./examples/cascadingreplica
package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	db "github.com/oarkflow/cqlite"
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

func open(ctx context.Context) *db.DB {
	d, err := db.Open(":memory:", db.Options{})
	must(err)
	_, err = d.Exec(ctx, `CREATE TABLE events (id INTEGER PRIMARY KEY, what TEXT)`)
	must(err)
	must(d.EnableChangeLog(ctx, "events"))
	return d
}

func join(net *replica.Network, id string, cfg replica.Config) *replica.Set {
	lt := &lateTransport{}
	cfg.ID, cfg.Transport = id, lt
	s, err := replica.Open(cfg)
	must(err)
	lt.set(net.Join(id, s))
	s.Start()
	return s
}

func count(d *db.DB) int64 {
	rows, err := d.Query(context.Background(), `SELECT count(*) FROM events`)
	must(err)
	r, _ := rows.Next()
	return r[0].(int64)
}

func main() {
	ctx := context.Background()

	dbs := map[string]*db.DB{}
	for _, id := range []string{"home", "eu-hub", "eu-reader-1", "eu-reader-2", "archive"} {
		dbs[id] = open(ctx)
	}

	// Tier 1: home streams to eu-hub and archive directly. archive holds
	// back everything it receives for a second before applying it.
	homeNet := replica.NewNetwork()
	homeIDs := []string{"home", "eu-hub", "archive"}
	homeTier := map[string]*replica.Set{}
	for _, id := range homeIDs {
		delay := time.Duration(0)
		if id == "archive" {
			delay = time.Second
		}
		homeTier[id] = join(homeNet, id, replica.Config{
			Members: homeIDs, DB: dbs[id], HeartbeatInterval: 50 * time.Millisecond, ApplyDelay: delay,
		})
	}

	// Tier 2: eu-hub re-streams to its own region's readers over a second
	// Set, bound to the same DB it is itself a replica in. It's cfg.Members[0]
	// here, with no EpochSource, so it is (and stays) this sub-group's
	// primary: a mid-tier member just needs a second Set to fan data out
	// further, nothing in package replica has to know about tiers at all.
	euNet := replica.NewNetwork()
	euIDs := []string{"eu-hub", "eu-reader-1", "eu-reader-2"}
	euTier := map[string]*replica.Set{}
	for _, id := range euIDs {
		euTier[id] = join(euNet, id, replica.Config{
			Members: euIDs, DB: dbs[id], HeartbeatInterval: 50 * time.Millisecond,
		})
	}

	defer func() {
		for _, s := range homeTier {
			s.Close()
		}
		for _, s := range euTier {
			s.Close()
		}
	}()

	start := time.Now()
	for i := 1; i <= 5; i++ {
		_, err := dbs["home"].Exec(ctx, `INSERT INTO events VALUES (?, ?)`, int64(i), "signup")
		must(err)
	}
	fmt.Println("wrote 5 events to home")

	for {
		if count(dbs["eu-hub"]) == 5 && count(dbs["eu-reader-1"]) == 5 && count(dbs["eu-reader-2"]) == 5 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	fmt.Printf("after %s: eu-hub, eu-reader-1 and eu-reader-2 all have 5 rows (cascaded through eu-hub)\n", time.Since(start).Round(time.Millisecond))
	fmt.Printf("archive still has %d rows (held back by its 1s ApplyDelay)\n", count(dbs["archive"]))

	for count(dbs["archive"]) < 5 {
		time.Sleep(10 * time.Millisecond)
	}
	fmt.Printf("after %s: archive finally caught up to 5 rows\n", time.Since(start).Round(time.Millisecond))
}
