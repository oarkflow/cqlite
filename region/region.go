// Package region runs replicated groups across regions: where the leader
// lives, which replica answers a read, and what each choice costs in latency.
//
// A Group is one Raft group (cluster.Node per member) whose members sit in
// regions. Writes always go through the leader, so a group's write latency is the
// round trip from the client to the leader plus the leader's round trip to the
// nearest majority. EnsureHome keeps the leader in the group's home region, the
// region its writers are in, so that cost is the lowest the topology allows.
//
// Reads choose their price per call (ReadMode):
//
//	Strong   linearizable, served by the leader (one quorum heartbeat);
//	Nearest  served by the closest replica from its own copy: local latency,
//	         but it may trail the leader (a write you just made can be missing);
//	Bounded  the closest replica that trails the leader by at most MaxLag log
//	         entries, otherwise the leader.
//
// A View binds a group to the region a client sits in and is a shard.Backend, so
// a shard.Router can use one View per shard. With Topology.Simulate set, a View
// sleeps for the round trip to the member it uses, which lets tests and demos
// show real latency differences without a network.
//
// Surviving a region: with members in three regions, losing any one region
// leaves a majority; the group elects a leader in a surviving region, writes
// continue, and EnsureHome moves the leader back after the region returns.
package region

import (
	"context"
	"errors"
	"sort"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/cluster"
	"github.com/oarkflow/cqlite/cluster/raft"
)

// Member is one replica and where it runs.
type Member struct {
	ID     string
	Region string
	Node   *cluster.Node
}

// Topology gives the one-way latency between regions.
type Topology struct {
	// OneWay returns the one-way latency between two regions (0 within a region).
	OneWay func(a, b string) time.Duration
	// Simulate makes Views sleep for the round trip to the member they call.
	Simulate bool
}

// Matrix builds a symmetric Topology from pairs of regions.
func Matrix(oneWay map[[2]string]time.Duration) Topology {
	return Topology{OneWay: func(a, b string) time.Duration {
		if a == b {
			return 0
		}
		if d, ok := oneWay[[2]string{a, b}]; ok {
			return d
		}
		return oneWay[[2]string{b, a}]
	}}
}

// Group is a replicated group spread over regions.
type Group struct {
	Home    string
	members []Member
	topo    Topology
	// Timeout bounds how long calls wait for a leader (default 5s).
	Timeout time.Duration
}

// NewGroup groups the members of one Raft group; home is the region the leader
// should live in.
func NewGroup(home string, topo Topology, members ...Member) *Group {
	return &Group{Home: home, members: members, topo: topo, Timeout: 5 * time.Second}
}

// Members returns the replicas.
func (g *Group) Members() []Member { return g.members }

func (g *Group) alive(m Member) bool { return !m.Node.Raft().Stopped() }

// Leader returns the current leader and its region.
//
// A member cut off from the others keeps believing it leads until it hears of a
// newer term, so when several claim leadership the one with the highest term is
// the real one.
func (g *Group) Leader() (Member, bool) {
	var best Member
	var term uint64
	found := false
	for _, m := range g.members {
		if !g.alive(m) || !m.Node.Raft().IsLeader() {
			continue
		}
		if t := m.Node.Status().Term; !found || t > term {
			best, term, found = m, t, true
		}
	}
	return best, found
}

func (g *Group) waitLeader(ctx context.Context) (Member, error) {
	deadline := time.Now().Add(g.Timeout)
	for {
		if m, ok := g.Leader(); ok {
			return m, nil
		}
		if time.Now().After(deadline) {
			return Member{}, errors.New("region: group has no leader")
		}
		select {
		case <-ctx.Done():
			return Member{}, ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// EnsureHome moves the leader into the home region if a live member is there. It
// does nothing when the leader already is, and returns an error when no member
// of the home region is available (the group keeps working from elsewhere).
func (g *Group) EnsureHome(ctx context.Context) error {
	l, err := g.waitLeader(ctx)
	if err != nil {
		return err
	}
	if l.Region == g.Home {
		return nil
	}
	var lastErr error = errors.New("region: no live member in the home region " + g.Home)
	for _, m := range g.members {
		if m.Region != g.Home || !g.alive(m) {
			continue
		}
		tctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := l.Node.TransferLeadership(tctx, m.ID)
		cancel()
		if err == nil {
			return nil
		}
		lastErr = err
	}
	return lastErr
}

// ReadMode selects how fresh a read must be.
type ReadMode int

const (
	Strong ReadMode = iota
	Nearest
	Bounded
)

// View is a group as seen from one region. It implements shard.Backend.
type View struct {
	g      *Group
	from   string
	Mode   ReadMode
	MaxLag uint64 // Bounded: log entries a replica may trail the leader by
}

// View binds the group to a client region.
func (g *Group) View(clientRegion string, mode ReadMode, maxLag uint64) *View {
	return &View{g: g, from: clientRegion, Mode: mode, MaxLag: maxLag}
}

func (v *View) rtt(to string) {
	if v.g.topo.Simulate && v.g.topo.OneWay != nil {
		time.Sleep(2 * v.g.topo.OneWay(v.from, to))
	}
}

// nearest lists live members closest first.
func (v *View) nearest() []Member {
	var out []Member
	for _, m := range v.g.members {
		if v.g.alive(m) {
			out = append(out, m)
		}
	}
	d := func(m Member) time.Duration {
		if v.g.topo.OneWay == nil {
			return 0
		}
		return v.g.topo.OneWay(v.from, m.Region)
	}
	sort.SliceStable(out, func(i, j int) bool { return d(out[i]) < d(out[j]) })
	return out
}

func (v *View) write(ctx context.Context, idempotent bool, fn func(*cluster.Node) error) error {
	for attempt := 0; attempt < 40; attempt++ {
		l, err := v.g.waitLeader(ctx)
		if err != nil {
			return err
		}
		v.rtt(l.Region)
		err = fn(l.Node)
		var nl *raft.NotLeaderError
		switch {
		case err == nil:
			return nil
		case errors.As(err, &nl):
		case idempotent && (errors.Is(err, raft.ErrLeadershipLost) || errors.Is(err, raft.ErrStopped)):
		default:
			return err
		}
		time.Sleep(5 * time.Millisecond)
	}
	return errors.New("region: no stable leader")
}

func (v *View) Exec(ctx context.Context, sql string, args ...any) (res cqlite.Result, err error) {
	err = v.write(ctx, false, func(n *cluster.Node) error { res, err = n.Exec(ctx, sql, args...); return err })
	return
}

func (v *View) Batch(ctx context.Context, stmts []cluster.Stmt) (res []cqlite.Result, err error) {
	err = v.write(ctx, false, func(n *cluster.Node) error { res, err = n.Batch(ctx, stmts); return err })
	return
}

func (v *View) Prepare(ctx context.Context, txid string, stmts []cluster.Stmt) (res []cqlite.Result, err error) {
	err = v.write(ctx, true, func(n *cluster.Node) error { res, err = n.Prepare(ctx, txid, stmts); return err })
	return
}

func (v *View) Commit(ctx context.Context, txid string) error {
	return v.write(ctx, true, func(n *cluster.Node) error { return n.Commit(ctx, txid) })
}

func (v *View) Abort(ctx context.Context, txid string) error {
	return v.write(ctx, true, func(n *cluster.Node) error { return n.Abort(ctx, txid) })
}

func (v *View) Prepared(ctx context.Context) (ids []string, err error) {
	err = v.write(ctx, true, func(n *cluster.Node) error { ids, err = n.Prepared(ctx); return err })
	return
}

// Query reads according to the view's mode.
func (v *View) Query(ctx context.Context, sql string, args ...any) (*cqlite.Rows, error) {
	if v.Mode != Strong {
		leader, hasLeader := v.g.Leader()
		for _, m := range v.nearest() {
			if v.Mode == Bounded && hasLeader && m.ID != leader.ID {
				ls, ms := leader.Node.Status(), m.Node.Status()
				if ls.CommitIndex > ms.Applied && ls.CommitIndex-ms.Applied > v.MaxLag {
					continue // trails too far
				}
			}
			v.rtt(m.Region)
			return m.Node.Query(ctx, cluster.Stale, sql, args...)
		}
	}
	var rows *cqlite.Rows
	err := v.write(ctx, true, func(n *cluster.Node) error {
		var err error
		rows, err = n.Query(ctx, cluster.Linearizable, sql, args...)
		return err
	})
	return rows, err
}
