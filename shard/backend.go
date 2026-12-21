package shard

import (
	"context"
	"errors"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/cluster"
	"github.com/oarkflow/cqlite/cluster/raft"
)

// Replicated is a shard backed by a Raft group of cluster.Nodes in this
// process (tests, demos, single-binary deployments). Calls go to the current
// leader and follow leadership changes. A write whose outcome is unknown (the
// leader changed while it was in flight) is returned as an error and is not
// retried; Prepare, Commit and Abort are idempotent and are retried.
type Replicated struct {
	nodes   []*cluster.Node
	Timeout time.Duration // how long to wait for a leader (default 5s)
}

// NewReplicated groups the nodes of one Raft group.
func NewReplicated(nodes ...*cluster.Node) *Replicated {
	return &Replicated{nodes: nodes, Timeout: 5 * time.Second}
}

func (g *Replicated) leader(ctx context.Context) (*cluster.Node, error) {
	deadline := time.Now().Add(g.Timeout)
	for {
		for _, n := range g.nodes {
			if !n.Raft().Stopped() && n.Raft().IsLeader() {
				return n, nil
			}
		}
		if time.Now().After(deadline) {
			return nil, errors.New("shard: replicated group has no leader")
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// do runs fn on the leader, moving on when it turns out not to be one.
func (g *Replicated) do(ctx context.Context, idempotent bool, fn func(*cluster.Node) error) error {
	for attempt := 0; attempt < 40; attempt++ {
		n, err := g.leader(ctx)
		if err != nil {
			return err
		}
		err = fn(n)
		var nl *raft.NotLeaderError
		switch {
		case err == nil:
			return nil
		case errors.As(err, &nl):
			time.Sleep(5 * time.Millisecond) // definitely not applied: safe to retry
		case idempotent && (errors.Is(err, raft.ErrLeadershipLost) || errors.Is(err, raft.ErrStopped)):
			time.Sleep(5 * time.Millisecond)
		default:
			return err
		}
	}
	return errors.New("shard: no stable leader")
}

func (g *Replicated) Exec(ctx context.Context, sql string, args ...any) (res cqlite.Result, err error) {
	err = g.do(ctx, false, func(n *cluster.Node) error { res, err = n.Exec(ctx, sql, args...); return err })
	return
}

func (g *Replicated) Query(ctx context.Context, sql string, args ...any) (rows *cqlite.Rows, err error) {
	err = g.do(ctx, true, func(n *cluster.Node) error { rows, err = n.Query(ctx, cluster.Linearizable, sql, args...); return err })
	return
}

func (g *Replicated) Batch(ctx context.Context, stmts []cluster.Stmt) (res []cqlite.Result, err error) {
	err = g.do(ctx, false, func(n *cluster.Node) error { res, err = n.Batch(ctx, stmts); return err })
	return
}

func (g *Replicated) Prepare(ctx context.Context, txid string, stmts []cluster.Stmt) (res []cqlite.Result, err error) {
	err = g.do(ctx, true, func(n *cluster.Node) error { res, err = n.Prepare(ctx, txid, stmts); return err })
	return
}

func (g *Replicated) Commit(ctx context.Context, txid string) error {
	return g.do(ctx, true, func(n *cluster.Node) error { return n.Commit(ctx, txid) })
}

func (g *Replicated) Abort(ctx context.Context, txid string) error {
	return g.do(ctx, true, func(n *cluster.Node) error { return n.Abort(ctx, txid) })
}

func (g *Replicated) Prepared(ctx context.Context) (ids []string, err error) {
	err = g.do(ctx, true, func(n *cluster.Node) error { ids, err = n.Prepared(ctx); return err })
	return
}
