package replica

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/oarkflow/cqlite/cluster"
	"github.com/oarkflow/cqlite/cluster/raft"
)

// Witness turns a small cluster.Node into an EpochSource: a linearizable
// compare-and-swap over "who is primary, at what epoch", used to fence a
// Set's automatic failover without making every data replica a Raft voter.
// Run it on its own tiny Raft group (3 or 5 witness nodes, holding nothing
// but this one row) — see cluster.Open — never on the data primary's own
// group.
type Witness struct {
	node *cluster.Node
}

const witnessDDL = `CREATE TABLE IF NOT EXISTS _replica_epoch (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	epoch INTEGER NOT NULL,
	primary_id TEXT NOT NULL
)`

// NewWitness wraps an already-started cluster.Node. It blocks briefly,
// retrying, until the witness group has a leader to create its schema on;
// most callers with more than one witness node should use NewWitnessGroup
// instead, which tries every node rather than requiring this exact one to
// become leader.
func NewWitness(node *cluster.Node) (*Witness, error) {
	w := &Witness{node: node}
	if err := retryUntilLeader(func() error { return w.init(context.Background()) }); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *Witness) init(ctx context.Context) error {
	if _, err := w.node.Exec(ctx, witnessDDL); err != nil {
		return err
	}
	_, err := w.node.Exec(ctx, `INSERT OR IGNORE INTO _replica_epoch (id, epoch, primary_id) VALUES (1, 0, '')`)
	return err
}

// Current implements EpochSource. It runs a stale (local) read, which
// succeeds on any witness node once the schema exists, not only the leader.
func (w *Witness) Current(ctx context.Context) (uint64, string, error) {
	rows, err := w.node.Query(ctx, cluster.Stale, `SELECT epoch, primary_id FROM _replica_epoch WHERE id = 1`)
	if err != nil {
		return 0, "", err
	}
	r, ok := rows.Next()
	if !ok {
		return 0, "", nil
	}
	return uint64(r[0].(int64)), r[1].(string), nil
}

// Promote implements EpochSource: a conditional update that only the
// witness group's current Raft leader can apply, and that only succeeds
// once per epoch.
func (w *Witness) Promote(ctx context.Context, expectEpoch uint64, candidate string) (uint64, error) {
	res, err := w.node.Exec(ctx, `UPDATE _replica_epoch SET epoch = epoch + 1, primary_id = ? WHERE id = 1 AND epoch = ?`,
		candidate, int64(expectEpoch))
	if err != nil {
		return 0, err
	}
	if res.RowsAffected == 0 {
		cur, _, _ := w.Current(ctx)
		return cur, fmt.Errorf("replica: promotion at epoch %d is stale (current epoch %d)", expectEpoch, cur)
	}
	return expectEpoch + 1, nil
}

// WitnessGroup is an EpochSource over several witness nodes reachable
// directly in this process (as cluster.Node values), such as in a test or
// an example that runs a whole witness group in-process. It tries every
// node in turn, which is always enough to reach whichever one is the
// witness group's current Raft leader. Across machines, give every
// replica.Set member an EpochSource that instead proxies Current/Promote to
// each witness's own HTTP endpoint the same way.
type WitnessGroup struct {
	witnesses []*Witness
}

// NewWitnessGroup wraps already-started cluster.Node values and waits for
// the group to elect a leader so it can create its schema.
func NewWitnessGroup(nodes ...*cluster.Node) (*WitnessGroup, error) {
	if len(nodes) == 0 {
		return nil, errors.New("replica: NewWitnessGroup needs at least one node")
	}
	g := &WitnessGroup{}
	for _, n := range nodes {
		g.witnesses = append(g.witnesses, &Witness{node: n})
	}
	err := retryUntilLeader(func() error {
		var lastErr error
		for _, w := range g.witnesses {
			if lastErr = w.init(context.Background()); lastErr == nil {
				return nil
			}
		}
		return lastErr
	})
	if err != nil {
		return nil, err
	}
	return g, nil
}

func (g *WitnessGroup) Current(ctx context.Context) (uint64, string, error) {
	var lastErr error
	for _, w := range g.witnesses {
		epoch, primary, err := w.Current(ctx)
		if err == nil {
			return epoch, primary, nil
		}
		lastErr = err
	}
	return 0, "", lastErr
}

func (g *WitnessGroup) Promote(ctx context.Context, expectEpoch uint64, candidate string) (uint64, error) {
	var lastErr error
	for _, w := range g.witnesses {
		epoch, err := w.Promote(ctx, expectEpoch, candidate)
		if err == nil {
			return epoch, nil
		}
		lastErr = err
	}
	return 0, lastErr
}

// retryUntilLeader retries fn for a few seconds, which is normally enough
// for a freshly started Raft group to elect a leader (default election
// timeout 300ms); it only matters right after the witness nodes start.
func retryUntilLeader(fn func() error) error {
	deadline := time.Now().Add(5 * time.Second)
	var err error
	for {
		if err = fn(); err == nil {
			return nil
		}
		var nl *raft.NotLeaderError
		if !errors.As(err, &nl) || time.Now().After(deadline) {
			return err
		}
		time.Sleep(20 * time.Millisecond)
	}
}
