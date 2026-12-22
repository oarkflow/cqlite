package raft

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"time"
)

// MemoryStorage keeps everything in memory. It survives a node restart within
// one process, which is how the tests exercise recovery.
type MemoryStorage struct {
	mu      sync.Mutex
	hs      HardState
	snap    Snapshot
	entries []Entry
}

func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{} }

func (m *MemoryStorage) Load() (HardState, Snapshot, []Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hs, m.snap, append([]Entry(nil), m.entries...), nil
}

func (m *MemoryStorage) SaveHardState(hs HardState) error {
	m.mu.Lock()
	m.hs = hs
	m.mu.Unlock()
	return nil
}

func (m *MemoryStorage) Append(es []Entry) error {
	m.mu.Lock()
	m.entries = append(m.entries, es...)
	m.mu.Unlock()
	return nil
}

func (m *MemoryStorage) TruncateSuffix(from uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, e := range m.entries {
		if e.Index >= from {
			m.entries = m.entries[:i]
			return nil
		}
	}
	return nil
}

func (m *MemoryStorage) SaveSnapshot(s Snapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap = s
	kept := m.entries[:0:0]
	for _, e := range m.entries {
		if e.Index > s.Index {
			kept = append(kept, e)
		}
	}
	m.entries = kept
	return nil
}

// Network is an in-memory transport with fault injection: partitions, message
// loss and delay. Nodes join it and receive a Transport.
type Network struct {
	mu       sync.Mutex
	handlers map[string]Handler
	blocked  map[[2]string]bool
	down     map[string]bool
	drop     float64
	delay    time.Duration
	links    map[[2]string]time.Duration
	rng      *rand.Rand
}

func NewNetwork() *Network {
	return &Network{handlers: map[string]Handler{}, blocked: map[[2]string]bool{}, down: map[string]bool{}, links: map[[2]string]time.Duration{}, rng: rand.New(rand.NewSource(1))}
}

// Join registers a node's handler and returns its transport.
func (n *Network) Join(id string, h Handler) Transport {
	n.mu.Lock()
	n.handlers[id] = h
	n.mu.Unlock()
	return &netTransport{n: n, from: id}
}

// Leave removes a node (a crashed or stopped process).
func (n *Network) Leave(id string) {
	n.mu.Lock()
	delete(n.handlers, id)
	n.mu.Unlock()
}

// Isolate cuts a node off from everyone, in both directions.
func (n *Network) Isolate(id string) {
	n.mu.Lock()
	n.down[id] = true
	n.mu.Unlock()
}

// Heal removes every partition and isolation.
func (n *Network) Heal() {
	n.mu.Lock()
	n.blocked = map[[2]string]bool{}
	n.down = map[string]bool{}
	n.mu.Unlock()
}

// Partition splits the listed groups from each other (nodes in a group still talk).
func (n *Network) Partition(groups ...[]string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for i, a := range groups {
		for j, b := range groups {
			if i == j {
				continue
			}
			for _, x := range a {
				for _, y := range b {
					n.blocked[[2]string{x, y}] = true
				}
			}
		}
	}
}

// SetLoss drops each message with probability p.
func (n *Network) SetLoss(p float64) { n.mu.Lock(); n.drop = p; n.mu.Unlock() }

// SetDelay delays each message by up to d.
func (n *Network) SetDelay(d time.Duration) { n.mu.Lock(); n.delay = d; n.mu.Unlock() }

// SetLinkDelay sets a fixed one-way delay between two nodes (both directions),
// to model the distance between regions.
func (n *Network) SetLinkDelay(a, b string, d time.Duration) {
	n.mu.Lock()
	n.links[[2]string{a, b}] = d
	n.links[[2]string{b, a}] = d
	n.mu.Unlock()
}

var errUnreachable = errors.New("raft: unreachable")

func (n *Network) route(from, to string) (Handler, time.Duration, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	h, ok := n.handlers[to]
	if !ok || n.down[from] || n.down[to] || n.blocked[[2]string{from, to}] || (n.drop > 0 && n.rng.Float64() < n.drop) {
		return nil, 0, errUnreachable
	}
	d := n.links[[2]string{from, to}]
	if n.delay > 0 {
		d += time.Duration(n.rng.Int63n(int64(n.delay)))
	}
	return h, d, nil
}

type netTransport struct {
	n    *Network
	from string
}

func (t *netTransport) call(ctx context.Context, to string, fn func(Handler)) error {
	h, d, err := t.n.route(t.from, to)
	if err != nil {
		return err
	}
	if d > 0 {
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	fn(h)
	// The reply travels back through the same network.
	_, back, err := t.n.route(to, t.from)
	if err != nil {
		return err
	}
	if back > 0 {
		select {
		case <-time.After(back):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (t *netTransport) RequestVote(ctx context.Context, to string, req VoteRequest) (resp VoteResponse, err error) {
	err = t.call(ctx, to, func(h Handler) { resp = h.HandleVote(req) })
	return
}

// AppendEntries/InstallSnapshot do not copy entries or snapshot data:
// replicateOnce already detaches both from the leader's log/snapshot
// before handing them to the transport, and a shallow entry copy would
// not isolate the shared Data bytes anyway.
func (t *netTransport) AppendEntries(ctx context.Context, to string, req AppendRequest) (resp AppendResponse, err error) {
	err = t.call(ctx, to, func(h Handler) { resp = h.HandleAppend(req) })
	return
}

func (t *netTransport) InstallSnapshot(ctx context.Context, to string, req SnapshotRequest) (resp SnapshotResponse, err error) {
	err = t.call(ctx, to, func(h Handler) { resp = h.HandleSnapshot(req) })
	return
}
