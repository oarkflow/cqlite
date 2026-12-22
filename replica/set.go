// Package replica implements classic single-primary, multiple-replica
// ("master-slave") replication: one primary streams its durable change log
// (see EnableChangeLog in the root package) to any number of replicas over a
// push-based Transport, with automatic failover when an EpochSource is
// configured.
//
// This is deliberately lighter than package cluster: replicas are not Raft
// voters, so adding or losing one never touches write latency on the
// primary. Failover, when wanted, is fenced through a small, separate
// EpochSource (see Witness in failover.go) rather than making every replica
// pay for full consensus.
package replica

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	cqlite "github.com/oarkflow/cqlite"
)

// Transport carries the replication data plane between members, addressed
// by member ID. HTTPTransport implements it across machines; Network is an
// in-process implementation for tests and examples.
type Transport interface {
	Push(ctx context.Context, to string, req PushRequest) (PushResponse, error)
	Status(ctx context.Context, to string) (StatusResponse, error)
}

// Handler is the receiving side of Transport; *Set implements it.
type Handler interface {
	HandlePush(req PushRequest) PushResponse
	HandleStatus() StatusResponse
}

// PushRequest carries a batch of committed changes from the primary (or a
// cascading replica) to one member, in Cursor order. A request with no
// Entries is a heartbeat: it still carries Epoch, so a stale primary learns
// promptly that it has been replaced.
type PushRequest struct {
	From    string
	Epoch   uint64
	UpTo    int64
	Entries []cqlite.LogEntry
}

// PushResponse is the receiving member's reply. Err is set, and Entries are
// not applied, when Epoch is behind the receiver's (the sender has been
// fenced) or when applying failed.
type PushResponse struct {
	Applied int
	Skipped int
	Cursor  int64
	Epoch   uint64
	Err     string
}

// StatusResponse is one member's self-reported state.
type StatusResponse struct {
	ID      string
	Role    string // "primary" or "replica"
	Primary string
	Cursor  int64
	Epoch   uint64
	At      time.Time
}

// EpochSource arbitrates who may be primary, giving Set automatic, fenced
// failover. Set works without one too: Config.Epoch may be left nil, and an
// operator calls Set.Promote by hand once they're sure the old primary is
// really gone (there is no split-brain protection in that mode).
type EpochSource interface {
	// Current returns the latest known epoch and the ID of the member it
	// names as primary (empty if none has ever been chosen).
	Current(ctx context.Context) (epoch uint64, primary string, err error)
	// Promote tries to make candidate primary at expectEpoch+1. It succeeds
	// for at most one candidate per epoch (a linearizable compare-and-swap),
	// which is what makes failover safe under concurrent attempts.
	Promote(ctx context.Context, expectEpoch uint64, candidate string) (newEpoch uint64, err error)
}

// ReplicaStatus is what the primary knows about one replica.
type ReplicaStatus struct {
	ID        string
	Cursor    int64 // last cursor this replica acknowledged
	Lag       int64 // primary's log head minus Cursor, in entries
	LastAck   time.Time
	Reachable bool
}

// Status is a Set member's view of the whole replica set.
type Status struct {
	ID       string
	Role     string
	Primary  string
	Epoch    uint64
	Replicas []ReplicaStatus // populated only when Role == "primary"
}

// Config configures a Set.
type Config struct {
	// ID is this member's own ID.
	ID string
	// Members lists every member's ID, including this one.
	Members []string

	// DB is this member's copy of the database.
	DB *cqlite.DB
	// Transport reaches the other members.
	Transport Transport

	// Tables lists the tables to replicate. Leave it empty to replicate
	// every table that already has change logging enabled (see
	// DB.EnableChangeLog); in that case call EnableChangeLog yourself
	// before Open. When Tables is set, Open calls EnableChangeLog for you.
	Tables []string

	// Epoch, when set, gives automatic fenced failover (see Witness).
	// Left nil, failover is manual only (see Set.Promote).
	Epoch EpochSource

	// HeartbeatInterval is how often the primary pushes to (and the
	// replicas check in with) each other. Default 200ms.
	HeartbeatInterval time.Duration
	// FailoverAfter is how long a replica waits without contact from the
	// primary before it checks whether it should be promoted. Default
	// 5*HeartbeatInterval.
	FailoverAfter time.Duration

	// ApplyDelay, when positive, makes this member a delayed replica: a
	// pushed batch is acknowledged (so the sender doesn't resend it) as
	// soon as it arrives, but only applied to DB, and so only visible to
	// queries, once ApplyDelay has passed. This guards against instantly
	// replicating a mistake (a bad DELETE, say) to every replica; an
	// operator has the delay window to notice and stop replication before
	// it lands. The queue is in memory only: entries received but not yet
	// applied are redelivered, and redelayed, after a restart. Zero (the
	// default) applies immediately, as before this field existed.
	ApplyDelay time.Duration

	Logf func(format string, args ...any)
}

// Set is one member of a replicated database: the primary, or one of its
// replicas. Which one depends only on current state (Role), since any
// member can become primary after a failover.
type Set struct {
	cfg  Config
	logf func(string, ...any)

	mu          sync.RWMutex
	role        string // "primary" or "replica"
	primary     string
	epoch       uint64
	cursor      int64 // best known head of the log (see note on pushTo)
	recvCursor  int64 // furthest cursor received but, under ApplyDelay, not yet applied
	lastContact time.Time
	replicas    map[string]*ReplicaStatus
	pending     []pendingApply // queued batches awaiting ApplyDelay, oldest first

	sub       *cqlite.Subscription
	wake      chan struct{}
	applyWake chan struct{}
	stopCh    chan struct{}
	stopOnce  sync.Once
	wg        sync.WaitGroup
}

// pendingApply is one batch held back by Config.ApplyDelay.
type pendingApply struct {
	at      time.Time
	from    string
	upTo    int64
	entries []cqlite.LogEntry
}

// Open builds a Set but does not start replicating; call Start for that.
func Open(cfg Config) (*Set, error) {
	if cfg.ID == "" {
		return nil, errors.New("replica: Config.ID is required")
	}
	if len(cfg.Members) == 0 {
		return nil, errors.New("replica: Config.Members is empty")
	}
	if cfg.DB == nil {
		return nil, errors.New("replica: Config.DB is required")
	}
	if cfg.Transport == nil {
		return nil, errors.New("replica: Config.Transport is required")
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 200 * time.Millisecond
	}
	if cfg.FailoverAfter <= 0 {
		cfg.FailoverAfter = 5 * cfg.HeartbeatInterval
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}

	if len(cfg.Tables) > 0 {
		if err := cfg.DB.EnableChangeLog(context.Background(), cfg.Tables...); err != nil {
			return nil, fmt.Errorf("replica: enabling change log: %w", err)
		}
	}

	s := &Set{
		cfg:       cfg,
		logf:      cfg.Logf,
		replicas:  make(map[string]*ReplicaStatus),
		wake:      make(chan struct{}, 1),
		applyWake: make(chan struct{}, 1),
		stopCh:    make(chan struct{}),
	}
	for _, id := range cfg.Members {
		if id != cfg.ID {
			s.replicas[id] = &ReplicaStatus{ID: id}
		}
	}

	if cfg.Epoch != nil {
		epoch, primary, err := cfg.Epoch.Current(context.Background())
		if err != nil {
			return nil, fmt.Errorf("replica: reading initial epoch: %w", err)
		}
		if primary == "" {
			primary = cfg.Members[0]
		}
		s.epoch, s.primary = epoch, primary
	} else {
		s.primary = cfg.Members[0]
	}
	s.role = roleFor(s.primary, cfg.ID)
	s.lastContact = time.Now()
	return s, nil
}

// Start begins replicating: pushing, if this member is primary, or waiting
// for pushes (and watching for failover) otherwise.
func (s *Set) Start() {
	s.sub = s.cfg.DB.SubscribeHandle(64)
	s.wg.Add(3)
	go s.drainWake()
	go s.run()
	go s.applyLoop()
}

// Close stops replicating. It does not close Config.DB. Safe to call more
// than once.
func (s *Set) Close() {
	s.stopOnce.Do(func() {
		close(s.stopCh)
		if s.sub != nil {
			s.sub.Close()
		}
		s.wg.Wait()
	})
}

func (s *Set) drainWake() {
	defer s.wg.Done()
	for range s.sub.C {
		select {
		case s.wake <- struct{}{}:
		default:
		}
	}
}

// Role reports whether this member currently believes it is "primary" or
// "replica".
func (s *Set) Role() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.role
}

// Primary reports the ID this member currently believes is primary.
func (s *Set) Primary() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.primary
}

// Epoch reports this member's last-known fencing epoch.
func (s *Set) Epoch() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.epoch
}

// MemberStatus asks member id for its own status: a live StatusResponse
// (role, primary, cursor, epoch), fetched locally when id is this member
// and through Config.Transport otherwise. Router uses this to find a fresh
// replica regardless of which member it runs alongside.
func (s *Set) MemberStatus(ctx context.Context, id string) (StatusResponse, error) {
	if id == s.cfg.ID {
		return s.HandleStatus(), nil
	}
	return s.cfg.Transport.Status(ctx, id)
}

// Promote makes this member primary immediately, bumping its local epoch.
// Use it when Config.Epoch is nil (no automatic failover): the caller is
// responsible for being sure no other member still believes it is primary,
// since without an EpochSource nothing fences the old one.
func (s *Set) Promote() {
	s.mu.Lock()
	s.primary = s.cfg.ID
	s.role = "primary"
	s.epoch++
	s.lastContact = time.Now()
	s.mu.Unlock()
	s.logf("replica: %s promoted itself to primary (manual, epoch %d)", s.cfg.ID, s.epoch)
}

// Status reports this member's view of the set: its own role, and, when it
// is primary, every replica's last-known cursor and lag.
func (s *Set) Status() Status {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := Status{ID: s.cfg.ID, Role: s.role, Primary: s.primary, Epoch: s.epoch}
	if s.role != "primary" {
		return st
	}
	for _, id := range s.cfg.Members {
		rs, ok := s.replicas[id]
		if !ok {
			continue
		}
		cp := *rs
		cp.Lag = s.cursor - cp.Cursor
		st.Replicas = append(st.Replicas, cp)
	}
	return st
}

func roleFor(primary, self string) string {
	if primary == self {
		return "primary"
	}
	return "replica"
}
