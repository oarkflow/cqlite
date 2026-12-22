// Package raft is an implementation of the Raft consensus algorithm: leader
// election with pre-vote, log replication, commit by majority, snapshots and
// log compaction, and linearizable reads. It has no dependencies; storage and
// transport are interfaces, so it runs over memory (tests), cqlite tables
// (cluster.DBStorage) or HTTP (cluster.HTTPTransport).
//
// Membership starts from configured voters and can be changed with AddVoter
// and RemoveVoter. Committed membership and commit position are persisted, and
// snapshots carry the voter set so restarts and compaction preserve it.
package raft

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Entry kinds.
const (
	KindNormal uint8 = iota // application data, handed to the state machine
	KindNoop                // a leader's first entry of its term; never applied
	KindConfig              // a single-voter membership change; applied once committed
)

// Entry is one record of the replicated log.
type Entry struct {
	Index uint64
	Term  uint64
	Kind  uint8
	Data  []byte
}

// HardState is what must survive a restart before a node answers any RPC.
type HardState struct {
	Term        uint64
	VotedFor    string
	CommitIndex uint64 // highest log index known committed on this node
}

// Snapshot is the state machine's state at Index (the term of that entry is Term).
type Snapshot struct {
	Index uint64
	Term  uint64
	Data  []byte
	// Voters is the committed voter set at Index. Empty means a snapshot made
	// by a version that did not persist membership, so startup uses Config.Peers.
	Voters []string
}

// StateMachine is the replicated application.
type StateMachine interface {
	// Apply executes a committed entry. It is called once per entry, in log
	// order, from a single goroutine. The result goes to the Propose call that
	// created the entry (on the leader that proposed it).
	Apply(e Entry) any
	// Snapshot serialises the current state. It is called from the apply
	// goroutine, so it reflects exactly the entries applied so far.
	Snapshot() ([]byte, error)
	// Restore replaces the state with a snapshot (also on the apply goroutine).
	Restore(data []byte) error
}

// Storage persists the log and hard state. Methods are called with the node's
// lock held and must be durable when they return.
type Storage interface {
	// Load returns what was stored: hard state, the latest snapshot (zero when
	// none) and the entries after it, in order.
	Load() (HardState, Snapshot, []Entry, error)
	SaveHardState(HardState) error
	// Append stores entries after the current last entry.
	Append([]Entry) error
	// TruncateSuffix deletes entries with Index >= from.
	TruncateSuffix(from uint64) error
	// SaveSnapshot stores a snapshot and deletes entries with Index <= snap.Index.
	SaveSnapshot(Snapshot) error
}

// Transport sends RPCs to a peer. A returned error means "no answer" (the
// message may or may not have been delivered); Raft retries.
type Transport interface {
	RequestVote(ctx context.Context, to string, req VoteRequest) (VoteResponse, error)
	AppendEntries(ctx context.Context, to string, req AppendRequest) (AppendResponse, error)
	InstallSnapshot(ctx context.Context, to string, req SnapshotRequest) (SnapshotResponse, error)
}

// Handler is the server side of Transport; *Node implements it.
type Handler interface {
	HandleVote(VoteRequest) VoteResponse
	HandleAppend(AppendRequest) AppendResponse
	HandleSnapshot(SnapshotRequest) SnapshotResponse
}

type VoteRequest struct {
	Term         uint64 // candidate's term (for a pre-vote: the term it would use)
	Candidate    string
	LastLogIndex uint64
	LastLogTerm  uint64
	PreVote      bool
}

type VoteResponse struct {
	Term    uint64
	Granted bool
}

type AppendRequest struct {
	Term         uint64
	Leader       string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64
	// TimeoutNow tells the receiver to start an election at once (leadership
	// transfer): the leader has made sure its log is complete.
	TimeoutNow bool
}

type AppendResponse struct {
	Term    uint64
	Success bool
	// On failure: where the leader should retry from.
	ConflictIndex uint64
	ConflictTerm  uint64
	LastIndex     uint64
}

type SnapshotRequest struct {
	Term     uint64
	Leader   string
	Snapshot Snapshot
}

type SnapshotResponse struct {
	Term uint64
}

// Config configures a Node.
type Config struct {
	ID    string
	Peers []string // every voter including this node

	// Learners lists non-voting members: they receive the replicated log
	// (AppendEntries/InstallSnapshot) like any follower but never vote and
	// never count toward quorum, so adding or losing one never touches write
	// latency. Give every node, including a learner's own, the same
	// Learners list (the way Peers is already the same on every node).
	// Promote a caught-up learner to a voter with Node.AddVoter; that is the
	// recommended way to add a voter; adding a brand-new, never-replicated
	// ID directly also works (it catches up the same way a restarted
	// follower does) but leaves a slower window before it can help commit.
	Learners []string

	Storage   Storage
	Transport Transport
	Machine   StateMachine

	// Timing. The election timeout is chosen at random in [Min, 2*Min).
	ElectionTimeout   time.Duration // default 300ms
	HeartbeatInterval time.Duration // default ElectionTimeout/6

	// SnapshotThreshold: take a snapshot when this many entries have been
	// applied since the last one (0 = default 1000, negative = never).
	SnapshotThreshold int
	// MaxBatch bounds the entries sent in one AppendEntries (default 256).
	MaxBatch int
	// Logf receives diagnostics (optional).
	Logf func(format string, args ...any)
}

// Errors.
var (
	ErrStopped         = errors.New("raft: node stopped")
	ErrLeadershipLost  = errors.New("raft: leadership lost before the entry was known to be committed")
	ErrTimeout         = errors.New("raft: timed out")
	errNoQuorumContact = errors.New("raft: no contact with a quorum")
)

// NotLeaderError reports where the leader is, when known.
type NotLeaderError struct{ Leader string }

func (e *NotLeaderError) Error() string {
	if e.Leader == "" {
		return "raft: not the leader (none known)"
	}
	return fmt.Sprintf("raft: not the leader (leader is %s)", e.Leader)
}

// Role of a node.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string { return [...]string{"follower", "candidate", "leader"}[r] }

// Status is a snapshot of a node's view.
type Status struct {
	ID          string
	Role        Role
	Term        uint64
	Leader      string
	CommitIndex uint64
	Applied     uint64
	LastIndex   uint64
	SnapIndex   uint64
	Peers       []string // current voting members
	Learners    []string // configured learners
}
