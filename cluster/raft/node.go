package raft

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

type proposalResult struct {
	value any
	err   error
}

type waiter struct {
	term uint64
	ch   chan proposalResult
}

// Node is one member of a Raft group.
type Node struct {
	cfg Config
	id  string

	mu       sync.Mutex
	role     Role
	term     uint64
	votedFor string
	leader   string

	log      []Entry // entries after the snapshot
	snap     Snapshot
	commit   uint64
	applied  uint64
	pendSnap *Snapshot // a received snapshot the apply loop must restore

	electionDeadline time.Time
	lastLeaderHeard  time.Time

	// leader state
	next       map[string]uint64
	match      map[string]uint64
	ackedSend  map[string]time.Time // send time of the latest request each peer answered
	termStart  uint64               // index of this leader's first entry (the no-op)
	waiters    map[uint64]*waiter
	leaderStop chan struct{}

	kick      map[string]chan struct{} // wakes a peer's replication loop
	applyKick chan struct{}
	stop      chan struct{}
	stopped   bool
	wg        sync.WaitGroup
	rng       *rand.Rand
}

// NewNode loads the stored state and returns a node that is not yet running.
func NewNode(cfg Config) (*Node, error) {
	if cfg.ElectionTimeout <= 0 {
		cfg.ElectionTimeout = 300 * time.Millisecond
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = cfg.ElectionTimeout / 6
	}
	if cfg.SnapshotThreshold == 0 {
		cfg.SnapshotThreshold = 1000
	}
	if cfg.MaxBatch <= 0 {
		cfg.MaxBatch = 256
	}
	n := &Node{
		cfg: cfg, id: cfg.ID,
		waiters:   map[uint64]*waiter{},
		kick:      map[string]chan struct{}{},
		applyKick: make(chan struct{}, 1),
		stop:      make(chan struct{}),
		rng:       rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(len(cfg.ID))*7919)),
	}
	for _, p := range cfg.Peers {
		n.kick[p] = make(chan struct{}, 1)
	}
	hs, snap, entries, err := cfg.Storage.Load()
	if err != nil {
		return nil, err
	}
	n.term, n.votedFor, n.snap, n.log = hs.Term, hs.VotedFor, snap, entries
	n.commit, n.applied = snap.Index, snap.Index
	if snap.Index > 0 {
		n.pendSnap = &Snapshot{Index: snap.Index, Term: snap.Term, Data: snap.Data}
	}
	n.resetElectionTimer()
	return n, nil
}

func (n *Node) logf(format string, args ...any) {
	if n.cfg.Logf != nil {
		n.cfg.Logf("["+n.id+"] "+format, args...)
	}
}

// Start runs the node until Stop.
func (n *Node) Start() {
	n.wg.Add(2)
	go n.tickLoop()
	go n.applyLoop()
	n.kickApply() // restore a persisted snapshot and replay nothing else: commit is unknown after a restart
}

// Stop halts the node. Its storage stays valid for a restart.
func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	close(n.stop)
	if n.leaderStop != nil {
		close(n.leaderStop)
		n.leaderStop = nil
	}
	n.failWaiters(ErrStopped)
	n.mu.Unlock()
	n.wg.Wait()
}

// Status returns the node's current view.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{ID: n.id, Role: n.role, Term: n.term, Leader: n.leader, CommitIndex: n.commit, Applied: n.applied, LastIndex: n.lastIndex(), SnapIndex: n.snap.Index}
}

// ---- log helpers (callers hold n.mu) ----

func (n *Node) lastIndex() uint64 {
	if len(n.log) > 0 {
		return n.log[len(n.log)-1].Index
	}
	return n.snap.Index
}

func (n *Node) lastTerm() uint64 {
	if len(n.log) > 0 {
		return n.log[len(n.log)-1].Term
	}
	return n.snap.Term
}

// termAt returns the term of the entry at index (0 and ok=false when unknown).
func (n *Node) termAt(index uint64) (uint64, bool) {
	if index == n.snap.Index {
		return n.snap.Term, true
	}
	if index < n.snap.Index || index > n.lastIndex() {
		return 0, false
	}
	return n.log[index-n.snap.Index-1].Term, true
}

func (n *Node) entryAt(index uint64) *Entry {
	if index <= n.snap.Index || index > n.lastIndex() {
		return nil
	}
	return &n.log[index-n.snap.Index-1]
}

func (n *Node) quorum() int { return len(n.cfg.Peers)/2 + 1 }

func (n *Node) resetElectionTimer() {
	d := n.cfg.ElectionTimeout
	n.electionDeadline = time.Now().Add(d + time.Duration(n.rng.Int63n(int64(d))))
}

func (n *Node) persistHard() {
	if err := n.cfg.Storage.SaveHardState(HardState{Term: n.term, VotedFor: n.votedFor}); err != nil {
		n.logf("saving hard state: %v", err)
		panic("raft: cannot persist hard state: " + err.Error()) // continuing would break safety
	}
}

func (n *Node) failWaiters(err error) {
	for idx, w := range n.waiters {
		w.ch <- proposalResult{err: err}
		delete(n.waiters, idx)
	}
}

// becomeFollower adopts a (possibly newer) term.
func (n *Node) becomeFollower(term uint64, leader string) {
	changed := term != n.term
	if changed {
		n.term = term
		n.votedFor = ""
		n.persistHard()
	}
	if n.role == Leader {
		if n.leaderStop != nil {
			close(n.leaderStop)
			n.leaderStop = nil
		}
		n.failWaiters(ErrLeadershipLost)
	}
	n.role = Follower
	n.leader = leader
}

// ---- ticking ----

func (n *Node) tickLoop() {
	defer n.wg.Done()
	t := time.NewTicker(n.cfg.HeartbeatInterval / 3)
	defer t.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-t.C:
			n.mu.Lock()
			startElection := n.role != Leader && time.Now().After(n.electionDeadline)
			if startElection {
				n.resetElectionTimer()
			}
			n.mu.Unlock()
			if startElection {
				n.campaign()
			}
		}
	}
}

// campaign runs a pre-vote and, if a quorum would vote for this node, a real election.
func (n *Node) campaign() { n.campaignOpt(false) }

// campaignOpt runs an election; force skips the pre-vote (a leadership transfer
// the current leader asked for).
func (n *Node) campaignOpt(force bool) {
	n.mu.Lock()
	if n.stopped || n.role == Leader {
		n.mu.Unlock()
		return
	}
	term := n.term
	lastIdx, lastTerm := n.lastIndex(), n.lastTerm()
	n.mu.Unlock()

	if !force && len(n.cfg.Peers) > 1 && !n.gather(VoteRequest{Term: term + 1, Candidate: n.id, LastLogIndex: lastIdx, LastLogTerm: lastTerm, PreVote: true}, term) {
		return
	}
	n.mu.Lock()
	if n.stopped || n.term != term || n.role == Leader {
		n.mu.Unlock()
		return
	}
	n.term++
	n.votedFor = n.id
	n.role = Candidate
	n.leader = ""
	n.persistHard()
	n.resetElectionTimer()
	newTerm := n.term
	lastIdx, lastTerm = n.lastIndex(), n.lastTerm()
	n.mu.Unlock()
	n.logf("campaigning for term %d", newTerm)

	if !n.gather(VoteRequest{Term: newTerm, Candidate: n.id, LastLogIndex: lastIdx, LastLogTerm: lastTerm}, newTerm) {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped || n.term != newTerm || n.role != Candidate {
		return
	}
	n.becomeLeader()
}

// gather asks every peer for a vote and reports whether a quorum granted it.
// term is the term this node was in when asking (to notice if it moved on).
func (n *Node) gather(req VoteRequest, term uint64) bool {
	votes := 1
	var mu sync.Mutex
	done := make(chan struct{}, len(n.cfg.Peers))
	ctx, cancel := context.WithTimeout(context.Background(), n.cfg.ElectionTimeout)
	defer cancel()
	for _, p := range n.cfg.Peers {
		if p == n.id {
			continue
		}
		go func(p string) {
			resp, err := n.cfg.Transport.RequestVote(ctx, p, req)
			if err == nil {
				if resp.Term > req.Term && !req.PreVote {
					n.mu.Lock()
					if resp.Term > n.term {
						n.becomeFollower(resp.Term, "")
					}
					n.mu.Unlock()
				}
				if resp.Granted {
					mu.Lock()
					votes++
					mu.Unlock()
				}
			}
			done <- struct{}{}
		}(p)
	}
	for i := 0; i < len(n.cfg.Peers)-1; i++ {
		select {
		case <-done:
			mu.Lock()
			won := votes >= n.quorum()
			mu.Unlock()
			if won {
				return true
			}
		case <-ctx.Done():
			mu.Lock()
			defer mu.Unlock()
			return votes >= n.quorum()
		case <-n.stop:
			return false
		}
	}
	mu.Lock()
	defer mu.Unlock()
	return votes >= n.quorum()
}

// becomeLeader (n.mu held) starts a leadership term.
func (n *Node) becomeLeader() {
	n.role = Leader
	n.leader = n.id
	n.next = map[string]uint64{}
	n.match = map[string]uint64{}
	n.ackedSend = map[string]time.Time{}
	for _, p := range n.cfg.Peers {
		n.next[p] = n.lastIndex() + 1
		n.match[p] = 0
	}
	// A no-op entry of the new term lets the leader commit entries of earlier
	// terms and tells it when it is up to date.
	e := Entry{Index: n.lastIndex() + 1, Term: n.term, Kind: KindNoop}
	n.mustAppend(e)
	n.termStart = e.Index
	n.match[n.id] = e.Index
	n.leaderStop = make(chan struct{})
	stop := n.leaderStop
	term := n.term
	n.logf("became leader for term %d", term)
	for _, p := range n.cfg.Peers {
		if p != n.id {
			n.wg.Add(1)
			go n.peerLoop(p, term, stop)
		}
	}
	n.advanceCommit()
}

func (n *Node) mustAppend(e Entry) {
	if err := n.cfg.Storage.Append([]Entry{e}); err != nil {
		panic("raft: cannot persist log entry: " + err.Error())
	}
	n.log = append(n.log, e)
}

// ---- replication (leader) ----

func (n *Node) peerLoop(peer string, term uint64, stop chan struct{}) {
	defer n.wg.Done()
	t := time.NewTicker(n.cfg.HeartbeatInterval)
	defer t.Stop()
	kick := n.kickChan(peer)
	for {
		if !n.replicateOnce(peer, term) {
			return
		}
		select {
		case <-stop:
			return
		case <-n.stop:
			return
		case <-t.C:
		case <-kick:
		}
	}
}

func (n *Node) kickChan(peer string) chan struct{} { return n.kick[peer] }

func (n *Node) kickPeers() {
	for _, p := range n.cfg.Peers {
		if p != n.id {
			select {
			case n.kickChan(p) <- struct{}{}:
			default:
			}
		}
	}
}

// replicateOnce sends one AppendEntries or InstallSnapshot to peer. It returns
// false when this leadership term is over.
func (n *Node) replicateOnce(peer string, term uint64) bool {
	n.mu.Lock()
	if n.stopped || n.role != Leader || n.term != term {
		n.mu.Unlock()
		return false
	}
	next := n.next[peer]
	if next <= n.snap.Index { // the entries the follower needs were compacted away
		snap := n.snap
		snap.Data = append([]byte(nil), n.snap.Data...)
		req := SnapshotRequest{Term: term, Leader: n.id, Snapshot: snap}
		sent := time.Now()
		n.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 4*n.cfg.ElectionTimeout)
		resp, err := n.cfg.Transport.InstallSnapshot(ctx, peer, req)
		cancel()
		n.mu.Lock()
		defer n.mu.Unlock()
		if err != nil || n.stopped || n.role != Leader || n.term != term {
			return !n.stopped && n.role == Leader && n.term == term
		}
		if resp.Term > n.term {
			n.becomeFollower(resp.Term, "")
			return false
		}
		n.match[peer] = max(n.match[peer], snap.Index)
		n.next[peer] = snap.Index + 1
		n.ackedSend[peer] = sent
		n.advanceCommit()
		return true
	}
	prev := next - 1
	prevTerm, _ := n.termAt(prev)
	var entries []Entry
	if last := n.lastIndex(); next <= last {
		end := min(last, next+uint64(n.cfg.MaxBatch)-1)
		entries = append(entries, n.log[next-n.snap.Index-1:end-n.snap.Index]...)
	}
	req := AppendRequest{Term: term, Leader: n.id, PrevLogIndex: prev, PrevLogTerm: prevTerm, Entries: entries, LeaderCommit: n.commit}
	sent := time.Now()
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 2*n.cfg.ElectionTimeout)
	resp, err := n.cfg.Transport.AppendEntries(ctx, peer, req)
	cancel()

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped || n.role != Leader || n.term != term {
		return false
	}
	if err != nil {
		return true
	}
	if resp.Term > n.term {
		n.becomeFollower(resp.Term, "")
		return false
	}
	n.ackedSend[peer] = sent
	if resp.Success {
		if m := prev + uint64(len(entries)); m > n.match[peer] {
			n.match[peer] = m
		}
		n.next[peer] = n.match[peer] + 1
		n.advanceCommit()
		if n.next[peer] <= n.lastIndex() { // more to send
			select {
			case n.kickChan(peer) <- struct{}{}:
			default:
			}
		}
		return true
	}
	// Rejected: move next back using the follower's hint.
	switch {
	case resp.ConflictTerm != 0:
		// Skip to the last entry we have of the conflicting term, else to the follower's first.
		idx := resp.ConflictIndex
		for i := n.lastIndex(); i > n.snap.Index; i-- {
			if t, _ := n.termAt(i); t == resp.ConflictTerm {
				idx = i + 1
				break
			}
		}
		n.next[peer] = max(1, idx)
	default:
		n.next[peer] = max(1, min(resp.ConflictIndex, resp.LastIndex+1))
	}
	if n.next[peer] > n.lastIndex()+1 {
		n.next[peer] = n.lastIndex() + 1
	}
	select {
	case n.kickChan(peer) <- struct{}{}:
	default:
	}
	return true
}

// advanceCommit (n.mu held) moves the commit index to the highest entry of the
// current term stored on a quorum.
func (n *Node) advanceCommit() {
	if n.role != Leader {
		return
	}
	n.match[n.id] = n.lastIndex()
	for idx := n.lastIndex(); idx > n.commit; idx-- {
		if t, ok := n.termAt(idx); !ok || t != n.term {
			break
		}
		count := 0
		for _, p := range n.cfg.Peers {
			if n.match[p] >= idx {
				count++
			}
		}
		if count >= n.quorum() {
			n.commit = idx
			n.kickApply()
			n.kickPeers() // tell followers about the new commit index promptly
			return
		}
	}
}

// ---- RPC handlers ----

// HandleVote answers RequestVote and pre-vote requests.
func (n *Node) HandleVote(req VoteRequest) VoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return VoteResponse{Term: n.term}
	}
	upToDate := req.LastLogTerm > n.lastTerm() || (req.LastLogTerm == n.lastTerm() && req.LastLogIndex >= n.lastIndex())
	if req.PreVote {
		// Would we vote for it? Only if we have not heard from a leader lately
		// (otherwise a partitioned node could disrupt a healthy group).
		heard := n.role == Leader || time.Since(n.lastLeaderHeard) < n.cfg.ElectionTimeout
		return VoteResponse{Term: n.term, Granted: req.Term > n.term && upToDate && !heard}
	}
	if req.Term < n.term {
		return VoteResponse{Term: n.term}
	}
	if req.Term > n.term {
		n.becomeFollower(req.Term, "")
	}
	if (n.votedFor == "" || n.votedFor == req.Candidate) && upToDate {
		n.votedFor = req.Candidate
		n.persistHard()
		n.resetElectionTimer()
		return VoteResponse{Term: n.term, Granted: true}
	}
	return VoteResponse{Term: n.term}
}

// HandleAppend answers AppendEntries.
func (n *Node) HandleAppend(req AppendRequest) AppendResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped || req.Term < n.term {
		return AppendResponse{Term: n.term, LastIndex: n.lastIndex()}
	}
	if req.Term > n.term || n.role != Follower {
		n.becomeFollower(req.Term, req.Leader)
	}
	n.leader = req.Leader
	n.lastLeaderHeard = time.Now()
	n.resetElectionTimer()

	// Consistency check at PrevLogIndex.
	if req.PrevLogIndex > n.lastIndex() {
		return AppendResponse{Term: n.term, ConflictIndex: n.lastIndex() + 1, LastIndex: n.lastIndex()}
	}
	if req.PrevLogIndex >= n.snap.Index {
		if t, _ := n.termAt(req.PrevLogIndex); t != req.PrevLogTerm {
			// Report the first index of the conflicting term.
			first := req.PrevLogIndex
			for first > n.snap.Index+1 {
				if pt, _ := n.termAt(first - 1); pt != t {
					break
				}
				first--
			}
			return AppendResponse{Term: n.term, ConflictIndex: first, ConflictTerm: t, LastIndex: n.lastIndex()}
		}
	}
	// Append, truncating from the first conflict.
	for i, e := range req.Entries {
		if e.Index <= n.snap.Index {
			continue // already compacted (and therefore committed)
		}
		if e.Index <= n.lastIndex() {
			if t, _ := n.termAt(e.Index); t == e.Term {
				continue
			}
			if e.Index <= n.commit {
				panic("raft: leader asks to overwrite a committed entry")
			}
			if err := n.cfg.Storage.TruncateSuffix(e.Index); err != nil {
				panic("raft: cannot truncate log: " + err.Error())
			}
			n.log = n.log[:e.Index-n.snap.Index-1]
			n.failWaitersFrom(e.Index)
		}
		rest := req.Entries[i:]
		if err := n.cfg.Storage.Append(rest); err != nil {
			panic("raft: cannot persist log entries: " + err.Error())
		}
		n.log = append(n.log, rest...)
		break
	}
	if req.LeaderCommit > n.commit {
		// Never move backwards: a delayed duplicate with an older PrevLogIndex
		// has a smaller "last new entry" than what is already committed.
		last := req.PrevLogIndex + uint64(len(req.Entries))
		if c := min(req.LeaderCommit, last); c > n.commit {
			n.commit = c
			n.kickApply()
		}
	}
	if req.TimeoutNow && n.role != Leader {
		go n.campaignOpt(true)
	}
	return AppendResponse{Term: n.term, Success: true, LastIndex: n.lastIndex()}
}

func (n *Node) failWaitersFrom(index uint64) {
	for idx, w := range n.waiters {
		if idx >= index {
			w.ch <- proposalResult{err: ErrLeadershipLost}
			delete(n.waiters, idx)
		}
	}
}

// HandleSnapshot installs a snapshot sent by the leader.
func (n *Node) HandleSnapshot(req SnapshotRequest) SnapshotResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped || req.Term < n.term {
		return SnapshotResponse{Term: n.term}
	}
	if req.Term > n.term || n.role != Follower {
		n.becomeFollower(req.Term, req.Leader)
	}
	n.leader = req.Leader
	n.lastLeaderHeard = time.Now()
	n.resetElectionTimer()
	snap := req.Snapshot
	if snap.Index <= n.commit {
		return SnapshotResponse{Term: n.term} // nothing new
	}
	if err := n.cfg.Storage.SaveSnapshot(snap); err != nil {
		panic("raft: cannot persist snapshot: " + err.Error())
	}
	// Keep the entries after the snapshot when they agree with it.
	var keep []Entry
	if t, ok := n.termAt(snap.Index); ok && t == snap.Term && snap.Index < n.lastIndex() {
		keep = append(keep, n.log[snap.Index-n.snap.Index:]...)
	}
	n.snap = snap
	n.log = keep
	n.commit = snap.Index
	n.pendSnap = &snap
	n.failWaitersFrom(0)
	n.kickApply()
	return SnapshotResponse{Term: n.term}
}

// ---- applying ----

func (n *Node) kickApply() {
	select {
	case n.applyKick <- struct{}{}:
	default:
	}
}

func (n *Node) applyLoop() {
	defer n.wg.Done()
	for {
		select {
		case <-n.stop:
			return
		case <-n.applyKick:
		}
		for n.applyReady() {
		}
	}
}

// applyReady applies one pending snapshot or batch of entries. It reports
// whether it did anything.
func (n *Node) applyReady() bool {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return false
	}
	if ps := n.pendSnap; ps != nil {
		n.pendSnap = nil
		n.applied = ps.Index
		n.mu.Unlock()
		if err := n.cfg.Machine.Restore(ps.Data); err != nil {
			panic("raft: cannot restore snapshot: " + err.Error())
		}
		return true
	}
	if n.applied >= n.commit {
		n.mu.Unlock()
		return false
	}
	var batch []Entry
	for i := n.applied + 1; i <= n.commit && len(batch) < 128; i++ {
		if e := n.entryAt(i); e != nil {
			batch = append(batch, *e)
		}
	}
	n.mu.Unlock()
	if len(batch) == 0 {
		return false
	}
	for _, e := range batch {
		var res any
		if e.Kind == KindNormal {
			res = n.cfg.Machine.Apply(e)
		}
		n.mu.Lock()
		n.applied = e.Index
		if w := n.waiters[e.Index]; w != nil {
			delete(n.waiters, e.Index)
			if w.term == e.Term {
				w.ch <- proposalResult{value: res}
			} else {
				w.ch <- proposalResult{err: ErrLeadershipLost}
			}
		}
		n.mu.Unlock()
	}
	n.maybeSnapshot()
	return true
}

// maybeSnapshot compacts the log once enough entries have been applied.
func (n *Node) maybeSnapshot() {
	if n.cfg.SnapshotThreshold < 0 {
		return
	}
	n.mu.Lock()
	due := n.applied > n.snap.Index && n.applied-n.snap.Index >= uint64(n.cfg.SnapshotThreshold)
	applied := n.applied
	n.mu.Unlock()
	if !due {
		return
	}
	data, err := n.cfg.Machine.Snapshot() // on the apply goroutine: exactly entries <= applied
	if err != nil {
		n.logf("snapshot: %v", err)
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped || applied <= n.snap.Index {
		return
	}
	term, ok := n.termAt(applied)
	if !ok {
		return
	}
	snap := Snapshot{Index: applied, Term: term, Data: data}
	if err := n.cfg.Storage.SaveSnapshot(snap); err != nil {
		n.logf("saving snapshot: %v", err)
		return
	}
	n.log = append([]Entry(nil), n.log[applied-n.snap.Index:]...)
	n.snap = snap
}

// ---- client API ----

// Propose appends data to the replicated log and waits until it is committed
// and applied, returning the state machine's result. Only the leader accepts
// proposals; others return *NotLeaderError. ErrLeadershipLost means the
// outcome is unknown: the entry may still commit.
func (n *Node) Propose(ctx context.Context, data []byte) (any, error) {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return nil, ErrStopped
	}
	if n.role != Leader {
		leader := n.leader
		n.mu.Unlock()
		return nil, &NotLeaderError{Leader: leader}
	}
	e := Entry{Index: n.lastIndex() + 1, Term: n.term, Kind: KindNormal, Data: data}
	n.mustAppend(e)
	w := &waiter{term: n.term, ch: make(chan proposalResult, 1)}
	n.waiters[e.Index] = w
	n.advanceCommit() // a single-node group commits immediately
	n.mu.Unlock()
	n.kickPeers()

	select {
	case r := <-w.ch:
		return r.value, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.stop:
		return nil, ErrStopped
	}
}

// Barrier returns once this node, as leader, has confirmed with a quorum that
// it still is the leader and has applied every entry committed before the
// call. Reading the state machine afterwards is linearizable.
func (n *Node) Barrier(ctx context.Context) error {
	n.mu.Lock()
	if n.role != Leader {
		leader := n.leader
		n.mu.Unlock()
		return &NotLeaderError{Leader: leader}
	}
	t0 := time.Now()
	term := n.term
	n.mu.Unlock()
	n.kickPeers()
	// Poll quickly at first (the acknowledgements usually arrive within a
	// round trip) and back off to a fraction of the heartbeat interval.
	wait, maxWait := 100*time.Microsecond, n.cfg.HeartbeatInterval/4
	for {
		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			return ErrStopped
		}
		if n.role != Leader || n.term != term {
			leader := n.leader
			n.mu.Unlock()
			return &NotLeaderError{Leader: leader}
		}
		acks := 1
		for p, at := range n.ackedSend {
			if p != n.id && !at.Before(t0) {
				acks++
			}
		}
		ready := acks >= n.quorum() && n.commit >= n.termStart && n.applied >= n.commit
		n.mu.Unlock()
		if ready {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-n.stop:
			return ErrStopped
		case <-time.After(wait):
		}
		if wait *= 2; wait > maxWait {
			wait = maxWait
		}
	}
}

// Leader returns the leader this node currently knows ("" if none).
func (n *Node) Leader() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leader
}

// Stopped reports whether Stop has been called.
func (n *Node) Stopped() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.stopped
}

// IsLeader reports whether this node believes it is the leader.
func (n *Node) IsLeader() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role == Leader
}

// TransferLeadership hands leadership to target: the leader brings it up to
// date, then tells it to start an election, which it wins because its log is
// complete. It returns once target is the leader, or with an error if the
// transfer did not happen (the caller stays leader or a new election decides).
func (n *Node) TransferLeadership(ctx context.Context, target string) error {
	n.mu.Lock()
	if n.role != Leader {
		leader := n.leader
		n.mu.Unlock()
		return &NotLeaderError{Leader: leader}
	}
	if target == n.id {
		n.mu.Unlock()
		return nil
	}
	if _, ok := n.kick[target]; !ok {
		n.mu.Unlock()
		return fmt.Errorf("raft: unknown node %q", target)
	}
	term := n.term
	n.mu.Unlock()
	for {
		n.mu.Lock()
		if n.role != Leader || n.term != term {
			n.mu.Unlock()
			break
		}
		caught := n.match[target] >= n.lastIndex()
		var req AppendRequest
		if caught {
			req = AppendRequest{Term: term, Leader: n.id, PrevLogIndex: n.lastIndex(), PrevLogTerm: n.lastTerm(), LeaderCommit: n.commit, TimeoutNow: true}
		}
		n.mu.Unlock()
		if caught {
			rctx, cancel := context.WithTimeout(ctx, 2*n.cfg.ElectionTimeout)
			_, err := n.cfg.Transport.AppendEntries(rctx, target, req)
			cancel()
			if err != nil {
				return err
			}
			break
		}
		n.kickPeers()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Millisecond):
		}
	}
	// Wait for the target to take over.
	for {
		n.mu.Lock()
		l := n.leader
		role := n.role
		n.mu.Unlock()
		if role != Leader && l == target {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Millisecond):
		}
	}
}
