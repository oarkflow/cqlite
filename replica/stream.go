package replica

import (
	"context"
	"time"
)

// run drives the Set: on every heartbeat tick, or as soon as a local commit
// wakes it, it refreshes its view of the epoch (if an EpochSource is
// configured), then acts as primary or replica accordingly.
func (s *Set) run() {
	defer s.wg.Done()
	ticker := time.NewTicker(s.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
		case <-s.wake:
		}
		ctx, cancel := context.WithTimeout(context.Background(), 4*s.cfg.HeartbeatInterval)
		s.tick(ctx)
		cancel()
	}
}

func (s *Set) tick(ctx context.Context) {
	s.refreshEpoch(ctx)
	if s.Role() == "primary" {
		s.pushAll(ctx)
		return
	}
	s.checkFailover(ctx)
}

// refreshEpoch polls the EpochSource, when there is one, and adopts a newer
// epoch/primary if it finds one. This is how every member, including a
// stale primary that has been fenced, learns a failover happened.
func (s *Set) refreshEpoch(ctx context.Context) {
	if s.cfg.Epoch == nil {
		return
	}
	epoch, primary, err := s.cfg.Epoch.Current(ctx)
	if err != nil {
		s.logf("replica: %s: reading epoch: %v", s.cfg.ID, err)
		return
	}
	s.mu.Lock()
	if epoch > s.epoch {
		s.epoch, s.primary = epoch, primary
		s.role = roleFor(primary, s.cfg.ID)
		s.lastContact = time.Now()
		s.logf("replica: %s: epoch advanced to %d, primary is now %s", s.cfg.ID, epoch, primary)
	}
	s.mu.Unlock()
}

// pushAll ships this primary's new log entries to every other member.
func (s *Set) pushAll(ctx context.Context) {
	for _, id := range s.cfg.Members {
		if id == s.cfg.ID {
			continue
		}
		s.pushTo(ctx, id)
	}
}

// pushTo reads whatever log entries member id hasn't acknowledged yet and
// pushes them. The batch size (1000) is generous enough that, in steady
// state, this also keeps s.cursor (the primary's own idea of its log head,
// used only for reporting lag in Status) caught up: it's the maximum UpTo
// seen across pushes, an approximation that converges quickly rather than
// a separate exact head-of-log query.
func (s *Set) pushTo(ctx context.Context, id string) {
	s.mu.RLock()
	rs := s.replicas[id]
	epoch := s.epoch
	s.mu.RUnlock()
	if rs == nil {
		return
	}

	entries, err := s.cfg.DB.ReadLog(ctx, rs.Cursor, 1000, s.cfg.Tables...)
	if err != nil {
		s.logf("replica: %s: reading log for %s: %v", s.cfg.ID, id, err)
		return
	}
	upTo := rs.Cursor
	if len(entries) > 0 {
		upTo = entries[len(entries)-1].Cursor
	}

	resp, err := s.cfg.Transport.Push(ctx, id, PushRequest{From: s.cfg.ID, Epoch: epoch, UpTo: upTo, Entries: entries})
	s.mu.Lock()
	defer s.mu.Unlock()
	if upTo > s.cursor {
		s.cursor = upTo
	}
	if err != nil {
		rs.Reachable = false
		return
	}
	rs.Reachable = true
	rs.LastAck = time.Now()
	if resp.Err != "" {
		if resp.Epoch > s.epoch {
			s.logf("replica: %s: %s reports a newer epoch %d; stepping down", s.cfg.ID, id, resp.Epoch)
		} else {
			s.logf("replica: %s: push to %s failed: %s", s.cfg.ID, id, resp.Err)
		}
		return
	}
	rs.Cursor = resp.Cursor
}

// HandlePush applies a batch pushed by whoever currently believes it is
// primary. A request at a stale epoch is rejected without being applied:
// that's the fencing that keeps a recovering old primary from overwriting
// what the new one has done. When Config.ApplyDelay is set, the batch is
// acknowledged here but only applied later, by applyLoop.
func (s *Set) HandlePush(req PushRequest) PushResponse {
	s.mu.Lock()
	if req.Epoch < s.epoch {
		epoch := s.epoch
		s.mu.Unlock()
		return PushResponse{Err: "stale epoch", Epoch: epoch}
	}
	if req.Epoch > s.epoch || s.primary != req.From {
		s.epoch, s.primary = req.Epoch, req.From
		s.role = roleFor(s.primary, s.cfg.ID)
	}
	s.lastContact = time.Now()
	epoch := s.epoch

	if s.cfg.ApplyDelay > 0 {
		if len(req.Entries) > 0 {
			s.pending = append(s.pending, pendingApply{at: time.Now().Add(s.cfg.ApplyDelay), from: req.From, upTo: req.UpTo, entries: req.Entries})
		}
		if req.UpTo > s.recvCursor {
			s.recvCursor = req.UpTo
		}
		recv := s.recvCursor
		s.mu.Unlock()
		select {
		case s.applyWake <- struct{}{}:
		default:
		}
		return PushResponse{Cursor: recv, Epoch: epoch}
	}
	s.mu.Unlock()

	ctx := context.Background()
	if len(req.Entries) > 0 {
		if _, err := s.cfg.DB.ApplyRemote(ctx, s.cfg.ID, req.From, req.UpTo, req.Entries); err != nil {
			return PushResponse{Err: err.Error(), Epoch: s.Epoch()}
		}
	}
	cur, err := s.cfg.DB.PeerCursor(ctx, req.From)
	if err != nil {
		return PushResponse{Err: err.Error(), Epoch: s.Epoch()}
	}
	return PushResponse{Cursor: cur, Epoch: s.Epoch()}
}

// applyLoop applies batches held back by Config.ApplyDelay once their delay
// has elapsed. It runs even when ApplyDelay is 0, in which case pending is
// always empty and every wake-up is a no-op.
func (s *Set) applyLoop() {
	defer s.wg.Done()
	interval := s.cfg.ApplyDelay / 10
	if interval <= 0 || interval > 200*time.Millisecond {
		interval = 200 * time.Millisecond
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-s.stopCh:
			return
		case <-t.C:
		case <-s.applyWake:
		}
		s.drainPending()
	}
}

// drainPending applies every queued batch whose delay has elapsed, oldest
// first (they must apply in the order they were received).
func (s *Set) drainPending() {
	for {
		s.mu.Lock()
		if len(s.pending) == 0 || time.Now().Before(s.pending[0].at) {
			s.mu.Unlock()
			return
		}
		p := s.pending[0]
		s.pending = s.pending[1:]
		s.mu.Unlock()
		if _, err := s.cfg.DB.ApplyRemote(context.Background(), s.cfg.ID, p.from, p.upTo, p.entries); err != nil {
			s.logf("replica: %s: delayed apply of %s's batch up to %d: %v", s.cfg.ID, p.from, p.upTo, err)
		}
	}
}

// HandleStatus reports this member's self-view, used both for Status's
// cross-member display and by checkFailover to pick a promotion candidate.
func (s *Set) HandleStatus() StatusResponse {
	s.mu.RLock()
	role, primary, epoch, head := s.role, s.primary, s.epoch, s.cursor
	s.mu.RUnlock()
	cur := head
	if role != "primary" {
		if c, err := s.cfg.DB.PeerCursor(context.Background(), primary); err == nil {
			cur = c
		}
	}
	return StatusResponse{ID: s.cfg.ID, Role: role, Primary: primary, Cursor: cur, Epoch: epoch, At: time.Now()}
}

// checkFailover runs on a replica. If the primary hasn't been heard from
// within FailoverAfter, it surveys the other reachable members' cursors and,
// if this replica is the most caught up, tries to win promotion through the
// EpochSource. Several replicas may attempt this concurrently; the
// EpochSource's compare-and-swap ensures at most one succeeds per epoch.
func (s *Set) checkFailover(ctx context.Context) {
	if s.cfg.Epoch == nil {
		return // no automatic failover configured; an operator calls Promote
	}
	s.mu.RLock()
	since := time.Since(s.lastContact)
	epoch, primary := s.epoch, s.primary
	s.mu.RUnlock()
	if since < s.cfg.FailoverAfter {
		return
	}
	s.logf("replica: %s: no contact from primary %s in %s; checking for promotion", s.cfg.ID, primary, since)

	bestID := s.cfg.ID
	bestCursor, _ := s.cfg.DB.PeerCursor(ctx, primary)
	for _, id := range s.cfg.Members {
		if id == s.cfg.ID || id == primary {
			continue
		}
		st, err := s.cfg.Transport.Status(ctx, id)
		if err != nil {
			continue
		}
		if st.Cursor > bestCursor || (st.Cursor == bestCursor && id < bestID) {
			bestID, bestCursor = id, st.Cursor
		}
	}
	if bestID != s.cfg.ID {
		s.logf("replica: %s: %s is at least as current (cursor %d); not attempting promotion", s.cfg.ID, bestID, bestCursor)
		return
	}

	newEpoch, err := s.cfg.Epoch.Promote(ctx, epoch, s.cfg.ID)
	if err != nil {
		s.logf("replica: %s: promotion attempt failed: %v", s.cfg.ID, err)
		return
	}
	s.mu.Lock()
	s.epoch, s.primary, s.role = newEpoch, s.cfg.ID, "primary"
	s.lastContact = time.Now()
	s.mu.Unlock()
	s.logf("replica: %s: promoted itself to primary at epoch %d", s.cfg.ID, newEpoch)
}
