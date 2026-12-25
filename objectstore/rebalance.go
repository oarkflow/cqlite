package objectstore

// RebalanceChunks: move chunk shards to a new node set (contract v4 §A).

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/oarkflow/cqlite/chunkcluster"
)

// RebalanceChunks moves every known chunk to a new backend and switches
// the store to it:
//
//   - newNodes non-empty: erasure-coded shards on those chunk nodes
//     (same k/m as configured; token empty keeps the current token).
//   - newNodes empty: local disk chunks under dir/chunks.
//
// Cluster-to-cluster moves are shard-level (GetShard/PutShard), falling
// back to whole-chunk reconstruction when a shard is missing/corrupt on
// the old set. Chunks stay readable throughout: the copy phase runs
// against the old backend while reads/writes proceed (GC is paused),
// then a short catch-up under the inflight write lock copies chunks
// created during the copy and atomically swaps the backend. Only then
// are old shards/files deleted (shards whose placement node is unchanged
// are kept). Any failure before the swap leaves the old backend active
// and cleans up partial copies on the new backend. Old-shard deletion
// after the swap is best-effort: shards on unreachable old nodes remain
// as harmless stale copies (content-addressed, untracked) rather than
// failing a move that has already taken effect.
//
// The move is recorded as a metadata change, so followers switch node
// sets when they apply it. Returns how many chunks were moved.
func (s *Store) RebalanceChunks(ctx context.Context, newNodes []string, token string) (int, error) {
	if err := s.checkWritable(); err != nil {
		return 0, err
	}
	s.rebalanceMu.Lock()
	defer s.rebalanceMu.Unlock()

	if token == "" {
		token = s.opts.ClusterToken
	}
	old := s.clusterBackend()
	if old == nil && len(newNodes) == 0 {
		return 0, nil // already local
	}
	if old != nil && len(newNodes) > 0 && token == s.opts.ClusterToken && equalStrings(old.Nodes(), newNodes) {
		return 0, nil // already there
	}
	var newCluster *chunkcluster.Cluster
	if len(newNodes) > 0 {
		c, err := chunkcluster.New(newNodes, token, s.clusterK, s.clusterM)
		if err != nil {
			return 0, err
		}
		newCluster = c
	} else if err := os.MkdirAll(s.chunkDir, 0o755); err != nil {
		return 0, err
	}

	// copyOne moves one chunk image old -> new, returning its stored
	// bytes on the new backend.
	copyOne := func(hash string, refcount int64) (int64, error) {
		switch {
		case old != nil && newCluster != nil:
			// Shard-level first; fall back to reconstruction.
			shardErr := error(nil)
			for i := 0; i < s.clusterK+s.clusterM; i++ {
				shard, err := old.GetShard(ctx, hash, i)
				if err != nil {
					shardErr = err
					break
				}
				if err := newCluster.PutShard(ctx, hash, i, shard); err != nil {
					shardErr = err
					break
				}
			}
			if shardErr == nil {
				s.mu.RLock()
				stored := int64(0)
				if ci := s.chunks[hash]; ci != nil {
					stored = ci.stored
				}
				s.mu.RUnlock()
				return stored, nil
			}
			image, err := old.GetBytes(ctx, hash)
			if err != nil {
				return 0, err
			}
			if err := newCluster.Put(ctx, hash, bytes.NewReader(image)); err != nil {
				return 0, err
			}
			return s.clusterStoredBytes(int64(len(image))), nil
		case old == nil && newCluster != nil:
			image, err := os.ReadFile(s.chunkPath(hash))
			if err != nil {
				if os.IsNotExist(err) && refcount <= 0 {
					return 0, nil // dead chunk, file already gone
				}
				return 0, err
			}
			if err := newCluster.Put(ctx, hash, bytes.NewReader(image)); err != nil {
				return 0, err
			}
			return s.clusterStoredBytes(int64(len(image))), nil
		default: // cluster -> local
			image, err := old.GetBytes(ctx, hash)
			if err != nil {
				if refcount <= 0 {
					return 0, nil // dead chunk, shards already gone
				}
				return 0, err
			}
			if err := s.writeChunkImageFile(hash, image); err != nil {
				return 0, err
			}
			return int64(len(image)), nil
		}
	}

	type chunkState struct {
		hash     string
		refcount int64
	}
	snapshotKnown := func() []chunkState {
		s.mu.RLock()
		defer s.mu.RUnlock()
		out := make([]chunkState, 0, len(s.chunks))
		for hash, ci := range s.chunks {
			out = append(out, chunkState{hash, ci.refcount})
		}
		return out
	}
	copyBatch := func(batch []chunkState, moved map[string]int64) error {
		sem := make(chan struct{}, 8)
		var wg sync.WaitGroup
		var mu sync.Mutex
		var firstErr error
		for _, cs := range batch {
			wg.Add(1)
			go func(cs chunkState) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				stored, err := copyOne(cs.hash, cs.refcount)
				mu.Lock()
				if err != nil && firstErr == nil {
					firstErr = err
				}
				if err == nil {
					moved[cs.hash] = stored
				}
				mu.Unlock()
			}(cs)
		}
		wg.Wait()
		return firstErr
	}
	cleanupNew := func(moved map[string]int64) {
		hashes := make([]string, 0, len(moved))
		for h := range moved {
			hashes = append(hashes, h)
		}
		s.deleteFromBackend(ctx, newCluster, hashes)
	}

	// Phase 1: copy while reads/writes proceed on the old backend.
	// inflight.RLock pauses GC (which takes inflight.Lock) so chunks
	// cannot be deleted mid-copy.
	moved := make(map[string]int64)
	s.inflight.RLock()
	err := copyBatch(snapshotKnown(), moved)
	s.inflight.RUnlock()
	if err != nil {
		cleanupNew(moved)
		return 0, fmt.Errorf("objectstore: rebalance copy: %w", err)
	}

	// Phase 2: catch-up + atomic swap. Reads/writes block briefly.
	s.inflight.Lock()
	known := snapshotKnown()
	knownSet := make(map[string]bool, len(known))
	var missing []chunkState
	for _, cs := range known {
		knownSet[cs.hash] = true
		if _, ok := moved[cs.hash]; !ok {
			missing = append(missing, cs)
		}
	}
	if err := copyBatch(missing, moved); err != nil {
		s.inflight.Unlock()
		cleanupNew(moved)
		return 0, fmt.Errorf("objectstore: rebalance catch-up: %w", err)
	}
	// Chunks GC'd between phases: drop their copies on the new backend.
	var stale []string
	for h := range moved {
		if !knownSet[h] {
			stale = append(stale, h)
			delete(moved, h)
		}
	}
	if len(stale) > 0 {
		s.deleteFromBackend(ctx, newCluster, stale)
	}

	s.mu.Lock()
	for hash, stored := range moved {
		if ci := s.chunks[hash]; ci != nil && stored > 0 {
			ci.stored = stored
		}
	}
	if err := s.rewriteChunkRowsLocked(ctx); err != nil {
		s.mu.Unlock()
		s.inflight.Unlock()
		cleanupNew(moved)
		return 0, err
	}
	s.opts.ClusterToken = token
	if newCluster != nil {
		s.opts.ClusterNodes = append([]string(nil), newNodes...)
		s.clusterPtr.Store(newCluster)
	} else {
		s.opts.ClusterNodes = nil
		s.clusterPtr.Store(nil)
	}
	metaErr := s.appendMetaLocked(ctx, "rebalance", rebalancePayload{Nodes: newNodes})
	s.mu.Unlock()
	s.inflight.Unlock()
	if metaErr != nil {
		return len(moved), metaErr
	}

	// Phase 3: delete old copies (best-effort, see doc). Shards whose
	// placement node URL is unchanged between old and new sets are the
	// live copy — keep them.
	s.deleteOldCopies(ctx, old, newCluster, moved)
	return len(moved), nil
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// deleteFromBackend removes chunks from a backend (nil = local files).
func (s *Store) deleteFromBackend(ctx context.Context, cluster *chunkcluster.Cluster, hashes []string) {
	if cluster == nil {
		for _, h := range hashes {
			_ = os.Remove(s.chunkPath(h))
		}
		return
	}
	sem := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for _, h := range hashes {
		wg.Add(1)
		go func(h string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			_ = cluster.Delete(ctx, h)
		}(h)
	}
	wg.Wait()
}

func (s *Store) deleteOldCopies(ctx context.Context, old, newCluster *chunkcluster.Cluster, moved map[string]int64) {
	if old == nil {
		// Local files are no longer the backend.
		for h := range moved {
			_ = os.Remove(s.chunkPath(h))
		}
		return
	}
	oldNodes := old.Nodes()
	var newNodes []string
	if newCluster != nil {
		newNodes = newCluster.Nodes()
	}
	sem := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for h := range moved {
		wg.Add(1)
		go func(h string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			for i := 0; i < s.clusterK+s.clusterM; i++ {
				oldURL := oldNodes[chunkcluster.PlacementShard(h, i, len(oldNodes))]
				if newCluster != nil {
					newURL := newNodes[chunkcluster.PlacementShard(h, i, len(newNodes))]
					if oldURL == newURL {
						continue // live shard, same node+id
					}
				}
				_ = old.DeleteShard(ctx, h, i) // best-effort
			}
		}(h)
	}
	wg.Wait()
}

// writeChunkImageFile atomically writes a raw chunk image to local disk.
func (s *Store) writeChunkImageFile(hashHex string, image []byte) error {
	path := s.chunkPath(hashHex)
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(image); err != nil {
		tmp.Close()
		return err
	}
	if s.opts.Sync {
		if err := tmp.Sync(); err != nil {
			tmp.Close()
			return err
		}
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		if _, serr := os.Stat(path); serr == nil {
			return nil
		}
		return err
	}
	if s.opts.Sync {
		syncDir(dir)
	}
	return nil
}

// rewriteChunkRowsLocked rewrites _chunks from the index (stored sizes
// change across backends). Caller holds mu.Lock.
func (s *Store) rewriteChunkRowsLocked(ctx context.Context) error {
	if _, err := s.db.Exec(ctx, `DELETE FROM _chunks`); err != nil {
		return err
	}
	type row struct {
		hash         string
		size, stored int64
	}
	rows := make([]row, 0, len(s.chunks))
	for hash, ci := range s.chunks {
		rows = append(rows, row{hash, ci.size, ci.stored})
	}
	const batch = 200
	for start := 0; start < len(rows); start += batch {
		end := start + batch
		if end > len(rows) {
			end = len(rows)
		}
		var sb bytes.Buffer
		sb.WriteString(`INSERT INTO _chunks (hash, size, stored_size) VALUES `)
		args := make([]any, 0, (end-start)*3)
		for i, r := range rows[start:end] {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString(`(?,?,?)`)
			args = append(args, r.hash, r.size, r.stored)
		}
		if _, err := s.db.Exec(ctx, sb.String(), args...); err != nil {
			return err
		}
	}
	return nil
}
