// Package chunkcluster places erasure-coded shards of a chunk across
// storage nodes, so a chunk survives node loss.
//
// A chunk is split with Reed-Solomon (package erasure) into k data + m
// parity shards named "<id>.<index>" and written in parallel to nodes
// round-robin (starting at a hash of the id, so different chunks spread
// across nodes). Any k shards reconstruct the chunk: Get works with m
// nodes down, and Repair rewrites missing or corrupt shards.
//
// Nodes are plain HTTP servers running NodeHandler over a directory.
// Put requires every shard to be acknowledged (all k+m) or it cleans up
// and fails — a partially placed chunk is never silently accepted.
// With fewer nodes than k+m, shards wrap round-robin onto the same nodes
// and failure tolerance drops accordingly; at least k nodes are required.
//
// Corruption detection: shard bodies are checksum-verified in transit
// (X-Chunk-Sha256), and when more than k shards are available the set is
// verified against the erasure code itself, so a shard corrupted on disk
// is detected and excluded. With exactly k shards present, corruption is
// undetectable in principle (same caveat as package erasure).
package chunkcluster

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oarkflow/cqlite/erasure"
)

var (
	// ErrInsufficientShards means fewer than k usable shards could be fetched.
	ErrInsufficientShards = errors.New("chunkcluster: fewer than k usable shards")
	// ErrInvalidID means the chunk id contains characters outside [A-Za-z0-9._-].
	ErrInvalidID = errors.New("chunkcluster: invalid chunk id")
	// ErrNotFound means no shard of the chunk exists on any reachable node.
	ErrNotFound = errors.New("chunkcluster: chunk not found")
)

func validID(id string) bool {
	// ".sha256" suffix is reserved for node checksum sidecar files.
	if id == "" || len(id) > 200 || id == "." || id == ".." || strings.Contains(id, "..") || strings.HasSuffix(id, ".sha256") {
		return false
	}
	for _, c := range id {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '.' || c == '_' || c == '-':
		default:
			return false
		}
	}
	return true
}

// --- Node side ---

// NodeHandler serves shards from dir: PUT/GET/HEAD/DELETE /chunk/<id>,
// plus GET /health. Writes are atomic (temp file + rename in the same
// directory). A PUT carrying X-Chunk-Sha256 is rejected (400) if the body
// does not match. The checksum is persisted in a "<id>.sha256" sidecar at
// PUT time and returned by GET/HEAD (X-Chunk-Checksum-Source: stored), so
// on-disk corruption is detected by the client comparing header to body
// without the node re-hashing on every read. Shards written before
// sidecars existed fall back to a computed checksum (source: computed).
// If token is non-empty, every request needs "Authorization: Bearer <token>".
func NodeHandler(dir, token string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if token != "" {
			got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if subtle.ConstantTimeCompare([]byte(got), []byte(token)) != 1 {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
		}
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			io.WriteString(w, "ok")
			return
		}
		id, ok := strings.CutPrefix(r.URL.Path, "/chunk/")
		if !ok || !validID(id) {
			http.Error(w, "bad chunk id", http.StatusBadRequest)
			return
		}
		path := filepath.Join(dir, id)
		switch r.Method {
		case http.MethodPut:
			if err := os.MkdirAll(dir, 0o755); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			tmp, err := os.CreateTemp(dir, ".tmp-*")
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			tmpName := tmp.Name()
			h := sha256.New()
			_, copyErr := io.Copy(io.MultiWriter(tmp, h), r.Body)
			if copyErr == nil {
				copyErr = tmp.Sync()
			}
			if cerr := tmp.Close(); copyErr == nil {
				copyErr = cerr
			}
			if copyErr != nil {
				os.Remove(tmpName)
				http.Error(w, copyErr.Error(), http.StatusInternalServerError)
				return
			}
			sum := hex.EncodeToString(h.Sum(nil))
			if want := r.Header.Get("X-Chunk-Sha256"); want != "" && !strings.EqualFold(want, sum) {
				os.Remove(tmpName)
				http.Error(w, "checksum mismatch", http.StatusBadRequest)
				return
			}
			if err := os.Rename(tmpName, path); err != nil {
				os.Remove(tmpName)
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			// Persist the checksum sidecar (atomic rename). If this
			// fails the shard is still readable via computed checksum.
			sideTmp, err := os.CreateTemp(dir, ".tmp-*")
			if err == nil {
				_, werr := sideTmp.WriteString(sum)
				if werr == nil {
					werr = sideTmp.Sync()
				}
				if cerr := sideTmp.Close(); werr == nil {
					werr = cerr
				}
				if werr != nil || os.Rename(sideTmp.Name(), path+".sha256") != nil {
					os.Remove(sideTmp.Name())
				}
			}
			w.Header().Set("X-Chunk-Sha256", sum)
			w.WriteHeader(http.StatusCreated)
		case http.MethodGet, http.MethodHead:
			f, err := os.Open(path)
			if errors.Is(err, os.ErrNotExist) {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			defer f.Close()
			fi, err := f.Stat()
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			if side, err := os.ReadFile(path + ".sha256"); err == nil && len(side) == 64 {
				w.Header().Set("X-Chunk-Sha256", string(side))
				w.Header().Set("X-Chunk-Checksum-Source", "stored")
			} else {
				// Legacy shard without sidecar: hash the stored bytes.
				h := sha256.New()
				if _, err := io.Copy(h, f); err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				if _, err := f.Seek(0, io.SeekStart); err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				w.Header().Set("X-Chunk-Sha256", hex.EncodeToString(h.Sum(nil)))
				w.Header().Set("X-Chunk-Checksum-Source", "computed")
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Length", strconv.FormatInt(fi.Size(), 10))
			w.WriteHeader(http.StatusOK)
			if r.Method == http.MethodGet {
				io.Copy(w, f)
			}
		case http.MethodDelete:
			_ = os.Remove(path + ".sha256")
			err := os.Remove(path)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})
}

// --- Cluster side ---

// NodeHealth is one node's reachability from Health.
type NodeHealth struct {
	URL     string
	Up      bool
	Latency time.Duration
}

// Cluster places erasure-coded shards across nodes.
type Cluster struct {
	nodes  []string
	token  string
	k, m   int
	client *http.Client
}

// New creates a cluster over node base URLs (e.g. "http://10.0.0.1:9000").
// At least k nodes are required; k+m or more gives full m-node tolerance.
func New(nodes []string, token string, k, m int) (*Cluster, error) {
	if k < 1 || m < 0 || k+m > 255 {
		return nil, fmt.Errorf("chunkcluster: invalid k=%d m=%d", k, m)
	}
	if len(nodes) < k {
		return nil, fmt.Errorf("chunkcluster: need at least k=%d nodes, got %d", k, len(nodes))
	}
	clean := make([]string, len(nodes))
	for i, n := range nodes {
		clean[i] = strings.TrimRight(n, "/")
		if clean[i] == "" {
			return nil, fmt.Errorf("chunkcluster: empty node URL at %d", i)
		}
	}
	return &Cluster{
		nodes: clean, token: token, k: k, m: m,
		client: &http.Client{
			Transport: &http.Transport{
				MaxIdleConnsPerHost: 16,
				IdleConnTimeout:     90 * time.Second,
			},
		},
	}, nil
}

// Nodes returns a copy of the cluster's node base URLs, in placement order.
func (c *Cluster) Nodes() []string {
	return append([]string(nil), c.nodes...)
}

// Placement returns the base node offset for chunk id in a cluster of n
// nodes: shard i lives on node PlacementShard(id, i, n). Placement is
// deterministic (FNV-1a of the id) so shards are found without a
// directory service, and different chunks spread across nodes.
func Placement(id string, n int) int {
	if n <= 0 {
		return 0
	}
	h := fnv.New32a()
	h.Write([]byte(id))
	return int(h.Sum32()) % n
}

// PlacementShard returns the node index holding shard i of id in a
// cluster of n nodes.
func PlacementShard(id string, i, n int) int {
	if n <= 0 {
		return 0
	}
	return (Placement(id, n) + i) % n
}

// nodeFor returns the node index holding shard i of id.
func (c *Cluster) nodeFor(id string, i int) int {
	return PlacementShard(id, i, len(c.nodes))
}

func (c *Cluster) validShardIndex(i int) bool { return i >= 0 && i < c.k+c.m }

// GetShard fetches and checksum-verifies a single shard. A missing shard
// returns an error wrapping ErrNotFound; a corrupt shard (body does not
// match the node's stored checksum) returns an error too. This is the
// building block for rebalance/migration between node sets.
func (c *Cluster) GetShard(ctx context.Context, id string, index int) ([]byte, error) {
	if !validID(id) {
		return nil, ErrInvalidID
	}
	if !c.validShardIndex(index) {
		return nil, fmt.Errorf("chunkcluster: shard index %d out of range [0,%d)", index, c.k+c.m)
	}
	data, _ := c.fetchShard(ctx, id, index)
	if data == nil {
		return nil, fmt.Errorf("%w: shard %s", ErrNotFound, shardID(id, index))
	}
	return data, nil
}

// PutShard writes a single shard to its placement node.
func (c *Cluster) PutShard(ctx context.Context, id string, index int, shard []byte) error {
	if !validID(id) {
		return ErrInvalidID
	}
	if !c.validShardIndex(index) {
		return fmt.Errorf("chunkcluster: shard index %d out of range [0,%d)", index, c.k+c.m)
	}
	return c.putShard(ctx, id, index, shard)
}

// DeleteShard removes a single shard from its placement node. Missing is
// not an error; an unreachable node is.
func (c *Cluster) DeleteShard(ctx context.Context, id string, index int) error {
	if !validID(id) {
		return ErrInvalidID
	}
	if !c.validShardIndex(index) {
		return fmt.Errorf("chunkcluster: shard index %d out of range [0,%d)", index, c.k+c.m)
	}
	url := c.nodes[c.nodeFor(id, index)] + "/chunk/" + shardID(id, index)
	resp, err := c.req(ctx, http.MethodDelete, url, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	if resp.StatusCode/100 != 2 && resp.StatusCode != http.StatusNotFound {
		return fmt.Errorf("chunkcluster: delete shard %s: %s", shardID(id, index), resp.Status)
	}
	return nil
}

func shardID(id string, i int) string { return id + "." + strconv.Itoa(i) }

func (c *Cluster) req(ctx context.Context, method, url string, body []byte) (*http.Response, error) {
	var rdr io.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, rdr)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.ContentLength = int64(len(body))
		sum := sha256.Sum256(body)
		req.Header.Set("X-Chunk-Sha256", hex.EncodeToString(sum[:]))
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	return c.client.Do(req)
}

func (c *Cluster) putShard(ctx context.Context, id string, i int, shard []byte) error {
	url := c.nodes[c.nodeFor(id, i)] + "/chunk/" + shardID(id, i)
	resp, err := c.req(ctx, http.MethodPut, url, shard)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("chunkcluster: put shard %s: %s", shardID(id, i), resp.Status)
	}
	return nil
}

// Put erasure-encodes the chunk read from r and writes all k+m shards in
// parallel. Every shard must be acknowledged; on any failure the shards
// already written are deleted (best effort) and an error is returned.
func (c *Cluster) Put(ctx context.Context, id string, r io.Reader) error {
	if !validID(id) {
		return ErrInvalidID
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	shards, err := erasure.Encode(data, c.k, c.m)
	if err != nil {
		return err
	}
	errs := make([]error, len(shards))
	var wg sync.WaitGroup
	for i, shard := range shards {
		wg.Add(1)
		go func(i int, shard []byte) {
			defer wg.Done()
			errs[i] = c.putShard(ctx, id, i, shard)
		}(i, shard)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			// Clean up the partial placement; ignore cleanup errors.
			c.Delete(context.WithoutCancel(ctx), id)
			return err
		}
	}
	return nil
}

// fetchShard GETs one shard, verifying the body against the node's
// X-Chunk-Sha256 header. storedChecksum reports whether that header came
// from the node's PUT-time sidecar (then a match proves the shard is
// exactly what was written, even if the file later corrupted on disk the
// mismatch drops it here).
func (c *Cluster) fetchShard(ctx context.Context, id string, i int) (data []byte, storedChecksum bool) {
	url := c.nodes[c.nodeFor(id, i)] + "/chunk/" + shardID(id, i)
	resp, err := c.req(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		io.Copy(io.Discard, resp.Body)
		return nil, false
	}
	if resp.ContentLength > 0 {
		data = make([]byte, resp.ContentLength)
		if _, err := io.ReadFull(resp.Body, data); err != nil {
			return nil, false
		}
	} else {
		data, err = io.ReadAll(resp.Body)
		if err != nil {
			return nil, false
		}
	}
	if want := resp.Header.Get("X-Chunk-Sha256"); want != "" {
		sum := sha256.Sum256(data)
		if !strings.EqualFold(want, hex.EncodeToString(sum[:])) {
			return nil, false // corrupt on disk or in transit
		}
	}
	return data, resp.Header.Get("X-Chunk-Checksum-Source") == "stored"
}

// fetchShards GETs every shard in parallel, reusing any already-fetched
// shards in have (nil entries are fetched). Missing/unreachable/corrupt
// shards come back nil.
func (c *Cluster) fetchShards(ctx context.Context, id string, have [][]byte) [][]byte {
	shards := make([][]byte, c.k+c.m)
	copy(shards, have)
	var wg sync.WaitGroup
	for i := range shards {
		if shards[i] != nil {
			continue
		}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			shards[i], _ = c.fetchShard(ctx, id, i)
		}(i)
	}
	wg.Wait()
	// Normalize sizes: shards of a minority size are corrupt.
	counts := map[int]int{}
	for _, s := range shards {
		if s != nil {
			counts[len(s)]++
		}
	}
	best, bestN := -1, 0
	for size, n := range counts {
		if n > bestN {
			best, bestN = size, n
		}
	}
	for i, s := range shards {
		if s != nil && len(s) != best {
			shards[i] = nil
		}
	}
	return shards
}

// recoverData reconstructs the chunk from fetched shards, detecting and
// excluding corrupt shards when redundancy allows. It also returns the
// indexes of shards that are missing or corrupt (for Repair).
func (c *Cluster) recoverData(shards [][]byte, needBad bool) ([]byte, []int, error) {
	present := 0
	for _, s := range shards {
		if s != nil {
			present++
		}
	}
	if present == 0 {
		return nil, nil, ErrNotFound
	}
	if present < c.k {
		return nil, nil, fmt.Errorf("%w: %d present, need %d", ErrInsufficientShards, present, c.k)
	}
	// Fast path: the set verifies (or exactly k present — corruption is
	// then undetectable, documented in the package comment).
	if present == c.k || erasure.Verify(shards, c.k, c.m) {
		data, err := erasure.Reconstruct(shards, c.k, c.m)
		if err != nil {
			return nil, nil, err
		}
		return data, c.maybeBad(shards, data, needBad), nil
	}
	// Some shard is corrupt. Find a clean subset of k+1 shards (a subset
	// that verifies against the code), trying drop-one first, then
	// combinations with a bounded search.
	idx := make([]int, 0, present)
	for i, s := range shards {
		if s != nil {
			idx = append(idx, i)
		}
	}
	try := func(subset []int) ([]byte, bool) {
		sub := make([][]byte, c.k+c.m)
		for _, i := range subset {
			sub[i] = shards[i]
		}
		if !erasure.Verify(sub, c.k, c.m) {
			return nil, false
		}
		data, err := erasure.Reconstruct(sub, c.k, c.m)
		return data, err == nil
	}
	// Drop-one subsets (single corrupt shard — the common case).
	if present-1 >= c.k+1 || present-1 == c.k {
		for _, drop := range idx {
			var subset []int
			for _, i := range idx {
				if i != drop {
					subset = append(subset, i)
				}
			}
			if len(subset) < c.k+1 {
				continue // exactly k cannot be verified
			}
			if data, ok := try(subset); ok {
				return data, c.maybeBad(shards, data, needBad), nil
			}
		}
	}
	// General combination search for a clean k+1 subset, bounded.
	if present >= c.k+1 {
		comb := make([]int, c.k+1)
		attempts := 0
		var search func(start, depth int) ([]byte, bool)
		search = func(start, depth int) ([]byte, bool) {
			if depth == c.k+1 {
				attempts++
				if attempts > 2000 {
					return nil, false
				}
				subset := make([]int, c.k+1)
				for j, p := range comb {
					subset[j] = idx[p]
				}
				return try(subset)
			}
			for p := start; p < len(idx); p++ {
				comb[depth] = p
				if data, ok := search(p+1, depth+1); ok {
					return data, true
				}
				if attempts > 2000 {
					return nil, false
				}
			}
			return nil, false
		}
		if data, ok := search(0, 0); ok {
			return data, c.maybeBad(shards, data, needBad), nil
		}
	}
	return nil, nil, fmt.Errorf("%w: shards present but corrupt beyond repair", ErrInsufficientShards)
}

func (c *Cluster) maybeBad(shards [][]byte, data []byte, need bool) []int {
	if !need {
		return nil
	}
	return c.badShards(shards, data)
}

// badShards lists shard indexes that are missing or differ from a fresh
// encoding of data.
func (c *Cluster) badShards(shards [][]byte, data []byte) []int {
	want, err := erasure.Encode(data, c.k, c.m)
	if err != nil {
		return nil
	}
	var bad []int
	for i := range shards {
		if shards[i] == nil || !bytes.Equal(shards[i], want[i]) {
			bad = append(bad, i)
		}
	}
	return bad
}

// Get fetches shards in parallel and reconstructs the chunk. It works
// with up to m nodes down (or m shards missing/corrupt).
//
// Fast path: when all k data shards are present and their checksums are
// the PUT-time stored ones (sidecar-verified in fetchShard), the chunk is
// reconstructed directly without fetching parity or re-verifying against
// the erasure code. Any missing/corrupt/legacy shard falls back to the
// full fetch + verified recovery.
func (c *Cluster) Get(ctx context.Context, id string) (io.ReadCloser, error) {
	data, err := c.GetBytes(ctx, id)
	if err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

// GetBytes is Get returning the reconstructed chunk directly (avoids a
// ReadAll copy for callers that want the bytes).
func (c *Cluster) GetBytes(ctx context.Context, id string) ([]byte, error) {
	if !validID(id) {
		return nil, ErrInvalidID
	}
	shards := make([][]byte, c.k+c.m)
	stored := make([]bool, c.k)
	var wg sync.WaitGroup
	for i := 0; i < c.k; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			shards[i], stored[i] = c.fetchShard(ctx, id, i)
		}(i)
	}
	wg.Wait()
	fast := true
	for i := 0; i < c.k; i++ {
		if shards[i] == nil || !stored[i] {
			fast = false
			break
		}
	}
	if fast {
		// All data shards checksum-proven: sizes must agree.
		for i := 1; i < c.k; i++ {
			if len(shards[i]) != len(shards[0]) {
				fast = false
				break
			}
		}
	}
	if fast {
		data, err := erasure.Reconstruct(shards, c.k, c.m)
		if err == nil {
			return data, nil
		}
	}
	return c.recoverDataBytes(ctx, id, shards)
}

func (c *Cluster) recoverDataBytes(ctx context.Context, id string, have [][]byte) ([]byte, error) {
	data, _, err := c.recoverData(c.fetchShards(ctx, id, have), false)
	return data, err
}

// Delete removes every shard in parallel. Missing shards are not an error.
func (c *Cluster) Delete(ctx context.Context, id string) error {
	if !validID(id) {
		return ErrInvalidID
	}
	errs := make([]error, c.k+c.m)
	var wg sync.WaitGroup
	for i := 0; i < c.k+c.m; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			url := c.nodes[c.nodeFor(id, i)] + "/chunk/" + shardID(id, i)
			resp, err := c.req(ctx, http.MethodDelete, url, nil)
			if err != nil {
				errs[i] = err
				return
			}
			defer resp.Body.Close()
			io.Copy(io.Discard, resp.Body)
			if resp.StatusCode/100 != 2 && resp.StatusCode != http.StatusNotFound {
				errs[i] = fmt.Errorf("chunkcluster: delete shard %s: %s", shardID(id, i), resp.Status)
			}
		}(i)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// Repair detects missing or corrupt shards and rewrites them from the
// surviving redundancy, returning how many shards were rewritten.
func (c *Cluster) Repair(ctx context.Context, id string) (int, error) {
	if !validID(id) {
		return 0, ErrInvalidID
	}
	shards := c.fetchShards(ctx, id, nil)
	data, bad, err := c.recoverData(shards, true)
	if err != nil {
		return 0, err
	}
	if len(bad) == 0 {
		return 0, nil
	}
	want, err := erasure.Encode(data, c.k, c.m)
	if err != nil {
		return 0, err
	}
	errs := make([]error, len(bad))
	var wg sync.WaitGroup
	for j, i := range bad {
		wg.Add(1)
		go func(j, i int) {
			defer wg.Done()
			errs[j] = c.putShard(ctx, id, i, want[i])
		}(j, i)
	}
	wg.Wait()
	repaired := 0
	for _, err := range errs {
		if err != nil {
			return repaired, err
		}
		repaired++
	}
	return repaired, nil
}

// Health probes every node's /health in parallel.
func (c *Cluster) Health(ctx context.Context) []NodeHealth {
	out := make([]NodeHealth, len(c.nodes))
	var wg sync.WaitGroup
	for i, node := range c.nodes {
		wg.Add(1)
		go func(i int, node string) {
			defer wg.Done()
			start := time.Now()
			resp, err := c.req(ctx, http.MethodGet, node+"/health", nil)
			out[i] = NodeHealth{URL: node, Latency: time.Since(start)}
			if err == nil {
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				out[i].Up = resp.StatusCode == http.StatusOK
			}
		}(i, node)
	}
	wg.Wait()
	return out
}

// Exists reports whether any shard of id is present on a reachable node
// (parallel HEAD of every shard). All-404 means the chunk is absent.
// If no node is reachable at all, Exists returns an error rather than a
// false negative. With some nodes down and no shard found on the rest,
// the chunk may still exist only on a down node; Exists returns false
// (with full k+m placement and at most m nodes down, a live chunk always
// has a shard on a reachable node).
func (c *Cluster) Exists(ctx context.Context, id string) (bool, error) {
	if !validID(id) {
		return false, ErrInvalidID
	}
	found := make([]bool, c.k+c.m)
	reachable := make([]bool, c.k+c.m)
	var wg sync.WaitGroup
	for i := 0; i < c.k+c.m; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			url := c.nodes[c.nodeFor(id, i)] + "/chunk/" + shardID(id, i)
			resp, err := c.req(ctx, http.MethodHead, url, nil)
			if err != nil {
				return
			}
			defer resp.Body.Close()
			io.Copy(io.Discard, resp.Body)
			reachable[i] = true
			found[i] = resp.StatusCode == http.StatusOK
		}(i)
	}
	wg.Wait()
	anyReachable := false
	for i := range found {
		if found[i] {
			return true, nil
		}
		anyReachable = anyReachable || reachable[i]
	}
	if !anyReachable {
		return false, fmt.Errorf("chunkcluster: exists %s: no node reachable", id)
	}
	return false, nil
}
