package objectstore

import (
	"bytes"
	"compress/flate"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
)

// chunkRef identifies one content-addressed chunk of an object, in order.
type chunkRef struct {
	Hash string `json:"h"`
	Size int64  `json:"s"` // plaintext size
}

// Chunk file format: magic "CQC1", flags byte, uint64 plaintext size,
// then payload. Flags: 1 = flate-compressed, 2 = AES-256-GCM encrypted
// (payload is nonce||ciphertext of the possibly-compressed bytes).
const (
	chunkMagic     = "CQC1"
	flagCompressed = 1
	flagEncrypted  = 2
	chunkHeaderLen = 4 + 1 + 8
)

var gearTable [256]uint64

func init() {
	// Deterministic splitmix64 table for the gear rolling hash.
	state := uint64(0x9E3779B97F4A7C15)
	for i := range gearTable {
		state += 0x9E3779B97F4A7C15
		z := state
		z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
		z = (z ^ (z >> 27)) * 0x94D049BB133111EB
		gearTable[i] = z ^ (z >> 31)
	}
}

func (s *Store) chunkPath(hashHex string) string {
	return filepath.Join(s.chunkDir, hashHex[:2], hashHex)
}

// encodeChunk applies optional compression/encryption and returns the full
// file image for plaintext data.
func (s *Store) encodeChunk(data []byte) ([]byte, error) {
	payload := data
	flags := byte(0)
	if s.opts.Compression && len(data) > 64 {
		var buf bytes.Buffer
		buf.Grow(len(data) / 2)
		w, err := flate.NewWriter(&buf, flate.BestSpeed)
		if err != nil {
			return nil, err
		}
		if _, err := w.Write(data); err != nil {
			return nil, err
		}
		if err := w.Close(); err != nil {
			return nil, err
		}
		if buf.Len() < len(data) {
			payload = buf.Bytes()
			flags |= flagCompressed
		}
	}
	if s.gcm != nil {
		nonce := make([]byte, s.gcm.NonceSize())
		if _, err := rand.Read(nonce); err != nil {
			return nil, err
		}
		payload = s.gcm.Seal(nonce, nonce, payload, nil)
		flags |= flagEncrypted
	}
	out := make([]byte, chunkHeaderLen+len(payload))
	copy(out, chunkMagic)
	out[4] = flags
	binary.LittleEndian.PutUint64(out[5:], uint64(len(data)))
	copy(out[chunkHeaderLen:], payload)
	return out, nil
}

func (s *Store) decodeChunk(image []byte) ([]byte, error) {
	if len(image) < chunkHeaderLen || string(image[:4]) != chunkMagic {
		return nil, errors.New("objectstore: corrupt chunk (bad header)")
	}
	flags := image[4]
	plainSize := binary.LittleEndian.Uint64(image[5:])
	payload := image[chunkHeaderLen:]
	if flags&flagEncrypted != 0 {
		if s.gcm == nil {
			return nil, errors.New("objectstore: chunk is encrypted but no EncryptionKey configured")
		}
		ns := s.gcm.NonceSize()
		if len(payload) < ns {
			return nil, errors.New("objectstore: corrupt chunk (short ciphertext)")
		}
		plain, err := s.gcm.Open(nil, payload[:ns], payload[ns:], nil)
		if err != nil {
			return nil, fmt.Errorf("objectstore: corrupt chunk (decrypt): %w", err)
		}
		payload = plain
	}
	if flags&flagCompressed != 0 {
		r := flate.NewReader(bytes.NewReader(payload))
		plain, err := io.ReadAll(io.LimitReader(r, int64(plainSize)+1))
		_ = r.Close()
		if err != nil {
			return nil, fmt.Errorf("objectstore: corrupt chunk (inflate): %w", err)
		}
		payload = plain
	}
	if uint64(len(payload)) != plainSize {
		return nil, errors.New("objectstore: corrupt chunk (size mismatch)")
	}
	return payload, nil
}

// writeChunkFile stores data under its hash if not already present (dedup).
// Returns the on-disk stored size.
func (s *Store) writeChunkFile(hashHex string, data []byte) (int64, error) {
	path := s.chunkPath(hashHex)
	if fi, err := os.Stat(path); err == nil && fi.Size() > 0 {
		return fi.Size(), nil // already stored: dedup hit
	}
	image, err := s.encodeChunk(data)
	if err != nil {
		return 0, err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return 0, err
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return 0, err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(image); err != nil {
		tmp.Close()
		return 0, err
	}
	if s.opts.Sync {
		if err := syncBeforeRename(tmp); err != nil {
			tmp.Close()
			return 0, err
		}
	}
	if err := tmp.Close(); err != nil {
		return 0, err
	}
	if err := os.Rename(tmpName, path); err != nil {
		// A concurrent writer may have won the race; that is fine.
		if fi, serr := os.Stat(path); serr == nil {
			return fi.Size(), nil
		}
		return 0, err
	}
	if s.opts.Sync {
		syncDir(dir)
	}
	return int64(len(image)), nil
}

func syncDir(dir string) {
	if f, err := os.Open(dir); err == nil {
		_ = f.Sync()
		_ = f.Close()
	}
}

// readChunk loads, decodes and checksum-verifies a chunk, using the cache.
func (s *Store) readChunk(hashHex string) ([]byte, error) {
	return s.readChunkCtx(context.Background(), hashHex)
}

func (s *Store) readChunkCtx(ctx context.Context, hashHex string) ([]byte, error) {
	if data, ok := s.cache.get(hashHex); ok {
		return data, nil
	}
	image, err := s.readChunkImage(ctx, hashHex)
	if err != nil {
		return nil, err
	}
	data, err := s.decodeChunk(image)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != hashHex {
		return nil, fmt.Errorf("objectstore: corrupt chunk %s (checksum mismatch)", hashHex)
	}
	s.cache.put(hashHex, data)
	return data, nil
}

type chunkJob struct {
	idx  int
	data []byte // owned by the job; returned to pool by worker
	buf  *[]byte
}

type chunkResult struct {
	idx    int
	ref    chunkRef
	stored int64
	err    error
}

// ingestResult is the outcome of streaming a reader into the chunk store.
type ingestResult struct {
	chunks []chunkRef
	stored []int64 // parallel to chunks: on-disk size per chunk occurrence
	size   int64
	etag   string
	head   []byte // first up-to-512 bytes, for content sniffing
}

// ingest streams r through content-defined chunking, hashing the whole
// object (ETag) and each chunk, writing chunk files in parallel.
// Memory is bounded by (workers+queue) chunk buffers, never the object.
func (s *Store) ingest(ctx context.Context, r io.Reader, sizeHint int64) (*ingestResult, error) {
	workers := runtime.NumCPU()
	if workers > 8 {
		workers = 8
	}
	if workers < 2 {
		workers = 2
	}
	jobs := make(chan chunkJob, workers)
	results := make(chan chunkResult, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobs {
				sum := sha256.Sum256(job.data)
				hashHex := hex.EncodeToString(sum[:])
				stored, err := s.writeChunk(ctx, hashHex, job.data)
				res := chunkResult{idx: job.idx, ref: chunkRef{Hash: hashHex, Size: int64(len(job.data))}, stored: stored, err: err}
				if job.buf != nil {
					*job.buf = (*job.buf)[:0]
					s.bufPool.Put(job.buf)
				}
				results <- res
			}
		}()
	}
	// Collector runs in its own goroutine so the chunker never blocks on it.
	type collected struct {
		byIdx map[int]chunkResult
		err   error
	}
	done := make(chan collected, 1)
	go func() {
		byIdx := make(map[int]chunkResult)
		var firstErr error
		for res := range results {
			if res.err != nil && firstErr == nil {
				firstErr = res.err
			}
			byIdx[res.idx] = res
		}
		done <- collected{byIdx, firstErr}
	}()

	res, err := s.chunkStream(ctx, r, jobs, sizeHint)
	close(jobs)
	wg.Wait()
	close(results)
	coll := <-done
	if err != nil {
		return nil, err
	}
	if coll.err != nil {
		return nil, coll.err
	}
	res.chunks = make([]chunkRef, len(coll.byIdx))
	res.stored = make([]int64, len(coll.byIdx))
	for idx, cr := range coll.byIdx {
		res.chunks[idx] = cr.ref
		res.stored[idx] = cr.stored
	}
	return res, nil
}

// chunkStream is the CDC splitter: gear rolling hash, boundary when
// len >= ChunkMin and (hash & mask) == 0, forced at ChunkMax.
func (s *Store) chunkStream(ctx context.Context, r io.Reader, jobs chan<- chunkJob, sizeHint int64) (*ingestResult, error) {
	min, max := s.opts.ChunkMin, s.opts.ChunkMax
	mask := s.chunkMask
	out := &ingestResult{}
	objHash := sha256.New()

	// Known-small objects get a right-sized buffer (pooling 4MiB buffers
	// for 1KB objects was the top allocator); large/unknown use the pool.
	var buf []byte
	if sizeHint >= 0 && sizeHint <= 256<<10 {
		buf = make([]byte, 0, sizeHint)
	} else {
		bufPtr := s.bufPool.Get().(*[]byte)
		buf = (*bufPtr)[:0]
		defer func() { *bufPtr = buf[:0]; s.bufPool.Put(bufPtr) }()
	}

	var rolling uint64
	scanPos := 0 // bytes of buf already fed to rolling hash
	idx := 0
	readBuf := make([]byte, 64<<10)

	emit := func(n int) {
		if n <= 64<<10 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			jobs <- chunkJob{idx: idx, data: chunk}
		} else {
			chunkPtr := s.bufPool.Get().(*[]byte)
			chunk := append((*chunkPtr)[:0], buf[:n]...)
			*chunkPtr = chunk
			jobs <- chunkJob{idx: idx, data: chunk, buf: chunkPtr}
		}
		idx++
		// Shift remainder to front and reset the rolling hash for the
		// new chunk (re-scan the remainder).
		copy(buf, buf[n:])
		buf = buf[:len(buf)-n]
		rolling = 0
		scanPos = 0
	}

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n, rerr := r.Read(readBuf)
		if n > 0 {
			block := readBuf[:n]
			objHash.Write(block)
			out.size += int64(n)
			if len(out.head) < 512 {
				take := 512 - len(out.head)
				if take > n {
					take = n
				}
				out.head = append(out.head, block[:take]...)
			}
			buf = append(buf, block...)
			// Scan for boundaries. A single read may contain several.
			for len(buf) >= min {
				boundary := -1
				limit := len(buf)
				if limit > max {
					limit = max
				}
				for scanPos < limit {
					rolling = (rolling << 1) + gearTable[buf[scanPos]]
					scanPos++
					if scanPos >= min && rolling&mask == 0 {
						boundary = scanPos
						break
					}
				}
				if boundary < 0 {
					if len(buf) >= max {
						boundary = max
					} else {
						break
					}
				}
				emit(boundary)
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return nil, rerr
		}
	}
	if len(buf) > 0 {
		emit(len(buf))
	}
	out.etag = hex.EncodeToString(objHash.Sum(nil))
	return out, nil
}

// hashChunks streams chunk plaintexts through h (used to compute the
// whole-object ETag at multipart completion).
func (s *Store) hashChunks(ctx context.Context, chunks []chunkRef) (string, int64, error) {
	h := sha256.New()
	var size int64
	for _, c := range chunks {
		data, err := s.readChunkCtx(ctx, c.Hash)
		if err != nil {
			return "", 0, err
		}
		h.Write(data)
		size += int64(len(data))
	}
	return hex.EncodeToString(h.Sum(nil)), size, nil
}

func sha256Sum(data []byte) [32]byte { return sha256.Sum256(data) }

// ---- chunk cache: byte-budget LRU ----

type cacheEntry struct {
	hash string
	data []byte
	prev *cacheEntry
	next *cacheEntry
}

type chunkCache struct {
	mu     sync.Mutex
	budget int64 // <=0 disabled
	used   int64
	items  map[string]*cacheEntry
	head   *cacheEntry // most recent
	tail   *cacheEntry // least recent
}

func newChunkCache(budget int64) *chunkCache {
	return &chunkCache{budget: budget, items: make(map[string]*cacheEntry)}
}

func (c *chunkCache) get(hash string) ([]byte, bool) {
	if c.budget <= 0 {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.items[hash]
	if !ok {
		return nil, false
	}
	c.moveToHead(e)
	return e.data, true
}

func (c *chunkCache) put(hash string, data []byte) {
	if c.budget <= 0 || int64(len(data)) > c.budget {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.items[hash]; ok {
		c.moveToHead(e)
		return
	}
	for c.used+int64(len(data)) > c.budget && c.tail != nil {
		victim := c.tail
		c.unlink(victim)
		delete(c.items, victim.hash)
		c.used -= int64(len(victim.data))
	}
	e := &cacheEntry{hash: hash, data: data}
	c.items[hash] = e
	c.used += int64(len(data))
	e.next = c.head
	if c.head != nil {
		c.head.prev = e
	}
	c.head = e
	if c.tail == nil {
		c.tail = e
	}
}

func (c *chunkCache) moveToHead(e *cacheEntry) {
	if c.head == e {
		return
	}
	c.unlink(e)
	e.next = c.head
	if c.head != nil {
		c.head.prev = e
	}
	c.head = e
	if c.tail == nil {
		c.tail = e
	}
}

func (c *chunkCache) unlink(e *cacheEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	}
	if c.head == e {
		c.head = e.next
	}
	if c.tail == e {
		c.tail = e.prev
	}
	e.prev, e.next = nil, nil
}

func newGCM(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// ---- cluster backend (chunkcluster) ----

// clusterStoredBytes is the total shard bytes across nodes for a chunk
// image of imageLen bytes: erasure shard size is ceil((8+len)/k).
func (s *Store) clusterStoredBytes(imageLen int64) int64 {
	k := int64(s.clusterK)
	shard := (imageLen + 8 + k - 1) / k
	return shard * int64(s.clusterK+s.clusterM)
}

// writeChunk stores data under its hash via the configured backend and
// returns stored bytes (local: file size; cluster: total shard bytes).
// Dedup: a chunk already known in metadata is not re-uploaded/re-written.
// Callers hold inflight RLock, so GC cannot delete the chunk concurrently.
func (s *Store) writeChunk(ctx context.Context, hashHex string, data []byte) (int64, error) {
	cluster := s.clusterBackend()
	if cluster == nil {
		return s.writeChunkFile(hashHex, data)
	}
	s.mu.RLock()
	ci, known := s.chunks[hashHex]
	s.mu.RUnlock()
	if known {
		if ci.stored > 0 {
			return ci.stored, nil
		}
		return s.clusterStoredBytes(int64(len(data)) + chunkHeaderLen), nil
	}
	image, err := s.encodeChunk(data)
	if err != nil {
		return 0, err
	}
	// All shards must ack (chunkcluster.Put cleans up partial placement);
	// on failure ingest fails and no metadata is published.
	if err := cluster.Put(ctx, hashHex, bytes.NewReader(image)); err != nil {
		return 0, err
	}
	return s.clusterStoredBytes(int64(len(image))), nil
}

// readChunkImage fetches the raw chunk image from the backend, bypassing
// the plaintext cache (Scrub must see stored bytes, not cached ones).
func (s *Store) readChunkImage(ctx context.Context, hashHex string) ([]byte, error) {
	cluster := s.clusterBackend()
	if cluster == nil {
		return os.ReadFile(s.chunkPath(hashHex))
	}
	return cluster.GetBytes(ctx, hashHex)
}

// deleteClusterChunks deletes chunk shards from the nodes, bounded
// parallel. First error wins; all deletions are attempted.
func (s *Store) deleteClusterChunks(ctx context.Context, hashes []string) error {
	cluster := s.clusterBackend()
	sem := make(chan struct{}, 8)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	for _, h := range hashes {
		wg.Add(1)
		go func(h string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			if err := cluster.Delete(ctx, h); err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
			}
		}(h)
	}
	wg.Wait()
	return firstErr
}

// RepairChunks rewrites missing/corrupt shards of every live chunk.
// Cluster mode only: in local mode it is a documented no-op returning
// (0, nil). Returns the total number of shards rewritten. Chunks are
// repaired with bounded parallelism; the first error is returned along
// with the count repaired so far.
func (s *Store) RepairChunks(ctx context.Context) (int, error) {
	if err := s.checkWritable(); err != nil {
		return 0, err
	}
	cluster := s.clusterBackend()
	if cluster == nil {
		return 0, nil
	}
	s.inflight.RLock()
	defer s.inflight.RUnlock()
	s.mu.RLock()
	hashes := make([]string, 0, len(s.chunks))
	for hash, ci := range s.chunks {
		if ci.refcount > 0 {
			hashes = append(hashes, hash)
		}
	}
	s.mu.RUnlock()

	sem := make(chan struct{}, 8)
	var wg sync.WaitGroup
	var repaired atomic.Int64
	var mu sync.Mutex
	var firstErr error
	for _, h := range hashes {
		wg.Add(1)
		go func(h string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			n, err := cluster.Repair(ctx, h)
			repaired.Add(int64(n))
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
			}
		}(h)
	}
	wg.Wait()
	return int(repaired.Load()), firstErr
}
