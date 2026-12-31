// Package objectstore is an S3-style object store: metadata lives in an
// embedded cqlite database (dir/meta.cq), bytes live as content-addressed
// chunk files (dir/chunks/xx/<sha256hex>) produced by content-defined
// chunking (gear-hash CDC). Identical chunks are stored once (dedup with
// refcounts). Large bytes never enter SQL rows.
//
// Metadata design: the _objects table is an append-only log (put / marker /
// retract / clear / tags rows). This is deliberate: cqlite INSERT is a fast
// path (~0.02ms) while UPDATE/DELETE/SELECT clone/scan state and cost
// O(table) — measured 11-24ms at 5k rows. So hot paths only INSERT, and an
// in-memory index (buckets, versions per key, chunk refcounts, uploads) is
// rebuilt by replaying the log at Open and serves all reads. One Store
// instance owns a directory; external writers to meta.cq are not observed
// until reopen. QueryMetadata materializes an exact `objects` table from
// the index on demand (analytics path, not hot).
//
// Semantics:
//   - ETag is the hex SHA-256 of the object content (unquoted here; HTTP
//     layers add quotes).
//   - Put is streaming and atomically published: chunk files are written
//     first, then one metadata INSERT makes the object visible complete.
//     Chunk files from a failed precondition become orphans reclaimed by GC.
//   - Versioning buckets keep every version; DeleteObject without a
//     versionID writes a delete marker. Non-versioning buckets replace the
//     previous version on Put/Copy.
//   - DeleteObject without a versionID is idempotent (S3 semantics).
//   - Small objects (<= Options.InlineBytes, default 4096) are stored
//     inline in the metadata log row: no chunk file, no ingest workers.
//     With an EncryptionKey they are AES-GCM encrypted like chunks.
//   - Cluster mode (Options.ClusterNodes set): non-inline chunks are
//     erasure-coded across chunk nodes via chunkcluster (id = chunk hash)
//     and no local chunk files are written. Metadata, inline objects,
//     dedup, versioning, multipart and quotas behave exactly as local
//     mode. The node set is part of the store's identity: reopening with
//     different/empty nodes will not find previously written chunks.
//     Stats.StoredBytes counts total shard bytes across nodes.
//   - Options.Sync=false (the zero value) disables fsync of chunk files
//     and runs the metadata DB with SyncOff: fast, suitable for tests and
//     benchmarks, but a crash may lose recent writes. Set Sync=true for
//     durable operation.
package objectstore

import (
	"bytes"
	"context"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/chunkcluster"
)

var (
	ErrNoSuchBucket       = errors.New("objectstore: no such bucket")
	ErrBucketExists       = errors.New("objectstore: bucket already exists")
	ErrBucketNotEmpty     = errors.New("objectstore: bucket not empty")
	ErrNoSuchKey          = errors.New("objectstore: no such key")
	ErrPreconditionFailed = errors.New("objectstore: precondition failed")
	ErrInvalidBucketName  = errors.New("objectstore: invalid bucket name")
	ErrNoSuchUpload       = errors.New("objectstore: no such upload")
	ErrQuotaExceeded      = errors.New("objectstore: bucket quota exceeded")
	ErrReadOnly           = errors.New("objectstore: store is read-only (follower)")
	ErrMetaGap            = errors.New("objectstore: metadata change gap")
)

type Options struct {
	ChunkMin, ChunkAvg, ChunkMax int    // 0 => 256KiB / 1MiB / 4MiB content-defined
	Compression                  bool   // flate per chunk when it shrinks
	EncryptionKey                []byte // 32B AES-256-GCM per chunk, nil = off
	Sync                         bool   // fsync chunks+metadata; zero value false = fast/no-fsync (see package doc)
	CacheBytes                   int64  // in-RAM chunk cache budget, 0 => 64MiB, -1 off
	InlineBytes                  int    // objects <= this stored inline in metadata, no chunk file; 0 => 4096, -1 disables

	// Cluster mode: chunk node base URLs (chunkcluster.NodeHandler).
	// Empty = local disk chunks under dir/chunks.
	ClusterNodes []string
	ClusterToken string // bearer token for chunk nodes
	ClusterK     int    // data shards; 0 => 4
	ClusterM     int    // parity shards; 0 => 2 (so m=0 cannot be selected)

	// ReadOnly makes this store a metadata follower: reads serve from
	// the local index, writes return ErrReadOnly, and ApplyMetaChanges
	// (leader log shipping) still works. Chunk bytes are NOT shipped by
	// metadata replication: the follower must share the leader's chunk
	// backend (same cluster nodes, or inline objects only).
	ReadOnly bool
}

type Bucket struct {
	Name         string
	CreatedAt    time.Time
	Versioning   bool
	Public       bool
	StorageClass string
}

type Object struct {
	Bucket, Key, VersionID, ETag, ContentType, StorageClass string
	Size                                                    int64
	CreatedAt, ModifiedAt                                   time.Time
	Metadata                                                map[string]string
	Tags                                                    map[string]string
	DeleteMarker                                            bool
}

type PutOptions struct {
	ContentType, StorageClass string
	Metadata, Tags            map[string]string
	IfNoneMatch               bool   // create-only
	IfMatchETag               string // CAS
}

type ListOptions struct {
	Prefix, Delimiter, ContinuationToken, StartAfter string
	MaxKeys                                          int
}

type ListResult struct {
	Objects               []Object
	CommonPrefixes        []string
	IsTruncated           bool
	NextContinuationToken string
}

type Part struct {
	Number int
	ETag   string
	Size   int64
}

type Stats struct {
	Buckets, Objects, Versions, Chunks int64
	LogicalBytes, StoredBytes          int64
}

type Event struct {
	Type, Bucket, Key, VersionID string
	Size                         int64
	At                           time.Time
}

// ---- in-memory index ----

type versionEntry struct {
	obj    Object
	chunks []chunkRef
	seq    int64
	// Inline storage (small objects): bytes live in the metadata log row
	// instead of chunk files. inlineRaw is the exact encoded form stored
	// in the log (base64, AES-GCM encrypted when a key is configured);
	// inline is the plaintext when available (nil if encrypted and not
	// yet decrypted).
	isInline  bool
	inline    []byte
	inlineRaw string
}

type bucketState struct {
	bucket  Bucket
	keys    []string // sorted, keys with at least one version
	objects map[string][]*versionEntry
	// Quota over latest live objects; 0 = unlimited.
	quotaBytes, quotaObjects int64
}

func (bs *bucketState) latest(key string) *versionEntry {
	vs := bs.objects[key]
	if len(vs) == 0 {
		return nil
	}
	return vs[len(vs)-1]
}

func (bs *bucketState) addKey(key string) {
	if _, ok := bs.objects[key]; ok {
		return
	}
	i := sort.SearchStrings(bs.keys, key)
	bs.keys = append(bs.keys, "")
	copy(bs.keys[i+1:], bs.keys[i:])
	bs.keys[i] = key
}

func (bs *bucketState) removeKey(key string) {
	delete(bs.objects, key)
	i := sort.SearchStrings(bs.keys, key)
	if i < len(bs.keys) && bs.keys[i] == key {
		bs.keys = append(bs.keys[:i], bs.keys[i+1:]...)
	}
}

type chunkInfo struct {
	size, stored, refcount int64
}

type partState struct {
	etag   string
	size   int64
	chunks []chunkRef
}

type uploadState struct {
	bucket, key string
	opts        PutOptions
	created     time.Time
	parts       map[int]*partState
}

type Store struct {
	dir      string
	chunkDir string
	db       *cqlite.DB
	opts     Options
	gcm      cipher.AEAD
	// clusterPtr is the active chunk backend; nil = local disk chunks.
	// Atomic because RebalanceChunks swaps it while reads are in flight.
	clusterPtr atomic.Pointer[chunkcluster.Cluster]
	clusterK   int
	clusterM   int
	storeID    string // persisted identity, binds index snapshots to this store

	rebalanceMu sync.Mutex // one rebalance at a time
	replayed    int        // meta changes replayed from snapshot tail at Open (diagnostic)

	chunkMask uint64
	bufPool   sync.Pool
	cache     *chunkCache

	// inflight: operations that write/read chunk files hold RLock for
	// their whole duration; GC holds Lock so it can never reclaim a
	// chunk that is being written or read.
	inflight sync.RWMutex
	// mu guards the in-memory index; mutations take Lock, reads RLock.
	mu      sync.RWMutex
	seq     atomic.Int64 // object-log seq (version ordering)
	metaSeq atomic.Int64 // metadata change-log seq (HA shipping)
	buckets map[string]*bucketState
	chunks  map[string]*chunkInfo
	uploads map[string]*uploadState
	config  map[string]map[string][]byte // ns -> key -> value (durable KV)

	matMu    sync.Mutex // QueryMetadata materialization
	matDirty atomic.Bool
	matBuilt bool

	subMu sync.RWMutex
	subs  map[chan Event]struct{}
}

const timeLayout = "2006-01-02T15:04:05.000000000Z"

func formatTime(t time.Time) string { return t.UTC().Format(timeLayout) }
func parseTime(s string) time.Time  { t, _ := time.Parse(timeLayout, s); return t }

func Open(dir string, opts Options) (*Store, error) {
	if opts.ChunkMin == 0 {
		opts.ChunkMin = 256 << 10
	}
	if opts.ChunkAvg == 0 {
		opts.ChunkAvg = 1 << 20
	}
	if opts.ChunkMax == 0 {
		opts.ChunkMax = 4 << 20
	}
	if opts.ChunkAvg < opts.ChunkMin {
		opts.ChunkAvg = opts.ChunkMin
	}
	if opts.ChunkMax < opts.ChunkAvg {
		opts.ChunkMax = opts.ChunkAvg
	}
	if opts.CacheBytes == 0 {
		opts.CacheBytes = 64 << 20
	}
	if opts.InlineBytes == 0 {
		opts.InlineBytes = 4096
	}
	clusterK, clusterM := opts.ClusterK, opts.ClusterM
	if clusterK == 0 {
		clusterK = 4
	}
	if clusterM == 0 {
		clusterM = 2
	}
	var cluster *chunkcluster.Cluster
	if len(opts.ClusterNodes) > 0 {
		if opts.ClusterK < 0 || opts.ClusterM < 0 {
			return nil, fmt.Errorf("objectstore: ClusterK/ClusterM must be >= 0, got k=%d m=%d", opts.ClusterK, opts.ClusterM)
		}
		if len(opts.ClusterNodes) < clusterK {
			return nil, fmt.Errorf("objectstore: cluster mode needs at least k=%d chunk nodes, got %d", clusterK, len(opts.ClusterNodes))
		}
		c, err := chunkcluster.New(opts.ClusterNodes, opts.ClusterToken, clusterK, clusterM)
		if err != nil {
			return nil, err
		}
		cluster = c
	}
	s := &Store{
		dir: dir, chunkDir: filepath.Join(dir, "chunks"), opts: opts,
		clusterK: clusterK, clusterM: clusterM,
		buckets: make(map[string]*bucketState),
		chunks:  make(map[string]*chunkInfo),
		uploads: make(map[string]*uploadState),
		config:  make(map[string]map[string][]byte),
		subs:    make(map[chan Event]struct{}),
	}
	if cluster != nil {
		s.clusterPtr.Store(cluster)
	}
	bits := uint(0)
	for (1 << bits) < opts.ChunkAvg/2 {
		bits++
	}
	if bits == 0 {
		bits = 1
	}
	s.chunkMask = (1 << bits) - 1
	maxBuf := opts.ChunkMax + (64 << 10)
	s.bufPool.New = func() any {
		b := make([]byte, 0, maxBuf)
		return &b
	}
	s.cache = newChunkCache(opts.CacheBytes)
	if len(opts.EncryptionKey) != 0 {
		if len(opts.EncryptionKey) != 32 {
			return nil, errors.New("objectstore: EncryptionKey must be 32 bytes")
		}
		gcm, err := newGCM(opts.EncryptionKey)
		if err != nil {
			return nil, err
		}
		s.gcm = gcm
	}
	if s.clusterBackend() != nil {
		// No local chunk files in cluster mode; only the metadata dir.
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	} else if err := os.MkdirAll(s.chunkDir, 0o755); err != nil {
		return nil, err
	}
	dbOpts := cqlite.Options{CheckpointIntervalBytes: 256 << 20}
	if !opts.Sync {
		dbOpts.SyncPolicy = cqlite.SyncOff
	}
	db, err := cqlite.Open(filepath.Join(dir, "meta.cq"), dbOpts)
	if err != nil {
		return nil, err
	}
	s.db = db
	s.matDirty.Store(true)
	if err := s.initSchema(context.Background()); err != nil {
		db.Close()
		return nil, err
	}
	if err := s.loadIndex(context.Background()); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) initSchema(ctx context.Context) error {
	stmts := map[string]string{
		"_buckets":      `CREATE TABLE IF NOT EXISTS _buckets (name TEXT PRIMARY KEY, created_at TEXT, versioning INTEGER, public INTEGER, storage_class TEXT)`,
		"_objects":      `CREATE TABLE IF NOT EXISTS _objects (bucket TEXT, obj_key TEXT, version_id TEXT, etag TEXT, size INTEGER, content_type TEXT, storage_class TEXT, created_at TEXT, modified_at TEXT, metadata TEXT, tags TEXT, delete_marker INTEGER, seq INTEGER, chunks TEXT, kind TEXT, target TEXT, PRIMARY KEY (bucket, obj_key, version_id))`,
		"_chunks":       `CREATE TABLE IF NOT EXISTS _chunks (hash TEXT PRIMARY KEY, size INTEGER, stored_size INTEGER)`,
		"_uploads":      `CREATE TABLE IF NOT EXISTS _uploads (id TEXT PRIMARY KEY, bucket TEXT, obj_key TEXT, created_at TEXT, opts TEXT)`,
		"_upload_parts": `CREATE TABLE IF NOT EXISTS _upload_parts (upload_id TEXT, number INTEGER, etag TEXT, size INTEGER, chunks TEXT, PRIMARY KEY (upload_id, number))`,
		"_config":       `CREATE TABLE IF NOT EXISTS _config (ns TEXT, cfg_key TEXT, val TEXT, PRIMARY KEY (ns, cfg_key))`,
		"_quotas":       `CREATE TABLE IF NOT EXISTS _quotas (bucket TEXT PRIMARY KEY, max_bytes INTEGER, max_objects INTEGER)`,
		"_meta_log":     `CREATE TABLE IF NOT EXISTS _meta_log (seq INTEGER PRIMARY KEY, kind TEXT, payload TEXT)`,
		"_store_meta":   `CREATE TABLE IF NOT EXISTS _store_meta (k TEXT PRIMARY KEY, val TEXT)`,
	}
	// Fast path: one catalog query; DDL only for missing tables. Running
	// nine CREATE TABLE statements on every Open costs O(state) each in
	// cqlite and dominated snapshot open time at 10k objects.
	existing := make(map[string]string)
	rows, err := s.db.Query(ctx, `SELECT name, type FROM sqlite_master`)
	if err != nil {
		return err
	}
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		existing[asString(row[0])] = asString(row[1])
	}
	for name, q := range stmts {
		if _, ok := existing[name]; ok {
			continue
		}
		if _, err := s.db.Exec(ctx, q); err != nil {
			return fmt.Errorf("objectstore: schema: %w", err)
		}
	}
	// Store identity (binds index snapshots to this store directory).
	rowsID, err := s.db.Query(ctx, `SELECT val FROM _store_meta WHERE k='id'`)
	if err != nil {
		return err
	}
	if row, ok := rowsID.Next(); ok {
		s.storeID = asString(row[0])
	} else {
		var b [16]byte
		if _, err := rand.Read(b[:]); err != nil {
			return err
		}
		s.storeID = hex.EncodeToString(b[:])
		if _, err := s.db.Exec(ctx, `INSERT INTO _store_meta (k, val) VALUES ('id', ?)`, s.storeID); err != nil {
			return err
		}
	}
	// Drop any stale materialized `objects` table/view from a previous run;
	// QueryMetadata rebuilds it exactly.
	if typ, ok := existing["objects"]; ok {
		kind := "TABLE"
		if typ == "view" {
			kind = "VIEW"
		}
		if _, err := s.db.Exec(ctx, `DROP `+kind+` objects`); err != nil {
			return err
		}
	}
	return nil
}

// loadIndex rebuilds the in-memory index: index snapshot + meta tail
// when a valid snapshot exists, otherwise full replay of the tables.
// Pre-meta-log stores are backfilled so ExportMetaChanges(0) reconstructs
// a follower.
func (s *Store) loadIndex(ctx context.Context) error {
	dbMetaMax, err := s.maxSeq(ctx, `_meta_log`)
	if err != nil {
		return err
	}
	dbObjMax, err := s.maxSeq(ctx, `_objects`)
	if err != nil {
		return err
	}
	if dbMetaMax > 0 && s.tryLoadSnapshot(ctx, dbMetaMax, dbObjMax) {
		return nil
	}
	// Snapshot path may have partially built state before failing;
	// reset before full replay.
	s.buckets = make(map[string]*bucketState)
	s.chunks = make(map[string]*chunkInfo)
	s.uploads = make(map[string]*uploadState)
	s.config = make(map[string]map[string][]byte)
	s.replayed = 0
	if err := s.fullLoad(ctx); err != nil {
		return err
	}
	s.metaSeq.Store(dbMetaMax)
	if dbMetaMax == 0 {
		// State predates meta logging (or empty store): synthesize the log.
		if err := s.backfillMeta(ctx); err != nil {
			return err
		}
	} else {
		// A rebalance change is authoritative for the chunk backend,
		// overriding Options.ClusterNodes.
		rows, err := s.db.Query(ctx, `SELECT payload FROM _meta_log WHERE kind='rebalance' ORDER BY seq DESC LIMIT 1`)
		if err != nil {
			return err
		}
		if row, ok := rows.Next(); ok {
			var p rebalancePayload
			if err := json.Unmarshal([]byte(asString(row[0])), &p); err == nil {
				if err := s.setBackend(p.Nodes); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (s *Store) maxSeq(ctx context.Context, table string) (int64, error) {
	rows, err := s.db.Query(ctx, `SELECT MAX(seq) FROM `+table)
	if err != nil {
		return 0, err
	}
	if row, ok := rows.Next(); ok && len(row) > 0 {
		return asInt(row[0]), nil
	}
	return 0, nil
}

// fullLoad replays buckets, chunks, the object log, uploads, config and
// quotas from the tables.
func (s *Store) fullLoad(ctx context.Context) error {
	rows, err := s.db.Query(ctx, `SELECT name, created_at, versioning, public, storage_class FROM _buckets`)
	if err != nil {
		return err
	}
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		b := Bucket{Name: asString(row[0]), CreatedAt: parseTime(asString(row[1])),
			Versioning: asInt(row[2]) != 0, Public: asInt(row[3]) != 0, StorageClass: asString(row[4])}
		s.buckets[b.Name] = &bucketState{bucket: b, objects: make(map[string][]*versionEntry)}
	}
	rows, err = s.db.Query(ctx, `SELECT hash, size, stored_size FROM _chunks`)
	if err != nil {
		return err
	}
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		s.chunks[asString(row[0])] = &chunkInfo{size: asInt(row[1]), stored: asInt(row[2])}
	}
	rows, err = s.db.Query(ctx, `SELECT bucket, obj_key, version_id, etag, size, content_type, storage_class, created_at, modified_at, metadata, tags, delete_marker, seq, chunks, kind, target FROM _objects ORDER BY seq`)
	if err != nil {
		return err
	}
	var maxSeq int64
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		seq := asInt(row[12])
		if seq > maxSeq {
			maxSeq = seq
		}
		p := objectPayload{
			Obj: Object{
				Bucket: asString(row[0]), Key: asString(row[1]), VersionID: asString(row[2]),
				ETag: asString(row[3]), Size: asInt(row[4]), ContentType: asString(row[5]),
				StorageClass: asString(row[6]), CreatedAt: parseTime(asString(row[7])),
				ModifiedAt: parseTime(asString(row[8])), Metadata: unmarshalMap(asString(row[9])),
				Tags: unmarshalMap(asString(row[10])), DeleteMarker: asInt(row[11]) != 0,
			},
			Kind: asString(row[14]), Target: asString(row[15]), Seq: seq,
		}
		if raw := asString(row[13]); raw != "" && raw != "[]" {
			if strings.HasPrefix(raw, "{") {
				p.InlineRaw = raw
			} else {
				_ = json.Unmarshal([]byte(raw), &p.Chunks)
			}
		}
		s.applyObjectRow(p)
	}
	s.seq.Store(maxSeq)
	rows, err = s.db.Query(ctx, `SELECT id, bucket, obj_key, created_at, opts FROM _uploads`)
	if err != nil {
		return err
	}
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		var o PutOptions
		_ = json.Unmarshal([]byte(asString(row[4])), &o)
		s.uploads[asString(row[0])] = &uploadState{
			bucket: asString(row[1]), key: asString(row[2]),
			created: parseTime(asString(row[3])), opts: o, parts: make(map[int]*partState),
		}
	}
	rows, err = s.db.Query(ctx, `SELECT upload_id, number, etag, size, chunks FROM _upload_parts`)
	if err != nil {
		return err
	}
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		up := s.uploads[asString(row[0])]
		if up == nil {
			continue
		}
		var cs []chunkRef
		_ = json.Unmarshal([]byte(asString(row[4])), &cs)
		s.applyUploadPartLocked(up, int(asInt(row[1])), asString(row[2]), asInt(row[3]), cs)
	}
	return s.loadConfigQuotas(ctx)
}

func (s *Store) Close() error {
	if s.db == nil {
		return nil
	}
	err := s.db.Close()
	s.db = nil
	return err
}

// Subscribe registers an event consumer. Delivery is non-blocking: a slow
// consumer drops events rather than stalling writers. The returned func
// unsubscribes and closes the channel.
func (s *Store) Subscribe(buf int) (<-chan Event, func()) {
	ch := make(chan Event, buf)
	s.subMu.Lock()
	s.subs[ch] = struct{}{}
	s.subMu.Unlock()
	return ch, func() {
		s.subMu.Lock()
		if _, ok := s.subs[ch]; ok {
			delete(s.subs, ch)
			close(ch)
		}
		s.subMu.Unlock()
	}
}

func (s *Store) emit(ev Event) {
	ev.At = time.Now().UTC()
	s.subMu.RLock()
	for ch := range s.subs {
		select {
		case ch <- ev:
		default:
		}
	}
	s.subMu.RUnlock()
}

// clusterBackend returns the active chunk cluster, or nil for local disk.
func (s *Store) clusterBackend() *chunkcluster.Cluster { return s.clusterPtr.Load() }

// checkWritable rejects writes on a read-only follower store.
func (s *Store) checkWritable() error {
	if s.opts.ReadOnly {
		return ErrReadOnly
	}
	return nil
}

// ---- helpers ----

func asString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case []byte:
		return string(t)
	case nil:
		return ""
	default:
		return fmt.Sprint(t)
	}
}

func asInt(v any) int64 {
	switch t := v.(type) {
	case int64:
		return t
	case int:
		return int64(t)
	case float64:
		return int64(t)
	case []byte:
		var n int64
		fmt.Sscan(string(t), &n)
		return n
	case string:
		var n int64
		fmt.Sscan(t, &n)
		return n
	}
	return 0
}

func validBucketName(name string) bool {
	if len(name) == 0 || len(name) > 63 || strings.Contains(name, "..") {
		return false
	}
	for i, c := range name {
		ok := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '.' || c == '_'
		if !ok {
			return false
		}
		if (i == 0 || i == len(name)-1) && !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9') {
			return false
		}
	}
	return true
}

func marshalMap(m map[string]string) string {
	if len(m) == 0 {
		return "{}"
	}
	b, _ := json.Marshal(m)
	return string(b)
}

func unmarshalMap(s string) map[string]string {
	if s == "" || s == "{}" {
		return nil
	}
	var m map[string]string
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		return nil
	}
	return m
}

func copyMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func cloneObject(o Object) Object {
	o.Metadata = copyMap(o.Metadata)
	o.Tags = copyMap(o.Tags)
	return o
}

func (s *Store) newVersionID() (string, int64) {
	seq := s.seq.Add(1)
	var b [8]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%016x-%s", seq, hex.EncodeToString(b[:])), seq
}

// incrRefs/decrRefs maintain cache refcounts. Caller holds mu (or is in
// single-threaded load). stored, when non-nil, is parallel to chunks.
func (s *Store) incrRefs(chunks []chunkRef, stored []int64) {
	for i, c := range chunks {
		ci := s.chunks[c.Hash]
		if ci == nil {
			ci = &chunkInfo{size: c.Size}
			if stored != nil {
				ci.stored = stored[i]
			}
			s.chunks[c.Hash] = ci
		}
		ci.refcount++
	}
}

func (s *Store) decrRefs(chunks []chunkRef) {
	for _, c := range chunks {
		if ci := s.chunks[c.Hash]; ci != nil && ci.refcount > 0 {
			ci.refcount--
		}
	}
}

// persistNewChunks inserts _chunks rows for hashes not yet known. Caller
// holds mu.Lock. Dedup hits cost no SQL at all.
func (s *Store) persistNewChunks(ctx context.Context, chunks []chunkRef, stored []int64) error {
	type row struct {
		hash         string
		size, stored int64
	}
	var news []row
	seen := make(map[string]bool)
	for i, c := range chunks {
		if _, known := s.chunks[c.Hash]; known || seen[c.Hash] {
			continue
		}
		seen[c.Hash] = true
		st := int64(0)
		if stored != nil {
			st = stored[i]
		}
		if st == 0 && s.clusterBackend() == nil {
			if fi, err := os.Stat(s.chunkPath(c.Hash)); err == nil {
				st = fi.Size()
			}
		}
		if st == 0 && s.clusterBackend() != nil {
			st = s.clusterStoredBytes(c.Size + chunkHeaderLen)
		}
		news = append(news, row{c.Hash, c.Size, st})
	}
	const batch = 200
	for start := 0; start < len(news); start += batch {
		end := start + batch
		if end > len(news) {
			end = len(news)
		}
		var sb strings.Builder
		sb.WriteString(`INSERT INTO _chunks (hash, size, stored_size) VALUES `)
		args := make([]any, 0, (end-start)*3)
		for i, r := range news[start:end] {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString(`(?,?,?)`)
			args = append(args, r.hash, r.size, r.stored)
		}
		sb.WriteString(` ON CONFLICT(hash) DO NOTHING`)
		if _, err := s.db.Exec(ctx, sb.String(), args...); err != nil {
			return err
		}
		// Register in cache now (refcount 0) so a later failure leaves a
		// GC-reclaimable known chunk, matching the DB row.
		for _, r := range news[start:end] {
			if _, ok := s.chunks[r.hash]; !ok {
				s.chunks[r.hash] = &chunkInfo{size: r.size, stored: r.stored}
			}
		}
	}
	if len(news) > 0 {
		dtos := make([]chunkDTO, len(news))
		for i, r := range news {
			dtos[i] = chunkDTO{Hash: r.hash, Size: r.size, Stored: r.stored}
		}
		if err := s.appendMetaLocked(ctx, "chunks", chunksPayload{Chunks: dtos}); err != nil {
			return err
		}
	}
	return nil
}

// appendLog inserts one _objects log row. Caller holds mu.Lock.
func (s *Store) appendLog(ctx context.Context, obj Object, chunks []chunkRef, inlineRaw, kind, target string, seq int64) error {
	chunksJSON := []byte("[]")
	if inlineRaw != "" {
		chunksJSON = []byte(inlineRaw)
	} else if len(chunks) > 0 {
		chunksJSON, _ = json.Marshal(chunks)
	}
	marker := int64(0)
	if obj.DeleteMarker {
		marker = 1
	}
	_, err := s.db.Exec(ctx, `INSERT INTO _objects (bucket, obj_key, version_id, etag, size, content_type, storage_class, created_at, modified_at, metadata, tags, delete_marker, seq, chunks, kind, target) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		obj.Bucket, obj.Key, obj.VersionID, obj.ETag, obj.Size, obj.ContentType, obj.StorageClass,
		formatTime(obj.CreatedAt), formatTime(obj.ModifiedAt), marshalMap(obj.Metadata), marshalMap(obj.Tags),
		marker, seq, string(chunksJSON), kind, target)
	return err
}

func (s *Store) checkPreconditions(bs *bucketState, key string, o PutOptions) error {
	latest := bs.latest(key)
	live := latest != nil && !latest.obj.DeleteMarker
	if o.IfNoneMatch && live {
		return ErrPreconditionFailed
	}
	if o.IfMatchETag != "" {
		if !live || latest.obj.ETag != strings.Trim(o.IfMatchETag, `"`) {
			return ErrPreconditionFailed
		}
	}
	return nil
}

// publishLocked makes a new version visible: persist chunk rows, append
// the log row, then apply to the index. Caller holds mu.Lock + inflight
// RLock, and has checked preconditions.
func (s *Store) publishLocked(ctx context.Context, bs *bucketState, key string, chunks []chunkRef, stored []int64, etag string, size int64, o PutOptions, deleteMarker bool) (Object, error) {
	return s.publishInlineLocked(ctx, bs, key, chunks, stored, nil, false, etag, size, o, deleteMarker)
}

// publishInlineLocked is publishLocked plus optional inline bytes
// (isInline true: data is the plaintext, stored in the log row, chunks nil).
func (s *Store) publishInlineLocked(ctx context.Context, bs *bucketState, key string, chunks []chunkRef, stored []int64, inline []byte, isInline bool, etag string, size int64, o PutOptions, deleteMarker bool) (Object, error) {
	// An unversioned write destroys what was there.
	if !deleteMarker && !bs.bucket.Versioning {
		if err := s.allDestroyable(bs, key, false); err != nil {
			return Object{}, err
		}
	}
	if err := s.persistNewChunks(ctx, chunks, stored); err != nil {
		return Object{}, err
	}
	now := time.Now().UTC()
	versionID, seq := s.newVersionID()
	contentType := o.ContentType
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	storageClass := o.StorageClass
	if storageClass == "" {
		storageClass = bs.bucket.StorageClass
	}
	if storageClass == "" {
		storageClass = "STANDARD"
	}
	obj := Object{
		Bucket: bs.bucket.Name, Key: key, VersionID: versionID, ETag: etag, Size: size,
		ContentType: contentType, StorageClass: storageClass,
		CreatedAt: now, ModifiedAt: now,
		Metadata: copyMap(o.Metadata), Tags: copyMap(o.Tags),
		DeleteMarker: deleteMarker,
	}
	kind := "put"
	if deleteMarker {
		kind = "marker"
	} else if !bs.bucket.Versioning {
		kind = "put_replace"
	}
	inlineRaw := ""
	if isInline {
		raw, err := s.encodeInline(inline)
		if err != nil {
			return Object{}, err
		}
		inlineRaw = raw
	}
	if err := s.appendLog(ctx, obj, chunks, inlineRaw, kind, "", seq); err != nil {
		return Object{}, err
	}
	payload := objectPayload{Obj: obj, Chunks: chunks, InlineRaw: inlineRaw, Kind: kind, Seq: seq}
	s.applyObjectRow(payload)
	if isInline {
		// Keep the plaintext we already have (applyObjectRow decoded it
		// from inlineRaw; identical, but avoid relying on decode when
		// the payload was encrypted with this store's key).
		if ve := bs.latest(key); ve != nil && ve.obj.VersionID == obj.VersionID {
			ve.inline = inline
		}
	}
	if err := s.appendMetaLocked(ctx, "object", payload); err != nil {
		return Object{}, err
	}
	if err := s.applyDefaultRetention(ctx, obj); err != nil {
		return Object{}, fmt.Errorf("objectstore: version %s was written but not retained: %w", obj.VersionID, err)
	}
	return cloneObject(obj), nil
}

// ---- buckets ----

func (s *Store) CreateBucket(ctx context.Context, name string) error {
	if err := s.checkWritable(); err != nil {
		return err
	}
	if !validBucketName(name) {
		return ErrInvalidBucketName
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.buckets[name]; ok {
		return ErrBucketExists
	}
	now := time.Now().UTC()
	if _, err := s.db.Exec(ctx, `INSERT INTO _buckets (name, created_at, versioning, public, storage_class) VALUES (?,?,0,0,'STANDARD')`,
		name, formatTime(now)); err != nil {
		return err
	}
	b := Bucket{Name: name, CreatedAt: now, StorageClass: "STANDARD"}
	s.buckets[name] = &bucketState{bucket: b, objects: make(map[string][]*versionEntry)}
	return s.appendMetaLocked(ctx, "bucket", bucketPayload{Bucket: b})
}

func (s *Store) DeleteBucket(ctx context.Context, name string) error {
	if err := s.checkWritable(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	bs, ok := s.buckets[name]
	if !ok {
		return ErrNoSuchBucket
	}
	if len(bs.keys) > 0 {
		return ErrBucketNotEmpty
	}
	for _, up := range s.uploads {
		if up.bucket == name {
			return ErrBucketNotEmpty
		}
	}
	if _, err := s.db.Exec(ctx, `DELETE FROM _buckets WHERE name=?`, name); err != nil {
		return err
	}
	delete(s.buckets, name)
	s.matDirty.Store(true)
	return s.appendMetaLocked(ctx, "bucket_delete", bucketDeletePayload{Name: name})
}

func (s *Store) ListBuckets(ctx context.Context) ([]Bucket, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Bucket, 0, len(s.buckets))
	for _, bs := range s.buckets {
		out = append(out, bs.bucket)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (s *Store) HeadBucket(ctx context.Context, name string) (Bucket, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	bs, ok := s.buckets[name]
	if !ok {
		return Bucket{}, ErrNoSuchBucket
	}
	return bs.bucket, nil
}

func (s *Store) SetBucketVersioning(ctx context.Context, name string, on bool) error {
	return s.updateBucketFlag(ctx, name, "versioning", on)
}

func (s *Store) SetBucketPublic(ctx context.Context, name string, public bool) error {
	return s.updateBucketFlag(ctx, name, "public", public)
}

func (s *Store) updateBucketFlag(ctx context.Context, name, col string, on bool) error {
	if err := s.checkWritable(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	bs, ok := s.buckets[name]
	if !ok {
		return ErrNoSuchBucket
	}
	v := int64(0)
	if on {
		v = 1
	}
	if _, err := s.db.Exec(ctx, `UPDATE _buckets SET `+col+`=? WHERE name=?`, v, name); err != nil {
		return err
	}
	if col == "versioning" {
		bs.bucket.Versioning = on
	} else {
		bs.bucket.Public = on
	}
	return s.appendMetaLocked(ctx, "bucket", bucketPayload{Bucket: bs.bucket})
}

// ---- objects ----

func (s *Store) PutObject(ctx context.Context, bucket, key string, r io.Reader, size int64, o PutOptions) (Object, error) {
	if err := s.checkWritable(); err != nil {
		return Object{}, err
	}
	if key == "" || len(key) > 1024 {
		return Object{}, fmt.Errorf("objectstore: invalid key")
	}
	s.inflight.RLock()
	defer s.inflight.RUnlock()
	s.mu.RLock()
	bs0, ok := s.buckets[bucket]
	if ok && size >= 0 {
		// Early quota rejection before reading the body (authoritative
		// check repeats under the write lock at publish).
		if err := s.checkQuotaLocked(bs0, key, size); err != nil {
			s.mu.RUnlock()
			return Object{}, err
		}
	}
	s.mu.RUnlock()
	if !ok {
		return Object{}, ErrNoSuchBucket
	}
	// Inline fast path: small objects are stored in the metadata log row,
	// no chunk file, no ingest workers.
	if s.opts.InlineBytes > 0 && (size < 0 || size <= int64(s.opts.InlineBytes)) {
		data, err := io.ReadAll(io.LimitReader(r, int64(s.opts.InlineBytes)+1))
		if err != nil {
			return Object{}, err
		}
		if int64(len(data)) <= int64(s.opts.InlineBytes) {
			if size >= 0 && int64(len(data)) != size {
				return Object{}, fmt.Errorf("objectstore: size mismatch: declared %d, read %d", size, len(data))
			}
			if o.ContentType == "" && len(data) > 0 {
				head := data
				if len(head) > 512 {
					head = head[:512]
				}
				o.ContentType = http.DetectContentType(head)
			}
			s.mu.Lock()
			bs := s.buckets[bucket]
			if bs == nil {
				s.mu.Unlock()
				return Object{}, ErrNoSuchBucket
			}
			if err := s.checkPreconditions(bs, key, o); err != nil {
				s.mu.Unlock()
				return Object{}, err
			}
			if err := s.checkQuotaLocked(bs, key, int64(len(data))); err != nil {
				s.mu.Unlock()
				return Object{}, err
			}
			obj, err := s.publishInlineLocked(ctx, bs, key, nil, nil, data, true, sha256Hex(data), int64(len(data)), o, false)
			s.mu.Unlock()
			if err != nil {
				return Object{}, err
			}
			s.emit(Event{Type: "object.created", Bucket: bucket, Key: key, VersionID: obj.VersionID, Size: obj.Size})
			return obj, nil
		}
		// Unknown size turned out large: stream the buffered prefix + rest.
		r = io.MultiReader(bytes.NewReader(data), r)
		size = -1
	}
	ing, err := s.ingest(ctx, r, size)
	if err != nil {
		return Object{}, err
	}
	if size >= 0 && ing.size != size {
		return Object{}, fmt.Errorf("objectstore: size mismatch: declared %d, read %d", size, ing.size)
	}
	if o.ContentType == "" && len(ing.head) > 0 {
		o.ContentType = http.DetectContentType(ing.head)
	}
	s.mu.Lock()
	bs := s.buckets[bucket]
	if bs == nil {
		s.mu.Unlock()
		return Object{}, ErrNoSuchBucket
	}
	if err := s.checkPreconditions(bs, key, o); err != nil {
		s.mu.Unlock()
		return Object{}, err
	}
	if err := s.checkQuotaLocked(bs, key, ing.size); err != nil {
		s.mu.Unlock()
		return Object{}, err
	}
	obj, err := s.publishLocked(ctx, bs, key, ing.chunks, ing.stored, ing.etag, ing.size, o, false)
	s.mu.Unlock()
	if err != nil {
		return Object{}, err
	}
	s.emit(Event{Type: "object.created", Bucket: bucket, Key: key, VersionID: obj.VersionID, Size: obj.Size})
	return obj, nil
}

// resolveLocked finds a version entry. Caller holds mu (read or write).
func (s *Store) resolveLocked(bucket, key, versionID string) (*bucketState, *versionEntry, error) {
	bs := s.buckets[bucket]
	if bs == nil {
		return nil, nil, ErrNoSuchBucket
	}
	if versionID != "" {
		for _, ve := range bs.objects[key] {
			if ve.obj.VersionID == versionID {
				return bs, ve, nil
			}
		}
		return bs, nil, ErrNoSuchKey
	}
	ve := bs.latest(key)
	if ve == nil || ve.obj.DeleteMarker {
		return bs, nil, ErrNoSuchKey
	}
	return bs, ve, nil
}

func (s *Store) HeadObject(ctx context.Context, bucket, key, versionID string) (Object, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ve, err := s.resolveLocked(bucket, key, versionID)
	if err != nil {
		return Object{}, err
	}
	return cloneObject(ve.obj), nil
}

// GetObject returns a streaming reader over [offset, offset+length),
// clamped to the object. length -1 reads to the end. The reader holds
// the store's inflight read lock until Close, so GC cannot reclaim its
// chunks mid-read.
func (s *Store) GetObject(ctx context.Context, bucket, key, versionID string, offset, length int64) (Object, io.ReadCloser, error) {
	s.inflight.RLock()
	s.mu.RLock()
	_, ve, err := s.resolveLocked(bucket, key, versionID)
	var obj Object
	var chunks []chunkRef
	var inlineData []byte
	isInline := false
	if err == nil {
		obj = cloneObject(ve.obj)
		chunks = ve.chunks
		isInline = ve.isInline
		if isInline {
			inlineData, err = s.inlinePlain(ve)
		}
	}
	s.mu.RUnlock()
	if err != nil {
		s.inflight.RUnlock()
		return Object{}, nil, err
	}
	if obj.DeleteMarker {
		s.inflight.RUnlock()
		return obj, nil, ErrNoSuchKey
	}
	if offset < 0 {
		offset = 0
	}
	if offset > obj.Size {
		offset = obj.Size
	}
	end := obj.Size
	if length >= 0 && offset+length < end {
		end = offset + length
	}
	if isInline {
		return obj, &inlineReader{store: s, data: inlineData[offset:end]}, nil
	}
	r := &objectReader{store: s, ctx: ctx, chunks: chunks, pos: offset, end: end}
	var acc int64
	for r.chunkIdx < len(r.chunks) && acc+r.chunks[r.chunkIdx].Size <= offset {
		acc += r.chunks[r.chunkIdx].Size
		r.chunkIdx++
	}
	r.chunkOff = offset - acc
	return obj, r, nil
}

// readParallel bounds the chunks GetObjectBytes loads at once.
const readParallel = 8

// GetObjectBytes returns a whole object. It is faster than reading GetObject's
// stream for objects of several chunks, which it loads and verifies in
// parallel into one buffer.
func (s *Store) GetObjectBytes(ctx context.Context, bucket, key, versionID string) (Object, []byte, error) {
	obj, rc, err := s.GetObject(ctx, bucket, key, versionID, 0, -1)
	if err != nil {
		return obj, nil, err
	}
	defer rc.Close() // holds off chunk collection until the chunks are read
	r, chunked := rc.(*objectReader)
	if chunked && len(r.chunks) == 1 && s.cache.budget <= 0 {
		// No cache keeps the chunk, so the caller can have it as read.
		data, err := s.readChunkCtx(ctx, r.chunks[0].Hash)
		if err == nil && int64(len(data)) != obj.Size {
			err = fmt.Errorf("objectstore: corrupt chunk %s (size mismatch)", r.chunks[0].Hash)
		}
		if err != nil {
			return obj, nil, err
		}
		return obj, data, nil
	}
	out := make([]byte, obj.Size)
	if !chunked || len(r.chunks) < 2 {
		_, err := io.ReadFull(rc, out)
		if err != nil {
			return obj, nil, err
		}
		return obj, out, nil
	}
	var (
		next   atomic.Int64
		failed atomic.Pointer[error]
		wg     sync.WaitGroup
	)
	offsets := make([]int64, len(r.chunks)+1)
	for i, c := range r.chunks {
		offsets[i+1] = offsets[i] + c.Size
	}
	if offsets[len(r.chunks)] != obj.Size {
		return obj, nil, fmt.Errorf("objectstore: %s/%s: chunks do not add up to the object", bucket, key)
	}
	load := func() {
		for failed.Load() == nil {
			i := int(next.Add(1)) - 1
			if i >= len(r.chunks) {
				return
			}
			data, err := s.readChunkCtx(ctx, r.chunks[i].Hash)
			if err == nil && int64(len(data)) != r.chunks[i].Size {
				err = fmt.Errorf("objectstore: corrupt chunk %s (size mismatch)", r.chunks[i].Hash)
			}
			if err != nil {
				failed.CompareAndSwap(nil, &err)
				return
			}
			copy(out[offsets[i]:offsets[i+1]], data)
		}
	}
	for range min(readParallel, len(r.chunks)) - 1 {
		wg.Add(1)
		go func() { defer wg.Done(); load() }()
	}
	load()
	wg.Wait()
	if err := failed.Load(); err != nil {
		return obj, nil, *err
	}
	return obj, out, nil
}

type objectReader struct {
	store    *Store
	ctx      context.Context
	chunks   []chunkRef
	chunkIdx int
	chunkOff int64
	pos, end int64
	cur      []byte
	closed   bool
}

func (r *objectReader) Read(p []byte) (int, error) {
	if r.pos >= r.end {
		return 0, io.EOF
	}
	for r.cur == nil {
		if r.chunkIdx >= len(r.chunks) {
			return 0, io.EOF
		}
		data, err := r.store.readChunkCtx(r.ctx, r.chunks[r.chunkIdx].Hash)
		if err != nil {
			return 0, err
		}
		r.cur = data
	}
	avail := int64(len(r.cur)) - r.chunkOff
	if want := r.end - r.pos; want < avail {
		avail = want
	}
	if int64(len(p)) < avail {
		avail = int64(len(p))
	}
	n := copy(p, r.cur[r.chunkOff:r.chunkOff+avail])
	r.chunkOff += int64(n)
	r.pos += int64(n)
	if r.chunkOff >= int64(len(r.cur)) {
		r.cur = nil
		r.chunkIdx++
		r.chunkOff = 0
	}
	return n, nil
}

func (r *objectReader) Close() error {
	if !r.closed {
		r.closed = true
		r.store.inflight.RUnlock()
	}
	return nil
}

type inlineReader struct {
	store  *Store
	data   []byte
	off    int
	closed bool
}

func (r *inlineReader) Read(p []byte) (int, error) {
	if r.off >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.off:])
	r.off += n
	return n, nil
}

func (r *inlineReader) Close() error {
	if !r.closed {
		r.closed = true
		r.store.inflight.RUnlock()
	}
	return nil
}

func (s *Store) DeleteObject(ctx context.Context, bucket, key, versionID string) error {
	return s.deleteObject(ctx, bucket, key, versionID, false)
}

// DeleteObjectBypass also removes a version under governance retention. The
// caller decides who may do that. Compliance retention and holds still apply.
func (s *Store) DeleteObjectBypass(ctx context.Context, bucket, key, versionID string) error {
	return s.deleteObject(ctx, bucket, key, versionID, true)
}

func (s *Store) deleteObject(ctx context.Context, bucket, key, versionID string, bypass bool) error {
	if err := s.checkWritable(); err != nil {
		return err
	}
	s.inflight.RLock()
	defer s.inflight.RUnlock()
	s.mu.Lock()
	bs := s.buckets[bucket]
	if bs == nil {
		s.mu.Unlock()
		return ErrNoSuchBucket
	}
	var ev *Event
	now := time.Now().UTC()
	if versionID != "" {
		vs := bs.objects[key]
		idx := -1
		for i, ve := range vs {
			if ve.obj.VersionID == versionID {
				idx = i
				break
			}
		}
		if idx < 0 {
			s.mu.Unlock()
			return ErrNoSuchKey
		}
		ve := vs[idx]
		if err := s.destroyable(bucket, key, versionID, bypass); err != nil {
			s.mu.Unlock()
			return err
		}
		vid, seq := s.newVersionID()
		logObj := Object{Bucket: bucket, Key: key, VersionID: vid, CreatedAt: now, ModifiedAt: now}
		payload := objectPayload{Obj: logObj, Kind: "retract", Target: versionID, Seq: seq}
		if err := s.appendLog(ctx, logObj, nil, "", "retract", versionID, seq); err != nil {
			s.mu.Unlock()
			return err
		}
		s.applyObjectRow(payload)
		if err := s.appendMetaLocked(ctx, "object", payload); err != nil {
			s.mu.Unlock()
			return err
		}
		ev = &Event{Type: "object.removed", Bucket: bucket, Key: key, VersionID: versionID, Size: ve.obj.Size}
	} else if bs.bucket.Versioning {
		latest := bs.latest(key)
		if latest != nil && latest.obj.DeleteMarker {
			s.mu.Unlock()
			return nil // already deleted; idempotent
		}
		obj, err := s.publishLocked(ctx, bs, key, nil, nil, "", 0, PutOptions{}, true)
		if err != nil {
			s.mu.Unlock()
			return err
		}
		ev = &Event{Type: "object.removed", Bucket: bucket, Key: key, VersionID: obj.VersionID}
	} else {
		vs := bs.objects[key]
		if len(vs) == 0 {
			s.mu.Unlock()
			return nil // idempotent
		}
		if err := s.allDestroyable(bs, key, bypass); err != nil {
			s.mu.Unlock()
			return err
		}
		vid, seq := s.newVersionID()
		logObj := Object{Bucket: bucket, Key: key, VersionID: vid, CreatedAt: now, ModifiedAt: now}
		payload := objectPayload{Obj: logObj, Kind: "clear", Seq: seq}
		if err := s.appendLog(ctx, logObj, nil, "", "clear", "", seq); err != nil {
			s.mu.Unlock()
			return err
		}
		var total int64
		for _, ve := range vs {
			total += ve.obj.Size
		}
		latestID := vs[len(vs)-1].obj.VersionID
		s.applyObjectRow(payload)
		if err := s.appendMetaLocked(ctx, "object", payload); err != nil {
			s.mu.Unlock()
			return err
		}
		ev = &Event{Type: "object.removed", Bucket: bucket, Key: key, VersionID: latestID, Size: total}
	}
	s.matDirty.Store(true)
	s.mu.Unlock()
	if ev != nil {
		s.emit(*ev)
	}
	return nil
}

func (s *Store) ListObjects(ctx context.Context, bucket string, o ListOptions) (ListResult, error) {
	maxKeys := o.MaxKeys
	if maxKeys <= 0 {
		maxKeys = 1000
	}
	startAfter := o.StartAfter
	if o.ContinuationToken != "" {
		if raw, err := base64.RawURLEncoding.DecodeString(o.ContinuationToken); err == nil {
			startAfter = string(raw)
		} else {
			startAfter = o.ContinuationToken
		}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	bs := s.buckets[bucket]
	if bs == nil {
		return ListResult{}, ErrNoSuchBucket
	}
	// Start at the first key > startAfter and >= prefix.
	start := sort.SearchStrings(bs.keys, o.Prefix)
	if startAfter != "" {
		if i := sort.Search(len(bs.keys), func(i int) bool { return bs.keys[i] > startAfter }); i > start {
			start = i
		}
	}
	result := ListResult{Objects: make([]Object, 0, min(maxKeys, len(bs.keys)))}
	seenPrefix := make(map[string]bool)
	count := 0
	lastScanned := ""
	for i := start; i < len(bs.keys); i++ {
		key := bs.keys[i]
		if o.Prefix != "" && !strings.HasPrefix(key, o.Prefix) {
			break
		}
		latest := bs.latest(key)
		if latest == nil || latest.obj.DeleteMarker {
			lastScanned = key
			continue
		}
		if o.Delimiter != "" {
			rest := key[len(o.Prefix):]
			if j := strings.Index(rest, o.Delimiter); j >= 0 {
				cp := o.Prefix + rest[:j+len(o.Delimiter)]
				if !seenPrefix[cp] {
					if count >= maxKeys {
						result.IsTruncated = true
						break
					}
					seenPrefix[cp] = true
					result.CommonPrefixes = append(result.CommonPrefixes, cp)
					count++
				}
				lastScanned = key
				continue
			}
		}
		if count >= maxKeys {
			result.IsTruncated = true
			break
		}
		result.Objects = append(result.Objects, cloneObject(latest.obj))
		count++
		lastScanned = key
	}
	if result.IsTruncated {
		result.NextContinuationToken = base64.RawURLEncoding.EncodeToString([]byte(lastScanned))
	}
	return result, nil
}

func (s *Store) ListVersions(ctx context.Context, bucket, prefix string) ([]Object, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	bs := s.buckets[bucket]
	if bs == nil {
		return nil, ErrNoSuchBucket
	}
	var out []Object
	start := sort.SearchStrings(bs.keys, prefix)
	for i := start; i < len(bs.keys); i++ {
		key := bs.keys[i]
		if prefix != "" && !strings.HasPrefix(key, prefix) {
			break
		}
		vs := bs.objects[key]
		for j := len(vs) - 1; j >= 0; j-- {
			out = append(out, cloneObject(vs[j].obj))
		}
	}
	return out, nil
}

// CopyObject shares chunks with the source: zero bytes are copied, only
// refcounts increase. Metadata/tags/content-type come from o when set,
// otherwise they are inherited from the source.
func (s *Store) CopyObject(ctx context.Context, srcBucket, srcKey, dstBucket, dstKey string, o PutOptions) (Object, error) {
	if err := s.checkWritable(); err != nil {
		return Object{}, err
	}
	if dstKey == "" || len(dstKey) > 1024 {
		return Object{}, fmt.Errorf("objectstore: invalid key")
	}
	s.inflight.RLock()
	defer s.inflight.RUnlock()
	s.mu.Lock()
	_, src, err := s.resolveLocked(srcBucket, srcKey, "")
	if err != nil {
		s.mu.Unlock()
		return Object{}, err
	}
	dst := s.buckets[dstBucket]
	if dst == nil {
		s.mu.Unlock()
		return Object{}, ErrNoSuchBucket
	}
	if err := s.checkPreconditions(dst, dstKey, o); err != nil {
		s.mu.Unlock()
		return Object{}, err
	}
	if err := s.checkQuotaLocked(dst, dstKey, src.obj.Size); err != nil {
		s.mu.Unlock()
		return Object{}, err
	}
	if o.ContentType == "" {
		o.ContentType = src.obj.ContentType
	}
	if o.StorageClass == "" {
		o.StorageClass = src.obj.StorageClass
	}
	if o.Metadata == nil {
		o.Metadata = src.obj.Metadata
	}
	if o.Tags == nil {
		o.Tags = src.obj.Tags
	}
	var obj Object
	if src.isInline {
		// Re-encode through publish so this store's encryption setting applies.
		plain, perr := s.inlinePlain(src)
		if perr != nil {
			s.mu.Unlock()
			return Object{}, perr
		}
		obj, err = s.publishInlineLocked(ctx, dst, dstKey, nil, nil, plain, true, src.obj.ETag, src.obj.Size, o, false)
	} else {
		obj, err = s.publishLocked(ctx, dst, dstKey, src.chunks, nil, src.obj.ETag, src.obj.Size, o, false)
	}
	s.mu.Unlock()
	if err != nil {
		return Object{}, err
	}
	s.emit(Event{Type: "object.created", Bucket: dstBucket, Key: dstKey, VersionID: obj.VersionID, Size: obj.Size})
	return obj, nil
}

func (s *Store) SetObjectTags(ctx context.Context, bucket, key string, tags map[string]string) error {
	if err := s.checkWritable(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	bs, ve, err := s.resolveLocked(bucket, key, "")
	if err != nil {
		return err
	}
	_ = bs
	now := time.Now().UTC()
	vid, seq := s.newVersionID()
	logObj := Object{Bucket: bucket, Key: key, VersionID: vid, CreatedAt: now, ModifiedAt: now, Tags: copyMap(tags)}
	payload := objectPayload{Obj: logObj, Kind: "tags", Target: ve.obj.VersionID, Seq: seq}
	if err := s.appendLog(ctx, logObj, nil, "", "tags", ve.obj.VersionID, seq); err != nil {
		return err
	}
	s.applyObjectRow(payload)
	return s.appendMetaLocked(ctx, "object", payload)
}

// ---- multipart ----

func (s *Store) CreateMultipart(ctx context.Context, bucket, key string, o PutOptions) (string, error) {
	if err := s.checkWritable(); err != nil {
		return "", err
	}
	if key == "" || len(key) > 1024 {
		return "", fmt.Errorf("objectstore: invalid key")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.buckets[bucket] == nil {
		return "", ErrNoSuchBucket
	}
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	id := hex.EncodeToString(b[:])
	now := time.Now().UTC()
	optsJSON, _ := json.Marshal(o)
	if _, err := s.db.Exec(ctx, `INSERT INTO _uploads (id, bucket, obj_key, created_at, opts) VALUES (?,?,?,?,?)`,
		id, bucket, key, formatTime(now), string(optsJSON)); err != nil {
		return "", err
	}
	s.uploads[id] = &uploadState{bucket: bucket, key: key, opts: o, created: now, parts: make(map[int]*partState)}
	if err := s.appendMetaLocked(ctx, "upload", uploadPayload{ID: id, Bucket: bucket, Key: key, Created: now, Opts: o}); err != nil {
		return "", err
	}
	return id, nil
}

func (s *Store) UploadPart(ctx context.Context, uploadID string, number int, r io.Reader, size int64) (Part, error) {
	if err := s.checkWritable(); err != nil {
		return Part{}, err
	}
	if number < 1 || number > 10000 {
		return Part{}, fmt.Errorf("objectstore: invalid part number %d", number)
	}
	s.inflight.RLock()
	defer s.inflight.RUnlock()
	s.mu.RLock()
	_, ok := s.uploads[uploadID]
	s.mu.RUnlock()
	if !ok {
		return Part{}, ErrNoSuchUpload
	}
	ing, err := s.ingest(ctx, r, size)
	if err != nil {
		return Part{}, err
	}
	if size >= 0 && ing.size != size {
		return Part{}, fmt.Errorf("objectstore: size mismatch: declared %d, read %d", size, ing.size)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	up := s.uploads[uploadID]
	if up == nil {
		return Part{}, ErrNoSuchUpload
	}
	if err := s.persistNewChunks(ctx, ing.chunks, ing.stored); err != nil {
		return Part{}, err
	}
	chunksJSON, _ := json.Marshal(ing.chunks)
	if _, err := s.db.Exec(ctx, `INSERT INTO _upload_parts (upload_id, number, etag, size, chunks) VALUES (?,?,?,?,?) ON CONFLICT(upload_id, number) DO UPDATE SET etag=excluded.etag, size=excluded.size, chunks=excluded.chunks`,
		uploadID, int64(number), ing.etag, ing.size, string(chunksJSON)); err != nil {
		return Part{}, err
	}
	s.applyUploadPartLocked(up, number, ing.etag, ing.size, ing.chunks)
	// applyUploadPartLocked incrRefs without stored sizes; persistNewChunks
	// already registered stored sizes for new chunks.
	if err := s.appendMetaLocked(ctx, "upload_part", uploadPartPayload{
		UploadID: uploadID, Number: number, ETag: ing.etag, Size: ing.size, Chunks: ing.chunks,
	}); err != nil {
		return Part{}, err
	}
	return Part{Number: number, ETag: ing.etag, Size: ing.size}, nil
}

func (s *Store) ListParts(ctx context.Context, uploadID string) ([]Part, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	up := s.uploads[uploadID]
	if up == nil {
		return nil, ErrNoSuchUpload
	}
	out := make([]Part, 0, len(up.parts))
	for n, p := range up.parts {
		out = append(out, Part{Number: n, ETag: p.etag, Size: p.size})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Number < out[j].Number })
	return out, nil
}

func (s *Store) CompleteMultipart(ctx context.Context, uploadID string, parts []Part) (Object, error) {
	if err := s.checkWritable(); err != nil {
		return Object{}, err
	}
	if len(parts) == 0 {
		return Object{}, fmt.Errorf("objectstore: no parts")
	}
	s.inflight.RLock()
	defer s.inflight.RUnlock()
	s.mu.Lock()
	up := s.uploads[uploadID]
	if up == nil {
		s.mu.Unlock()
		return Object{}, ErrNoSuchUpload
	}
	bs := s.buckets[up.bucket]
	if bs == nil {
		s.mu.Unlock()
		return Object{}, ErrNoSuchBucket
	}
	if err := s.checkPreconditions(bs, up.key, up.opts); err != nil {
		s.mu.Unlock()
		return Object{}, err
	}
	sorted := append([]Part(nil), parts...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Number < sorted[j].Number })
	var allChunks []chunkRef
	selected := make(map[int]bool)
	for _, p := range sorted {
		pd := up.parts[p.Number]
		if pd == nil {
			s.mu.Unlock()
			return Object{}, fmt.Errorf("objectstore: part %d not uploaded", p.Number)
		}
		if p.ETag != "" && strings.Trim(p.ETag, `"`) != pd.etag {
			s.mu.Unlock()
			return Object{}, fmt.Errorf("objectstore: part %d etag mismatch", p.Number)
		}
		selected[p.Number] = true
		allChunks = append(allChunks, pd.chunks...)
	}
	bucket, key, o := up.bucket, up.key, up.opts
	// Whole-object ETag = SHA-256 of concatenated content (streamed).
	etag, size, err := s.hashChunks(ctx, allChunks)
	if err != nil {
		s.mu.Unlock()
		return Object{}, err
	}
	if err := s.checkQuotaLocked(bs, key, size); err != nil {
		s.mu.Unlock()
		return Object{}, err
	}
	// Publish first (refs increment), then release part refs and the
	// upload: net effect transfers selected refs, drops unselected.
	// Small completed objects convert to inline storage.
	var obj Object
	if s.opts.InlineBytes > 0 && size <= int64(s.opts.InlineBytes) {
		var data []byte
		for _, c := range allChunks {
			chunk, rerr := s.readChunkCtx(ctx, c.Hash)
			if rerr != nil {
				s.mu.Unlock()
				return Object{}, rerr
			}
			data = append(data, chunk...)
		}
		obj, err = s.publishInlineLocked(ctx, bs, key, nil, nil, data, true, etag, size, o, false)
	} else {
		obj, err = s.publishLocked(ctx, bs, key, allChunks, nil, etag, size, o, false)
	}
	if err != nil {
		s.mu.Unlock()
		return Object{}, err
	}
	if err := s.deleteUploadLocked(ctx, uploadID); err != nil {
		s.mu.Unlock()
		return Object{}, err
	}
	s.mu.Unlock()
	s.emit(Event{Type: "object.created", Bucket: bucket, Key: key, VersionID: obj.VersionID, Size: obj.Size})
	return obj, nil
}

// deleteUploadLocked removes an upload, releases part chunk refs, and
// records the metadata change. Caller holds mu.Lock.
func (s *Store) deleteUploadLocked(ctx context.Context, uploadID string) error {
	up := s.uploads[uploadID]
	if up == nil {
		return ErrNoSuchUpload
	}
	if _, err := s.db.Exec(ctx, `DELETE FROM _upload_parts WHERE upload_id=?`, uploadID); err != nil {
		return err
	}
	if _, err := s.db.Exec(ctx, `DELETE FROM _uploads WHERE id=?`, uploadID); err != nil {
		return err
	}
	for _, pd := range up.parts {
		s.decrRefs(pd.chunks)
	}
	delete(s.uploads, uploadID)
	return s.appendMetaLocked(ctx, "upload_delete", uploadDeletePayload{ID: uploadID})
}

func (s *Store) AbortMultipart(ctx context.Context, uploadID string) error {
	if err := s.checkWritable(); err != nil {
		return err
	}
	s.inflight.RLock()
	defer s.inflight.RUnlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deleteUploadLocked(ctx, uploadID)
}

// ---- metadata SQL, lifecycle, GC, scrub, stats ----

// QueryMetadata runs SQL over the `objects` table (latest, non-marker
// versions): bucket, key, version_id, etag, size, content_type,
// storage_class, created_at, modified_at (RFC3339 text), metadata and
// tags (JSON text). The table is materialized from the in-memory index
// whenever it has changed since the last call. Example:
//
//	SELECT key, size FROM objects WHERE bucket=? AND json_extract(metadata,'$.course')=?
func (s *Store) QueryMetadata(ctx context.Context, sql string, args ...any) (cols []string, rows [][]any, err error) {
	s.matMu.Lock()
	defer s.matMu.Unlock()
	if s.matDirty.Load() || !s.matBuilt {
		if err := s.materializeObjects(ctx); err != nil {
			return nil, nil, err
		}
	}
	r, err := s.db.Query(ctx, sql, args...)
	if err != nil {
		return nil, nil, err
	}
	cols = r.Columns
	for {
		row, ok := r.Next()
		if !ok {
			break
		}
		cp := make([]any, len(row))
		copy(cp, row)
		rows = append(rows, cp)
	}
	return cols, rows, nil
}

func (s *Store) materializeObjects(ctx context.Context) error {
	s.mu.RLock()
	var objs []Object
	for _, bs := range s.buckets {
		for _, key := range bs.keys {
			if latest := bs.latest(key); latest != nil && !latest.obj.DeleteMarker {
				objs = append(objs, cloneObject(latest.obj))
			}
		}
	}
	s.mu.RUnlock()
	sort.Slice(objs, func(i, j int) bool {
		if objs[i].Bucket != objs[j].Bucket {
			return objs[i].Bucket < objs[j].Bucket
		}
		return objs[i].Key < objs[j].Key
	})
	if s.matBuilt {
		if _, err := s.db.Exec(ctx, `DROP TABLE objects`); err != nil {
			return err
		}
		s.matBuilt = false
	}
	if _, err := s.db.Exec(ctx, `CREATE TABLE objects (bucket TEXT, "key" TEXT, version_id TEXT, etag TEXT, size INTEGER, content_type TEXT, storage_class TEXT, created_at TEXT, modified_at TEXT, metadata TEXT, tags TEXT)`); err != nil {
		return err
	}
	s.matBuilt = true
	const batch = 200
	for start := 0; start < len(objs); start += batch {
		end := start + batch
		if end > len(objs) {
			end = len(objs)
		}
		var sb strings.Builder
		sb.WriteString(`INSERT INTO objects VALUES `)
		args := make([]any, 0, (end-start)*11)
		for i, o := range objs[start:end] {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString(`(?,?,?,?,?,?,?,?,?,?,?)`)
			args = append(args, o.Bucket, o.Key, o.VersionID, o.ETag, o.Size, o.ContentType, o.StorageClass,
				formatTime(o.CreatedAt), formatTime(o.ModifiedAt), marshalMap(o.Metadata), marshalMap(o.Tags))
		}
		if _, err := s.db.Exec(ctx, sb.String(), args...); err != nil {
			return err
		}
	}
	s.matDirty.Store(false)
	return nil
}

// RunLifecycle permanently expires object versions older than expireAfter
// (when > 0) and aborts multipart uploads older than abortMultipartAfter
// (when > 0). Returns counts of expired versions and aborted uploads.
func (s *Store) RunLifecycle(ctx context.Context, bucket string, expireAfter, abortMultipartAfter time.Duration) (expired, aborted int, err error) {
	return s.RunLifecyclePrefix(ctx, bucket, "", expireAfter, abortMultipartAfter)
}

// RunLifecyclePrefix is RunLifecycle scoped to keys with the given prefix
// ("" = whole bucket): only matching versions expire and only matching
// multipart uploads abort.
func (s *Store) RunLifecyclePrefix(ctx context.Context, bucket, prefix string, expireAfter, abortMultipartAfter time.Duration) (expired, aborted int, err error) {
	if err := s.checkWritable(); err != nil {
		return 0, 0, err
	}
	s.inflight.RLock()
	defer s.inflight.RUnlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	bs := s.buckets[bucket]
	if bs == nil {
		return 0, 0, ErrNoSuchBucket
	}
	now := time.Now().UTC()
	if expireAfter > 0 {
		cutoff := now.Add(-expireAfter)
		type victim struct {
			key string
			ve  *versionEntry
		}
		var victims []victim
		for _, key := range bs.keys {
			if prefix != "" && !strings.HasPrefix(key, prefix) {
				continue
			}
			for _, ve := range bs.objects[key] {
				if !ve.obj.DeleteMarker && ve.obj.ModifiedAt.Before(cutoff) &&
					s.destroyable(bucket, key, ve.obj.VersionID, false) == nil {
					victims = append(victims, victim{key, ve})
				}
			}
		}
		// Append retract rows + meta changes in batches.
		const batch = 200
		for start := 0; start < len(victims); start += batch {
			end := start + batch
			if end > len(victims) {
				end = len(victims)
			}
			var sb strings.Builder
			sb.WriteString(`INSERT INTO _objects (bucket, obj_key, version_id, etag, size, content_type, storage_class, created_at, modified_at, metadata, tags, delete_marker, seq, chunks, kind, target) VALUES `)
			args := make([]any, 0, (end-start)*16)
			payloads := make([]objectPayload, 0, end-start)
			for i, v := range victims[start:end] {
				if i > 0 {
					sb.WriteByte(',')
				}
				vid, seq := s.newVersionID()
				sb.WriteString(`(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
				args = append(args, bucket, v.key, vid, "", int64(0), "", "",
					formatTime(now), formatTime(now), "{}", "{}", int64(0), seq, "[]", "retract", v.ve.obj.VersionID)
				payloads = append(payloads, objectPayload{
					Obj:  Object{Bucket: bucket, Key: v.key, VersionID: vid, CreatedAt: now, ModifiedAt: now},
					Kind: "retract", Target: v.ve.obj.VersionID, Seq: seq,
				})
			}
			if _, err := s.db.Exec(ctx, sb.String(), args...); err != nil {
				return expired, aborted, err
			}
			for _, payload := range payloads {
				s.applyObjectRow(payload)
				if err := s.appendMetaLocked(ctx, "object", payload); err != nil {
					return expired, aborted, err
				}
				expired++
			}
		}
	}
	if abortMultipartAfter > 0 {
		cutoff := now.Add(-abortMultipartAfter)
		var abortIDs []string
		for id, up := range s.uploads {
			if up.bucket == bucket && up.created.Before(cutoff) &&
				(prefix == "" || strings.HasPrefix(up.key, prefix)) {
				abortIDs = append(abortIDs, id)
			}
		}
		for _, id := range abortIDs {
			if err := s.deleteUploadLocked(ctx, id); err != nil {
				return expired, aborted, err
			}
			aborted++
		}
	}
	return expired, aborted, nil
}

// appendMetaGC records a chunks_delete change (GC holds inflight.Lock,
// not mu, during byte deletion).
func (s *Store) appendMetaGC(ctx context.Context, dead []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appendMetaLocked(ctx, "chunks_delete", chunksDeletePayload{Hashes: dead})
}

// GC removes chunks with refcount 0 (rows + files/shards), plus, in
// local mode, orphan chunk files with no metadata row (e.g. from failed
// preconditions). In cluster mode dead chunks are deleted from the chunk
// nodes; if a node is unreachable GC returns an error and the chunk stays
// known (refcount 0) so a later GC retries the shard deletion.
func (s *Store) GC(ctx context.Context) (reclaimedChunks int, reclaimedBytes int64, err error) {
	if err := s.checkWritable(); err != nil {
		return 0, 0, err
	}
	s.inflight.Lock()
	defer s.inflight.Unlock()
	s.mu.Lock()
	var dead []string
	for hash, ci := range s.chunks {
		if ci.refcount <= 0 {
			dead = append(dead, hash)
			reclaimedBytes += ci.stored
		}
	}
	deadInfo := make(map[string]*chunkInfo, len(dead))
	for _, hash := range dead {
		deadInfo[hash] = s.chunks[hash]
		delete(s.chunks, hash)
	}
	known := make(map[string]bool, len(s.chunks))
	for hash := range s.chunks {
		known[hash] = true
	}
	s.mu.Unlock()

	if len(dead) > 0 {
		const batch = 200
		for start := 0; start < len(dead); start += batch {
			end := start + batch
			if end > len(dead) {
				end = len(dead)
			}
			ph := make([]string, end-start)
			args := make([]any, 0, end-start)
			for i, h := range dead[start:end] {
				ph[i] = "?"
				args = append(args, h)
			}
			if _, err := s.db.Exec(ctx, `DELETE FROM _chunks WHERE hash IN (`+strings.Join(ph, ",")+`)`, args...); err != nil {
				return reclaimedChunks, reclaimedBytes, err
			}
		}
		if s.clusterBackend() != nil {
			if err := s.deleteClusterChunks(ctx, dead); err != nil {
				// Keep the chunks known so the next GC retries shard
				// deletion instead of leaking shards on down nodes.
				s.mu.Lock()
				for hash, ci := range deadInfo {
					if _, ok := s.chunks[hash]; !ok {
						s.chunks[hash] = ci
					}
				}
				s.mu.Unlock()
				return reclaimedChunks, reclaimedBytes, err
			}
			reclaimedChunks += len(dead)
			if err := s.appendMetaGC(ctx, dead); err != nil {
				return reclaimedChunks, reclaimedBytes, err
			}
			return reclaimedChunks, reclaimedBytes, nil
		}
		for _, hash := range dead {
			_ = os.Remove(s.chunkPath(hash))
			reclaimedChunks++
		}
		if err := s.appendMetaGC(ctx, dead); err != nil {
			return reclaimedChunks, reclaimedBytes, err
		}
	}
	if s.clusterBackend() != nil {
		return reclaimedChunks, reclaimedBytes, nil // no local orphan scan
	}
	entries, _ := os.ReadDir(s.chunkDir)
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		sub := filepath.Join(s.chunkDir, e.Name())
		files, _ := os.ReadDir(sub)
		for _, f := range files {
			if f.IsDir() {
				continue
			}
			name := f.Name()
			if strings.HasPrefix(name, ".tmp-") {
				_ = os.Remove(filepath.Join(sub, name))
				continue
			}
			if len(name) == 64 && !known[name] {
				if fi, err := f.Info(); err == nil {
					reclaimedBytes += fi.Size()
				}
				_ = os.Remove(filepath.Join(sub, name))
				reclaimedChunks++
			}
		}
	}
	return reclaimedChunks, reclaimedBytes, nil
}

// Scrub verifies every referenced chunk: present (local file or cluster
// fetch, bypassing the chunk cache), decodes, and its plaintext SHA-256
// matches its content address. In cluster mode a single corrupt shard is
// reconstructed from redundancy, so Scrub reports the chunk good; use
// RepairChunks to rewrite bad shards.
func (s *Store) Scrub(ctx context.Context) (checked, corrupt int, err error) {
	s.inflight.RLock()
	defer s.inflight.RUnlock()
	s.mu.RLock()
	hashes := make([]string, 0, len(s.chunks))
	for hash, ci := range s.chunks {
		if ci.refcount > 0 {
			hashes = append(hashes, hash)
		}
	}
	var inlineChecked, inlineCorrupt int
	for _, bs := range s.buckets {
		for _, vs := range bs.objects {
			for _, ve := range vs {
				if ve.isInline && !ve.obj.DeleteMarker {
					inlineChecked++
					plain, err := s.inlinePlain(ve)
					if err != nil || sha256Hex(plain) != ve.obj.ETag {
						inlineCorrupt++
					}
				}
			}
		}
	}
	s.mu.RUnlock()

	jobs := make(chan string, 64)
	var checkedN, corruptN atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for h := range jobs {
				checkedN.Add(1)
				image, err := s.readChunkImage(ctx, h)
				if err != nil {
					corruptN.Add(1)
					continue
				}
				data, err := s.decodeChunk(image)
				if err != nil || sha256Hex(data) != h {
					corruptN.Add(1)
				}
			}
		}()
	}
	for _, h := range hashes {
		select {
		case <-ctx.Done():
			close(jobs)
			wg.Wait()
			return int(checkedN.Load()) + inlineChecked, int(corruptN.Load()) + inlineCorrupt, ctx.Err()
		case jobs <- h:
		}
	}
	close(jobs)
	wg.Wait()
	return int(checkedN.Load()) + inlineChecked, int(corruptN.Load()) + inlineCorrupt, nil
}

func sha256Hex(data []byte) string {
	sum := sha256Sum(data)
	return hex.EncodeToString(sum[:])
}

func (s *Store) Stats(ctx context.Context) (Stats, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := Stats{Buckets: int64(len(s.buckets))}
	for _, bs := range s.buckets {
		for _, vs := range bs.objects {
			st.Versions += int64(len(vs))
			for _, ve := range vs {
				if !ve.obj.DeleteMarker {
					st.LogicalBytes += ve.obj.Size
					if ve.isInline {
						st.StoredBytes += ve.obj.Size
					}
				}
			}
			if latest := vs[len(vs)-1]; !latest.obj.DeleteMarker {
				st.Objects++
			}
		}
	}
	for _, ci := range s.chunks {
		if ci.refcount > 0 {
			st.Chunks++
			stored := ci.stored
			if stored == 0 && s.clusterBackend() != nil {
				// Shard bytes not tracked (e.g. chunk predates cluster
				// mode): approximate as imageBytes*(k+m)/k.
				stored = s.clusterStoredBytes(ci.size + chunkHeaderLen)
			}
			st.StoredBytes += stored
		}
	}
	return st, nil
}
