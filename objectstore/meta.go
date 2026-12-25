package objectstore

// Metadata HA (contract v4 §A): log shipping, index snapshots.
//
// Every metadata mutation appends one row to _meta_log with a contiguous
// meta seq (separate from the object-log seq used for version ordering).
// A leader exports changes with ExportMetaChanges; a follower
// (Options.ReadOnly) applies them with ApplyMetaChanges and serves reads
// from its own index. Apply is idempotent (already-applied seqs are
// skipped) and a missing seq is a loud ErrMetaGap, never a silent skip.
//
// Chunk bytes are NOT shipped: the follower must share the leader's chunk
// backend (same cluster nodes) or hold only inline objects. Rebalance
// changes carry the new node set, so a follower switches backends with
// the leader (its ClusterToken comes from its own Options).
//
// Stores created before meta logging are backfilled on first Open: the
// current state is synthesized into contiguous changes starting at seq 1,
// so ExportMetaChanges(ctx, 0, ...) always reconstructs a fresh follower.
//
// SaveIndexSnapshot persists the in-memory index (gob + SHA-256, atomic
// rename) bound to this store's identity. Open auto-loads it and replays
// only the meta-log tail after the snapshot seq; a corrupt, stale or
// foreign snapshot falls back to full replay.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/gob"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/chunkcluster"
)

// MetaChange is one metadata mutation, JSON-serializable for transport.
type MetaChange struct {
	Seq     int64
	Kind    string
	Payload []byte // JSON
}

// MetaSeq returns the last metadata change seq allocated (leader) or
// applied (follower). 0 means no changes yet.
func (s *Store) MetaSeq() int64 { return s.metaSeq.Load() }

// ReplayedOnOpen reports how many meta changes were replayed from the
// log tail at Open after loading an index snapshot (0 when no snapshot
// was used). Diagnostic for snapshot effectiveness.
func (s *Store) ReplayedOnOpen() int { return s.replayed }

// ---- payloads ----

type bucketPayload struct{ Bucket Bucket }
type bucketDeletePayload struct{ Name string }
type objectPayload struct {
	Obj       Object
	Chunks    []chunkRef
	InlineRaw string
	Kind      string // put | put_replace | marker | retract | clear | tags
	Target    string
	Seq       int64 // object-log seq
}
type chunkDTO struct {
	Hash   string
	Size   int64
	Stored int64
}
type chunksPayload struct{ Chunks []chunkDTO }
type chunksDeletePayload struct{ Hashes []string }
type configPayload struct {
	NS, Key string
	Val     []byte
}
type configDeletePayload struct{ NS, Key string }
type quotaPayload struct {
	Bucket     string
	MaxBytes   int64
	MaxObjects int64
}
type uploadPayload struct {
	ID      string
	Bucket  string
	Key     string
	Created time.Time
	Opts    PutOptions
}
type uploadPartPayload struct {
	UploadID string
	Number   int
	ETag     string
	Size     int64
	Chunks   []chunkRef
}
type uploadDeletePayload struct{ ID string }
type rebalancePayload struct{ Nodes []string } // empty = local disk

func marshalPayload(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

// appendMetaLocked appends one change. Caller holds mu.Lock (so change
// order matches index mutation order). A failed append leaves a seq gap
// that followers report as ErrMetaGap rather than silently diverging.
func (s *Store) appendMetaLocked(ctx context.Context, kind string, payload any) error {
	raw := marshalPayload(payload)
	seq := s.metaSeq.Add(1)
	_, err := s.db.Exec(ctx, `INSERT INTO _meta_log (seq, kind, payload) VALUES (?,?,?)`, seq, kind, string(raw))
	return err
}

// ExportMetaChanges returns changes with seq > sinceSeq, in order.
// limit <= 0 means no limit.
func (s *Store) ExportMetaChanges(ctx context.Context, sinceSeq int64, limit int) ([]MetaChange, error) {
	q := `SELECT seq, kind, payload FROM _meta_log WHERE seq > ? ORDER BY seq`
	args := []any{sinceSeq}
	if limit > 0 {
		q += ` LIMIT ?`
		args = append(args, int64(limit))
	}
	rows, err := s.db.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	var out []MetaChange
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		out = append(out, MetaChange{Seq: asInt(row[0]), Kind: asString(row[1]), Payload: []byte(asString(row[2]))})
	}
	return out, nil
}

// ApplyMetaChanges applies leader changes to this store (follower path;
// works when Options.ReadOnly is set). Already-applied seqs are skipped,
// so re-applying the same batch is a no-op. A gap in seq returns
// ErrMetaGap before applying anything from the batch. Returns how many
// changes were newly applied.
func (s *Store) ApplyMetaChanges(ctx context.Context, changes []MetaChange) (int, error) {
	applied := s.metaSeq.Load()
	expected := applied + 1
	for _, ch := range changes {
		if ch.Seq <= applied {
			continue
		}
		if ch.Seq != expected {
			return 0, fmt.Errorf("%w: have seq %d, change seq %d, expected %d", ErrMetaGap, applied, ch.Seq, expected)
		}
		expected++
	}
	s.matMu.Lock()
	defer s.matMu.Unlock()
	s.inflight.RLock()
	defer s.inflight.RUnlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, ch := range changes {
		if ch.Seq <= s.metaSeq.Load() {
			continue
		}
		if _, err := s.db.Exec(ctx, `INSERT INTO _meta_log (seq, kind, payload) VALUES (?,?,?) ON CONFLICT(seq) DO NOTHING`,
			ch.Seq, ch.Kind, string(ch.Payload)); err != nil {
			return n, err
		}
		if err := s.applyChangeLocked(ctx, ch, false); err != nil {
			return n, err
		}
		s.metaSeq.Store(ch.Seq)
		n++
	}
	if n > 0 {
		s.matDirty.Store(true)
	}
	return n, nil
}

// applyChangeLocked applies one change to DB (unless indexOnly, used for
// snapshot-tail replay at Open where DB rows already exist) and index.
// Caller holds mu.Lock.
func (s *Store) applyChangeLocked(ctx context.Context, ch MetaChange, indexOnly bool) error {
	switch ch.Kind {
	case "bucket":
		var p bucketPayload
		if err := json.Unmarshal(ch.Payload, &p); err != nil {
			return err
		}
		if !indexOnly {
			v, pub := int64(0), int64(0)
			if p.Bucket.Versioning {
				v = 1
			}
			if p.Bucket.Public {
				pub = 1
			}
			if _, err := s.db.Exec(ctx, `INSERT INTO _buckets (name, created_at, versioning, public, storage_class) VALUES (?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET created_at=excluded.created_at, versioning=excluded.versioning, public=excluded.public, storage_class=excluded.storage_class`,
				p.Bucket.Name, formatTime(p.Bucket.CreatedAt), v, pub, p.Bucket.StorageClass); err != nil {
				return err
			}
		}
		if bs := s.buckets[p.Bucket.Name]; bs != nil {
			bs.bucket = p.Bucket
		} else {
			s.buckets[p.Bucket.Name] = &bucketState{bucket: p.Bucket, objects: make(map[string][]*versionEntry)}
		}
	case "bucket_delete":
		var p bucketDeletePayload
		if err := json.Unmarshal(ch.Payload, &p); err != nil {
			return err
		}
		if !indexOnly {
			if _, err := s.db.Exec(ctx, `DELETE FROM _buckets WHERE name=?`, p.Name); err != nil {
				return err
			}
		}
		if bs := s.buckets[p.Name]; bs != nil {
			for _, vs := range bs.objects {
				for _, ve := range vs {
					s.decrRefs(ve.chunks)
				}
			}
			delete(s.buckets, p.Name)
		}
	case "object":
		var p objectPayload
		if err := json.Unmarshal(ch.Payload, &p); err != nil {
			return err
		}
		if !indexOnly {
			if err := s.appendLog(ctx, p.Obj, p.Chunks, p.InlineRaw, p.Kind, p.Target, p.Seq); err != nil {
				return err
			}
		}
		s.applyObjectRow(p)
		if p.Seq > s.seq.Load() {
			s.seq.Store(p.Seq)
		}
	case "chunks":
		var p chunksPayload
		if err := json.Unmarshal(ch.Payload, &p); err != nil {
			return err
		}
		for _, c := range p.Chunks {
			if !indexOnly {
				if _, err := s.db.Exec(ctx, `INSERT INTO _chunks (hash, size, stored_size) VALUES (?,?,?) ON CONFLICT(hash) DO UPDATE SET size=excluded.size, stored_size=excluded.stored_size`,
					c.Hash, c.Size, c.Stored); err != nil {
					return err
				}
			}
			if ci := s.chunks[c.Hash]; ci != nil {
				ci.size, ci.stored = c.Size, c.Stored
			} else {
				s.chunks[c.Hash] = &chunkInfo{size: c.Size, stored: c.Stored}
			}
		}
	case "chunks_delete":
		var p chunksDeletePayload
		if err := json.Unmarshal(ch.Payload, &p); err != nil {
			return err
		}
		for _, h := range p.Hashes {
			if !indexOnly {
				if _, err := s.db.Exec(ctx, `DELETE FROM _chunks WHERE hash=?`, h); err != nil {
					return err
				}
			}
			delete(s.chunks, h)
		}
	case "config":
		var p configPayload
		if err := json.Unmarshal(ch.Payload, &p); err != nil {
			return err
		}
		if !indexOnly {
			if _, err := s.db.Exec(ctx, `INSERT INTO _config (ns, cfg_key, val) VALUES (?,?,?) ON CONFLICT(ns, cfg_key) DO UPDATE SET val=excluded.val`,
				p.NS, p.Key, base64.StdEncoding.EncodeToString(p.Val)); err != nil {
				return err
			}
		}
		if s.config[p.NS] == nil {
			s.config[p.NS] = make(map[string][]byte)
		}
		s.config[p.NS][p.Key] = append([]byte(nil), p.Val...)
	case "config_delete":
		var p configDeletePayload
		if err := json.Unmarshal(ch.Payload, &p); err != nil {
			return err
		}
		if !indexOnly {
			if _, err := s.db.Exec(ctx, `DELETE FROM _config WHERE ns=? AND cfg_key=?`, p.NS, p.Key); err != nil {
				return err
			}
		}
		delete(s.config[p.NS], p.Key)
	case "quota":
		var p quotaPayload
		if err := json.Unmarshal(ch.Payload, &p); err != nil {
			return err
		}
		if !indexOnly {
			if _, err := s.db.Exec(ctx, `INSERT INTO _quotas (bucket, max_bytes, max_objects) VALUES (?,?,?) ON CONFLICT(bucket) DO UPDATE SET max_bytes=excluded.max_bytes, max_objects=excluded.max_objects`,
				p.Bucket, p.MaxBytes, p.MaxObjects); err != nil {
				return err
			}
		}
		if bs := s.buckets[p.Bucket]; bs != nil {
			bs.quotaBytes, bs.quotaObjects = p.MaxBytes, p.MaxObjects
		}
	case "upload":
		var p uploadPayload
		if err := json.Unmarshal(ch.Payload, &p); err != nil {
			return err
		}
		if !indexOnly {
			optsJSON, _ := json.Marshal(p.Opts)
			if _, err := s.db.Exec(ctx, `INSERT INTO _uploads (id, bucket, obj_key, created_at, opts) VALUES (?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET bucket=excluded.bucket, obj_key=excluded.obj_key, created_at=excluded.created_at, opts=excluded.opts`,
				p.ID, p.Bucket, p.Key, formatTime(p.Created), string(optsJSON)); err != nil {
				return err
			}
		}
		if up := s.uploads[p.ID]; up != nil {
			up.bucket, up.key, up.created, up.opts = p.Bucket, p.Key, p.Created, p.Opts
		} else {
			s.uploads[p.ID] = &uploadState{bucket: p.Bucket, key: p.Key, created: p.Created, opts: p.Opts, parts: make(map[int]*partState)}
		}
	case "upload_part":
		var p uploadPartPayload
		if err := json.Unmarshal(ch.Payload, &p); err != nil {
			return err
		}
		if !indexOnly {
			chunksJSON, _ := json.Marshal(p.Chunks)
			if _, err := s.db.Exec(ctx, `INSERT INTO _upload_parts (upload_id, number, etag, size, chunks) VALUES (?,?,?,?,?) ON CONFLICT(upload_id, number) DO UPDATE SET etag=excluded.etag, size=excluded.size, chunks=excluded.chunks`,
				p.UploadID, int64(p.Number), p.ETag, p.Size, string(chunksJSON)); err != nil {
				return err
			}
		}
		if up := s.uploads[p.UploadID]; up != nil {
			s.applyUploadPartLocked(up, p.Number, p.ETag, p.Size, p.Chunks)
		}
	case "upload_delete":
		var p uploadDeletePayload
		if err := json.Unmarshal(ch.Payload, &p); err != nil {
			return err
		}
		if !indexOnly {
			if _, err := s.db.Exec(ctx, `DELETE FROM _upload_parts WHERE upload_id=?`, p.ID); err != nil {
				return err
			}
			if _, err := s.db.Exec(ctx, `DELETE FROM _uploads WHERE id=?`, p.ID); err != nil {
				return err
			}
		}
		if up := s.uploads[p.ID]; up != nil {
			for _, pd := range up.parts {
				s.decrRefs(pd.chunks)
			}
			delete(s.uploads, p.ID)
		}
	case "compact":
		if !indexOnly {
			// Follower compacts its own log to match. Caller (Apply)
			// holds matMu+mu, which compactLocked requires.
			if err := s.compactLocked(ctx); err != nil {
				return err
			}
		}
	case "rebalance":
		var p rebalancePayload
		if err := json.Unmarshal(ch.Payload, &p); err != nil {
			return err
		}
		if err := s.setBackend(p.Nodes); err != nil {
			return err
		}
	default:
		return fmt.Errorf("objectstore: unknown meta change kind %q", ch.Kind)
	}
	s.matDirty.Store(true)
	return nil
}

// applyObjectRow applies one _objects log row to the index, maintaining
// chunk refcounts. Caller holds mu.Lock (or single-threaded load).
func (s *Store) applyObjectRow(p objectPayload) {
	bs := s.buckets[p.Obj.Bucket]
	if bs == nil {
		return // bucket deleted; log rows are inert
	}
	key := p.Obj.Key
	switch p.Kind {
	case "put", "put_replace", "marker":
		ve := &versionEntry{obj: p.Obj, chunks: p.Chunks, seq: p.Seq}
		if p.InlineRaw != "" {
			ve.isInline = true
			ve.inlineRaw = p.InlineRaw
			ve.inline = s.decodeInline(p.InlineRaw)
			ve.chunks = nil
		}
		bs.addKey(key)
		if p.Kind == "put_replace" {
			for _, old := range bs.objects[key] {
				s.decrRefs(old.chunks)
			}
			bs.objects[key] = []*versionEntry{ve}
		} else {
			bs.objects[key] = append(bs.objects[key], ve)
		}
		s.incrRefs(ve.chunks, nil)
	case "retract":
		vs := bs.objects[key]
		for i, ve := range vs {
			if ve.obj.VersionID == p.Target {
				s.decrRefs(ve.chunks)
				vs = append(vs[:i], vs[i+1:]...)
				break
			}
		}
		if len(vs) == 0 {
			bs.removeKey(key)
		} else {
			bs.objects[key] = vs
		}
	case "clear":
		for _, ve := range bs.objects[key] {
			s.decrRefs(ve.chunks)
		}
		bs.removeKey(key)
	case "tags":
		for _, ve := range bs.objects[key] {
			if ve.obj.VersionID == p.Target {
				ve.obj.Tags = copyMap(p.Obj.Tags)
			}
		}
	}
	s.matDirty.Store(true)
}

func (s *Store) applyUploadPartLocked(up *uploadState, number int, etag string, size int64, chunks []chunkRef) {
	if old := up.parts[number]; old != nil {
		s.decrRefs(old.chunks)
	}
	up.parts[number] = &partState{etag: etag, size: size, chunks: chunks}
	s.incrRefs(chunks, nil)
}

// setBackend switches the active chunk backend to nodes (empty = local
// disk), using this store's ClusterToken and k/m.
func (s *Store) setBackend(nodes []string) error {
	if len(nodes) == 0 {
		if err := os.MkdirAll(s.chunkDir, 0o755); err != nil {
			return err
		}
		s.clusterPtr.Store(nil)
		s.opts.ClusterNodes = nil
		return nil
	}
	c, err := chunkcluster.New(nodes, s.opts.ClusterToken, s.clusterK, s.clusterM)
	if err != nil {
		return err
	}
	s.clusterPtr.Store(c)
	s.opts.ClusterNodes = append([]string(nil), nodes...)
	return nil
}

// backfillMeta synthesizes contiguous meta changes from current state for
// stores created before meta logging. Caller is loadIndex (single
// threaded); meta log must be empty.
func (s *Store) backfillMeta(ctx context.Context) error {
	type raw struct {
		kind    string
		payload any
	}
	var changes []raw
	bucketNames := make([]string, 0, len(s.buckets))
	for name := range s.buckets {
		bucketNames = append(bucketNames, name)
	}
	sort.Strings(bucketNames)
	for _, name := range bucketNames {
		bs := s.buckets[name]
		changes = append(changes, raw{"bucket", bucketPayload{Bucket: bs.bucket}})
		if bs.quotaBytes != 0 || bs.quotaObjects != 0 {
			changes = append(changes, raw{"quota", quotaPayload{Bucket: name, MaxBytes: bs.quotaBytes, MaxObjects: bs.quotaObjects}})
		}
	}
	namespaces := make([]string, 0, len(s.config))
	for ns := range s.config {
		namespaces = append(namespaces, ns)
	}
	sort.Strings(namespaces)
	for _, ns := range namespaces {
		keys := make([]string, 0, len(s.config[ns]))
		for k := range s.config[ns] {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			changes = append(changes, raw{"config", configPayload{NS: ns, Key: k, Val: s.config[ns][k]}})
		}
	}
	if len(s.chunks) > 0 {
		hashes := make([]string, 0, len(s.chunks))
		for h := range s.chunks {
			hashes = append(hashes, h)
		}
		sort.Strings(hashes)
		dtos := make([]chunkDTO, 0, len(hashes))
		for _, h := range hashes {
			ci := s.chunks[h]
			dtos = append(dtos, chunkDTO{Hash: h, Size: ci.size, Stored: ci.stored})
		}
		changes = append(changes, raw{"chunks", chunksPayload{Chunks: dtos}})
	}
	type veRef struct {
		ve *versionEntry
	}
	var versions []veRef
	for _, bs := range s.buckets {
		for _, vs := range bs.objects {
			for _, ve := range vs {
				versions = append(versions, veRef{ve})
			}
		}
	}
	sort.Slice(versions, func(i, j int) bool { return versions[i].ve.seq < versions[j].ve.seq })
	for _, vr := range versions {
		kind := "put"
		if vr.ve.obj.DeleteMarker {
			kind = "marker"
		}
		changes = append(changes, raw{"object", objectPayload{
			Obj: vr.ve.obj, Chunks: vr.ve.chunks, InlineRaw: vr.ve.inlineRaw,
			Kind: kind, Seq: vr.ve.seq,
		}})
	}
	uploadIDs := make([]string, 0, len(s.uploads))
	for id := range s.uploads {
		uploadIDs = append(uploadIDs, id)
	}
	sort.Strings(uploadIDs)
	for _, id := range uploadIDs {
		up := s.uploads[id]
		changes = append(changes, raw{"upload", uploadPayload{ID: id, Bucket: up.bucket, Key: up.key, Created: up.created, Opts: up.opts}})
		numbers := make([]int, 0, len(up.parts))
		for n := range up.parts {
			numbers = append(numbers, n)
		}
		sort.Ints(numbers)
		for _, n := range numbers {
			pd := up.parts[n]
			changes = append(changes, raw{"upload_part", uploadPartPayload{UploadID: id, Number: n, ETag: pd.etag, Size: pd.size, Chunks: pd.chunks}})
		}
	}
	if len(changes) == 0 {
		return nil
	}
	const batch = 100
	for start := 0; start < len(changes); start += batch {
		end := start + batch
		if end > len(changes) {
			end = len(changes)
		}
		var sb strings.Builder
		sb.WriteString(`INSERT INTO _meta_log (seq, kind, payload) VALUES `)
		args := make([]any, 0, (end-start)*3)
		for i, c := range changes[start:end] {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString(`(?,?,?)`)
			args = append(args, int64(start+i+1), c.kind, string(marshalPayload(c.payload)))
		}
		if _, err := s.db.Exec(ctx, sb.String(), args...); err != nil {
			return err
		}
	}
	s.metaSeq.Store(int64(len(changes)))
	return nil
}

// ---- index snapshot ----

type snapVersion struct {
	Obj       Object
	Chunks    []chunkRef
	Seq       int64
	IsInline  bool
	InlineRaw string
}
type snapBucket struct {
	Bucket       Bucket
	QuotaBytes   int64
	QuotaObjects int64
	Versions     map[string][]snapVersion
}
type snapChunk struct {
	Hash     string
	Size     int64
	Stored   int64
	Refcount int64
}
type snapPart struct {
	ETag   string
	Size   int64
	Chunks []chunkRef
}
type snapUpload struct {
	ID      string
	Bucket  string
	Key     string
	Created time.Time
	Opts    PutOptions
	Parts   map[int]snapPart
}
type indexSnapshot struct {
	StoreID string
	MetaSeq int64
	ObjSeq  int64
	Cluster bool
	Nodes   []string
	Buckets []snapBucket
	Chunks  []snapChunk
	Uploads []snapUpload
	Config  map[string]map[string][]byte
}

const snapshotMagic = "CQSNAP1\n"

func (s *Store) snapshotPath() string { return filepath.Join(s.dir, "index.snapshot") }

// SaveIndexSnapshot atomically persists the in-memory index so the next
// Open replays only the meta-log tail after this point. Allowed on
// read-only followers (it is a local cache, not a metadata mutation).
func (s *Store) SaveIndexSnapshot(ctx context.Context) error {
	s.mu.RLock()
	snap := indexSnapshot{
		StoreID: s.storeID,
		MetaSeq: s.metaSeq.Load(),
		ObjSeq:  s.seq.Load(),
		Config:  make(map[string]map[string][]byte, len(s.config)),
	}
	if c := s.clusterBackend(); c != nil {
		snap.Cluster = true
		snap.Nodes = c.Nodes()
	}
	for _, bs := range s.buckets {
		sb := snapBucket{Bucket: bs.bucket, QuotaBytes: bs.quotaBytes, QuotaObjects: bs.quotaObjects,
			Versions: make(map[string][]snapVersion, len(bs.objects))}
		for key, vs := range bs.objects {
			svs := make([]snapVersion, len(vs))
			for i, ve := range vs {
				svs[i] = snapVersion{Obj: cloneObject(ve.obj), Chunks: ve.chunks, Seq: ve.seq,
					IsInline: ve.isInline, InlineRaw: ve.inlineRaw}
			}
			sb.Versions[key] = svs
		}
		snap.Buckets = append(snap.Buckets, sb)
	}
	for hash, ci := range s.chunks {
		snap.Chunks = append(snap.Chunks, snapChunk{Hash: hash, Size: ci.size, Stored: ci.stored, Refcount: ci.refcount})
	}
	for id, up := range s.uploads {
		su := snapUpload{ID: id, Bucket: up.bucket, Key: up.key, Created: up.created, Opts: up.opts,
			Parts: make(map[int]snapPart, len(up.parts))}
		for n, pd := range up.parts {
			su.Parts[n] = snapPart{ETag: pd.etag, Size: pd.size, Chunks: pd.chunks}
		}
		snap.Uploads = append(snap.Uploads, su)
	}
	for ns, kv := range s.config {
		m := make(map[string][]byte, len(kv))
		for k, v := range kv {
			m[k] = append([]byte(nil), v...)
		}
		snap.Config[ns] = m
	}
	s.mu.RUnlock()

	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(snap); err != nil {
		return err
	}
	sum := sha256.Sum256(buf.Bytes())
	content := snapshotMagic + hex.EncodeToString(sum[:]) + "\n" + buf.String()
	tmp, err := os.CreateTemp(s.dir, ".snapshot-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.WriteString(content); err != nil {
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
	if err := os.Rename(tmpName, s.snapshotPath()); err != nil {
		return err
	}
	if s.opts.Sync {
		syncDir(s.dir)
	}
	return nil
}

func (s *Store) readSnapshot() (*indexSnapshot, error) {
	raw, err := os.ReadFile(s.snapshotPath())
	if err != nil {
		return nil, err
	}
	rest, ok := strings.CutPrefix(string(raw), snapshotMagic)
	if !ok {
		return nil, fmt.Errorf("objectstore: bad snapshot magic")
	}
	checksum, payload, ok := strings.Cut(rest, "\n")
	if !ok {
		return nil, fmt.Errorf("objectstore: bad snapshot header")
	}
	sum := sha256.Sum256([]byte(payload))
	if hex.EncodeToString(sum[:]) != checksum {
		return nil, fmt.Errorf("objectstore: snapshot checksum mismatch")
	}
	var snap indexSnapshot
	if err := gob.NewDecoder(strings.NewReader(payload)).Decode(&snap); err != nil {
		return nil, err
	}
	return &snap, nil
}

// tryLoadSnapshot loads the index snapshot + meta tail. Returns false
// (caller falls back to full replay) on any inconsistency.
func (s *Store) tryLoadSnapshot(ctx context.Context, dbMetaMax, dbObjMax int64) bool {
	snap, err := s.readSnapshot()
	if err != nil || snap.StoreID != s.storeID || snap.MetaSeq > dbMetaMax || snap.ObjSeq > dbObjMax {
		return false
	}
	tail, err := s.ExportMetaChanges(ctx, snap.MetaSeq, 0)
	if err != nil {
		return false
	}
	// Tail must be contiguous to dbMetaMax and account for every object
	// seq beyond the snapshot (else a mutation bypassed the meta log).
	expected := snap.MetaSeq + 1
	maxObjSeq := snap.ObjSeq
	for _, ch := range tail {
		if ch.Seq != expected {
			return false
		}
		expected++
		if ch.Kind == "object" {
			var p objectPayload
			if err := json.Unmarshal(ch.Payload, &p); err != nil {
				return false
			}
			if p.Seq > maxObjSeq {
				maxObjSeq = p.Seq
			}
		}
	}
	if expected != dbMetaMax+1 || maxObjSeq != dbObjMax {
		return false
	}
	// Build index from snapshot.
	s.buckets = make(map[string]*bucketState, len(snap.Buckets))
	for _, sb := range snap.Buckets {
		bs := &bucketState{bucket: sb.Bucket, quotaBytes: sb.QuotaBytes, quotaObjects: sb.QuotaObjects,
			objects: make(map[string][]*versionEntry, len(sb.Versions))}
		for key, svs := range sb.Versions {
			vs := make([]*versionEntry, len(svs))
			for i, sv := range svs {
				ve := &versionEntry{obj: sv.Obj, chunks: sv.Chunks, seq: sv.Seq,
					isInline: sv.IsInline, inlineRaw: sv.InlineRaw}
				if sv.IsInline {
					ve.inline = s.decodeInline(sv.InlineRaw)
					ve.chunks = nil
				}
				vs[i] = ve
			}
			bs.objects[key] = vs
			bs.keys = append(bs.keys, key)
		}
		sort.Strings(bs.keys)
		s.buckets[sb.Bucket.Name] = bs
	}
	s.chunks = make(map[string]*chunkInfo, len(snap.Chunks))
	for _, sc := range snap.Chunks {
		s.chunks[sc.Hash] = &chunkInfo{size: sc.Size, stored: sc.Stored, refcount: sc.Refcount}
	}
	s.uploads = make(map[string]*uploadState, len(snap.Uploads))
	for _, su := range snap.Uploads {
		up := &uploadState{bucket: su.Bucket, key: su.Key, created: su.Created, opts: su.Opts,
			parts: make(map[int]*partState, len(su.Parts))}
		for n, sp := range su.Parts {
			up.parts[n] = &partState{etag: sp.ETag, size: sp.Size, chunks: sp.Chunks}
		}
		s.uploads[su.ID] = up
	}
	s.config = snap.Config
	if s.config == nil {
		s.config = make(map[string]map[string][]byte)
	}
	// Backend from snapshot, then tail rebalance changes may switch it.
	if snap.Cluster {
		if err := s.setBackend(snap.Nodes); err != nil {
			return false
		}
	} else {
		if err := s.setBackend(nil); err != nil {
			return false
		}
	}
	s.seq.Store(snap.ObjSeq)
	for _, ch := range tail {
		if err := s.applyChangeLocked(ctx, ch, true); err != nil {
			return false
		}
	}
	s.metaSeq.Store(dbMetaMax)
	s.replayed = len(tail)
	return true
}
