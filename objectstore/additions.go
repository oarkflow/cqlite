package objectstore

// Additions (contract v2 §A): inline small objects, durable config KV,
// bucket quotas, metadata-log compaction, cross-store bucket sync, and
// chunk listing for cluster placement.

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	cqlite "github.com/oarkflow/cqlite"
)

// ---- inline encoding ----

// Inline payloads are stored in the _objects.chunks column as a JSON
// object (chunked objects store a JSON array there), so no schema change
// is needed and compaction/replay handle both uniformly. When an
// EncryptionKey is configured the payload is AES-256-GCM encrypted exactly
// like chunk payloads, so inline data is never plaintext at rest in a
// store that opted into encryption.
type inlinePayload struct {
	Data      string `json:"i"`           // base64 plaintext or nonce||ciphertext
	Encrypted bool   `json:"e,omitempty"` // Data is AES-256-GCM sealed
}

func (s *Store) encodeInline(data []byte) (string, error) {
	p := inlinePayload{}
	if s.gcm != nil {
		nonce := make([]byte, s.gcm.NonceSize())
		if _, err := rand.Read(nonce); err != nil {
			return "", err
		}
		p.Data = base64.StdEncoding.EncodeToString(s.gcm.Seal(nonce, nonce, data, nil))
		p.Encrypted = true
	} else {
		p.Data = base64.StdEncoding.EncodeToString(data)
	}
	b, err := json.Marshal(p)
	return string(b), err
}

// decodeInline returns the plaintext, or nil when the payload is encrypted
// and this store has no key (decryption is then deferred to read time,
// which reports the error). Empty inline objects decode to an empty,
// non-nil slice.
func (s *Store) decodeInline(raw string) []byte {
	var p inlinePayload
	if err := json.Unmarshal([]byte(raw), &p); err != nil {
		return nil
	}
	data, err := base64.StdEncoding.DecodeString(p.Data)
	if err != nil {
		return nil
	}
	if !p.Encrypted {
		if data == nil {
			data = []byte{}
		}
		return data
	}
	if s.gcm == nil {
		return nil
	}
	ns := s.gcm.NonceSize()
	if len(data) < ns {
		return nil
	}
	plain, err := s.gcm.Open(nil, data[:ns], data[ns:], nil)
	if err != nil {
		return nil
	}
	if plain == nil {
		plain = []byte{}
	}
	return plain
}

// inlinePlain returns a version's inline plaintext, decrypting on demand.
// It never mutates the entry, so it is safe under a read lock.
func (s *Store) inlinePlain(ve *versionEntry) ([]byte, error) {
	if ve.inline != nil {
		return ve.inline, nil
	}
	if plain := s.decodeInline(ve.inlineRaw); plain != nil {
		return plain, nil
	}
	return nil, fmt.Errorf("objectstore: inline object %s/%s is encrypted but no (or wrong) EncryptionKey configured", ve.obj.Bucket, ve.obj.Key)
}

// ObjectChunks returns the chunk hashes of an object version in order, for
// cluster placement/erasure coding. Inline objects return nil. An empty
// versionID means the latest version.
func (s *Store) ObjectChunks(ctx context.Context, bucket, key, versionID string) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ve, err := s.resolveLocked(bucket, key, versionID)
	if err != nil {
		return nil, err
	}
	if ve.obj.DeleteMarker {
		return nil, ErrNoSuchKey
	}
	if ve.isInline || len(ve.chunks) == 0 {
		return nil, nil
	}
	out := make([]string, len(ve.chunks))
	for i, c := range ve.chunks {
		out[i] = c.Hash
	}
	return out, nil
}

// ---- durable config KV ----

func (s *Store) loadConfigQuotas(ctx context.Context) error {
	rows, err := s.db.Query(ctx, `SELECT ns, cfg_key, val FROM _config`)
	if err != nil {
		return err
	}
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		ns, key := asString(row[0]), asString(row[1])
		val, err := base64.StdEncoding.DecodeString(asString(row[2]))
		if err != nil {
			continue
		}
		if s.config[ns] == nil {
			s.config[ns] = make(map[string][]byte)
		}
		s.config[ns][key] = val
	}
	rows, err = s.db.Query(ctx, `SELECT bucket, max_bytes, max_objects FROM _quotas`)
	if err != nil {
		return err
	}
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		if bs := s.buckets[asString(row[0])]; bs != nil {
			bs.quotaBytes = asInt(row[1])
			bs.quotaObjects = asInt(row[2])
		}
	}
	return nil
}

// SetConfig durably stores a config value under (ns, key). It is the
// persistence layer for higher-level configuration (S3 CORS/policy/tags/
// website config, users, metering). Values are copied in and out.
func (s *Store) SetConfig(ctx context.Context, ns, key string, val []byte) error {
	if reservedNamespace(ns) {
		return fmt.Errorf("objectstore: namespace %q is reserved", ns)
	}
	if err := s.checkWritable(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.db.Exec(ctx, `INSERT INTO _config (ns, cfg_key, val) VALUES (?,?,?) ON CONFLICT(ns, cfg_key) DO UPDATE SET val=excluded.val`,
		ns, key, base64.StdEncoding.EncodeToString(val)); err != nil {
		return err
	}
	if s.config[ns] == nil {
		s.config[ns] = make(map[string][]byte)
	}
	s.config[ns][key] = append([]byte(nil), val...)
	return s.appendMetaLocked(ctx, "config", configPayload{NS: ns, Key: key, Val: val})
}

// GetConfig returns a copy of the value, or ErrNoSuchKey when absent.
func (s *Store) GetConfig(ctx context.Context, ns, key string) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	val, ok := s.config[ns][key]
	if !ok {
		return nil, ErrNoSuchKey
	}
	return append([]byte(nil), val...), nil
}

// DeleteConfig removes a config value. Deleting an absent key is a no-op.
func (s *Store) DeleteConfig(ctx context.Context, ns, key string) error {
	if reservedNamespace(ns) {
		return fmt.Errorf("objectstore: namespace %q is reserved", ns)
	}
	if err := s.checkWritable(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.db.Exec(ctx, `DELETE FROM _config WHERE ns=? AND cfg_key=?`, ns, key); err != nil {
		return err
	}
	delete(s.config[ns], key)
	return s.appendMetaLocked(ctx, "config_delete", configDeletePayload{NS: ns, Key: key})
}

// ListConfig returns copies of every value in a namespace.
func (s *Store) ListConfig(ctx context.Context, ns string) (map[string][]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string][]byte, len(s.config[ns]))
	for k, v := range s.config[ns] {
		out[k] = append([]byte(nil), v...)
	}
	return out, nil
}

// ---- bucket quotas ----

// SetBucketQuota sets per-bucket limits over the latest live objects
// (0 = unlimited for each dimension). Enforced on Put, Copy and
// CompleteMultipart with ErrQuotaExceeded. Retained old versions and
// delete markers do not count against the quota.
func (s *Store) SetBucketQuota(ctx context.Context, bucket string, maxBytes, maxObjects int64) error {
	if err := s.checkWritable(); err != nil {
		return err
	}
	if maxBytes < 0 || maxObjects < 0 {
		return fmt.Errorf("objectstore: quota values must be >= 0")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	bs := s.buckets[bucket]
	if bs == nil {
		return ErrNoSuchBucket
	}
	if _, err := s.db.Exec(ctx, `INSERT INTO _quotas (bucket, max_bytes, max_objects) VALUES (?,?,?) ON CONFLICT(bucket) DO UPDATE SET max_bytes=excluded.max_bytes, max_objects=excluded.max_objects`,
		bucket, maxBytes, maxObjects); err != nil {
		return err
	}
	bs.quotaBytes, bs.quotaObjects = maxBytes, maxObjects
	return s.appendMetaLocked(ctx, "quota", quotaPayload{Bucket: bucket, MaxBytes: maxBytes, MaxObjects: maxObjects})
}

// BucketQuota returns the bucket's quota (0, 0 = unlimited).
func (s *Store) BucketQuota(ctx context.Context, bucket string) (maxBytes, maxObjects int64, err error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	bs := s.buckets[bucket]
	if bs == nil {
		return 0, 0, ErrNoSuchBucket
	}
	return bs.quotaBytes, bs.quotaObjects, nil
}

// checkQuotaLocked verifies that publishing key with newSize stays within
// the bucket quota. Caller holds mu (read or write). Only computed when a
// quota is set, so the unlimited hot path pays two integer compares.
func (s *Store) checkQuotaLocked(bs *bucketState, key string, newSize int64) error {
	if bs.quotaBytes == 0 && bs.quotaObjects == 0 {
		return nil
	}
	var usedBytes, usedObjects int64
	for _, k := range bs.keys {
		if latest := bs.latest(k); latest != nil && !latest.obj.DeleteMarker {
			usedBytes += latest.obj.Size
			usedObjects++
		}
	}
	if latest := bs.latest(key); latest != nil && !latest.obj.DeleteMarker {
		usedBytes -= latest.obj.Size
		usedObjects--
	}
	if bs.quotaBytes > 0 && usedBytes+newSize > bs.quotaBytes {
		return fmt.Errorf("%w: bucket %s would use %d of %d bytes", ErrQuotaExceeded, bs.bucket.Name, usedBytes+newSize, bs.quotaBytes)
	}
	if bs.quotaObjects > 0 && usedObjects+1 > bs.quotaObjects {
		return fmt.Errorf("%w: bucket %s would hold %d of %d objects", ErrQuotaExceeded, bs.bucket.Name, usedObjects+1, bs.quotaObjects)
	}
	return nil
}

// ---- metadata compaction ----

// CompactMetadata rewrites the append-only _objects log to the minimal
// set of rows that replays to exactly the current index: one row per live
// version (including delete markers), in original seq order, plus pruning
// of _chunks rows no longer referenced by any version or upload part.
// Stats are unchanged; a reopen after compaction is equivalent to a
// reopen before it. It blocks concurrent store operations for its
// duration (maintenance operation) and runs the rewrite in one
// transaction, so a crash mid-compaction leaves the old log intact.
func (s *Store) CompactMetadata(ctx context.Context) error {
	if err := s.checkWritable(); err != nil {
		return err
	}
	s.matMu.Lock()
	defer s.matMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.compactLocked(ctx); err != nil {
		return err
	}
	return s.appendMetaLocked(ctx, "compact", struct{}{})
}

// compactLocked is CompactMetadata's body. Caller holds matMu + mu.Lock.
func (s *Store) compactLocked(ctx context.Context) error {

	type logRow struct {
		obj       Object
		chunks    []chunkRef
		inlineRaw string
		kind      string
		seq       int64
	}
	var rows []logRow
	referenced := make(map[string]bool)
	for _, bs := range s.buckets {
		for _, key := range bs.keys {
			for _, ve := range bs.objects[key] {
				kind := "put"
				if ve.obj.DeleteMarker {
					kind = "marker"
				}
				rows = append(rows, logRow{obj: ve.obj, chunks: ve.chunks, inlineRaw: ve.inlineRaw, kind: kind, seq: ve.seq})
				for _, c := range ve.chunks {
					referenced[c.Hash] = true
				}
			}
		}
	}
	for _, up := range s.uploads {
		for _, p := range up.parts {
			for _, c := range p.chunks {
				referenced[c.Hash] = true
			}
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].seq < rows[j].seq })

	tx, err := s.db.Begin(ctx, cqlite.TxOptions{})
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	if _, err := tx.Exec(ctx, `DELETE FROM _objects`); err != nil {
		return err
	}
	const batch = 100
	for start := 0; start < len(rows); start += batch {
		end := start + batch
		if end > len(rows) {
			end = len(rows)
		}
		var sb strings.Builder
		sb.WriteString(`INSERT INTO _objects (bucket, obj_key, version_id, etag, size, content_type, storage_class, created_at, modified_at, metadata, tags, delete_marker, seq, chunks, kind, target) VALUES `)
		args := make([]any, 0, (end-start)*16)
		for i, r := range rows[start:end] {
			if i > 0 {
				sb.WriteByte(',')
			}
			chunksJSON := "[]"
			if r.inlineRaw != "" {
				chunksJSON = r.inlineRaw
			} else if len(r.chunks) > 0 {
				b, _ := json.Marshal(r.chunks)
				chunksJSON = string(b)
			}
			marker := int64(0)
			if r.obj.DeleteMarker {
				marker = 1
			}
			sb.WriteString(`(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
			args = append(args, r.obj.Bucket, r.obj.Key, r.obj.VersionID, r.obj.ETag, r.obj.Size,
				r.obj.ContentType, r.obj.StorageClass, formatTime(r.obj.CreatedAt), formatTime(r.obj.ModifiedAt),
				marshalMap(r.obj.Metadata), marshalMap(r.obj.Tags), marker, r.seq, chunksJSON, r.kind, "")
		}
		if _, err := tx.Exec(ctx, sb.String(), args...); err != nil {
			return err
		}
	}
	// Prune unreferenced chunk rows (files become orphans for GC).
	var dead []string
	for hash := range s.chunks {
		if !referenced[hash] {
			dead = append(dead, hash)
		}
	}
	for start := 0; start < len(dead); start += 200 {
		end := start + 200
		if end > len(dead) {
			end = len(dead)
		}
		ph := make([]string, end-start)
		args := make([]any, 0, end-start)
		for i, h := range dead[start:end] {
			ph[i] = "?"
			args = append(args, h)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM _chunks WHERE hash IN (`+strings.Join(ph, ",")+`)`, args...); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	committed = true
	for _, hash := range dead {
		delete(s.chunks, hash)
	}
	s.matDirty.Store(true)
	return nil
}

// ---- cross-store sync ----

// SyncBucketTo copies every version of bucket that dst does not yet have,
// in version order, applying delete markers, and returns how many
// versions were copied vs already present. It is idempotent: sync state
// (source version ID -> destination version ID) is persisted in dst's
// config KV, so a second run copies nothing, and a version deleted on
// dst is re-copied. The destination bucket is created when missing;
// when the source bucket has versioning, the destination's versioning is
// enabled so history is preserved. Sync is additive: keys deleted
// outright on a non-versioning source (no tombstone) are not deleted on
// dst, but versioning delete markers propagate. Object timestamps on dst
// are the sync time. This is the multi-region replication building block;
// callers schedule it.
func (s *Store) SyncBucketTo(ctx context.Context, dst *Store, bucket string) (copied, skipped int, err error) {
	if s == dst {
		return 0, 0, fmt.Errorf("objectstore: cannot sync a store to itself")
	}
	s.mu.RLock()
	bs := s.buckets[bucket]
	if bs == nil {
		s.mu.RUnlock()
		return 0, 0, ErrNoSuchBucket
	}
	srcVersioning, srcPublic := bs.bucket.Versioning, bs.bucket.Public
	type srcVersion struct {
		obj Object
		seq int64
	}
	var versions []srcVersion
	for _, key := range bs.keys {
		for _, ve := range bs.objects[key] {
			versions = append(versions, srcVersion{obj: cloneObject(ve.obj), seq: ve.seq})
		}
	}
	s.mu.RUnlock()
	sort.Slice(versions, func(i, j int) bool { return versions[i].seq < versions[j].seq })

	if _, err := dst.HeadBucket(ctx, bucket); err != nil {
		if err := dst.CreateBucket(ctx, bucket); err != nil {
			return 0, 0, err
		}
		if srcPublic {
			_ = dst.SetBucketPublic(ctx, bucket, true)
		}
	}
	if srcVersioning {
		if err := dst.SetBucketVersioning(ctx, bucket, true); err != nil {
			return 0, 0, err
		}
	}

	// Load sync state: srcVersionID -> dstVersionID.
	stateKey := syncStateKey(s.dir, bucket)
	state := make(map[string]string)
	if raw, err := dst.GetConfig(ctx, "_sync", stateKey); err == nil {
		_ = json.Unmarshal(raw, &state)
	}
	// Destination versions that actually exist (state may be stale if dst
	// was pruned manually).
	dstExisting := make(map[string]bool)
	if existing, err := dst.ListVersions(ctx, bucket, ""); err == nil {
		for _, o := range existing {
			dstExisting[o.VersionID] = true
		}
	}

	dirty := false
	for _, v := range versions {
		if err := ctx.Err(); err != nil {
			return copied, skipped, err
		}
		if dstID, ok := state[v.obj.VersionID]; ok && dstExisting[dstID] {
			skipped++
			continue
		}
		if v.obj.DeleteMarker {
			if err := dst.DeleteObject(ctx, bucket, v.obj.Key, ""); err != nil {
				return copied, skipped, err
			}
			// Record the marker dst created (its latest version), if any.
			if vs, err := dst.ListVersions(ctx, bucket, v.obj.Key); err == nil {
				for _, o := range vs {
					if o.Key == v.obj.Key && o.DeleteMarker {
						state[v.obj.VersionID] = o.VersionID
						dstExisting[o.VersionID] = true
						break
					}
				}
			}
			copied++
			dirty = true
			continue
		}
		_, rc, err := s.GetObject(ctx, bucket, v.obj.Key, v.obj.VersionID, 0, -1)
		if err != nil {
			return copied, skipped, err
		}
		obj, err := dst.PutObject(ctx, bucket, v.obj.Key, rc, v.obj.Size, PutOptions{
			ContentType:  v.obj.ContentType,
			StorageClass: v.obj.StorageClass,
			Metadata:     v.obj.Metadata,
			Tags:         v.obj.Tags,
		})
		rc.Close()
		if err != nil {
			return copied, skipped, err
		}
		state[v.obj.VersionID] = obj.VersionID
		dstExisting[obj.VersionID] = true
		copied++
		dirty = true
	}
	if dirty {
		raw, _ := json.Marshal(state)
		if err := dst.SetConfig(ctx, "_sync", stateKey, raw); err != nil {
			return copied, skipped, err
		}
	}
	return copied, skipped, nil
}

func syncStateKey(srcDir, bucket string) string {
	sum := sha256.Sum256([]byte(srcDir + "\x00" + bucket))
	return bucket + "@" + hex.EncodeToString(sum[:8])
}
