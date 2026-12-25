// Package platform provides unified services on top of objectstore and its
// own cqlite metadata database: KV with TTL, a durable queue with visibility
// timeout and dead-lettering, an in-RAM TTL LRU cache, versioned AES-GCM
// secrets, and an HTTP JSON API that also hosts static websites from buckets.
//
// Persistence: KV, queue and secrets live in <dir>/platform.cq (a cqlite
// database). Values are capped (maxValueBytes) so large bytes never land in
// SQL rows; large data belongs in objectstore. The cache is in-RAM only.
//
// The secret encryption key is stored in <dir>/.platform-key (0600, created
// on first Open). Losing it makes existing secrets unreadable by design.
package platform

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/objectstore"
)

var (
	ErrNotFound = errors.New("platform: not found")
	ErrEmpty    = errors.New("platform: queue empty")
	ErrTooLarge = errors.New("platform: value too large")
)

// maxValueBytes caps KV/queue/cache/secret payloads. Larger data belongs in
// objectstore, not in SQL rows.
const maxValueBytes = 4 << 20 // 4 MiB

// maxQueueAttempts is the number of deliveries after which a message is
// moved to the dead-letter queue instead of being redelivered.
const maxQueueAttempts = 5

type Platform struct {
	dir   string
	store *objectstore.Store // may be nil; website hosting then returns 503
	db    *cqlite.DB

	// mu serializes read-modify-write operations (KV incr, queue dequeue,
	// secret version allocation) so they are atomic within this process.
	mu sync.Mutex

	cache *ttlCache
	key   []byte // 32-byte AES-256 secret key
}

// Open creates (or reopens) the platform services rooted at dir. store is
// used for website hosting and may be nil.
func Open(dir string, store *objectstore.Store) (*Platform, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	key, err := loadOrCreateKey(filepath.Join(dir, ".platform-key"))
	if err != nil {
		return nil, err
	}
	db, err := cqlite.Open(filepath.Join(dir, "platform.cq"), cqlite.Options{})
	if err != nil {
		return nil, fmt.Errorf("platform: open db: %w", err)
	}
	p := &Platform{dir: dir, store: store, db: db, cache: newTTLCache(defaultCacheBytes), key: key}
	ctx := context.Background()
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS platform_kv (
			ns TEXT NOT NULL, k TEXT NOT NULL, v BLOB NOT NULL,
			expires_at INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (ns, k))`,
		`CREATE TABLE IF NOT EXISTS platform_queue (
			id TEXT PRIMARY KEY, queue TEXT NOT NULL, body BLOB NOT NULL,
			attempts INTEGER NOT NULL DEFAULT 0,
			visible_at INTEGER NOT NULL, created_at INTEGER NOT NULL,
			state TEXT NOT NULL DEFAULT 'ready')`,
		`CREATE INDEX IF NOT EXISTS platform_queue_idx
			ON platform_queue (queue, state, visible_at, created_at)`,
		`CREATE TABLE IF NOT EXISTS platform_secrets (
			name TEXT NOT NULL, version INTEGER NOT NULL, cipher BLOB NOT NULL,
			created_at INTEGER NOT NULL,
			PRIMARY KEY (name, version))`,
	}
	for _, s := range stmts {
		if _, err := db.Exec(ctx, s); err != nil {
			db.Close()
			return nil, fmt.Errorf("platform: schema: %w", err)
		}
	}
	return p, nil
}

func (p *Platform) Close() error {
	if p.db == nil {
		return nil
	}
	err := p.db.Close()
	p.db = nil
	return err
}

// --- helpers ---------------------------------------------------------------

func checkName(kind, s string) error {
	if s == "" {
		return fmt.Errorf("platform: empty %s", kind)
	}
	return nil
}

func checkSize(v []byte) error {
	if len(v) > maxValueBytes {
		return ErrTooLarge
	}
	return nil
}

func expiry(ttl time.Duration) int64 {
	if ttl <= 0 {
		return 0
	}
	return time.Now().Add(ttl).UnixNano()
}

// queryOne returns the first row, or nil if there is none.
func (p *Platform) queryOne(ctx context.Context, q string, args ...any) ([]any, error) {
	rows, err := p.db.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	row, ok := rows.Next()
	if !ok {
		return nil, nil
	}
	return row, nil
}

func asBytes(v any) []byte {
	switch t := v.(type) {
	case []byte:
		return append([]byte(nil), t...)
	case string:
		return []byte(t)
	case nil:
		return nil
	default:
		return []byte(fmt.Sprint(t))
	}
}

func asInt64(v any) int64 {
	switch t := v.(type) {
	case int64:
		return t
	case int:
		return int64(t)
	case float64:
		return int64(t)
	case []byte:
		n, _ := strconv.ParseInt(string(t), 10, 64)
		return n
	case string:
		n, _ := strconv.ParseInt(t, 10, 64)
		return n
	default:
		return 0
	}
}

// --- KV --------------------------------------------------------------------

// KVSet stores val under ns/key. ttl <= 0 means no expiry.
func (p *Platform) KVSet(ctx context.Context, ns, key string, val []byte, ttl time.Duration) error {
	if err := checkName("namespace", ns); err != nil {
		return err
	}
	if err := checkName("key", key); err != nil {
		return err
	}
	if err := checkSize(val); err != nil {
		return err
	}
	_, err := p.db.Exec(ctx,
		`INSERT OR REPLACE INTO platform_kv (ns, k, v, expires_at) VALUES (?, ?, ?, ?)`,
		ns, key, val, expiry(ttl))
	return err
}

// KVGet returns the value for ns/key, or ErrNotFound if absent or expired.
func (p *Platform) KVGet(ctx context.Context, ns, key string) ([]byte, error) {
	row, err := p.queryOne(ctx,
		`SELECT v, expires_at FROM platform_kv WHERE ns = ? AND k = ?`, ns, key)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, ErrNotFound
	}
	if exp := asInt64(row[1]); exp != 0 && time.Now().UnixNano() >= exp {
		_, _ = p.db.Exec(ctx, `DELETE FROM platform_kv WHERE ns = ? AND k = ?`, ns, key)
		return nil, ErrNotFound
	}
	return asBytes(row[0]), nil
}

func (p *Platform) KVDelete(ctx context.Context, ns, key string) error {
	_, err := p.db.Exec(ctx, `DELETE FROM platform_kv WHERE ns = ? AND k = ?`, ns, key)
	return err
}

// KVIncr atomically adds delta to the integer at ns/key (absent/expired
// counts as 0) and returns the new value. An existing TTL is preserved.
// A non-integer existing value is an error.
func (p *Platform) KVIncr(ctx context.Context, ns, key string, delta int64) (int64, error) {
	if err := checkName("namespace", ns); err != nil {
		return 0, err
	}
	if err := checkName("key", key); err != nil {
		return 0, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	row, err := p.queryOne(ctx,
		`SELECT v, expires_at FROM platform_kv WHERE ns = ? AND k = ?`, ns, key)
	if err != nil {
		return 0, err
	}
	var cur, exp int64
	if row != nil {
		exp = asInt64(row[1])
		if exp != 0 && time.Now().UnixNano() >= exp {
			exp = 0 // expired: treat as absent, drop the TTL
		} else {
			cur, err = strconv.ParseInt(string(asBytes(row[0])), 10, 64)
			if err != nil {
				return 0, fmt.Errorf("platform: value at %s/%s is not an integer", ns, key)
			}
		}
	}
	next := cur + delta
	_, err = p.db.Exec(ctx,
		`INSERT OR REPLACE INTO platform_kv (ns, k, v, expires_at) VALUES (?, ?, ?, ?)`,
		ns, key, []byte(strconv.FormatInt(next, 10)), exp)
	if err != nil {
		return 0, err
	}
	return next, nil
}

// --- Queue -----------------------------------------------------------------

// Enqueue durably appends body to queue and returns its message ID.
func (p *Platform) Enqueue(ctx context.Context, queue string, body []byte) (string, error) {
	if err := checkName("queue", queue); err != nil {
		return "", err
	}
	if err := checkSize(body); err != nil {
		return "", err
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	id := hex.EncodeToString(raw[:])
	now := time.Now().UnixNano()
	_, err := p.db.Exec(ctx,
		`INSERT INTO platform_queue (id, queue, body, attempts, visible_at, created_at, state)
		 VALUES (?, ?, ?, 0, ?, ?, 'ready')`,
		id, queue, body, now, now)
	if err != nil {
		return "", err
	}
	return id, nil
}

// Dequeue returns the oldest visible message in queue and hides it for the
// visibility timeout (default 30s). If it is not Acked before the timeout it
// becomes visible again. After maxQueueAttempts deliveries without an Ack
// the message is moved to the dead-letter queue instead of redelivered.
// ErrEmpty if nothing is visible.
func (p *Platform) Dequeue(ctx context.Context, queue string, visibility time.Duration) (string, []byte, error) {
	if visibility <= 0 {
		visibility = 30 * time.Second
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for {
		now := time.Now().UnixNano()
		row, err := p.queryOne(ctx,
			`SELECT id, body, attempts FROM platform_queue
			 WHERE queue = ? AND state = 'ready' AND visible_at <= ?
			 ORDER BY created_at ASC, id ASC LIMIT 1`, queue, now)
		if err != nil {
			return "", nil, err
		}
		if row == nil {
			return "", nil, ErrEmpty
		}
		id := fmt.Sprint(row[0])
		attempts := asInt64(row[2])
		if attempts >= maxQueueAttempts {
			// Delivered maxQueueAttempts times and never acked: dead-letter
			// it and look for the next message.
			if _, err := p.db.Exec(ctx,
				`UPDATE platform_queue SET state = 'dlq' WHERE id = ?`, id); err != nil {
				return "", nil, err
			}
			continue
		}
		if _, err := p.db.Exec(ctx,
			`UPDATE platform_queue SET attempts = attempts + 1, visible_at = ? WHERE id = ?`,
			now+visibility.Nanoseconds(), id); err != nil {
			return "", nil, err
		}
		return id, asBytes(row[1]), nil
	}
}

// Ack permanently removes a message. ErrNotFound if it does not exist.
func (p *Platform) Ack(ctx context.Context, queue, id string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	row, err := p.queryOne(ctx,
		`SELECT id FROM platform_queue WHERE queue = ? AND id = ?`, queue, id)
	if err != nil {
		return err
	}
	if row == nil {
		return ErrNotFound
	}
	_, err = p.db.Exec(ctx, `DELETE FROM platform_queue WHERE queue = ? AND id = ?`, queue, id)
	return err
}

// Nack makes a message visible again immediately, unless it has already
// been delivered maxQueueAttempts times, in which case it is dead-lettered.
func (p *Platform) Nack(ctx context.Context, queue, id string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	row, err := p.queryOne(ctx,
		`SELECT attempts FROM platform_queue WHERE queue = ? AND id = ? AND state = 'ready'`,
		queue, id)
	if err != nil {
		return err
	}
	if row == nil {
		return ErrNotFound
	}
	if asInt64(row[0]) >= maxQueueAttempts {
		_, err = p.db.Exec(ctx,
			`UPDATE platform_queue SET state = 'dlq' WHERE queue = ? AND id = ?`, queue, id)
		return err
	}
	_, err = p.db.Exec(ctx,
		`UPDATE platform_queue SET visible_at = ? WHERE queue = ? AND id = ?`,
		time.Now().UnixNano(), queue, id)
	return err
}

// DeadLetters returns bodies of messages dead-lettered from queue, oldest
// first. (Operability extra beyond the core contract.)
func (p *Platform) DeadLetters(ctx context.Context, queue string) ([][]byte, error) {
	rows, err := p.db.Query(ctx,
		`SELECT body FROM platform_queue WHERE queue = ? AND state = 'dlq'
		 ORDER BY created_at ASC, id ASC`, queue)
	if err != nil {
		return nil, err
	}
	var out [][]byte
	for {
		row, ok := rows.Next()
		if !ok {
			return out, nil
		}
		out = append(out, asBytes(row[0]))
	}
}
