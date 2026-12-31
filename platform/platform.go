// Package platform provides unified services on top of objectstore and its
// own cqlite metadata database: KV with TTL, a durable queue with visibility
// timeout and dead-lettering, an in-RAM TTL LRU cache, versioned AES-GCM
// secrets, and an HTTP JSON API that also hosts static websites from buckets.
//
// Persistence: KV lives in <dir>/kv and secrets in <dir>/secrets (see package
// kv); the queue lives in <dir>/platform.cq (a cqlite database). Values are capped (maxValueBytes)
// so large bytes never land in SQL rows; large data belongs in objectstore. The cache is in-RAM only.
//
// The secret encryption key is stored in <dir>/.platform-key (0600, created
// on first Open). Losing it makes existing secrets unreadable by design.
package platform

import (
	"context"
	"crypto/cipher"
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
	"github.com/oarkflow/cqlite/kv"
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
	kv    *kv.DB

	// mu serializes read-modify-write operations (queue dequeue,
	// secret version allocation) so they are atomic within this process.
	mu sync.Mutex

	cache   *ttlCache
	secrets *kv.DB
	aead    cipher.AEAD

	secretEvent func(SecretEvent)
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
	aead, err := newAEAD(key)
	if err != nil {
		db.Close()
		return nil, err
	}
	p := &Platform{dir: dir, store: store, db: db, cache: newTTLCache(defaultCacheBytes), aead: aead}
	ctx := context.Background()
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS platform_queue (
			id TEXT PRIMARY KEY, queue TEXT NOT NULL, body BLOB NOT NULL,
			attempts INTEGER NOT NULL DEFAULT 0,
			visible_at INTEGER NOT NULL, created_at INTEGER NOT NULL,
			state TEXT NOT NULL DEFAULT 'ready')`,
		`CREATE INDEX IF NOT EXISTS platform_queue_idx
			ON platform_queue (queue, state, visible_at, created_at)`,
	}
	for _, s := range stmts {
		if _, err := db.Exec(ctx, s); err != nil {
			db.Close()
			return nil, fmt.Errorf("platform: schema: %w", err)
		}
	}
	// Every write is synced, as the SQL store it replaces did.
	if p.kv, err = kv.Open(filepath.Join(dir, "kv"), kv.Options{Sync: kv.SyncData}); err != nil {
		db.Close()
		return nil, fmt.Errorf("platform: open kv: %w", err)
	}
	if p.secrets, err = kv.Open(filepath.Join(dir, "secrets"), kv.Options{Sync: kv.SyncData}); err != nil {
		p.Close()
		return nil, fmt.Errorf("platform: open secrets: %w", err)
	}
	if err := p.migrateKV(ctx); err != nil {
		p.Close()
		return nil, fmt.Errorf("platform: migrate kv: %w", err)
	}
	if err := p.migrateSecrets(ctx); err != nil {
		p.Close()
		return nil, fmt.Errorf("platform: migrate secrets: %w", err)
	}
	return p, nil
}

func (p *Platform) Close() error {
	if p.db == nil {
		return nil
	}
	var err error
	if p.secrets != nil { // nil when Open failed on it
		err = p.secrets.Close()
	}
	err = errors.Join(err, p.kv.Close(), p.db.Close())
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
