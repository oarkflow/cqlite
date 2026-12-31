package platform

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/kv"
)

// KV returns the underlying store, which also offers collections, pub/sub and
// transactions, and can be served over the Redis protocol. The namespaced
// methods below store key k of namespace ns as "ns\x00k".
func (p *Platform) KV() *kv.DB { return p.kv }

func kvKey(ns, key string) (string, error) {
	if err := checkName("namespace", ns); err != nil {
		return "", err
	}
	if err := checkName("key", key); err != nil {
		return "", err
	}
	if strings.ContainsRune(ns, 0) {
		return "", errors.New("platform: namespace contains a NUL byte")
	}
	return ns + "\x00" + key, nil
}

// KVSet stores val under ns/key. ttl <= 0 means no expiry.
func (p *Platform) KVSet(ctx context.Context, ns, key string, val []byte, ttl time.Duration) error {
	k, err := kvKey(ns, key)
	if err != nil {
		return err
	}
	if err := checkSize(val); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err = p.kv.SetWith(k, val, kv.SetOptions{TTL: max(ttl, 0)})
	return err
}

// KVGet returns the value for ns/key, or ErrNotFound if absent or expired.
func (p *Platform) KVGet(ctx context.Context, ns, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	v, err := p.kv.Get(ns + "\x00" + key)
	if errors.Is(err, kv.ErrNotFound) {
		return nil, ErrNotFound
	}
	return v, err
}

func (p *Platform) KVDelete(ctx context.Context, ns, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := p.kv.Delete(ns + "\x00" + key)
	return err
}

// KVIncr atomically adds delta to the integer at ns/key (absent/expired
// counts as 0) and returns the new value. An existing TTL is preserved.
// A non-integer existing value is an error.
func (p *Platform) KVIncr(ctx context.Context, ns, key string, delta int64) (int64, error) {
	k, err := kvKey(ns, key)
	if err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	n, err := p.kv.IncrBy(k, delta)
	if errors.Is(err, kv.ErrNotNumber) {
		return 0, fmt.Errorf("platform: value at %s/%s is not an integer", ns, key)
	}
	return n, err
}

// migrateKV moves rows of the former SQL-backed store into the KV store. The
// old table is renamed, not dropped; an interrupted migration runs again.
func (p *Platform) migrateKV(ctx context.Context) error {
	rows, err := p.db.Query(ctx, `SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'platform_kv'`)
	if err != nil {
		return err
	}
	if _, ok := rows.Next(); !ok {
		return nil
	}
	rows, err = p.db.Query(ctx, `SELECT ns, k, v, expires_at FROM platform_kv`)
	if err != nil {
		return err
	}
	now := time.Now().UnixNano()
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		var ttl time.Duration
		if exp := asInt64(row[3]); exp != 0 {
			if ttl = time.Duration(exp - now); ttl <= 0 {
				continue
			}
		}
		ns, key := string(asBytes(row[0])), string(asBytes(row[1]))
		if _, err := p.kv.SetWith(ns+"\x00"+key, asBytes(row[2]), kv.SetOptions{TTL: ttl}); err != nil {
			return err
		}
	}
	_, err = p.db.Exec(ctx, `ALTER TABLE platform_kv RENAME TO platform_kv_migrated`)
	return err
}
