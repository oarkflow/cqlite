// Package kv is an embeddable key-value and data-structure store: strings with
// expiry, hashes, sets, lists, sorted sets, pub/sub, key watching and atomic
// transactions, on the lsm engine.
//
// Every change is one atomic batch. Concurrent durable writers share a disk
// sync. A key holds one type; an operation of another type fails with
// ErrWrongType.
package kv

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oarkflow/cqlite/lsm"
)

var (
	// ErrWrongType reports an operation on a key holding another type.
	ErrWrongType = errors.New("kv: operation against a key holding the wrong kind of value")
	ErrNotFound  = errors.New("kv: key not found")
	ErrNotNumber = errors.New("kv: value is not an integer or out of range")
)

// Sync selects the durability a write waits for.
type Sync = lsm.SyncMode

const (
	SyncOff  = lsm.SyncOff
	SyncData = lsm.SyncData
	SyncFull = lsm.SyncFull
)

// Options tune a DB. The zero value survives a process crash, not power loss.
type Options struct {
	Sync Sync
	// Buffered holds unsynced writes in process memory: faster, and lost if
	// the process dies.
	Buffered bool
	// EncryptionKey (32 bytes) encrypts values with AES-256-GCM. Keys, hash
	// fields, set members and scores stay readable on disk.
	EncryptionKey []byte
	// ReapInterval is how often expired keys are reclaimed (default 1s; a
	// negative value disables the reaper). Expired keys are never returned.
	ReapInterval time.Duration
	// MemtableBytes is how much is held in memory before it is written out as
	// a table file (default 32 MiB).
	MemtableBytes int
	// CacheBytes bounds the table blocks kept in memory (default 64 MiB).
	CacheBytes int64
}

// Type is the kind of value a key holds.
type Type byte

const (
	None Type = iota
	String
	Hash
	Set
	List
	ZSet
)

func (t Type) String() string {
	return [...]string{"none", "string", "hash", "set", "list", "zset"}[t]
}

// Record namespaces.
const (
	nsString  = 's' // s key            -> header, value
	nsMeta    = 'c' // c key            -> collection header
	nsElement = 'e' // e len(key) key sub -> element
	nsExpiry  = 'x' // x deadline key   -> nothing; drives the reaper
)

const (
	flagExpiry    = 1
	flagEncrypted = 2
)

const stripeCount = 1024

// DB is an open store. It is safe for concurrent use.
type DB struct {
	store *lsm.DB
	aead  cipher.AEAD

	// world is held shared by single-key writes and exclusively by Atomic.
	world   sync.RWMutex
	stripes [stripeCount]sync.Mutex
	seed    maphash.Seed

	// collections names every key holding a collection, so that the common
	// string paths need no second lookup.
	collections sync.Map // string -> Type
	collCount   atomic.Int64
	lockMu      sync.Mutex // serializes the named locks

	events events

	done   chan struct{}
	reaper sync.WaitGroup
	closed atomic.Bool
}

// Open opens or creates a store in dir.
func Open(dir string, opts Options) (*DB, error) {
	d := &DB{seed: maphash.MakeSeed(), done: make(chan struct{})}
	if opts.EncryptionKey != nil {
		if len(opts.EncryptionKey) != 32 {
			return nil, errors.New("kv: encryption key must be 32 bytes")
		}
		block, err := aes.NewCipher(opts.EncryptionKey)
		if err != nil {
			return nil, err
		}
		if d.aead, err = cipher.NewGCM(block); err != nil {
			return nil, err
		}
	}
	if opts.MemtableBytes <= 0 {
		opts.MemtableBytes = 32 << 20
	}
	if opts.CacheBytes <= 0 {
		opts.CacheBytes = 64 << 20
	}
	store, err := lsm.Open(dir, lsm.Options{Sync: opts.Sync, Buffered: opts.Buffered, MemtableBytes: opts.MemtableBytes, BlockCacheBytes: opts.CacheBytes})
	if err != nil {
		return nil, err
	}
	d.store = store
	it := store.NewIterator([]byte{nsMeta}, []byte{nsMeta + 1})
	for it.Next() {
		if m, ok := decodeMeta(it.Value()); ok {
			d.setCollection(string(it.Key()[1:]), m.typ)
		}
	}
	err = it.Err()
	it.Close()
	if err != nil {
		store.Close()
		return nil, err
	}
	if opts.ReapInterval >= 0 {
		every := opts.ReapInterval
		if every == 0 {
			every = time.Second
		}
		d.reaper.Add(1)
		go d.reapLoop(every)
	}
	return d, nil
}

// Close flushes and closes the store.
func (d *DB) Close() error {
	if d.closed.Swap(true) {
		return nil
	}
	close(d.done)
	d.reaper.Wait()
	d.events.close()
	return d.store.Close()
}

// ---- transactions ----

// Tx is a set of reads and writes applied atomically. Use it only inside the
// Atomic callback.
type Tx struct {
	db    *DB
	batch lsm.Batch
	// pending holds uncommitted writes (nil value = deleted) so that later
	// operations in the same transaction see them. Single operations, which
	// read before they write, leave it nil.
	pending map[string][]byte
	// changes are applied to the in-memory state once the batch is durable.
	changes []change
}

type change struct {
	key string
	typ Type // the key's type after the change
	op  string
}

func (t *Tx) get(k []byte) ([]byte, bool, error) {
	if t.pending != nil {
		if v, ok := t.pending[string(k)]; ok {
			return v, v != nil, nil
		}
	}
	return t.db.store.Get(k)
}

func (t *Tx) put(k, v []byte) {
	t.batch.Put(k, v)
	if t.pending != nil {
		t.pending[string(k)] = append([]byte{}, v...)
	}
}

func (t *Tx) del(k []byte) {
	t.batch.Delete(k)
	if t.pending != nil {
		t.pending[string(k)] = nil
	}
}

// scan calls fn for every live record with the given prefix at or after from,
// in key order, until fn returns false.
func (t *Tx) scan(prefix, from []byte, fn func(k, v []byte) bool) error {
	if from == nil {
		from = prefix
	}
	end := prefixEnd(prefix)
	var added []string
	for k := range t.pending {
		if k >= string(from) && (end == nil || k < string(end)) && len(k) >= len(prefix) && k[:len(prefix)] == string(prefix) {
			added = append(added, k)
		}
	}
	slices.Sort(added)
	it := t.db.store.NewIterator(from, end)
	defer it.Close()
	more := it.Next()
	for more || len(added) > 0 {
		if len(added) > 0 && (!more || added[0] <= string(it.Key())) {
			k := added[0]
			added = added[1:]
			if more && k == string(it.Key()) {
				more = it.Next()
			}
			if v := t.pending[k]; v != nil && !fn([]byte(k), v) {
				return nil
			}
			continue
		}
		if _, shadowed := t.pending[string(it.Key())]; !shadowed && !fn(it.Key(), it.Value()) {
			return nil
		}
		more = it.Next()
	}
	return it.Err()
}

func (t *Tx) commit() error {
	if t.batch.Len() == 0 {
		return nil
	}
	if err := t.db.store.Write(&t.batch); err != nil {
		return err
	}
	for _, c := range t.changes {
		t.db.setCollection(c.key, c.typ)
		t.db.events.changed(c.key, c.op)
	}
	return nil
}

// setCollection records what kind of collection, if any, key now holds.
func (d *DB) setCollection(key string, typ Type) {
	if typ > String {
		if _, had := d.collections.Swap(key, typ); !had {
			d.collCount.Add(1)
		}
	} else if d.collCount.Load() > 0 {
		if _, had := d.collections.LoadAndDelete(key); had {
			d.collCount.Add(-1)
		}
	}
}

func (d *DB) holdsCollection(key string) bool {
	if d.collCount.Load() == 0 {
		return false
	}
	_, ok := d.collections.Load(key)
	return ok
}

func (d *DB) stripe(key string) int { return int(maphash.String(d.seed, key) % stripeCount) }

// update runs fn as the only writer of key and commits what it wrote.
func (d *DB) update(key string, fn func(t *Tx) error) error {
	d.world.RLock()
	defer d.world.RUnlock()
	s := &d.stripes[d.stripe(key)]
	s.Lock()
	defer s.Unlock()
	t := Tx{db: d}
	if err := fn(&t); err != nil {
		return err
	}
	return t.commit()
}

// updateKeys is update for several keys, locked in a fixed order.
func (d *DB) updateKeys(keys []string, fn func(t *Tx) error) error {
	d.world.RLock()
	defer d.world.RUnlock()
	ids := make([]int, len(keys))
	for i, k := range keys {
		ids[i] = d.stripe(k)
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	for _, id := range ids {
		d.stripes[id].Lock()
	}
	defer func() {
		for _, id := range ids {
			d.stripes[id].Unlock()
		}
	}()
	t := Tx{db: d, pending: map[string][]byte{}}
	if err := fn(&t); err != nil {
		return err
	}
	return t.commit()
}

// Atomic runs fn with no other writer active and applies all of its writes as
// one batch, or none if it returns an error.
func (d *DB) Atomic(fn func(t *Tx) error) error {
	d.world.Lock()
	defer d.world.Unlock()
	t := Tx{db: d, pending: map[string][]byte{}}
	if err := fn(&t); err != nil {
		return err
	}
	return t.commit()
}

// Update is Atomic for writes confined to the named keys: it shuts out only
// writers of those keys, so unrelated updates share a sync.
func (d *DB) Update(keys []string, fn func(t *Tx) error) error {
	return d.updateKeys(keys, fn)
}

// View runs fn with a transaction for reading; anything it writes is dropped.
// It does not wait for writers, and separate reads may see separate commits.
func (d *DB) View(fn func(t *Tx) error) error { return fn(d.read()) }

func (d *DB) read() *Tx { return &Tx{db: d} }

// ---- encoding ----

func recordKey(ns byte, key string) []byte {
	out := make([]byte, 1+len(key))
	out[0] = ns
	copy(out[1:], key)
	return out
}

func prefixEnd(p []byte) []byte {
	end := slices.Clone(p)
	for i := len(end) - 1; i >= 0; i-- {
		end[i]++
		if end[i] != 0 {
			return end[:i+1]
		}
	}
	return nil
}

func expiryKey(deadline int64, key string) []byte {
	out := make([]byte, 9+len(key))
	out[0] = nsExpiry
	binary.BigEndian.PutUint64(out[1:], uint64(deadline))
	copy(out[9:], key)
	return out
}

// seal appends plain to dst, encrypted and bound to the record key when the
// store has an encryption key.
func (d *DB) seal(dst, k, plain []byte) []byte {
	if d.aead == nil {
		return append(dst, plain...)
	}
	n := len(dst)
	dst = append(dst, make([]byte, d.aead.NonceSize())...)
	rand.Read(dst[n:])
	return d.aead.Seal(dst, dst[n:], plain, k)
}

func (d *DB) open(k, stored []byte) ([]byte, error) {
	if d.aead == nil {
		return stored, nil
	}
	n := d.aead.NonceSize()
	if len(stored) < n {
		return nil, errors.New("kv: encrypted record is truncated")
	}
	plain, err := d.aead.Open(nil, stored[:n], stored[n:], k)
	if err != nil {
		return nil, fmt.Errorf("kv: cannot decrypt: %w", err)
	}
	if plain == nil {
		plain = []byte{}
	}
	return plain, nil
}

func now() int64 { return time.Now().UnixNano() }

func deadlineAfter(ttl time.Duration) int64 {
	if ttl <= 0 {
		return 0
	}
	if n := now(); int64(ttl) < math.MaxInt64-n {
		return n + int64(ttl)
	}
	return math.MaxInt64
}

// stringRecord returns the live string at key: its value and deadline.
func (t *Tx) stringRecord(key string) (value []byte, deadline int64, found bool, err error) {
	k := recordKey(nsString, key)
	raw, ok, err := t.get(k)
	if err != nil || !ok {
		return nil, 0, false, err
	}
	return t.db.decodeString(k, raw)
}

// decodeString unpacks a string record; an expired one is not found.
func (d *DB) decodeString(k, raw []byte) (value []byte, deadline int64, found bool, err error) {
	if len(raw) == 0 {
		return nil, 0, false, nil
	}
	flags, body := raw[0], raw[1:]
	if flags&flagExpiry != 0 {
		if len(body) < 8 {
			return nil, 0, false, errors.New("kv: corrupt record")
		}
		deadline, body = int64(binary.BigEndian.Uint64(body)), body[8:]
		if deadline <= now() {
			return nil, 0, false, nil
		}
	}
	if flags&flagEncrypted != 0 {
		if d.aead == nil {
			return nil, 0, false, errors.New("kv: value is encrypted and no key was given")
		}
		if body, err = d.open(k, body); err != nil {
			return nil, 0, false, err
		}
	}
	return body, deadline, true, nil
}

func (t *Tx) putString(key string, value []byte, deadline int64) {
	k := recordKey(nsString, key)
	out := make([]byte, 1, 9+len(value))
	if deadline != 0 {
		out[0] |= flagExpiry
		out = binary.BigEndian.AppendUint64(out, uint64(deadline))
		t.put(expiryKey(deadline, key), nil)
	}
	if t.db.aead != nil {
		out[0] |= flagEncrypted
	}
	t.put(k, t.db.seal(out, k, value))
}

// isCollection reports whether key may hold a collection.
func (t *Tx) isCollection(key string) (bool, error) {
	if t.pending != nil {
		_, ok, err := t.get(recordKey(nsMeta, key))
		return ok, err
	}
	return t.db.holdsCollection(key), nil
}

// wrongTypeOr is the error for a string operation that found no string.
func (t *Tx) wrongTypeOr(key string, otherwise error) error {
	if m, ok, err := t.meta(key); err != nil {
		return err
	} else if ok && m.typ > String {
		return ErrWrongType
	}
	return otherwise
}

// ---- strings ----

// Get returns the string at key, or ErrNotFound.
func (t *Tx) Get(key string) ([]byte, error) {
	v, _, ok, err := t.stringRecord(key)
	if err != nil || ok {
		return v, err
	}
	if c, err := t.isCollection(key); err != nil {
		return nil, err
	} else if c {
		return nil, t.wrongTypeOr(key, ErrNotFound)
	}
	return nil, ErrNotFound
}

// SetOptions qualify a write.
type SetOptions struct {
	TTL     time.Duration // 0 means no expiry
	KeepTTL bool          // keep the current expiry
	NX      bool          // only if the key does not exist
	XX      bool          // only if the key exists
}

// SetWith stores a string, replacing a value of any type, and reports whether
// the NX/XX condition allowed it.
func (t *Tx) SetWith(key string, value []byte, o SetOptions) (bool, error) {
	collection, err := t.isCollection(key)
	if err != nil {
		return false, err
	}
	var m meta
	var metaLive bool
	if collection {
		if m, metaLive, err = t.meta(key); err != nil {
			return false, err
		}
	}
	deadline := deadlineAfter(o.TTL)
	if o.NX || o.XX || o.KeepTTL {
		_, old, exists, err := t.stringRecord(key)
		if err != nil {
			return false, err
		}
		if metaLive {
			exists, old = true, m.deadline
		}
		if o.NX && exists || o.XX && !exists {
			return false, nil
		}
		if o.KeepTTL && exists {
			deadline = old
		}
	}
	if collection {
		if err := t.drop(key); err != nil {
			return false, err
		}
	}
	t.putString(key, value, deadline)
	t.changes = append(t.changes, change{key, String, "set"})
	return true, nil
}

// Set stores a string with no expiry.
func (t *Tx) Set(key string, value []byte) error {
	_, err := t.SetWith(key, value, SetOptions{})
	return err
}

// IncrBy adds delta to the integer at key, which counts as 0 when absent.
func (t *Tx) IncrBy(key string, delta int64) (int64, error) {
	v, deadline, ok, err := t.stringRecord(key)
	if err != nil {
		return 0, err
	}
	var n int64
	if ok {
		if n, err = strconv.ParseInt(string(v), 10, 64); err != nil {
			return 0, ErrNotNumber
		}
	} else if err := t.wrongTypeOr(key, nil); err != nil {
		return 0, err
	}
	if delta > 0 && n > math.MaxInt64-delta || delta < 0 && n < math.MinInt64-delta {
		return 0, ErrNotNumber
	}
	n += delta
	t.putString(key, strconv.AppendInt(nil, n, 10), deadline)
	t.changes = append(t.changes, change{key, String, "incr"})
	return n, nil
}

// Append adds suffix to the string at key and returns the new length.
func (t *Tx) Append(key string, suffix []byte) (int, error) {
	v, deadline, ok, err := t.stringRecord(key)
	if err != nil {
		return 0, err
	}
	if !ok {
		if err := t.wrongTypeOr(key, nil); err != nil {
			return 0, err
		}
	}
	v = append(slices.Clip(v), suffix...)
	t.putString(key, v, deadline)
	t.changes = append(t.changes, change{key, String, "append"})
	return len(v), nil
}

// ---- keys ----

// lookup returns the type and deadline of a live key.
func (t *Tx) lookup(key string) (Type, int64, error) {
	_, deadline, ok, err := t.stringRecord(key)
	if err != nil {
		return None, 0, err
	}
	if ok {
		return String, deadline, nil
	}
	m, ok, err := t.meta(key)
	if err != nil || !ok {
		return None, 0, err
	}
	return m.typ, m.deadline, nil
}

// Type returns what key holds, or None.
func (t *Tx) Type(key string) (Type, error) {
	typ, _, err := t.lookup(key)
	return typ, err
}

// TTL returns the time key has left, 0 if it never expires, or ErrNotFound.
func (t *Tx) TTL(key string) (time.Duration, error) {
	typ, deadline, err := t.lookup(key)
	switch {
	case err != nil:
		return 0, err
	case typ == None:
		return 0, ErrNotFound
	case deadline == 0:
		return 0, nil
	}
	return time.Duration(max(deadline-now(), 1)), nil
}

// Delete removes key and reports whether it existed.
func (t *Tx) Delete(key string) (bool, error) {
	typ, _, err := t.lookup(key)
	if err != nil || typ == None {
		return false, err
	}
	if typ == String {
		t.del(recordKey(nsString, key))
	} else if err := t.drop(key); err != nil {
		return false, err
	}
	t.changes = append(t.changes, change{key, None, "del"})
	return true, nil
}

// Expire sets the time key has left; ttl <= 0 removes its expiry.
func (t *Tx) Expire(key string, ttl time.Duration) (bool, error) {
	deadline := deadlineAfter(ttl)
	v, _, ok, err := t.stringRecord(key)
	if err != nil {
		return false, err
	}
	if ok {
		t.putString(key, v, deadline)
		t.changes = append(t.changes, change{key, String, "expire"})
		return true, nil
	}
	m, ok, err := t.meta(key)
	if err != nil || !ok {
		return false, err
	}
	m.deadline = deadline
	if deadline != 0 {
		t.put(expiryKey(deadline, key), nil)
	}
	t.put(recordKey(nsMeta, key), m.encode())
	t.changes = append(t.changes, change{key, m.typ, "expire"})
	return true, nil
}

// ---- DB forms of the single-key operations ----

// Get returns the string at key, or ErrNotFound.
func (d *DB) Get(key string) ([]byte, error) {
	var buf [64]byte
	k := append(append(buf[:0], nsString), key...)
	raw, ok, err := d.store.Get(k)
	if err != nil {
		return nil, err
	}
	if ok {
		if v, _, live, err := d.decodeString(k, raw); err != nil || live {
			return v, err
		}
	}
	if d.holdsCollection(key) {
		return nil, d.read().wrongTypeOr(key, ErrNotFound)
	}
	return nil, ErrNotFound
}

func (d *DB) Set(key string, value []byte) error {
	return d.update(key, func(t *Tx) error { return t.Set(key, value) })
}

func (d *DB) SetWith(key string, value []byte, o SetOptions) (ok bool, err error) {
	err = d.update(key, func(t *Tx) error { ok, err = t.SetWith(key, value, o); return err })
	return ok, err
}

func (d *DB) IncrBy(key string, delta int64) (n int64, err error) {
	err = d.update(key, func(t *Tx) error { n, err = t.IncrBy(key, delta); return err })
	return n, err
}

func (d *DB) Append(key string, suffix []byte) (n int, err error) {
	err = d.update(key, func(t *Tx) error { n, err = t.Append(key, suffix); return err })
	return n, err
}

func (d *DB) Delete(key string) (ok bool, err error) {
	err = d.update(key, func(t *Tx) error { ok, err = t.Delete(key); return err })
	return ok, err
}

func (d *DB) Expire(key string, ttl time.Duration) (ok bool, err error) {
	err = d.update(key, func(t *Tx) error { ok, err = t.Expire(key, ttl); return err })
	return ok, err
}

func (d *DB) Type(key string) (Type, error)         { return d.read().Type(key) }
func (d *DB) TTL(key string) (time.Duration, error) { return d.read().TTL(key) }

// ---- multi-key ----

// Pair is a key and its value.
type Pair struct {
	Key   string
	Value []byte
}

// SetMany stores every pair atomically.
func (d *DB) SetMany(pairs []Pair) error {
	keys := make([]string, len(pairs))
	for i, p := range pairs {
		keys[i] = p.Key
	}
	return d.updateKeys(keys, func(t *Tx) error {
		t.pending = nil // blind writes: nothing is read back
		for _, p := range pairs {
			collection, err := t.isCollection(p.Key)
			if err != nil {
				return err
			}
			if collection {
				if err := t.drop(p.Key); err != nil {
					return err
				}
			}
			t.putString(p.Key, p.Value, 0)
			t.changes = append(t.changes, change{p.Key, String, "set"})
		}
		return nil
	})
}

// GetMany returns the values of keys, nil where a key holds no string.
func (d *DB) GetMany(keys ...string) ([][]byte, error) {
	out := make([][]byte, len(keys))
	t := d.read()
	for i, k := range keys {
		v, _, ok, err := t.stringRecord(k)
		if err != nil {
			return nil, err
		}
		if ok {
			out[i] = v
		}
	}
	return out, nil
}

// Scan calls fn for each live string whose key starts with prefix and sorts
// after `after`, in key order, until fn returns false.
func (d *DB) Scan(prefix, after string, fn func(key string, value []byte) bool) error {
	t := d.read()
	from := recordKey(nsString, prefix)
	if after >= prefix && after != "" {
		from = append(recordKey(nsString, after), 0)
	}
	var failed error
	err := t.scan(recordKey(nsString, prefix), from, func(k, raw []byte) bool {
		if len(raw) == 0 {
			return true
		}
		flags, body := raw[0], raw[1:]
		if flags&flagExpiry != 0 {
			if len(body) < 8 || int64(binary.BigEndian.Uint64(body)) <= now() {
				return true
			}
			body = body[8:]
		}
		if flags&flagEncrypted != 0 {
			if d.aead == nil {
				failed = errors.New("kv: value is encrypted and no key was given")
				return false
			}
			if body, failed = d.open(k, body); failed != nil {
				return false
			}
		}
		return fn(string(k[1:]), body)
	})
	return errors.Join(err, failed)
}

// Keys returns up to limit keys of any type that match the glob pattern and
// sort after `after`; pass the last one back to continue. limit <= 0 means all.
func (d *DB) Keys(pattern, after string, limit int) ([]string, error) {
	prefix := literalPrefix(pattern)
	t := d.read()
	var out []string
	for _, ns := range []byte{nsString, nsMeta} {
		from := recordKey(ns, prefix)
		if after != "" && after >= prefix {
			from = append(recordKey(ns, after), 0)
		}
		found := 0
		err := t.scan(recordKey(ns, prefix), from, func(k, raw []byte) bool {
			key := string(k[1:])
			if !Match(pattern, key) {
				return true
			}
			if typ, err := t.Type(key); err != nil || typ == None {
				return true
			}
			out = append(out, key)
			found++
			return limit <= 0 || found < limit
		})
		if err != nil {
			return nil, err
		}
	}
	slices.Sort(out)
	out = slices.Compact(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// Count returns the number of live keys. It walks the whole store.
func (d *DB) Count() (int, error) {
	keys, err := d.Keys("*", "", 0)
	return len(keys), err
}

// Clear deletes every key.
func (d *DB) Clear() error {
	return d.Atomic(func(t *Tx) error {
		var records [][]byte
		var keys []string
		for _, ns := range []byte{nsString, nsMeta, nsElement, nsExpiry} {
			if err := t.scan([]byte{ns}, nil, func(k, _ []byte) bool {
				records = append(records, slices.Clone(k))
				if ns == nsString || ns == nsMeta {
					keys = append(keys, string(k[1:]))
				}
				return true
			}); err != nil {
				return err
			}
		}
		for _, k := range records {
			t.del(k)
		}
		for _, k := range keys {
			t.changes = append(t.changes, change{k, None, "del"})
		}
		return nil
	})
}

// ---- expiry ----

func (d *DB) reapLoop(every time.Duration) {
	defer d.reaper.Done()
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-d.done:
			return
		case <-tick.C:
			for {
				n, err := d.Reap(1000)
				if err != nil || n < 1000 {
					break
				}
			}
		}
	}
}

// Reap reclaims up to limit expired entries and returns how many it examined.
func (d *DB) Reap(limit int) (int, error) {
	var due [][]byte
	it := d.store.NewIterator([]byte{nsExpiry}, expiryKey(now(), ""))
	for len(due) < limit && it.Next() {
		due = append(due, slices.Clone(it.Key()))
	}
	err := it.Err()
	it.Close()
	if err != nil {
		return 0, err
	}
	for _, entry := range due {
		key := string(entry[9:])
		err := d.update(key, func(t *Tx) error {
			t.del(entry)
			// The key may since have been rewritten with a later expiry, or
			// none: only what is expired now goes.
			raw, ok, err := t.get(recordKey(nsString, key))
			if err != nil {
				return err
			}
			if ok && len(raw) >= 9 && raw[0]&flagExpiry != 0 && int64(binary.BigEndian.Uint64(raw[1:])) <= now() {
				t.del(recordKey(nsString, key))
				t.changes = append(t.changes, change{key, None, "expired"})
			}
			raw, ok, err = t.get(recordKey(nsMeta, key))
			if err != nil {
				return err
			}
			if m, valid := decodeMeta(raw); ok && valid && m.expired() {
				if err := t.drop(key); err != nil {
					return err
				}
				t.changes = append(t.changes, change{key, None, "expired"})
			}
			return nil
		})
		if err != nil {
			return 0, err
		}
	}
	return len(due), nil
}
