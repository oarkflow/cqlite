package kv

import (
	"encoding/binary"
	"errors"
	"time"

	"github.com/oarkflow/cqlite/lsm"
)

// Named locks with a time to live. Each acquisition returns a fencing token
// that is larger than every token issued before it: give it to whatever the
// lock protects, and have that refuse a smaller one, so that a holder which
// stalled past its expiry cannot do harm.
//
// Lock records live apart from keys: no key command or Clear touches them.

const (
	nsLock  = 'l' // nsLock + name -> token, deadline
	nsFence = 'f' // the last token issued
)

var (
	ErrLocked  = errors.New("kv: lock is held")
	ErrNotHeld = errors.New("kv: lock is not held with this token")
)

func (d *DB) lockState(name string) (token uint64, deadline int64, err error) {
	raw, ok, err := d.store.Get(recordKey(nsLock, name))
	if err != nil || !ok || len(raw) != 16 {
		return 0, 0, err
	}
	token, deadline = binary.BigEndian.Uint64(raw), int64(binary.BigEndian.Uint64(raw[8:]))
	if deadline <= now() {
		return 0, 0, nil
	}
	return token, deadline, nil
}

func lockRecord(token uint64, ttl time.Duration) []byte {
	out := binary.BigEndian.AppendUint64(nil, token)
	return binary.BigEndian.AppendUint64(out, uint64(now()+int64(ttl)))
}

// Lock acquires name for ttl and returns its fencing token, or ErrLocked.
func (d *DB) Lock(name string, ttl time.Duration) (uint64, error) {
	if ttl <= 0 {
		return 0, errors.New("kv: a lock needs a positive time to live")
	}
	d.lockMu.Lock()
	defer d.lockMu.Unlock()
	held, _, err := d.lockState(name)
	if err != nil {
		return 0, err
	}
	if held != 0 {
		return 0, ErrLocked
	}
	fence := []byte{nsFence}
	raw, ok, err := d.store.Get(fence)
	if err != nil {
		return 0, err
	}
	token := uint64(1)
	if ok && len(raw) == 8 {
		token = binary.BigEndian.Uint64(raw) + 1
	}
	var b lsm.Batch
	b.Put(fence, binary.BigEndian.AppendUint64(nil, token))
	b.Put(recordKey(nsLock, name), lockRecord(token, ttl))
	return token, d.store.Write(&b)
}

// Renew extends a lock that is still held with token.
func (d *DB) Renew(name string, token uint64, ttl time.Duration) error {
	if ttl <= 0 {
		return errors.New("kv: a lock needs a positive time to live")
	}
	d.lockMu.Lock()
	defer d.lockMu.Unlock()
	held, _, err := d.lockState(name)
	if err != nil {
		return err
	}
	if token == 0 || held != token {
		return ErrNotHeld
	}
	return d.store.Put(recordKey(nsLock, name), lockRecord(token, ttl))
}

// Unlock releases a lock that is still held with token.
func (d *DB) Unlock(name string, token uint64) error {
	d.lockMu.Lock()
	defer d.lockMu.Unlock()
	held, _, err := d.lockState(name)
	if err != nil {
		return err
	}
	if token == 0 || held != token {
		return ErrNotHeld
	}
	return d.store.Delete(recordKey(nsLock, name))
}
