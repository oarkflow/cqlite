// Package keys manages encryption keys: named data keys with versions, wrapped
// by a master key that comes from outside, rotated without rewriting data, and
// destroyed to make what they encrypted unreadable.
//
// A ring is one file, replaced atomically, so a crash leaves the old ring or
// the new one. One process owns a ring at a time.
//
// Destroying a key removes it from the ring file. It does not reach backups of
// that file or blocks a disk has not reused: keep ring backups as short-lived as
// the erasure promise requires.
package keys

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
)

var (
	// ErrNoKey reports a key or version the ring does not hold, which after
	// Destroy is how encrypted data stays unreadable.
	ErrNoKey   = errors.New("keys: no such key")
	ErrCorrupt = errors.New("keys: wrong key or altered data")
)

type entry struct {
	Current  uint32            `json:"current"`
	Versions map[uint32][]byte `json:"versions"` // wrapped by the master key
}

// Ring is an open key ring.
type Ring struct {
	mu     sync.RWMutex
	path   string
	master cipher.AEAD
	keys   map[string]*entry
}

func gcm(key []byte) (cipher.AEAD, error) {
	if len(key) != 32 {
		return nil, errors.New("keys: a key has 32 bytes")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

func seal(a cipher.AEAD, plain, aad []byte) ([]byte, error) {
	nonce := make([]byte, a.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return a.Seal(nonce, nonce, plain, aad), nil
}

func open(a cipher.AEAD, sealed, aad []byte) ([]byte, error) {
	if len(sealed) < a.NonceSize() {
		return nil, ErrCorrupt
	}
	out, err := a.Open(nil, sealed[:a.NonceSize()], sealed[a.NonceSize():], aad)
	if err != nil {
		return nil, ErrCorrupt
	}
	return out, nil
}

// wrapAAD ties a wrapped key to its place, so that entries cannot be swapped.
func wrapAAD(name string, version uint32) []byte {
	return fmt.Appendf(nil, "cqlite-key\x00%s\x00%d", name, version)
}

// Open reads the ring at path, or starts an empty one, under a 32-byte master
// key.
func Open(path string, master []byte) (*Ring, error) {
	a, err := gcm(master)
	if err != nil {
		return nil, err
	}
	r := &Ring{path: path, master: a, keys: map[string]*entry{}}
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return r, r.save()
	}
	if err != nil {
		return nil, err
	}
	var file struct {
		Check []byte            `json:"check"`
		Keys  map[string]*entry `json:"keys"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	if _, err := open(a, file.Check, []byte("check")); err != nil {
		return nil, err
	}
	if file.Keys != nil {
		r.keys = file.Keys
	}
	return r, nil
}

// save writes the ring. Caller holds mu, or is the only owner.
func (r *Ring) save() error {
	check, err := seal(r.master, nil, []byte("check"))
	if err != nil {
		return err
	}
	raw, err := json.Marshal(map[string]any{"check": check, "keys": r.keys})
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(r.path), ".ring-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(raw)
	if err == nil {
		err = tmp.Sync()
	}
	if err = errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), r.path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(r.path))
	if err != nil {
		return err
	}
	defer dir.Close()
	_ = dir.Sync() // not supported everywhere
	return nil
}

// change applies fn to a copy of the keys and keeps it only if it is saved.
func (r *Ring) change(fn func(map[string]*entry) error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	next := make(map[string]*entry, len(r.keys))
	for name, e := range r.keys {
		next[name] = &entry{Current: e.Current, Versions: maps.Clone(e.Versions)}
	}
	if err := fn(next); err != nil {
		return err
	}
	old := r.keys
	r.keys = next
	if err := r.save(); err != nil {
		r.keys = old
		return err
	}
	return nil
}

func (r *Ring) newVersion(e *entry, name string) error {
	key := make([]byte, 32)
	defer clear(key)
	if _, err := rand.Read(key); err != nil {
		return err
	}
	wrapped, err := seal(r.master, key, wrapAAD(name, e.Current+1))
	if err != nil {
		return err
	}
	e.Current++
	e.Versions[e.Current] = wrapped
	return nil
}

// Rotate adds a new version of a key, creating the key if needed. Data sealed
// before stays readable; new data uses the new version.
func (r *Ring) Rotate(name string) (version uint32, err error) {
	err = r.change(func(keys map[string]*entry) error {
		e := keys[name]
		if e == nil {
			e = &entry{Versions: map[uint32][]byte{}}
			keys[name] = e
		}
		err := r.newVersion(e, name)
		version = e.Current
		return err
	})
	return version, err
}

// Retire forgets old versions below keepFrom. What they sealed must have been
// resealed first.
func (r *Ring) Retire(name string, keepFrom uint32) error {
	return r.change(func(keys map[string]*entry) error {
		e := keys[name]
		if e == nil {
			return ErrNoKey
		}
		if keepFrom > e.Current {
			return errors.New("keys: the current version cannot be retired")
		}
		for v := range e.Versions {
			if v < keepFrom {
				delete(e.Versions, v)
			}
		}
		return nil
	})
}

// Destroy removes a key with all its versions.
func (r *Ring) Destroy(name string) error {
	return r.change(func(keys map[string]*entry) error {
		if keys[name] == nil {
			return ErrNoKey
		}
		delete(keys, name)
		return nil
	})
}

// Names lists the keys held.
func (r *Ring) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return slices.Sorted(maps.Keys(r.keys))
}

// ChangeMaster rewraps every key under a new master key, atomically.
func (r *Ring) ChangeMaster(master []byte) error {
	next, err := gcm(master)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	rewrapped := map[string]*entry{}
	for name, e := range r.keys {
		n := &entry{Current: e.Current, Versions: map[uint32][]byte{}}
		for v, w := range e.Versions {
			key, err := open(r.master, w, wrapAAD(name, v))
			if err != nil {
				return err
			}
			n.Versions[v], err = seal(next, key, wrapAAD(name, v))
			clear(key)
			if err != nil {
				return err
			}
		}
		rewrapped[name] = n
	}
	oldKeys, oldMaster := r.keys, r.master
	r.keys, r.master = rewrapped, next
	if err := r.save(); err != nil {
		r.keys, r.master = oldKeys, oldMaster
		return err
	}
	return nil
}

func (r *Ring) data(name string, version uint32) (cipher.AEAD, uint32, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	e := r.keys[name]
	if e == nil {
		return nil, 0, ErrNoKey
	}
	if version == 0 {
		version = e.Current
	}
	w, ok := e.Versions[version]
	if !ok {
		return nil, 0, ErrNoKey
	}
	key, err := open(r.master, w, wrapAAD(name, version))
	if err != nil {
		return nil, 0, err
	}
	defer clear(key)
	a, err := gcm(key)
	return a, version, err
}

// Seal encrypts with the current version of a key. context is authenticated
// but not stored: give the same to Unseal (a row id, say) so that sealed
// values cannot be moved around.
func (r *Ring) Seal(name string, plain, context []byte) ([]byte, error) {
	a, v, err := r.data(name, 0)
	if err != nil {
		return nil, err
	}
	sealed, err := seal(a, plain, context)
	if err != nil {
		return nil, err
	}
	return append(binary.BigEndian.AppendUint32(nil, v), sealed...), nil
}

// Unseal decrypts what Seal made.
func (r *Ring) Unseal(name string, sealed, context []byte) ([]byte, error) {
	if len(sealed) < 4 {
		return nil, ErrCorrupt
	}
	v := binary.BigEndian.Uint32(sealed)
	if v == 0 {
		return nil, ErrCorrupt
	}
	a, _, err := r.data(name, v)
	if err != nil {
		return nil, err
	}
	return open(a, sealed[4:], context)
}
