package badgerbench

import (
	"errors"
	"path/filepath"

	"github.com/oarkflow/cqlite/kv"
)

// cQlite's key-value package: no SQL layer, the closest match for Badger.
type kvStore struct{ db *kv.DB }

func openCQLiteKV(dir string, durable bool) (store, error) {
	o := kv.Options{Sync: kv.SyncOff} // survives a process crash, like the others
	if durable {
		o.Sync = kv.SyncData
	}
	db, err := kv.Open(filepath.Join(dir, "kv"), o)
	if err != nil {
		return nil, err
	}
	return kvStore{db}, nil
}

func (s kvStore) Put(k, v []byte) error { return s.db.Set(string(k), v) }

func (s kvStore) PutBatch(keys, vals [][]byte) error {
	pairs := make([]kv.Pair, len(keys))
	for i := range keys {
		pairs[i] = kv.Pair{Key: string(keys[i]), Value: vals[i]}
	}
	return s.db.SetMany(pairs)
}

func (s kvStore) Get(k []byte) (bool, error) {
	_, err := s.db.Get(string(k))
	if errors.Is(err, kv.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// Scan starts after from (kv's cursor is exclusive) and copies each value, as
// the Badger engine does.
func (s kvStore) Scan(from []byte, limit int) (n int, err error) {
	var buf []byte
	err = s.db.Scan("", string(from), func(_ string, v []byte) bool {
		buf = append(buf[:0], v...)
		n++
		return limit == 0 || n < limit
	})
	return n, err
}

func (s kvStore) ReadModifyWrite(k, v []byte) error {
	key := string(k)
	return s.db.Update([]string{key}, func(t *kv.Tx) error {
		if _, err := t.Get(key); err != nil {
			return err
		}
		return t.Set(key, v)
	})
}

func (s kvStore) Delete(k []byte) error {
	_, err := s.db.Delete(string(k))
	return err
}

func (s kvStore) Close() error { return s.db.Close() }
