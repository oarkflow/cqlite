package badgerbench

import (
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"sync"

	badger "github.com/dgraph-io/badger/v4"
	_ "github.com/mattn/go-sqlite3"
	_ "github.com/oarkflow/cqlite/driver"
)

type store interface {
	Put(k, v []byte) error
	PutBatch(keys, vals [][]byte) error
	Get(k []byte) (bool, error)
	Scan(from []byte, limit int) (int, error) // limit 0 means everything
	ReadModifyWrite(k, v []byte) error
	Delete(k []byte) error
	Close() error
}

type engine struct {
	name string
	open func(dir string, durable bool) (store, error)
}

var engines = []engine{
	{"sqlite", openSQLite},
	{"badger", openBadger},
	{"cqlite", openCQLite},
	{"cqlite-kv", openCQLiteKV},
}

// --- Badger ---

type badgerStore struct{ db *badger.DB }

func openBadger(dir string, durable bool) (store, error) {
	db, err := badger.Open(badger.DefaultOptions(filepath.Join(dir, "badger")).
		WithSyncWrites(durable).WithLogger(nil))
	if err != nil {
		return nil, err
	}
	return badgerStore{db}, nil
}

func (s badgerStore) Put(k, v []byte) error {
	return s.db.Update(func(t *badger.Txn) error { return t.Set(k, v) })
}

func (s badgerStore) PutBatch(keys, vals [][]byte) error {
	return s.db.Update(func(t *badger.Txn) error {
		for i := range keys {
			if err := t.Set(keys[i], vals[i]); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s badgerStore) Get(k []byte) (found bool, err error) {
	err = s.db.View(func(t *badger.Txn) error {
		it, err := t.Get(k)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		found = true
		_, err = it.ValueCopy(nil)
		return err
	})
	return found, err
}

func (s badgerStore) Scan(from []byte, limit int) (n int, err error) {
	err = s.db.View(func(t *badger.Txn) error {
		o := badger.DefaultIteratorOptions
		// Small values live in the LSM tree, so prefetch only adds overhead.
		o.PrefetchValues = false
		it := t.NewIterator(o)
		defer it.Close()
		var buf []byte
		for it.Seek(from); it.Valid() && (limit == 0 || n < limit); it.Next() {
			var err error
			if buf, err = it.Item().ValueCopy(buf); err != nil {
				return err
			}
			n++
		}
		return nil
	})
	return n, err
}

func (s badgerStore) ReadModifyWrite(k, v []byte) error {
	for {
		err := s.db.Update(func(t *badger.Txn) error {
			it, err := t.Get(k)
			if err != nil {
				return err
			}
			if _, err := it.ValueCopy(nil); err != nil {
				return err
			}
			return t.Set(k, v)
		})
		if !errors.Is(err, badger.ErrConflict) {
			return err
		}
	}
}

func (s badgerStore) Delete(k []byte) error {
	return s.db.Update(func(t *badger.Txn) error { return t.Delete(k) })
}

func (s badgerStore) Close() error { return s.db.Close() }

// --- SQL engines (SQLite and cQlite share this code) ---

type sqlStore struct {
	// writer serializes writes for SQLite, which allows only one at a time;
	// without it, contending writers sleep in busy_timeout.
	writer sync.Locker

	db                              *sql.DB
	put, get, scan, scanAll, delete *sql.Stmt
}

func openSQLite(dir string, durable bool) (store, error) {
	mode := "NORMAL" // WAL+NORMAL: survives a process crash, not power loss
	if durable {
		mode = "FULL"
	}
	dsn := "file:" + filepath.Join(dir, "sqlite.db") +
		"?_journal_mode=WAL&_busy_timeout=30000&_txlock=immediate&_synchronous=" + mode
	return openSQL("sqlite3", dsn, &sync.Mutex{})
}

// openSQLiteFullFsync makes SQLite flush the drive cache on macOS
// (F_FULLFSYNC), as Go's File.Sync does.
func openSQLiteFullFsync(dir string, _ bool) (store, error) {
	dsn := "file:" + filepath.Join(dir, "sqlite.db") +
		"?_journal_mode=WAL&_busy_timeout=30000&_txlock=immediate&_synchronous=FULL"
	return openSQL("sqlite3_fullfsync", dsn, &sync.Mutex{})
}

// memoryLimit is CQLITE_MEMORY_MB as a DSN option; unset means no limit.
func memoryLimit() string {
	if mb := env("CQLITE_MEMORY_MB", 0); mb > 0 {
		return "&memory_limit=" + strconv.Itoa(mb<<20)
	}
	return ""
}

func openCQLite(dir string, durable bool) (store, error) {
	mode := "NORMAL"
	if durable {
		mode = "FULL"
	}
	return openSQL("cqlite", "file:"+filepath.Join(dir, "cqlite.cqd")+
		"?mode=rwc&journal_mode=wal&busy_timeout=30000&synchronous="+mode+memoryLimit(), noLock{})
}

type noLock struct{}

func (noLock) Lock()   {}
func (noLock) Unlock() {}

func openSQL(driver, dsn string, writer sync.Locker) (store, error) {
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(16)
	s := &sqlStore{db: db, writer: writer}
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v BLOB) WITHOUT ROWID`); err != nil {
		return nil, err
	}
	for _, p := range []struct {
		dst **sql.Stmt
		q   string
	}{
		{&s.put, `INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v`},
		{&s.get, `SELECT v FROM kv WHERE k=?`},
		{&s.scan, `SELECT v FROM kv WHERE k>=? ORDER BY k LIMIT ?`},
		{&s.scanAll, `SELECT v FROM kv`},
		{&s.delete, `DELETE FROM kv WHERE k=?`},
	} {
		if *p.dst, err = db.Prepare(p.q); err != nil {
			return nil, fmt.Errorf("%s: %w", p.q, err)
		}
	}
	return s, nil
}

func (s *sqlStore) Put(k, v []byte) error {
	s.writer.Lock()
	defer s.writer.Unlock()
	_, err := s.put.Exec(string(k), v)
	return err
}

func (s *sqlStore) PutBatch(keys, vals [][]byte) error {
	s.writer.Lock()
	defer s.writer.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	st := tx.Stmt(s.put)
	for i := range keys {
		if _, err := st.Exec(string(keys[i]), vals[i]); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *sqlStore) Get(k []byte) (bool, error) {
	var v []byte
	err := s.get.QueryRow(string(k)).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (s *sqlStore) Scan(from []byte, limit int) (int, error) {
	var rows *sql.Rows
	var err error
	if limit == 0 {
		rows, err = s.scanAll.Query()
	} else {
		rows, err = s.scan.Query(string(from), limit)
	}
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	n := 0
	var v []byte
	for rows.Next() {
		if err := rows.Scan(&v); err != nil {
			return n, err
		}
		n++
	}
	return n, rows.Err()
}

func (s *sqlStore) ReadModifyWrite(k, v []byte) error {
	s.writer.Lock()
	defer s.writer.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var old []byte
	if err := tx.Stmt(s.get).QueryRow(string(k)).Scan(&old); err != nil {
		return err
	}
	if len(old) == 0 {
		return errors.New("empty value")
	}
	if _, err := tx.Stmt(s.put).Exec(string(k), v); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *sqlStore) Delete(k []byte) error {
	s.writer.Lock()
	defer s.writer.Unlock()
	_, err := s.delete.Exec(string(k))
	return err
}

func (s *sqlStore) Close() error { return s.db.Close() }
