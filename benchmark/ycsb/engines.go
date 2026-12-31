package main

import (
	"bufio"
	"database/sql"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/oarkflow/cqlite/kv"
	"github.com/oarkflow/cqlite/server/redisapi"

	_ "github.com/mattn/go-sqlite3"
)

func openEngine(name, dir, tier string) (Store, func(), error) {
	d := filepath.Join(dir, name)
	if err := os.MkdirAll(d, 0o755); err != nil {
		return nil, nil, err
	}
	switch name {
	case "cqlite-kv":
		o := kv.Options{Sync: kv.SyncOff}
		if tier == "fsync" {
			o.Sync = kv.SyncData
		}
		db, err := kv.Open(d, o)
		if err != nil {
			return nil, nil, err
		}
		return &kvStore{db}, func() { db.Close() }, nil
	case "sqlite":
		sync := "NORMAL" // WAL+NORMAL survives a process crash
		if tier == "fsync" {
			sync = "FULL"
		}
		db, err := sql.Open("sqlite3", "file:"+filepath.Join(d, "k.db")+"?_journal_mode=WAL&_synchronous="+sync+"&_busy_timeout=10000")
		if err != nil {
			return nil, nil, err
		}
		db.SetMaxOpenConns(16)
		if _, err := db.Exec(`CREATE TABLE kv(k TEXT PRIMARY KEY, v BLOB) WITHOUT ROWID`); err != nil {
			return nil, nil, err
		}
		return &sqlStore{db}, func() { db.Close() }, nil
	case "redis":
		return startRedis(d, tier)
	case "cqlite-resp":
		o := kv.Options{Sync: kv.SyncOff}
		if tier == "fsync" {
			o.Sync = kv.SyncData
		}
		db, err := kv.Open(d, o)
		if err != nil {
			return nil, nil, err
		}
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, nil, err
		}
		srv := redisapi.New(db, redisapi.Options{})
		go srv.Serve(l)
		st := newResp(l.Addr().String())
		return st, func() { st.Close(); srv.Close(); db.Close() }, nil
	}
	return nil, nil, fmt.Errorf("unknown engine %q", name)
}

type kvStore struct{ db *kv.DB }

func (s *kvStore) Read(k string) ([]byte, bool, error) {
	var v []byte
	err := s.db.View(func(t *kv.Tx) error {
		var e error
		v, e = t.Get(k)
		return e
	})
	if err == kv.ErrNotFound {
		return nil, false, nil
	}
	return v, err == nil, err
}
func (s *kvStore) Update(k string, v []byte) error {
	return s.db.Update([]string{k}, func(t *kv.Tx) error { return t.Set(k, v) })
}
func (s *kvStore) Close() error { return nil }

type sqlStore struct{ db *sql.DB }

func (s *sqlStore) Read(k string) ([]byte, bool, error) {
	var v []byte
	err := s.db.QueryRow(`SELECT v FROM kv WHERE k=?`, k).Scan(&v)
	if err == sql.ErrNoRows {
		return nil, false, nil
	}
	return v, err == nil, err
}
func (s *sqlStore) Update(k string, v []byte) error {
	_, err := s.db.Exec(`INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v`, k, v)
	return err
}
func (s *sqlStore) Close() error { return nil }

// respStore speaks RESP2 over a small connection pool.
type respStore struct {
	addr string
	pool chan *respConn
	mu   sync.Mutex
	all  []*respConn
}
type respConn struct {
	c net.Conn
	r *bufio.Reader
}

func newResp(addr string) *respStore { return &respStore{addr: addr, pool: make(chan *respConn, 64)} }

func (s *respStore) get() (*respConn, error) {
	select {
	case c := <-s.pool:
		return c, nil
	default:
	}
	c, err := net.Dial("tcp", s.addr)
	if err != nil {
		return nil, err
	}
	rc := &respConn{c, bufio.NewReaderSize(c, 4096)}
	s.mu.Lock()
	s.all = append(s.all, rc)
	s.mu.Unlock()
	return rc, nil
}

func (s *respStore) do(args ...[]byte) ([]byte, bool, error) {
	c, err := s.get()
	if err != nil {
		return nil, false, err
	}
	buf := []byte("*" + strconv.Itoa(len(args)) + "\r\n")
	for _, a := range args {
		buf = append(buf, "$"+strconv.Itoa(len(a))+"\r\n"...)
		buf = append(append(buf, a...), "\r\n"...)
	}
	if _, err := c.c.Write(buf); err != nil {
		c.c.Close()
		return nil, false, err
	}
	line, err := c.r.ReadString('\n')
	if err != nil {
		c.c.Close()
		return nil, false, err
	}
	var out []byte
	found := true
	switch line[0] {
	case '+', ':':
	case '$':
		n, _ := strconv.Atoi(line[1 : len(line)-2])
		if n < 0 {
			found = false
		} else {
			out = make([]byte, n+2)
			if _, err := readFull(c.r, out); err != nil {
				c.c.Close()
				return nil, false, err
			}
			out = out[:n]
		}
	default:
		s.pool <- c
		return nil, false, fmt.Errorf("resp: %s", line)
	}
	s.pool <- c
	return out, found, nil
}

func readFull(r *bufio.Reader, b []byte) (int, error) {
	n := 0
	for n < len(b) {
		m, err := r.Read(b[n:])
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

func (s *respStore) Read(k string) ([]byte, bool, error) {
	return s.do([]byte("GET"), []byte(k))
}
func (s *respStore) Update(k string, v []byte) error {
	_, _, err := s.do([]byte("SET"), []byte(k), v)
	return err
}
func (s *respStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.all {
		c.c.Close()
	}
	return nil
}

func startRedis(dir, tier string) (Store, func(), error) {
	bin, err := exec.LookPath("redis-server")
	if err != nil {
		return nil, nil, err
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, nil, err
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	fsync := "everysec" // survives a process crash (write() per cycle), not power loss
	if tier == "fsync" {
		fsync = "always"
	}
	cmd := exec.Command(bin, "--port", strconv.Itoa(port), "--bind", "127.0.0.1", "--dir", dir,
		"--save", "", "--appendonly", "yes", "--appendfsync", fsync)
	if err := cmd.Start(); err != nil {
		return nil, nil, err
	}
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	for i := 0; i < 50; i++ {
		if c, err := net.Dial("tcp", addr); err == nil {
			c.Close()
			st := newResp(addr)
			return st, func() { st.Close(); cmd.Process.Kill(); cmd.Wait() }, nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	cmd.Process.Kill()
	return nil, nil, fmt.Errorf("redis-server did not start")
}
