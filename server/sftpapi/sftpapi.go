// Package sftpapi serves one objectstore bucket over SFTP, with a minimal
// SSH transport implemented from standard-library primitives only (no
// golang.org/x/crypto/ssh). It exists so real OpenSSH clients (sftp, and
// tools built on it such as rclone and backup software) can use the bucket
// as a filesystem.
//
// Negotiated algorithms, exactly: kex curve25519-sha256, host key
// ssh-ed25519, cipher aes256-gcm@openssh.com (AEAD, implicit MAC),
// compression none, password authentication, one session channel with the
// "sftp" subsystem, SFTP protocol version 3 plus the
// posix-rename@openssh.com extension.
//
// Not supported, by design: publickey auth, shell/exec/pty, forwarding,
// rekeying, symlinks. Paths map to bucket keys with the same
// directory-marker semantics as fsapi (WebDAV/FTP). Uploads spool to a temp
// file and publish atomically on close.
package sftpapi

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"sync"

	"github.com/oarkflow/cqlite/objectstore"
)

// Config selects the bucket exposed over SFTP.
type Config struct {
	Store  *objectstore.Store
	Bucket string
	// Password is the password any user must present. Empty accepts any
	// password (development only — never expose that beyond loopback).
	Password string
	// HostKey is the server's ed25519 host key. If nil, an ephemeral key
	// is generated at Listen time; clients will see a new host key on
	// every restart, so production callers should generate one once,
	// persist it (e.g. ed25519.PrivateKey bytes in a 0600 file), and
	// pass it here.
	HostKey ed25519.PrivateKey
}

// Server is a listening SFTP server.
type Server struct {
	cfg      Config
	hostKey  ed25519.PrivateKey
	listener net.Listener
	mu       sync.Mutex
	conns    map[net.Conn]struct{}
	closed   bool
	wg       sync.WaitGroup
}

// Listen starts serving SFTP on addr (e.g. "127.0.0.1:2222"; ":0" picks a
// free port, see Addr). The bucket is created if it does not exist.
func Listen(cfg Config, addr string) (*Server, error) {
	if cfg.Store == nil {
		return nil, errors.New("sftpapi: Config.Store is required")
	}
	if cfg.Bucket == "" {
		return nil, errors.New("sftpapi: Config.Bucket is required")
	}
	hostKey := cfg.HostKey
	if hostKey == nil {
		_, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, err
		}
		hostKey = key
	}
	if len(hostKey) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("sftpapi: HostKey must be %d bytes", ed25519.PrivateKeySize)
	}
	if err := cfg.Store.CreateBucket(context.Background(), cfg.Bucket); err != nil &&
		!errors.Is(err, objectstore.ErrBucketExists) {
		return nil, err
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s := &Server{
		cfg: cfg, hostKey: hostKey, listener: ln,
		conns: map[net.Conn]struct{}{},
	}
	s.wg.Add(1)
	go s.acceptLoop()
	return s, nil
}

// Addr returns the address the server is listening on.
func (s *Server) Addr() net.Addr { return s.listener.Addr() }

// HostPublicKey returns the server's host public key (for known_hosts).
func (s *Server) HostPublicKey() ed25519.PublicKey {
	return s.hostKey.Public().(ed25519.PublicKey)
}

// Close stops listening and drops active sessions. Idempotent.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	conns := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	err := s.listener.Close()
	for _, c := range conns {
		c.Close()
	}
	s.wg.Wait()
	return err
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			conn.Close()
			return
		}
		s.conns[conn] = struct{}{}
		s.mu.Unlock()
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer func() {
				s.mu.Lock()
				delete(s.conns, conn)
				s.mu.Unlock()
			}()
			c := &sshConn{
				conn:    conn,
				br:      bufio.NewReader(conn),
				cfg:     s.cfg,
				hostKey: s.hostKey,
			}
			c.serve()
		}()
	}
}
