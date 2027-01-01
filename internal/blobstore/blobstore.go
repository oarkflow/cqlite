// Package blobstore is an append-only file of checksummed, optionally
// encrypted blobs: the home of stored index nodes and row chunks.
//
// Nothing is ever overwritten, so a blob that a committed root refers to stays
// readable whatever happens to later writes. The file has no root of its own:
// the caller commits refs atomically elsewhere, after Sync. Space held by
// superseded blobs is reclaimed by copying the live ones to a new file.
package blobstore

import (
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"sync"

	"github.com/oarkflow/cqlite/internal/btree"
)

const (
	magic     = "CQBLOBS1"
	recordHdr = 8 // length u32, crc u32
	flushAt   = 1 << 20
)

var table = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt reports a blob that does not match its checksum or key.
var ErrCorrupt = errors.New("cqlite: stored blob corrupt")

// Store implements btree.NodeStore.
type Store struct {
	mu       sync.RWMutex
	f        *os.File
	aead     cipher.AEAD
	written  int64  // bytes in the file
	pending  []byte // appended, not yet written
	readOnly bool

	movedFrom btree.NodeStore
	moved     map[int64]btree.Ref
}

// SetMoves records which of from's blobs this store holds copies of, for
// btree.Mover. The caller must exclude whoever writes to this store.
func (s *Store) SetMoves(from btree.NodeStore, moved map[int64]btree.Ref) {
	s.movedFrom, s.moved = from, moved
}

// Moves implements btree.Mover.
func (s *Store) Moves(from btree.NodeStore) map[int64]btree.Ref {
	if from != s.movedFrom {
		return nil
	}
	return s.moved
}

// Open opens or creates the file. aead, when not nil, encrypts every blob.
func Open(path string, aead cipher.AEAD, readOnly bool) (*Store, error) {
	flags := os.O_RDWR | os.O_CREATE
	if readOnly {
		flags = os.O_RDONLY
	}
	f, err := os.OpenFile(path, flags, 0o600)
	if err != nil {
		return nil, err
	}
	s := &Store{f: f, aead: aead, readOnly: readOnly}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	s.written = st.Size()
	if s.written == 0 && !readOnly {
		s.pending = []byte(magic)
		return s, nil
	}
	head := make([]byte, len(magic))
	if _, err := f.ReadAt(head, 0); err != nil || string(head) != magic {
		f.Close()
		return nil, fmt.Errorf("%w: %s is not a blob file", ErrCorrupt, path)
	}
	return s, nil
}

// Refresh makes Append go after what other handles have written. Call it, with
// writers of the file excluded, before appending.
func (s *Store) Refresh() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) > 0 {
		return s.flushLocked()
	}
	st, err := s.f.Stat()
	if err != nil {
		return err
	}
	s.written = st.Size()
	return nil
}

// Size is the file's length including blobs not yet written out.
func (s *Store) Size() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.written + int64(len(s.pending))
}

// Append adds a blob. It is durable only after Sync.
func (s *Store) Append(blob []byte) (btree.Ref, error) {
	if s.readOnly {
		return btree.Ref{}, errors.New("blob file is read-only")
	}
	if s.aead != nil {
		nonce := make([]byte, s.aead.NonceSize(), s.aead.NonceSize()+len(blob)+s.aead.Overhead())
		rand.Read(nonce)
		blob = s.aead.Seal(nonce, nonce, blob, nil)
	}
	if uint64(len(blob)) > 1<<31 {
		return btree.Ref{}, errors.New("blob too large")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ref := btree.Ref{Off: s.written + int64(len(s.pending)), Len: len(blob)}
	s.pending = binary.LittleEndian.AppendUint32(s.pending, uint32(len(blob)))
	s.pending = binary.LittleEndian.AppendUint32(s.pending, crc32.Checksum(blob, table))
	s.pending = append(s.pending, blob...)
	if len(s.pending) >= flushAt {
		if err := s.flushLocked(); err != nil {
			return btree.Ref{}, err
		}
	}
	return ref, nil
}

func (s *Store) flushLocked() error {
	if len(s.pending) == 0 {
		return nil
	}
	if _, err := s.f.WriteAt(s.pending, s.written); err != nil {
		return err // pending is kept: refs into it stay readable
	}
	s.written += int64(len(s.pending))
	s.pending = s.pending[:0]
	if cap(s.pending) > 2*flushAt {
		s.pending = nil
	}
	return nil
}

// Read returns a private copy of the blob at ref.
func (s *Store) Read(ref btree.Ref) ([]byte, error) {
	if ref.Off < int64(len(magic)) || ref.Len < 0 {
		return nil, ErrCorrupt
	}
	buf := make([]byte, recordHdr+ref.Len)
	s.mu.RLock()
	var err error
	// Refs past what this handle wrote may be another handle's: in the file.
	if at := ref.Off - s.written; at >= 0 && at+int64(len(buf)) <= int64(len(s.pending)) {
		copy(buf, s.pending[at:])
	} else {
		_, err = s.f.ReadAt(buf, ref.Off)
	}
	s.mu.RUnlock()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	blob := buf[recordHdr:]
	if int(binary.LittleEndian.Uint32(buf)) != ref.Len || binary.LittleEndian.Uint32(buf[4:]) != crc32.Checksum(blob, table) {
		return nil, ErrCorrupt
	}
	if s.aead == nil {
		return blob, nil
	}
	n := s.aead.NonceSize()
	if len(blob) < n {
		return nil, ErrCorrupt
	}
	out, err := s.aead.Open(blob[n:n], blob[:n], blob[n:], nil)
	if err != nil {
		return nil, ErrCorrupt
	}
	return out, nil
}

// Sync makes every appended blob durable.
func (s *Store) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.flushLocked(); err != nil {
		return err
	}
	return s.f.Sync()
}

// Close writes out what is pending, without syncing, and closes the file.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var err error
	if !s.readOnly {
		err = s.flushLocked()
	}
	return errors.Join(err, s.f.Close())
}
