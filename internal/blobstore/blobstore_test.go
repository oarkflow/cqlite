package blobstore

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/oarkflow/cqlite/internal/btree"
)

func TestRoundTripReopenEncryptAndCorruption(t *testing.T) {
	block, _ := aes.NewCipher(bytes.Repeat([]byte{1}, 32))
	gcm, _ := cipher.NewGCM(block)
	for _, aead := range []cipher.AEAD{nil, gcm} {
		path := filepath.Join(t.TempDir(), "b")
		s, err := Open(path, aead, false)
		if err != nil {
			t.Fatal(err)
		}
		var refs []btree.Ref
		var want [][]byte
		for i := range 3000 { // crosses the flush threshold
			b := bytes.Repeat([]byte(fmt.Sprintf("SECRET%06d", i)), 1+i%90)
			r, err := s.Append(b)
			if err != nil {
				t.Fatal(err)
			}
			refs, want = append(refs, r), append(want, b)
		}
		check := func(s *Store) {
			t.Helper()
			for i, r := range refs {
				got, err := s.Read(r)
				if err != nil || !bytes.Equal(got, want[i]) {
					t.Fatal(i, err)
				}
			}
		}
		check(s) // some still pending
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		s.Close()
		raw, _ := os.ReadFile(path)
		if aead != nil && bytes.Contains(raw, []byte("SECRET")) {
			t.Fatal("plaintext in an encrypted file")
		}
		s, err = Open(path, aead, false)
		if err != nil {
			t.Fatal(err)
		}
		check(s)
		last, _ := s.Append([]byte("after reopen"))
		s.Sync()
		if got, err := s.Read(last); err != nil || string(got) != "after reopen" {
			t.Fatal(got, err)
		}
		s.Close()
		raw, _ = os.ReadFile(path)
		raw[refs[10].Off+recordHdr+3] ^= 1
		os.WriteFile(path, raw, 0o600)
		s, _ = Open(path, aead, true)
		if _, err := s.Read(refs[10]); !errors.Is(err, ErrCorrupt) {
			t.Fatal("corruption not detected", err)
		}
		if _, err := s.Read(btree.Ref{Off: int64(len(raw)) + 10, Len: 5}); !errors.Is(err, ErrCorrupt) {
			t.Fatal("out of range ref", err)
		}
		s.Close()
	}
}
