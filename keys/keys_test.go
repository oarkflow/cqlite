package keys

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestRingRotateDestroyAndMaster(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ring")
	master := bytes.Repeat([]byte{1}, 32)
	r, err := Open(path, master)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Seal("db", []byte("x"), nil); !errors.Is(err, ErrNoKey) {
		t.Fatal(err)
	}
	r.Rotate("db")
	r.Rotate("subject/ann")
	old, err := r.Seal("db", []byte("first"), []byte("row1"))
	if err != nil {
		t.Fatal(err)
	}
	ann, _ := r.Seal("subject/ann", []byte("ann's data"), nil)
	if v, _ := r.Rotate("db"); v != 2 {
		t.Fatal(v)
	}
	next := bytes.Repeat([]byte{2}, 32)
	if err := r.ChangeMaster(next); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(path, master); !errors.Is(err, ErrCorrupt) {
		t.Fatal("old master still opens the ring", err)
	}
	if r, err = Open(path, next); err != nil {
		t.Fatal(err)
	}
	if got, err := r.Unseal("db", old, []byte("row1")); err != nil || string(got) != "first" {
		t.Fatal(string(got), err)
	}
	if _, err := r.Unseal("db", old, []byte("row2")); !errors.Is(err, ErrCorrupt) {
		t.Fatal("moved to another row", err)
	}
	if err := r.Retire("db", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Unseal("db", old, []byte("row1")); !errors.Is(err, ErrNoKey) {
		t.Fatal(err)
	}
	if err := r.Destroy("subject/ann"); err != nil {
		t.Fatal(err)
	}
	r, _ = Open(path, next)
	if _, err := r.Unseal("subject/ann", ann, nil); !errors.Is(err, ErrNoKey) {
		t.Fatal("readable after destroy", err)
	}
	left, _ := filepath.Glob(filepath.Join(filepath.Dir(path), ".ring-*"))
	if info, _ := os.Stat(path); info.Mode().Perm()&0o077 != 0 || len(left) != 0 {
		t.Fatal(info.Mode(), left)
	}
}

func TestShamir(t *testing.T) {
	for a := 1; a < 256; a++ {
		if mul(byte(a), inverse(byte(a))) != 1 {
			t.Fatal("no inverse for", a)
		}
	}
	// FIPS 197 worked example: {57} x {83} = {c1}.
	if mul(0x57, 0x83) != 0xc1 {
		t.Fatal("multiplication")
	}
	secret := []byte("a 32 byte master key goes here!!")
	shares, err := Split(secret, 3, 5)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 5 {
		for j := i + 1; j < 5; j++ {
			if two, _ := Combine([][]byte{shares[i], shares[j]}); bytes.Equal(two, secret) {
				t.Fatal("two of three shares were enough")
			}
			for k := j + 1; k < 5; k++ {
				got, err := Combine([][]byte{shares[k], shares[i], shares[j]})
				if err != nil || !bytes.Equal(got, secret) {
					t.Fatal(i, j, k, err)
				}
			}
		}
	}
	if _, err := Combine([][]byte{shares[0], shares[0]}); err == nil {
		t.Fatal("repeated share accepted")
	}
}
