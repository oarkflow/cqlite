package sealedbackup

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/oarkflow/cqlite/kv"
)

func TestBackupRestoreTamper(t *testing.T) {
	src := t.TempDir()
	db, err := kv.Open(filepath.Join(src, "kv"), kv.Options{})
	if err != nil {
		t.Fatal(err)
	}
	db.Set("k", []byte("v"))
	db.Close()
	os.WriteFile(filepath.Join(src, "note"), []byte("hello"), 0o600)
	key := bytes.Repeat([]byte{7}, 32)
	var b bytes.Buffer
	if err := Create(&b, src, key); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "backup")
	os.WriteFile(file, b.Bytes(), 0o600)
	out := filepath.Join(t.TempDir(), "restored")
	if err := Restore(file, out, key); err != nil {
		t.Fatal(err)
	}
	if db, err = kv.Open(filepath.Join(out, "kv"), kv.Options{}); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if v, err := db.Get("k"); err != nil || string(v) != "v" {
		t.Fatal(string(v), err)
	}
	for _, at := range []int{0, 100, b.Len() / 2, b.Len() - 1} {
		bad := bytes.Clone(b.Bytes())
		bad[at] ^= 1
		os.WriteFile(file, bad, 0o600)
		empty := filepath.Join(t.TempDir(), "x")
		if err := Restore(file, empty, key); !errors.Is(err, ErrTampered) {
			t.Fatal(at, err)
		}
		if _, err := os.Stat(empty); err == nil {
			t.Fatal("wrote before verifying")
		}
	}
	os.WriteFile(file, b.Bytes()[:b.Len()-10], 0o600)
	if err := Verify(file, key); !errors.Is(err, ErrTampered) {
		t.Fatal(err)
	}
}
