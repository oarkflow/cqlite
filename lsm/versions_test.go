package lsm

import (
	"bytes"
	"fmt"
	"strconv"
	"testing"
)

// A heavily overwritten key leaves more versions in a table file than one block
// holds; lookups and range starts must still find the newest.
func TestNewestVersionAcrossBlocks(t *testing.T) {
	d, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	pad := bytes.Repeat([]byte("."), 100)
	for i := range 2000 {
		for _, k := range []string{"a", "hot", "z"} {
			if err := d.Put([]byte(k), append([]byte(strconv.Itoa(i)), pad...)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("1999%s", pad)
	for _, k := range []string{"a", "hot", "z"} {
		v, ok, err := d.Get([]byte(k))
		if err != nil || !ok || string(v) != want {
			t.Fatalf("Get(%s) = %.8s %v %v", k, v, ok, err)
		}
		it := d.NewIterator([]byte(k), nil)
		if !it.Next() || string(it.Key()) != k || string(it.Value()) != want {
			t.Fatalf("iterator at %s = %s %.8s", k, it.Key(), it.Value())
		}
		it.Close()
	}
}

// An iterator reads the live memtable: writes made after it was opened, during
// the walk, must stay invisible to it.
func TestIteratorIgnoresLaterWrites(t *testing.T) {
	d, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	const n = 500
	for i := range n {
		if err := d.Put(fmt.Appendf(nil, "k%04d", 2*i), []byte("old")); err != nil {
			t.Fatal(err)
		}
	}
	it := d.NewIterator(nil, nil)
	defer it.Close()
	done := make(chan error, 1)
	go func() {
		for i := range n {
			err := d.Put(fmt.Appendf(nil, "k%04d", 2*i+1), []byte("new"))
			if err == nil {
				err = d.Put(fmt.Appendf(nil, "k%04d", 2*i), []byte("new"))
			}
			if err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	got := 0
	for it.Next() {
		if string(it.Value()) != "old" || string(it.Key()) != fmt.Sprintf("k%04d", 2*got) {
			t.Fatalf("entry %d: %s=%s", got, it.Key(), it.Value())
		}
		got++
	}
	if err := <-done; err != nil || got != n {
		t.Fatalf("saw %d entries, err %v", got, err)
	}
}

func TestDirectoryIsExclusive(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{}); err != ErrLocked {
		t.Fatalf("second open: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if d, err = Open(dir, Options{}); err != nil {
		t.Fatal(err)
	}
	d.Close()
}
