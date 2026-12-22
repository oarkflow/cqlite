package lsm

import (
	"fmt"
	"hash/fnv"
	"testing"
)

// The inlined FNV-1a must produce identical hashes to hash/fnv, or existing
// SSTable bloom filters would stop matching.
func TestBloomHashesMatchFNV(t *testing.T) {
	for _, k := range []string{"", "a", "key-000000001", "a longer key with spaces and \x00\xff bytes"} {
		h := fnv.New64a()
		h.Write([]byte(k))
		want := h.Sum64()
		got, _ := bloomHashes([]byte(k))
		if got != want {
			t.Fatalf("bloomHashes(%q) = %d, fnv = %d", k, got, want)
		}
	}
}

// Iterator Key/Value slices retained across Next must stay valid, and
// repeated Gets through the block cache must stay correct.
func TestIteratorRetainedSlicesAndBlockCache(t *testing.T) {
	d, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	var b Batch
	for i := 0; i < 20000; i++ {
		b.Put([]byte(fmt.Sprintf("k%06d", i)), []byte(fmt.Sprintf("v%06d", i)))
		if b.Len() == 1000 {
			if err := d.Write(&b); err != nil {
				t.Fatal(err)
			}
			b = Batch{}
		}
	}
	if err := d.Write(&b); err != nil {
		t.Fatal(err)
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	for round := 0; round < 3; round++ {
		for i := 0; i < 20000; i += 977 {
			v, ok, err := d.Get([]byte(fmt.Sprintf("k%06d", i)))
			if err != nil || !ok || string(v) != fmt.Sprintf("v%06d", i) {
				t.Fatalf("round %d get %d: %q %v %v", round, i, v, ok, err)
			}
		}
	}
	it := d.NewIterator(nil, nil)
	defer it.Close()
	var keys [][]byte
	var vals [][]byte
	for it.Next() {
		keys = append(keys, it.Key())
		vals = append(vals, it.Value())
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if len(keys) != 20000 {
		t.Fatalf("scanned %d keys", len(keys))
	}
	for i := range keys {
		if string(keys[i]) != fmt.Sprintf("k%06d", i) || string(vals[i]) != fmt.Sprintf("v%06d", i) {
			t.Fatalf("retained slice %d corrupted: %q=%q", i, keys[i], vals[i])
		}
	}
}

// Arena-carved copies must keep copy semantics: mutating the caller's
// slices after Put, and overwriting keys after retaining iterator slices,
// must not change what was stored or retained.
func TestArenaCopySemantics(t *testing.T) {
	d, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	var b Batch
	key := []byte("k1")
	val := []byte("v1")
	b.Put(key, val)
	key[1], val[1] = 'X', 'X'
	if err := d.Write(&b); err != nil {
		t.Fatal(err)
	}
	if v, ok, _ := d.Get([]byte("k1")); !ok || string(v) != "v1" {
		t.Fatalf("stored value mutated through caller slice: %q %v", v, ok)
	}
	for i := 0; i < 5000; i++ {
		d.Put([]byte(fmt.Sprintf("k%05d", i)), []byte(fmt.Sprintf("v%05d", i)))
	}
	it := d.NewIterator(nil, nil)
	var keys, vals [][]byte
	for it.Next() {
		keys = append(keys, it.Key())
		vals = append(vals, it.Value())
	}
	it.Close()
	// Overwrite everything and flush; retained slices must not move.
	for i := 0; i < 5000; i++ {
		d.Put([]byte(fmt.Sprintf("k%05d", i)), []byte("overwritten"))
	}
	d.Flush()
	if len(keys) != 5001 {
		t.Fatalf("scanned %d keys", len(keys))
	}
	for i := range keys {
		want := "v1" // k1 sorts after k04999
		if i < 5000 {
			want = fmt.Sprintf("v%05d", i)
		}
		if string(vals[i]) != want {
			t.Fatalf("retained %q = %q, want %q", keys[i], vals[i], want)
		}
	}
}
