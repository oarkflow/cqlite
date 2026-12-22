package btree

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"sort"
	"testing"
)

type model map[string]string

func (m model) clone() model {
	c := make(model, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

func check(t *testing.T, label string, tr *Tree, m model) {
	t.Helper()
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	i := 0
	tr.ViewScan(nil, nil, func(k, v []byte) bool {
		if i >= len(keys) || string(k) != keys[i] || string(v) != m[keys[i]] {
			t.Fatalf("%s: scan #%d got %q=%q", label, i, k, v)
		}
		i++
		return true
	})
	if i != len(keys) {
		t.Fatalf("%s: scan returned %d entries, want %d", label, i, len(keys))
	}
	for _, k := range keys {
		v, ok := tr.Get([]byte(k))
		if !ok || string(v) != m[k] {
			t.Fatalf("%s: Get(%q) = %q,%v", label, k, v, ok)
		}
	}
}

func key(i int) []byte { return []byte(fmt.Sprintf("k%06d", i)) }

// Forked trees diverge independently, whatever order they are written in.
func TestForkIsolation(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for _, order := range []int{4, 8, 64} {
		base := NewWithOrder(order)
		bm := model{}
		for i := 0; i < 2000; i++ {
			k := key(rng.Intn(3000))
			v := fmt.Sprint("v", i)
			base.Put(k, []byte(v))
			bm[string(k)] = v
		}
		trees := []*Tree{base}
		models := []model{bm}
		for round := 0; round < 40; round++ {
			src := rng.Intn(len(trees))
			trees = append(trees, trees[src].Fork())
			models = append(models, models[src].clone())
			for op := 0; op < 150; op++ {
				j := rng.Intn(len(trees))
				k := key(rng.Intn(3500))
				switch rng.Intn(4) {
				case 0, 1:
					v := fmt.Sprint("w", round, op)
					trees[j].Put(k, []byte(v))
					models[j][string(k)] = v
				case 2:
					got := trees[j].Delete(k)
					_, want := models[j][string(k)]
					if got != want {
						t.Fatalf("Delete(%s) = %v, want %v", k, got, want)
					}
					delete(models[j], string(k))
				case 3:
					if old, ok := models[j][string(k)]; ok && len(old) >= 1 {
						suffix := []byte("+x")
						if trees[j].AppendValue(k, nil, suffix) {
							models[j][string(k)] = old + "+x"
						}
					}
				}
			}
		}
		for i := range trees {
			check(t, fmt.Sprintf("order %d tree %d", order, i), trees[i], models[i])
		}
	}
}

// Range scans start and stop at the same places before and after a fork.
func TestForkScanRanges(t *testing.T) {
	tr := NewWithOrder(4)
	for i := 0; i < 500; i += 2 {
		tr.Put(key(i), []byte{byte(i)})
	}
	f := tr.Fork()
	f.Put(key(251), []byte{1})
	f.Delete(key(100))
	count := func(x *Tree, a, b int) int {
		n := 0
		x.ViewScan(key(a), key(b), func(_, _ []byte) bool { n++; return true })
		return n
	}
	if got := count(tr, 100, 120); got != 10 {
		t.Fatalf("original [100,120) = %d", got)
	}
	if got := count(f, 100, 120); got != 9 {
		t.Fatalf("fork [100,120) = %d", got)
	}
	if got := count(f, 250, 254); got != 3 {
		t.Fatalf("fork [250,254) = %d", got)
	}
	if got := count(tr, 250, 254); got != 2 {
		t.Fatalf("original [250,254) = %d", got)
	}
}

// PutInt64 entries share an arena; forks must not hand out the same bytes.
func TestForkPutInt64(t *testing.T) {
	a := New()
	for i := 0; i < 100; i++ {
		a.PutInt64(int64(i), i)
	}
	b := a.Fork()
	for i := 100; i < 200; i++ {
		a.PutInt64(int64(i), i)
		b.PutInt64(int64(i), i+1000)
	}
	read := func(x *Tree, k int64) int {
		var enc [8]byte
		binary.BigEndian.PutUint64(enc[:], uint64(k)^(uint64(1)<<63))
		v, ok := x.Get(enc[:])
		if !ok {
			return -1
		}
		return int(binary.LittleEndian.Uint64(v))
	}
	for i := 100; i < 200; i++ {
		if read(a, int64(i)) != i || read(b, int64(i)) != i+1000 {
			t.Fatalf("key %d: a=%d b=%d", i, read(a, int64(i)), read(b, int64(i)))
		}
	}
	_ = bytes.Equal
}

func TestForkIsConstantTime(t *testing.T) {
	tr := New()
	for i := 0; i < 200000; i++ {
		tr.PutInt64(int64(i), i)
	}
	allocs := testing.AllocsPerRun(20, func() { _ = tr.Fork() })
	if allocs > 2 {
		t.Fatalf("Fork allocates %.0f objects", allocs)
	}
}
