package btree

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
)

type memStore struct {
	mu     sync.Mutex
	blobs  [][]byte
	reads  int
	writes int
}

func (m *memStore) Append(b []byte) (Ref, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.writes++
	m.blobs = append(m.blobs, append([]byte(nil), b...))
	return Ref{Off: int64(len(m.blobs) - 1), Len: len(b)}, nil
}

func (m *memStore) Read(r Ref) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reads++
	return m.blobs[r.Off], nil
}

func key64(i int) []byte { return binary.BigEndian.AppendUint64(nil, uint64(i)) }

func contents(t *Tree) []string {
	var out []string
	t.ViewScan(nil, nil, func(k, v []byte) bool {
		out = append(out, fmt.Sprintf("%x=%s", k, v))
		return true
	})
	return out
}

// Open reads nothing, a lookup reads one path, and a change persists one path.
func TestStoredTreeIsReadAndWrittenByPath(t *testing.T) {
	const n = 200_000
	src := New()
	for i := range n {
		src.Put(key64(i), []byte("v"))
	}
	store := &memStore{}
	desc, err := src.Persist(store)
	if err != nil {
		t.Fatal(err)
	}
	total := store.writes
	tr, err := Open(store, nil, desc)
	if err != nil {
		t.Fatal(err)
	}
	if store.reads != 0 {
		t.Fatalf("open read %d nodes", store.reads)
	}
	if v, ok := tr.Get(key64(n / 2)); !ok || string(v) != "v" {
		t.Fatal("lookup", v, ok)
	}
	if store.reads > 6 {
		t.Fatalf("one lookup read %d of %d nodes", store.reads, total)
	}
	tr.Put(key64(n/2), []byte("new"))
	store.writes = 0
	desc2, err := tr.Persist(store)
	if err != nil {
		t.Fatal(err)
	}
	if store.writes > 6 {
		t.Fatalf("one change wrote %d of %d nodes", store.writes, total)
	}
	again, _ := Open(store, nil, desc2)
	if v, _ := again.Get(key64(n / 2)); string(v) != "new" {
		t.Fatal("change lost", v)
	}
	old, _ := Open(store, nil, desc)
	if v, _ := old.Get(key64(n / 2)); string(v) != "v" {
		t.Fatal("earlier root changed", v)
	}
}

// Random writes, deletes, forks and reopens must match a plain map.
func TestStoredTreeMatchesModel(t *testing.T) {
	for _, withSpiller := range []bool{false, true} {
		store := &memStore{}
		model := map[int]string{}
		tr := New()
		var sp *fakeMgr
		if withSpiller {
			sp = newFake(64 << 10)
			tr.SetSpiller(sp)
		}
		for round := range 40 {
			for range 1500 {
				k := rand.IntN(20000)
				switch rand.IntN(5) {
				case 0, 1:
					delete(model, k)
					tr.Delete(key64(k))
				default:
					v := fmt.Sprint(round, ":", k)
					model[k] = v
					tr.Put(key64(k), []byte(v))
				}
			}
			if round%13 == 7 { // empty a wide range, collapsing levels
				for k := range 20000 {
					if k > 100 {
						delete(model, k)
						tr.Delete(key64(k))
					}
				}
			}
			fork := tr.Fork()
			fork.Put(key64(999999), []byte("fork only"))
			desc, err := tr.Persist(store)
			if err != nil {
				t.Fatal(err)
			}
			if round%3 == 0 {
				var err error
				if sp != nil {
					tr, err = Open(store, sp, desc)
				} else {
					tr, err = Open(store, nil, desc)
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			var want []string
			for k, v := range model {
				want = append(want, fmt.Sprintf("%x=%s", key64(k), v))
			}
			slices.Sort(want)
			got := contents(tr)
			if !slices.Equal(got, want) {
				t.Fatalf("spiller=%v round %d: %d entries, want %d", withSpiller, round, len(got), len(want))
			}
			var back []string
			tr.ViewScanReverse(nil, nil, func(k, v []byte) bool {
				back = append(back, fmt.Sprintf("%x=%s", k, v))
				return true
			})
			slices.Reverse(back)
			if !slices.Equal(back, want) {
				t.Fatalf("round %d: reverse scan differs", round)
			}
		}
	}
}

func TestStoredTreeConcurrentReaders(t *testing.T) {
	src := New()
	for i := range 50_000 {
		src.Put(key64(i), []byte("v"))
	}
	store := &memStore{}
	desc, _ := src.Persist(store)
	tr, _ := Open(store, nil, desc)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 2000 {
				if _, ok := tr.Get(key64(rand.IntN(50_000))); !ok {
					t.Error("missing key")
					return
				}
			}
		}()
	}
	wg.Wait()
}

// Moving a tree to another store copies what it has not read without reading it
// in, and the copy owes nothing to the old store.
func TestStoredTreeMovesWithoutLoading(t *testing.T) {
	src := New()
	for i := range 100_000 {
		src.Put(key64(i), []byte("v"))
	}
	from := &memStore{}
	desc, err := src.Persist(from)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := Open(from, nil, desc)
	if err != nil {
		t.Fatal(err)
	}
	// Some of it read and changed, most not.
	tr.Put(key64(5), []byte("new"))
	tr.Delete(key64(50_000))
	want := contents(tr)
	tr, _ = Open(from, nil, desc)
	tr.Put(key64(5), []byte("new"))
	tr.Delete(key64(50_000))

	to := &memStore{}
	moved, err := tr.Persist(to)
	if err != nil {
		t.Fatal(err)
	}
	if tr.root.lazy.Load() || len(tr.root.children) == 0 {
		t.Fatal("expected a multi level tree with a changed path")
	}
	unread := 0
	for _, c := range tr.root.children {
		if c.lazy.Load() || c.leaf && c.d.Load() == nil {
			unread++
		}
	}
	if unread == 0 {
		t.Fatal("moving the tree read every node in")
	}
	from.blobs = nil // nothing may still need it from a fresh open
	again, err := Open(to, nil, moved)
	if err != nil {
		t.Fatal(err)
	}
	if got := contents(again); !slices.Equal(got, want) {
		t.Fatalf("%d entries after the move, want %d", len(got), len(want))
	}
}
