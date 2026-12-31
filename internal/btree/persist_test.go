package btree

import (
	"bytes"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/oarkflow/cqlite/internal/spill"
)

type kvPair struct{ k, v []byte }

// exportRefs serialises tr into one blob and returns refs into it, the way
// the engine lays out a sidecar file, plus the blob.
func exportRefs(t *testing.T, tr *Tree, base int64) ([]LeafRef, []byte) {
	t.Helper()
	var refs []LeafRef
	var blob []byte
	err := tr.EachLeaf(func(keys, values [][]byte) error {
		img := EncodeLeafImage(keys, values)
		refs = append(refs, LeafRef{
			Min:   append([]byte(nil), keys[0]...),
			N:     len(keys),
			Loc:   spill.Extent{Off: base + int64(len(blob)), Len: len(img)},
			Image: img,
		})
		blob = append(blob, img...)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return refs, blob
}

func modelOf(tr *Tree) []kvPair {
	var out []kvPair
	tr.Scan(nil, nil, func(k, v []byte) bool {
		out = append(out, kvPair{k, v})
		return true
	})
	return out
}

func equalTrees(t *testing.T, got *Tree, want []kvPair) {
	t.Helper()
	have := modelOf(got)
	if len(have) != len(want) {
		t.Fatalf("scan has %d entries, want %d", len(have), len(want))
	}
	for i := range want {
		if !bytes.Equal(have[i].k, want[i].k) || !bytes.Equal(have[i].v, want[i].v) {
			t.Fatalf("entry %d = %q/%q, want %q/%q", i, have[i].k, have[i].v, want[i].k, want[i].v)
		}
	}
	// Point lookups must route through the rebuilt internal levels.
	for _, p := range want {
		v, ok := got.Get(p.k)
		if !ok || !bytes.Equal(v, p.v) {
			t.Fatalf("Get(%q) = %q, %v; want %q", p.k, v, ok, p.v)
		}
	}
}

func buildTree(n int, seed int64) (*Tree, map[string]string) {
	r := rand.New(rand.NewSource(seed))
	tr := New()
	want := map[string]string{}
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("key-%08d", r.Intn(n*3))
		v := fmt.Sprintf("v%d", i)
		tr.Put([]byte(k), []byte(v))
		want[k] = v
	}
	return tr, want
}

func sortedPairs(m map[string]string) []kvPair {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]kvPair, len(keys))
	for i, k := range keys {
		out[i] = kvPair{[]byte(k), []byte(m[k])}
	}
	return out
}

// loadViaFake registers blob in the fake disk at base and builds a tree over it.
func loadViaFake(t *testing.T, m *fakeMgr, refs []LeafRef, blob []byte, base int64) *Tree {
	t.Helper()
	// The fake disk is keyed by offset, one entry per blob.
	for _, r := range refs {
		m.disk[r.Loc.Off] = blob[r.Loc.Off-base : r.Loc.Off-base+int64(r.Loc.Len)]
	}
	// New blobs must land after the preloaded region, as the real manager's
	// import guarantees by advancing its end.
	if end := base + int64(len(blob)) + 1; m.end < end {
		m.end = end
	}
	tr, err := FromLeaves(m, refs)
	if err != nil {
		t.Fatal(err)
	}
	return tr
}

func TestFromLeavesRoundTrip(t *testing.T) {
	for _, n := range []int{0, 1, 2, 63, 64, 65, 500, 5000, 40000} {
		src, want := buildTree(n, int64(n)+1)
		refs, _ := exportRefs(t, src, 0)
		model := sortedPairs(want)

		// Without a Spiller every leaf is decoded up front.
		plain, err := FromLeaves(nil, refs)
		if err != nil {
			t.Fatalf("n=%d: %v", n, err)
		}
		equalTrees(t, plain, model)

		// With a Spiller nothing is read until a lookup reaches the leaf.
		m := newFake(1 << 40)
		refs2, blob := exportRefs(t, src, 1000)
		spilled := loadViaFake(t, m, refs2, blob, 1000)
		if m.loads != 0 {
			t.Fatalf("n=%d: building read %d leaves, want 0", n, m.loads)
		}
		equalTrees(t, spilled, model)
	}
}

func TestFromLeavesThenWriteAndFork(t *testing.T) {
	src, want := buildTree(8000, 7)
	m := newFake(1 << 40)
	refs, blob := exportRefs(t, src, 0)
	tr := loadViaFake(t, m, refs, blob, 0)

	snap := tr.Fork() // before any write
	r := rand.New(rand.NewSource(3))
	for i := 0; i < 6000; i++ {
		k := fmt.Sprintf("key-%08d", r.Intn(30000))
		switch r.Intn(3) {
		case 0:
			v := fmt.Sprintf("n%d", i)
			tr.Put([]byte(k), []byte(v))
			want[k] = v
		case 1:
			if tr.Delete([]byte(k)) != (func() bool { _, ok := want[k]; return ok })() {
				t.Fatalf("Delete(%q) disagrees with model", k)
			}
			delete(want, k)
		default:
			if tr.AppendValue([]byte(k), []byte("+")) {
				want[k] += "+"
			} else if _, ok := want[k]; ok {
				t.Fatalf("AppendValue missed %q", k)
			}
		}
	}
	equalTrees(t, tr, sortedPairs(want))

	// The fork taken before the writes still sees the persisted content.
	orig, _ := buildTree(8000, 7)
	equalTrees(t, snap, modelOf(orig))
}

func TestFromLeavesEvictsWithoutRewriting(t *testing.T) {
	src, want := buildTree(20000, 11)
	m := newFake(0) // every loaded leaf is over the limit
	refs, blob := exportRefs(t, src, 0)
	tr := loadViaFake(t, m, refs, blob, 0)
	model := sortedPairs(want)
	equalTrees(t, tr, model)
	m.dmu.Lock()
	disk := len(m.disk)
	m.dmu.Unlock()
	if disk != len(refs) {
		t.Fatalf("disk has %d images after read-only use, want %d (clean leaves must not be rewritten)", disk, len(refs))
	}
	if m.evicted == 0 {
		t.Fatal("nothing was evicted under a zero limit")
	}
}

func TestFromLeavesRejectsBadRefs(t *testing.T) {
	good := LeafRef{Min: []byte("b"), N: 1, Image: EncodeLeafImage([][]byte{[]byte("b")}, [][]byte{[]byte("v")})}
	for name, refs := range map[string][]LeafRef{
		"unordered": {good, {Min: []byte("a"), N: 1, Image: good.Image}},
		"duplicate": {good, good},
		"empty":     {{Min: []byte("a"), N: 0}},
	} {
		if _, err := FromLeaves(nil, refs); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := FromLeaves(nil, []LeafRef{{Min: []byte("a"), N: 3, Image: []byte{1, 2}}}); err == nil {
		t.Error("corrupt image accepted")
	}
}

// Without a Spiller leaves may be supplied on demand through a reused buffer.
func TestFromLeavesLoadReusesBuffer(t *testing.T) {
	src, want := buildTree(6000, 5)
	refs, _ := exportRefs(t, src, 0)
	var scratch []byte
	loads := 0
	for i := range refs {
		img := refs[i].Image
		refs[i].Image = nil
		refs[i].Load = func() ([]byte, error) {
			loads++
			scratch = append(scratch[:0], img...)
			return scratch, nil // overwritten by the next call
		}
	}
	tr, err := FromLeaves(nil, refs)
	if err != nil {
		t.Fatal(err)
	}
	if loads != len(refs) {
		t.Fatalf("Load called %d times for %d leaves", loads, len(refs))
	}
	equalTrees(t, tr, sortedPairs(want))
}
