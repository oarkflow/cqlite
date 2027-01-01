package cqlite

import (
	"fmt"
	"math"
	"math/rand"
	"strings"
	"testing"
)

func rv(id int64) rowVersion {
	return rowVersion{RowID: id, Pos: []any{id, "v"}, Values: map[string]any{"id": id}}
}

func sameRows(t *testing.T, label string, s *rowStore, want []int64) {
	t.Helper()
	if s.Len() != len(want) {
		t.Fatalf("%s: len %d want %d", label, s.Len(), len(want))
	}
	n := 0
	for i, r := range s.All() {
		if r.RowID != want[i] || r.Pos[0] != want[i] || r.Values["id"] != want[i] {
			t.Fatalf("%s: row %d = %v want %d", label, i, r.RowID, want[i])
		}
		n++
	}
	if n != len(want) {
		t.Fatalf("%s: iterated %d want %d", label, n, len(want))
	}
}

// Forked stores diverge independently, across chunk boundaries.
func TestRowStoreForkIsolation(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	var base rowStore
	var want []int64
	for i := 0; i < 3*rowChunkSize+17; i++ {
		base.Append(rv(int64(i)))
		want = append(want, int64(i))
	}
	stores := []*rowStore{&base}
	models := [][]int64{want}
	for round := 0; round < 30; round++ {
		src := rng.Intn(len(stores))
		f := stores[src].Fork()
		stores = append(stores, &f)
		models = append(models, append([]int64(nil), models[src]...))
		for op := 0; op < 200; op++ {
			j := rng.Intn(len(stores))
			s, m := stores[j], models[j]
			switch rng.Intn(4) {
			case 0:
				id := int64(100000 + round*1000 + op)
				s.Append(rv(id))
				models[j] = append(m, id)
			case 1:
				if len(m) > 0 {
					i := rng.Intn(len(m))
					r := s.Mut(i)
					id := int64(-1 - op)
					r.RowID = id
					r.Pos[0] = id       // in-place write to a private Pos
					r.Values["id"] = id // and to a private Values map
					m[i] = id
				}
			case 2:
				if len(m) > 5 && rng.Intn(10) == 0 {
					n := len(m) - rng.Intn(4)
					s.Truncate(n)
					models[j] = m[:n]
				}
			case 3:
				if len(m) > 0 {
					i := rng.Intn(len(m))
					id := int64(-1000000 - op)
					s.Set(i, rv(id))
					m[i] = id
				}
			}
		}
	}
	for i := range stores {
		sameRows(t, "store", stores[i], models[i])
	}
}

func TestRowStoreForkIsCheap(t *testing.T) {
	var s rowStore
	for i := 0; i < 200000; i++ {
		s.Append(rv(int64(i)))
	}
	allocs := testing.AllocsPerRun(10, func() { _ = s.Fork() })
	if allocs > 3 {
		t.Fatalf("Fork allocates %.0f objects", allocs)
	}
	// A write after a fork copies one chunk, not the table.
	f := s.Fork()
	before := allocBytes(func() { f.Mut(12345).Deleted = 1 })
	if before > 512<<10 {
		t.Fatalf("first write after Fork allocated %d bytes", before)
	}
}

func spillRow(id int64) rowVersion {
	return rowVersion{RowID: id, Created: uint64(id), Pos: []any{id, fmt.Sprintf("name-%d-%s", id, strings.Repeat("x", 200)), float64(id) / 4, nil, id%2 == 0, []byte{byte(id)}}}
}

func checkSpillRow(t *testing.T, r rowVersion, id int64) {
	t.Helper()
	want := spillRow(id)
	if r.RowID != id || r.Created != want.Created || len(r.Pos) != len(want.Pos) {
		t.Fatalf("row %d header = %+v", id, r)
	}
	for i := range want.Pos {
		if fmt.Sprintf("%#v", r.Pos[i]) != fmt.Sprintf("%#v", want.Pos[i]) {
			t.Fatalf("row %d col %d = %#v want %#v", id, i, r.Pos[i], want.Pos[i])
		}
	}
}

// Under a memory limit the store holds a bounded number of chunks and still
// returns every row, including after writes and forks.
func TestRowStoreSpillsToDisk(t *testing.T) {
	const limit = 3 << 20
	m, err := newChunkMgr(limit, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	s := rowStore{mgr: m}
	const n = 60000 // about 25 MB of rows
	for i := 0; i < n; i++ {
		s.Append(spillRow(int64(i)))
	}
	if r := m.Resident(); r > 2*limit {
		t.Fatalf("resident %d bytes after load, limit %d", r, limit)
	}
	if m.SpillBytes() == 0 {
		t.Fatal("nothing spilled")
	}
	for _, i := range []int{0, 1, 1023, 1024, 30000, n - 1} {
		checkSpillRow(t, s.At(i), int64(i))
	}
	count := 0
	for i, r := range s.All() {
		if r.RowID != int64(i) {
			t.Fatalf("scan row %d = %d", i, r.RowID)
		}
		count++
	}
	if count != n {
		t.Fatalf("scan saw %d rows", count)
	}
	if r := m.Resident(); r > 3*limit {
		t.Fatalf("resident %d bytes after scan, limit %d", r, limit)
	}
	// Writes survive eviction; a fork keeps its own view.
	f := s.Fork()
	for _, i := range []int{5, 5000, 40000} {
		r := s.Mut(i)
		r.Pos[0] = int64(-1)
		r.Deleted = 9
	}
	for i := 0; i < 20000; i++ { // churn the cache
		_ = s.At((i * 7919) % n)
	}
	for _, i := range []int{5, 5000, 40000} {
		got := s.At(i)
		if got.Pos[0] != int64(-1) || got.Deleted != 9 {
			t.Fatalf("write to row %d lost: %+v", i, got.Pos[0])
		}
		checkSpillRow(t, f.At(i), int64(i))
	}
	f.Append(spillRow(int64(n)))
	if f.Len() != n+1 || s.Len() != n {
		t.Fatalf("lens %d %d", f.Len(), s.Len())
	}
	checkSpillRow(t, f.At(n), int64(n))
}

func TestChunkCodecRoundTrip(t *testing.T) {
	rows := []rowVersion{spillRow(1), spillRow(2), {RowID: -5, Pos: nil}, {RowID: 7, Deleted: 3, Pos: []any{[]byte{}, "", int64(math.MinInt64), math.Inf(1)}}}
	b, ok := encodeChunk(nil, rows)
	if !ok {
		t.Fatal("encode refused")
	}
	got, err := decodeChunk(b, len(rows))
	if err != nil {
		t.Fatal(err)
	}
	for i := range rows {
		if fmt.Sprintf("%#v", got[i].Pos) != fmt.Sprintf("%#v", rows[i].Pos) || got[i].RowID != rows[i].RowID || got[i].Deleted != rows[i].Deleted {
			t.Fatalf("row %d: %#v != %#v", i, got[i], rows[i])
		}
	}
	if _, ok := encodeChunk(nil, []rowVersion{{Pos: []any{int(3)}}}); ok {
		t.Fatal("encoded an int")
	}
}

// Forks and views share pages of chunk pointers; a write, append or truncate
// on one side must not show through on another, across page boundaries.
func TestRowStorePagesAreCopiedOnWrite(t *testing.T) {
	const perPage = (chunkPageMask + 1) * rowChunkSize
	n := 2*perPage + 10
	var s rowStore
	for i := range n {
		s.Append(spillRow(int64(i)))
	}
	view := s.alias()
	fork := s.Fork()
	at := []int{0, perPage - 1, perPage, n - 1}
	for _, i := range at {
		s.Mut(i).RowID = -1
	}
	s.Truncate(perPage + 1)
	for i := range rowChunkSize * 2 {
		s.Append(spillRow(int64(-100 - i)))
	}
	for _, other := range []*rowStore{&view, &fork} {
		if other.Len() != n {
			t.Fatalf("len = %d, want %d", other.Len(), n)
		}
		for _, i := range append(at, perPage+2) {
			checkSpillRow(t, other.At(i), int64(i))
		}
	}
	if s.Len() != perPage+1+rowChunkSize*2 || s.At(perPage).RowID != -1 || s.At(s.Len()-1).RowID != int64(-100-(rowChunkSize*2-1)) {
		t.Fatalf("writer lost its own changes: len %d", s.Len())
	}
}
