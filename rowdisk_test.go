package cqlite

import (
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/oarkflow/cqlite/internal/blobstore"
	"github.com/oarkflow/cqlite/internal/btree"
)

type countingStore struct {
	*blobstore.Store
	reads, writes int
}

func (c *countingStore) Read(r btree.Ref) ([]byte, error) { c.reads++; return c.Store.Read(r) }
func (c *countingStore) Append(b []byte) (btree.Ref, error) {
	c.writes++
	return c.Store.Append(b)
}

func testStore(t *testing.T) *countingStore {
	s, err := blobstore.Open(filepath.Join(t.TempDir(), "blobs"), nil, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return &countingStore{Store: s}
}

// Opening reads nothing, using a row reads its chunk only, and persisting
// after one write costs that chunk and its page.
func TestStoredRowsAreReadAndWrittenByChunk(t *testing.T) {
	const n = 100_000
	var src rowStore
	for i := range n {
		src.Append(spillRow(int64(i)))
	}
	store := testStore(t)
	desc, err := src.persist(store)
	if err != nil {
		t.Fatal(err)
	}
	s, err := openRowStore(store, nil, desc)
	if err != nil {
		t.Fatal(err)
	}
	if store.reads != 0 || s.Len() != n {
		t.Fatalf("open: %d reads, %d rows", store.reads, s.Len())
	}
	checkSpillRow(t, s.At(n/2), n/2)
	if store.reads != 2 { // the page, then the chunk
		t.Fatalf("one row took %d reads", store.reads)
	}
	snapshot := s.Fork()
	s.Mut(n / 2).RowID = -7
	store.writes = 0
	desc2, err := s.persist(store)
	if err != nil {
		t.Fatal(err)
	}
	if store.writes != 2 {
		t.Fatalf("one change wrote %d blobs", store.writes)
	}
	again, _ := openRowStore(store, nil, desc2)
	if again.At(n/2).RowID != -7 || snapshot.At(n/2).RowID != n/2 {
		t.Fatal("change lost or snapshot disturbed")
	}
	checkSpillRow(t, again.At(n-1), n-1)
}

// Random appends, writes, truncates, forks and reopens must match a slice,
// with and without a memory limit.
func TestStoredRowsMatchModel(t *testing.T) {
	for _, limit := range []int64{0, 64 << 10} {
		var mgr *chunkMgr
		if limit > 0 {
			var err error
			if mgr, err = newChunkMgr(limit, t.TempDir()); err != nil {
				t.Fatal(err)
			}
			defer mgr.Close()
		}
		store := testStore(t)
		s := rowStore{mgr: mgr}
		var model []int64
		for round := range 60 {
			for range 400 {
				switch r := rand.IntN(10); {
				case r < 5 || len(model) == 0:
					id := rand.Int64N(1 << 40)
					s.Append(spillRow(id))
					model = append(model, id)
				case r < 9:
					i, id := rand.IntN(len(model)), rand.Int64N(1<<40)
					*s.Mut(i) = spillRow(id)
					model[i] = id
				default:
					n := len(model) - rand.IntN(min(len(model), 300)+1)
					s.Truncate(n)
					model = model[:n]
				}
			}
			if round%2 == 0 {
				fork := s.Fork()
				fork.Append(spillRow(1))
				if fork.Len() > 1 {
					fork.Mut(0).RowID = -1
				}
			}
			desc, err := s.persist(store)
			if err != nil {
				t.Fatal(err)
			}
			if round%3 == 0 {
				if s, err = openRowStore(store, mgr, desc); err != nil {
					t.Fatal(err)
				}
			}
			if s.Len() != len(model) {
				t.Fatalf("round %d: len %d, want %d", round, s.Len(), len(model))
			}
			for i, id := range model {
				if got := s.At(i); got.RowID != id {
					t.Fatalf("limit %d round %d row %d: %d, want %d", limit, round, i, got.RowID, id)
				}
			}
		}
	}
}

func TestSingleRowDecodeMatchesChunkDecode(t *testing.T) {
	rows := make([]rowVersion, rowChunkSize)
	for i := range rows {
		rows[i] = rowVersion{RowID: int64(i - 5), Created: uint64(i), Deleted: uint64(i % 3)}
		// Rows of differing widths, every kind of value.
		all := []any{int64(i) << 40, 1.5 * float64(i), fmt.Sprint("s", i), []byte{byte(i)}, nil, true, false, "", []byte{}}
		rows[i].Pos = all[:i%(len(all)+1)]
		if len(rows[i].Pos) == 0 {
			rows[i].Pos = nil
		}
	}
	image, ok := encodeChunk(nil, rows)
	if !ok {
		t.Fatal("not encodable")
	}
	whole, err := decodeChunk(image, len(rows))
	if err != nil {
		t.Fatal(err)
	}
	for j := range rows {
		var one rowVersion
		if err := decodeChunkRowAt(image, j, &one); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(one, whole[j]) || !reflect.DeepEqual(one, rows[j]) {
			t.Fatalf("row %d: alone %#v, in chunk %#v, want %#v", j, one, whole[j], rows[j])
		}
	}
	// A cut image is an error, not a panic.
	for n := 0; n < len(image); n += 7 {
		var one rowVersion
		if _, err := decodeChunk(image[:n], len(rows)); err == nil {
			t.Fatalf("decoded an image cut to %d bytes", n)
		}
		_ = decodeChunkRowAt(image[:n], len(rows)-1, &one)
	}
}
