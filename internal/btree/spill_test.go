package btree

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/oarkflow/cqlite/internal/spill"
)

// fakeMgr is a spill.Manager whose "disk" is a map.
type fakeMgr struct {
	mu       sync.Mutex // ring
	dmu      sync.Mutex // disk
	limit    int64
	resident atomic.Int64
	ring     []func() spill.Evictable
	hand     int
	live     sync.Map
	disk     map[int64][]byte
	end      int64
	evicted  int
	loads    int
}

func newFake(limit int64) *fakeMgr { return &fakeMgr{limit: limit, disk: map[int64][]byte{}} }

func (m *fakeMgr) WriteBlob(loc *spill.Extent, blob []byte) error {
	m.dmu.Lock()
	defer m.dmu.Unlock()
	if loc.Cap < len(blob) || loc.Cap == 0 {
		loc.Off, loc.Cap = m.end, len(blob)
		m.end += int64(len(blob)) + 1
	}
	loc.Len = len(blob)
	m.disk[loc.Off] = append([]byte(nil), blob...)
	return nil
}
func (m *fakeMgr) ReadBlob(loc spill.Extent) ([]byte, error) {
	m.dmu.Lock()
	defer m.dmu.Unlock()
	m.loads++
	b, ok := m.disk[loc.Off]
	if !ok {
		return nil, fmt.Errorf("no blob at %d", loc.Off)
	}
	if loc.Len > len(b) {
		return nil, fmt.Errorf("blob at %d: extent wants %d bytes, disk holds %d (cap %d); disk has %d blobs", loc.Off, loc.Len, len(b), cap(b), len(m.disk))
	}
	return b[:loc.Len], nil
}
func (m *fakeMgr) Account(cell *atomic.Int64, b int64) { m.resident.Add(b - cell.Swap(b)) }
func (m *fakeMgr) Track(e spill.Evictable) {
	m.mu.Lock()
	m.ring = append(m.ring, e.Weak())
	m.mu.Unlock()
}
func (m *fakeMgr) Over() bool                          { return m.resident.Load() > m.limit }
func (m *fakeMgr) Claim(id uint64)                     { m.live.Store(id, true) }
func (m *fakeMgr) Retire(id uint64)                    { m.live.Delete(id) }
func (m *fakeMgr) Live(id uint64) bool                 { _, ok := m.live.Load(id); return ok }
func (m *fakeMgr) ReleaseOnCollect(any, *atomic.Int64) {}
func (m *fakeMgr) Enforce(skip spill.Evictable) {
	if !m.Over() {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for budget := 2 * len(m.ring); budget > 0 && m.resident.Load() > m.limit && len(m.ring) > 0; budget-- {
		if m.hand >= len(m.ring) {
			m.hand = 0
		}
		e := m.ring[m.hand]()
		if e == nil {
			m.ring[m.hand] = m.ring[len(m.ring)-1]
			m.ring = m.ring[:len(m.ring)-1]
			continue
		}
		m.hand++
		if (skip != nil && e == skip) || !e.Spillable() || e.Referenced() {
			continue
		}
		if e.Evict() {
			m.evicted++
		}
	}
}

// With a tiny budget, leaves spill and come back, across forks and seals.
func TestSpilledLeavesMatchModel(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	for _, order := range []int{4, 16, 64} {
		m := newFake(4 << 10)
		base := NewWithOrder(order)
		base.SetSpiller(m)
		trees := []*Tree{base}
		models := []model{{}}
		for round := 0; round < 30; round++ {
			j := rng.Intn(len(trees))
			switch rng.Intn(6) {
			case 0:
				trees = append(trees, trees[j].Fork())
				models = append(models, models[j].clone())
			case 1:
				trees[j].Seal()
			}
			for op := 0; op < 300; op++ {
				j := rng.Intn(len(trees))
				k := key(rng.Intn(1500))
				switch rng.Intn(5) {
				case 0, 1, 2:
					v := fmt.Sprint("v", round, op)
					trees[j].Put(k, []byte(v))
					models[j][string(k)] = v
				case 3:
					got := trees[j].Delete(k)
					_, want := models[j][string(k)]
					if got != want {
						t.Fatalf("order %d: Delete(%s) = %v want %v", order, k, got, want)
					}
					delete(models[j], string(k))
				case 4:
					if old, ok := models[j][string(k)]; ok {
						if trees[j].AppendValue(k, []byte("+")) {
							models[j][string(k)] = old + "+"
						}
					}
				}
			}
			m.Enforce(nil)
		}
		for i := range trees {
			check(t, fmt.Sprintf("order %d tree %d", order, i), trees[i], models[i])
		}
		if m.evicted == 0 || m.loads == 0 {
			t.Fatalf("order %d: nothing spilled (evicted %d, loads %d)", order, m.evicted, m.loads)
		}
	}
}

// A sealed tree's leaves are evictable; a live tree's owned leaves are not.
func TestOnlyUnownedLeavesSpill(t *testing.T) {
	m := newFake(1)
	tr := NewWithOrder(8)
	tr.SetSpiller(m)
	for i := 0; i < 400; i++ {
		tr.PutInt64(int64(i), i)
	}
	m.Enforce(nil)
	if m.evicted != 0 {
		t.Fatalf("evicted %d leaves a live tree still owns", m.evicted)
	}
	tr.Seal()
	m.Enforce(nil)
	if m.evicted == 0 {
		t.Fatal("sealed tree did not spill")
	}
	n := 0
	tr.ViewScan(nil, nil, func(k, v []byte) bool { n++; return true })
	if n != 400 {
		t.Fatalf("scan saw %d entries", n)
	}
	tr.PutInt64(7, 7000) // a write after a seal copies the path (and reloads a leaf)
}

func (m *fakeMgr) Release(spill.Extent) {}
