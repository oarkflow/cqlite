package cqlite

import (
	"runtime/debug"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oarkflow/cqlite/internal/spill"
)

// pinned is an Evictable that is never spillable, like a leaf of a tree its
// owner can still write.
type pinned struct{ checks *atomic.Int64 }

func (p *pinned) Spillable() bool  { p.checks.Add(1); return false }
func (p *pinned) Referenced() bool { return false }
func (p *pinned) Evict() bool      { return false }
func (p *pinned) Weak() func() spill.Evictable {
	return func() spill.Evictable { return p }
}

// With nothing evictable and the manager over its limit, enforce used to
// sweep the whole ring on every call, making a rebuild quadratic. After one
// fruitless sweep it must stand down until resident grows.
func TestEnforceStandsDownWhenNothingEvictable(t *testing.T) {
	m := &chunkMgr{limit: 1 << 20}
	var checks atomic.Int64
	const ring = 20000
	items := make([]*pinned, ring)
	for i := range items {
		items[i] = &pinned{&checks}
		m.Track(items[i])
	}
	m.resident.Store(m.limit + 1)

	start := time.Now()
	for i := 0; i < 5000; i++ {
		m.enforceItem(nil)
	}
	elapsed := time.Since(start)
	// Unbounded, 5000 calls x 40000 ring steps is 2e8 checks.
	if got := checks.Load(); got > 4*maxScanPerEnforce*int64(ring/maxScanPerEnforce+2) {
		t.Fatalf("Spillable checked %d times for 5000 enforce calls; expected a few sweeps (took %v)", got, elapsed)
	}

	// Growth past the back-off wakes enforcement again.
	before := checks.Load()
	m.resident.Add(8 << 20)
	m.enforceItem(nil)
	if checks.Load() == before {
		t.Fatal("enforce did not resume after resident grew")
	}

	// So does something becoming evictable (an owner retiring).
	m.stallUntil.Store(1 << 62)
	before = checks.Load()
	m.Retire(1)
	m.enforceItem(nil)
	if checks.Load() == before {
		t.Fatal("enforce did not resume after Retire")
	}
}

func TestTightenGCRestoresAndRefCounts(t *testing.T) {
	// The refcount is process-wide and other tests may hold databases open:
	// run against a clean slate and put theirs back afterwards.
	gcTight.mu.Lock()
	saved := struct{ n, prev int }{gcTight.n, gcTight.prev}
	gcTight.n, gcTight.prev = 0, 0
	gcTight.mu.Unlock()
	orig := debug.SetGCPercent(100)
	defer func() {
		debug.SetGCPercent(orig)
		gcTight.mu.Lock()
		gcTight.n, gcTight.prev = saved.n, saved.prev
		gcTight.mu.Unlock()
	}()
	m := &chunkMgr{}

	r1 := m.tightenGC()
	if got := debug.SetGCPercent(gcTightPercent); got != gcTightPercent {
		t.Fatalf("GC percent while tightened = %d, want %d", got, gcTightPercent)
	}
	r2 := m.tightenGC()
	r1()
	if got := debug.SetGCPercent(gcTightPercent); got != gcTightPercent {
		t.Fatalf("restored too early: %d", got)
	}
	r2()
	if got := debug.SetGCPercent(100); got != 100 {
		t.Fatalf("GC percent after last release = %d, want 100", got)
	}

	// An application that already runs a tighter or disabled GC is left alone.
	for _, pct := range []int{10, -1} {
		debug.SetGCPercent(pct)
		r := m.tightenGC()
		if got := debug.SetGCPercent(pct); got != pct {
			t.Fatalf("GOGC %d was changed to %d", pct, got)
		}
		r()
		if got := debug.SetGCPercent(pct); got != pct {
			t.Fatalf("GOGC %d not preserved, now %d", pct, got)
		}
	}

	// A nil manager (no memory limit) never touches the GC.
	debug.SetGCPercent(100)
	var none *chunkMgr
	none.tightenGC()()
	if got := debug.SetGCPercent(100); got != 100 {
		t.Fatalf("nil manager changed GC percent to %d", got)
	}
}
