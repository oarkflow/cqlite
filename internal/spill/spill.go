// Package spill defines what a memory manager offers the structures it may
// evict (row chunks, B+tree leaves) and what those structures offer back.
package spill

import "sync/atomic"

// Extent locates a blob in the spill file. Cap is the room reserved, so a
// rewritten blob that still fits reuses the extent.
type Extent struct {
	Off      int64
	Len, Cap int
}

// Evictable is a resident object the manager may write out and drop.
type Evictable interface {
	// Spillable reports that the object is resident and nothing can modify it
	// in place (it is clean on disk, or its owner has let go of it).
	Spillable() bool
	// Referenced returns whether the object was used since the last call, and
	// clears the mark (clock second chance).
	Referenced() bool
	// Evict writes the object if its disk copy is stale and frees its memory.
	Evict() bool
	// Weak returns a function that yields the object while it is alive and
	// nil after it is collected, so the manager's ring does not pin it.
	Weak() func() Evictable
}

// Manager is the memory budget and spill file shared by every structure of one
// database.
type Manager interface {
	// WriteBlob stores blob at *loc (growing the extent if needed).
	WriteBlob(loc *Extent, blob []byte) error
	ReadBlob(loc Extent) ([]byte, error)
	// Release gives back an extent whose owner has been collected.
	Release(loc Extent)
	// Account sets the resident-byte estimate of one object to bytes.
	Account(cell *atomic.Int64, bytes int64)
	// Track registers an object for eviction. The manager must not keep it
	// alive.
	Track(e Evictable)
	// Over reports whether resident bytes exceed the limit.
	Over() bool
	// Enforce evicts spillable objects until under the limit, never skip.
	Enforce(skip Evictable)
	// Claim, Retire and Live record which owner ids (B+tree ids) can still
	// write the nodes they own.
	Claim(id uint64)
	Retire(id uint64)
	Live(id uint64) bool
	// ReleaseOnCollect arranges for an object's accounted bytes to be
	// returned when it is garbage collected.
	ReleaseOnCollect(obj any, cell *atomic.Int64)
}
