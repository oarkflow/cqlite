package parser

import "unsafe"

// arena is a monotonic bump allocator.
// It pre-allocates a large slab and hands out slices from it.
// This eliminates per-node heap allocations and the associated GC overhead.
//
// When the current slab is exhausted, a new (larger) slab is allocated.
// All slabs are released together on reset().
//
// For a typical SQL statement the primary slab (64 KiB) is sufficient,
// meaning the entire parse produces zero net allocations after warm-up.
type arena struct {
	slabs [][]byte
	cur   []byte
	off   int
}

const (
	initialSlabSize = 8 * 1024 // 8 KiB
	growFactor      = 2
)

func (a *arena) alloc(n int) []byte {
	// round up to 8-byte alignment
	n = (n + 7) &^ 7
	if a.off+n > len(a.cur) {
		size := len(a.cur) * growFactor
		if size < n+8 {
			size = n + initialSlabSize
		}
		slab := make([]byte, size)
		a.slabs = append(a.slabs, slab)
		a.cur = slab
		a.off = 0
	}
	out := a.cur[a.off : a.off+n]
	a.off += n
	return out[:n]
}

// reset releases all slabs and reinitialises the arena.
// The first slab is retained to avoid re-allocation on the next parse.
//
// Retained memory is zeroed. Nodes are written into the slab through typed
// pointers, so the compiler emits GC write barriers for those stores; while a
// collection is marking, the barrier reads the value it is about to overwrite
// as if it were a pointer. Stale text left over from an earlier parse would be
// read that way and crash the runtime with "found bad pointer in Go heap".
func (a *arena) reset() {
	if len(a.slabs) > 0 {
		best := a.slabs[0]
		for _, slab := range a.slabs[1:] {
			if len(slab) > len(best) {
				best = slab
			}
		}
		if len(a.cur) > 0 && len(best) > 0 && &best[0] == &a.cur[0] {
			clear(best[:a.off])
		} else {
			clear(best)
		}
		a.slabs[0] = best
		a.slabs = a.slabs[:1]
		a.cur = best
		a.off = 0
	}
}

// initSlab starts the arena with a first slab of the given size.
func (a *arena) initSlab(size int) {
	if a.cur == nil {
		slab := make([]byte, size)
		a.slabs = append(a.slabs, slab)
		a.cur = slab
	}
}

// ensure the first slab exists
func (a *arena) init() {
	if a.cur == nil {
		slab := make([]byte, initialSlabSize)
		a.slabs = append(a.slabs, slab)
		a.cur = slab
	}
}

// allocPtr returns a pointer into the arena for a single value of size n.
func (a *arena) allocPtr(n uintptr) unsafe.Pointer {
	b := a.alloc(int(n))
	return unsafe.Pointer(&b[0])
}

func arenaMakeSlice[T any](a *arena, n, capn int) []T {
	if capn < n {
		capn = n
	}
	if capn == 0 {
		return nil
	}
	var zero T
	elemSize := unsafe.Sizeof(zero)
	mem := a.alloc(int(elemSize * uintptr(capn)))
	base := (*T)(unsafe.Pointer(&mem[0]))
	out := unsafe.Slice(base, capn)
	return out[:n]
}

func arenaAppend[T any](a *arena, s []T, v T) []T {
	if len(s) < cap(s) {
		n := len(s)
		s = s[:n+1]
		s[n] = v
		return s
	}
	newCap := 4
	if c := cap(s); c > 0 {
		newCap = c * 2
	}
	ns := arenaMakeSlice[T](a, len(s)+1, newCap)
	copy(ns, s)
	ns[len(s)] = v
	return ns
}

// arenaCopy returns a copy of b stored in the arena. Anything an arena node
// points to must live in the arena (or in the source text): the arena is memory
// the garbage collector does not scan, so a heap object referenced only from it
// would be freed while the tree still uses it.
func arenaCopy(a *arena, b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	dst := a.alloc(len(b))[:len(b)]
	copy(dst, b)
	return dst
}
