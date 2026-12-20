// Package bloom provides a Bloom filter with double hashing, binary
// serialization, and set operations. No dependencies outside the standard
// library. A Filter is safe for concurrent use.
package bloom

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"math/bits"
	"sync"
)

// Errors returned by this package.
var (
	ErrInvalidParams = errors.New("bloom: invalid parameters")
	ErrIncompatible  = errors.New("bloom: incompatible filters")
	ErrCorruptData   = errors.New("bloom: corrupt serialized filter")
)

const (
	magic   = "CQBF"
	version = 1
	// header: magic(4) version(1) reserved(3) m(8) k(4) added(8)
	headerSize = 28
	// Sanity ceiling on serialized size (~512 MiB of bits) so a corrupt
	// header cannot force a huge allocation.
	maxBits = 1 << 32
)

// Filter is a Bloom filter. The zero value is not usable; use New.
type Filter struct {
	mu    sync.RWMutex
	bits  []uint64
	m     uint64 // number of bits
	k     int    // number of hash functions
	added uint64 // Add calls (including duplicates)
}

// New creates a filter sized for expectedItems insertions at the given
// false-positive rate (0 < fp < 1), using the optimal bit count and hash
// count: m = -n ln(p) / (ln 2)^2, k = (m/n) ln 2.
func New(expectedItems int, falsePositiveRate float64) (*Filter, error) {
	if expectedItems <= 0 {
		return nil, fmt.Errorf("%w: expectedItems must be positive", ErrInvalidParams)
	}
	if !(falsePositiveRate > 0 && falsePositiveRate < 1) {
		return nil, fmt.Errorf("%w: falsePositiveRate must be in (0,1)", ErrInvalidParams)
	}
	n := float64(expectedItems)
	m := math.Ceil(-n * math.Log(falsePositiveRate) / (math.Ln2 * math.Ln2))
	k := int(math.Round((m / n) * math.Ln2))
	if k < 1 {
		k = 1
	}
	return NewWithParams(uint64(m), k)
}

// NewWithParams creates a filter with an explicit bit count and hash count.
func NewWithParams(numBits uint64, numHashes int) (*Filter, error) {
	if numBits == 0 || numBits > maxBits {
		return nil, fmt.Errorf("%w: numBits must be in [1, %d]", ErrInvalidParams, maxBits)
	}
	if numHashes < 1 || numHashes > 64 {
		return nil, fmt.Errorf("%w: numHashes must be in [1, 64]", ErrInvalidParams)
	}
	return &Filter{
		bits: make([]uint64, (numBits+63)/64),
		m:    numBits,
		k:    numHashes,
	}, nil
}

// NumBits returns m, the size of the bit array.
func (f *Filter) NumBits() uint64 { return f.m }

// NumHashes returns k, the number of hash functions.
func (f *Filter) NumHashes() int { return f.k }

// Added returns the number of Add calls, including duplicates.
func (f *Filter) Added() uint64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.added
}

// hashes derives two 64-bit hashes; positions use Kirsch–Mitzenmacher
// double hashing: pos_i = (h1 + i*h2) mod m, with h2 forced odd.
func hashes(data []byte) (uint64, uint64) {
	h := fnv.New64a()
	_, _ = h.Write(data)
	h1 := h.Sum64()
	// splitmix64 finalizer on h1 for an independent-looking second hash.
	h2 := h1 + 0x9e3779b97f4a7c15
	h2 = (h2 ^ (h2 >> 30)) * 0xbf58476d1ce4e5b9
	h2 = (h2 ^ (h2 >> 27)) * 0x94d049bb133111eb
	h2 ^= h2 >> 31
	return h1, h2 | 1
}

// Add inserts data into the filter.
func (f *Filter) Add(data []byte) {
	h1, h2 := hashes(data)
	f.mu.Lock()
	for i := 0; i < f.k; i++ {
		pos := (h1 + uint64(i)*h2) % f.m
		f.bits[pos/64] |= 1 << (pos % 64)
	}
	f.added++
	f.mu.Unlock()
}

// AddString inserts s into the filter.
func (f *Filter) AddString(s string) { f.Add([]byte(s)) }

// Test reports whether data may be in the set. False means definitely not
// present; true means present with probability 1 - fpRate.
func (f *Filter) Test(data []byte) bool {
	h1, h2 := hashes(data)
	f.mu.RLock()
	defer f.mu.RUnlock()
	for i := 0; i < f.k; i++ {
		pos := (h1 + uint64(i)*h2) % f.m
		if f.bits[pos/64]&(1<<(pos%64)) == 0 {
			return false
		}
	}
	return true
}

// TestString reports whether s may be in the set.
func (f *Filter) TestString(s string) bool { return f.Test([]byte(s)) }

func (f *Filter) setBitsLocked() uint64 {
	var n uint64
	for _, w := range f.bits {
		n += uint64(bits.OnesCount64(w))
	}
	return n
}

// EstimateCount estimates the number of distinct items inserted, from the
// fraction of set bits: n ≈ -(m/k) ln(1 - X/m). It saturates as the filter
// fills; treat it as approximate.
func (f *Filter) EstimateCount() uint64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.estimateLocked()
}

func (f *Filter) estimateLocked() uint64 {
	x := float64(f.setBitsLocked())
	m := float64(f.m)
	if x >= m {
		return math.MaxUint64
	}
	est := -(m / float64(f.k)) * math.Log(1-x/m)
	if est < 0 {
		return 0
	}
	return uint64(math.Round(est))
}

// FillRatio returns the fraction of bits set, in [0,1]. Above ~0.5 the
// false-positive rate degrades quickly; consider a larger filter.
func (f *Filter) FillRatio() float64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return float64(f.setBitsLocked()) / float64(f.m)
}

func (f *Filter) compatible(other *Filter) bool {
	return other != nil && f.m == other.m && f.k == other.k
}

// Union returns a new filter representing the union of both sets. Filters
// must have identical m and k. Neither input is modified.
func (f *Filter) Union(other *Filter) (*Filter, error) {
	if !f.compatible(other) {
		return nil, ErrIncompatible
	}
	out, err := NewWithParams(f.m, f.k)
	if err != nil {
		return nil, err
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	if other != f {
		other.mu.RLock()
		defer other.mu.RUnlock()
	}
	for i := range out.bits {
		out.bits[i] = f.bits[i] | other.bits[i]
	}
	out.added = out.estimateLocked()
	return out, nil
}

// Intersect returns a new filter whose bits are the intersection of both.
// Note: unlike Union this is not a true set intersection — an item present
// in only one set can still test positive — but it is the standard
// bit-level approximation and never has false negatives for items in both.
// Filters must have identical m and k. Neither input is modified.
func (f *Filter) Intersect(other *Filter) (*Filter, error) {
	if !f.compatible(other) {
		return nil, ErrIncompatible
	}
	out, err := NewWithParams(f.m, f.k)
	if err != nil {
		return nil, err
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	if other != f {
		other.mu.RLock()
		defer other.mu.RUnlock()
	}
	for i := range out.bits {
		out.bits[i] = f.bits[i] & other.bits[i]
	}
	out.added = out.estimateLocked()
	return out, nil
}

// MarshalBinary serializes the filter: magic, version, m, k, added count,
// then the bit array little-endian.
func (f *Filter) MarshalBinary() ([]byte, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	out := make([]byte, headerSize+len(f.bits)*8)
	copy(out[0:4], magic)
	out[4] = version
	binary.LittleEndian.PutUint64(out[8:16], f.m)
	binary.LittleEndian.PutUint32(out[16:20], uint32(f.k))
	binary.LittleEndian.PutUint64(out[20:28], f.added)
	for i, w := range f.bits {
		binary.LittleEndian.PutUint64(out[headerSize+i*8:], w)
	}
	return out, nil
}

// UnmarshalBinary replaces the filter's contents with a serialized filter
// produced by MarshalBinary. The receiver may be a zero Filter.
func (f *Filter) UnmarshalBinary(data []byte) error {
	if len(data) < headerSize || string(data[0:4]) != magic || data[4] != version {
		return ErrCorruptData
	}
	m := binary.LittleEndian.Uint64(data[8:16])
	k := int(binary.LittleEndian.Uint32(data[16:20]))
	added := binary.LittleEndian.Uint64(data[20:28])
	if m == 0 || m > maxBits || k < 1 || k > 64 {
		return ErrCorruptData
	}
	words := (m + 63) / 64
	if uint64(len(data)) != headerSize+words*8 {
		return ErrCorruptData
	}
	bitsArr := make([]uint64, words)
	for i := range bitsArr {
		bitsArr[i] = binary.LittleEndian.Uint64(data[headerSize+i*8:])
	}
	// Mask stray bits above m in the last word.
	if rem := m % 64; rem != 0 {
		bitsArr[words-1] &= (uint64(1) << rem) - 1
	}
	f.mu.Lock()
	f.bits, f.m, f.k, f.added = bitsArr, m, k, added
	f.mu.Unlock()
	return nil
}

// Unmarshal parses a serialized filter into a new Filter.
func Unmarshal(data []byte) (*Filter, error) {
	f := &Filter{}
	if err := f.UnmarshalBinary(data); err != nil {
		return nil, err
	}
	return f, nil
}
