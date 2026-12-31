package vector

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"math/rand"
)

// ErrCorrupt reports data that is not a saved index, or is damaged.
var ErrCorrupt = errors.New("vector: corrupt index file")

const (
	indexMagic = "CQHNSW1\n"
	maxDim     = 1 << 16
	maxNodeLvl = 64
)

// Save writes the whole index, ending in a checksum.
func (h *HNSW) Save(w io.Writer) error {
	h.mu.RLock()
	defer h.mu.RUnlock()
	sum := crc32.NewIEEE()
	bw := bufio.NewWriterSize(io.MultiWriter(w, sum), 1<<16)
	var tmp [8]byte
	u32 := func(v uint32) { binary.LittleEndian.PutUint32(tmp[:4], v); bw.Write(tmp[:4]) }
	u64 := func(v uint64) { binary.LittleEndian.PutUint64(tmp[:], v); bw.Write(tmp[:]) }
	bw.WriteString(indexMagic)
	for _, v := range []int{h.dim, int(h.metric), h.m, h.efConstr, len(h.nodes), int(h.entry), h.maxLevel} {
		u64(uint64(v))
	}
	u64(uint64(h.seed))
	for i := range h.nodes {
		nd := &h.nodes[i]
		u64(uint64(nd.id))
		flags := uint32(len(nd.neighbors)) << 1
		if nd.deleted {
			flags |= 1
		}
		u32(flags)
		for _, x := range h.vec(int32(i)) {
			u32(math.Float32bits(x))
		}
		for _, links := range nd.neighbors {
			u32(uint32(len(links)))
			for _, n := range links {
				u32(uint32(n))
			}
		}
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	binary.LittleEndian.PutUint32(tmp[:4], sum.Sum32())
	_, err := w.Write(tmp[:4])
	return err
}

type sumReader struct {
	r   *bufio.Reader
	sum uint32
	err error
	buf [8]byte
}

func (s *sumReader) read(n int) []byte {
	if s.err == nil {
		if _, err := io.ReadFull(s.r, s.buf[:n]); err != nil {
			s.err = fmt.Errorf("%w: %v", ErrCorrupt, err)
		}
		s.sum = crc32.Update(s.sum, crc32.IEEETable, s.buf[:n])
	}
	if s.err != nil {
		clear(s.buf[:])
	}
	return s.buf[:n]
}

func (s *sumReader) u32() uint32 { return binary.LittleEndian.Uint32(s.read(4)) }
func (s *sumReader) u64() uint64 { return binary.LittleEndian.Uint64(s.read(8)) }

// Load reads an index written by Save.
func Load(r io.Reader) (*HNSW, error) {
	s := &sumReader{r: bufio.NewReaderSize(r, 1<<16)}
	if string(s.read(len(indexMagic))) != indexMagic {
		return nil, ErrCorrupt
	}
	var head [7]uint64
	for i := range head {
		head[i] = s.u64()
	}
	seed := int64(s.u64())
	dim, metric, m, ef := head[0], head[1], head[2], head[3]
	count, entry, maxLevel := head[4], head[5], head[6]
	if s.err != nil || dim == 0 || dim > maxDim || m < 2 || m > 1<<12 || ef > 1<<20 ||
		count > math.MaxInt32 || count > 0 && entry >= count || maxLevel > maxNodeLvl {
		return nil, ErrCorrupt
	}
	h, err := NewHNSW(int(dim), Options{Metric: Metric(metric), M: int(m), EfConstruction: int(ef), Seed: seed})
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	h.entry, h.maxLevel = int32(entry), int(maxLevel)
	// Sizes grow as data arrives, so a false count cannot force an allocation.
	for i := uint64(0); i < count && s.err == nil; i++ {
		id := int64(s.u64())
		flags := s.u32()
		levels := flags >> 1
		if levels == 0 || levels > maxNodeLvl+1 {
			return nil, ErrCorrupt
		}
		for range dim {
			h.vecs = append(h.vecs, math.Float32frombits(s.u32()))
		}
		nd := node{id: id, deleted: flags&1 != 0, neighbors: make([][]int32, levels)}
		for l := range nd.neighbors {
			links := s.u32()
			if uint64(links) > 2*m+1 {
				return nil, ErrCorrupt
			}
			for range links {
				n := s.u32()
				if uint64(n) >= count {
					return nil, ErrCorrupt
				}
				nd.neighbors[l] = append(nd.neighbors[l], int32(n))
			}
		}
		h.nodes = append(h.nodes, nd)
		h.byID[id] = int32(i)
		if !nd.deleted {
			h.live++
		}
	}
	want := s.sum
	if got := s.u32(); s.err != nil || got != want {
		return nil, ErrCorrupt
	}
	if count > 0 && len(h.nodes[h.entry].neighbors) <= h.maxLevel {
		return nil, ErrCorrupt
	}
	h.rng = rand.New(rand.NewSource(seed + int64(count)))
	return h, nil
}
