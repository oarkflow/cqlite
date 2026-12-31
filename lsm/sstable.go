package lsm

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sort"
	"sync"
	"sync/atomic"
)

// SSTable layout:
//
//	data blocks   entries: uvarint klen, vlen, seq; kind byte; key; value; then crc32 of the block
//	index block   per data block: uvarint len(firstKey), firstKey, uvarint firstSeq, uvarint offset, uvarint size
//	bloom block   k byte, bits
//	footer (40 B) indexOff, indexLen, bloomOff, bloomLen, magic
const (
	blockTarget = 4096
	tableMagic  = 0x4c534d54424c4531
	footerSize  = 40
)

type bloom struct {
	k    int
	bits []byte
}

func newBloom(n int) *bloom {
	if n < 1 {
		n = 1
	}
	return &bloom{k: 7, bits: make([]byte, (n*10+7)/8+1)} // ~10 bits per key: ~1% false positives
}

func bloomHashes(key []byte) (uint64, uint64) {
	a := uint64(14695981039346656037) // FNV-1a 64 offset basis, inlined: no hash object
	for _, c := range key {
		a ^= uint64(c)
		a *= 1099511628211 // FNV prime
	}
	return a, a>>33 | a<<31 | 1
}

func (b *bloom) add(key []byte) {
	h1, h2 := bloomHashes(key)
	m := uint64(len(b.bits) * 8)
	for i := 0; i < b.k; i++ {
		p := (h1 + uint64(i)*h2) % m
		b.bits[p/8] |= 1 << (p % 8)
	}
}

func (b *bloom) mayContain(key []byte) bool {
	h1, h2 := bloomHashes(key)
	m := uint64(len(b.bits) * 8)
	for i := 0; i < b.k; i++ {
		p := (h1 + uint64(i)*h2) % m
		if b.bits[p/8]&(1<<(p%8)) == 0 {
			return false
		}
	}
	return true
}

type indexEntry struct {
	first   []byte
	seq     uint64
	off, sz int64
}

// tableWriter builds an SSTable from entries added in sorted order.
type tableWriter struct {
	f        *os.File
	w        *bufio.Writer
	off      int64
	block    bytes.Buffer
	first    []byte
	firstSeq uint64
	index    []indexEntry
	keyArena []byte
	keyOff   []int // start offset of each distinct key in keyArena
	smallest []byte
	largest  []byte
	count    int
	lastKey  []byte
}

func newTableWriter(path string) (*tableWriter, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &tableWriter{f: f, w: bufio.NewWriterSize(f, 1<<16)}, nil
}

func (t *tableWriter) add(e entry) error {
	if t.smallest == nil {
		t.smallest = append([]byte(nil), e.key...)
	}
	t.largest = append(t.largest[:0], e.key...)
	if t.block.Len() == 0 {
		t.first, t.firstSeq = append(t.first[:0], e.key...), e.seq
	}
	if !bytes.Equal(t.lastKey, e.key) || t.count == 0 {
		t.keyOff = append(t.keyOff, len(t.keyArena))
		t.keyArena = append(t.keyArena, e.key...)
		t.lastKey = append(t.lastKey[:0], e.key...)
	}
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], uint64(len(e.key)))
	t.block.Write(tmp[:n])
	n = binary.PutUvarint(tmp[:], uint64(len(e.val)))
	t.block.Write(tmp[:n])
	n = binary.PutUvarint(tmp[:], e.seq)
	t.block.Write(tmp[:n])
	t.block.WriteByte(byte(e.kind))
	t.block.Write(e.key)
	t.block.Write(e.val)
	t.count++
	if t.block.Len() >= blockTarget {
		return t.flushBlock()
	}
	return nil
}

func (t *tableWriter) flushBlock() error {
	if t.block.Len() == 0 {
		return nil
	}
	var crc [4]byte
	binary.LittleEndian.PutUint32(crc[:], crc32.ChecksumIEEE(t.block.Bytes()))
	n, err := t.w.Write(t.block.Bytes())
	if err != nil {
		return err
	}
	t.w.Write(crc[:])
	t.index = append(t.index, indexEntry{first: append([]byte(nil), t.first...), seq: t.firstSeq, off: t.off, sz: int64(n)})
	t.off += int64(n) + 4
	t.block.Reset()
	return nil
}

func (t *tableWriter) finish() (size int64, err error) {
	if err = t.flushBlock(); err != nil {
		return 0, err
	}
	var ib bytes.Buffer
	var tmp [binary.MaxVarintLen64]byte
	put := func(v uint64) { n := binary.PutUvarint(tmp[:], v); ib.Write(tmp[:n]) }
	for _, ie := range t.index {
		put(uint64(len(ie.first)))
		ib.Write(ie.first)
		put(ie.seq)
		put(uint64(ie.off))
		put(uint64(ie.sz))
	}
	indexOff := t.off
	t.w.Write(ib.Bytes())
	t.off += int64(ib.Len())
	bl := newBloom(len(t.keyOff))
	for i, off := range t.keyOff {
		end := len(t.keyArena)
		if i+1 < len(t.keyOff) {
			end = t.keyOff[i+1]
		}
		bl.add(t.keyArena[off:end])
	}
	bloomOff := t.off
	t.w.Write([]byte{byte(bl.k)})
	t.w.Write(bl.bits)
	bloomLen := int64(1 + len(bl.bits))
	t.off += bloomLen
	var foot [footerSize]byte
	binary.LittleEndian.PutUint64(foot[0:], uint64(indexOff))
	binary.LittleEndian.PutUint64(foot[8:], uint64(ib.Len()))
	binary.LittleEndian.PutUint64(foot[16:], uint64(bloomOff))
	binary.LittleEndian.PutUint64(foot[24:], uint64(bloomLen))
	binary.LittleEndian.PutUint64(foot[32:], tableMagic)
	t.w.Write(foot[:])
	t.off += footerSize
	if err = t.w.Flush(); err != nil {
		return 0, err
	}
	if err = t.f.Sync(); err != nil {
		return 0, err
	}
	return t.off, t.f.Close()
}

func (t *tableWriter) abort(path string) { t.f.Close(); os.Remove(path) }

// table is an open SSTable: index and bloom filter in memory, blocks read on demand.
type table struct {
	num      uint64
	f        *os.File
	size     int64
	index    []indexEntry
	bloom    *bloom
	smallest []byte
	largest  []byte

	// Cache of raw (CRC-verified) block bytes. Blocks are immutable, so
	// cached bytes are shared read-only; entry key/val slices point into
	// them. budget bounds the bytes held by all of a DB's tables.
	cacheMu sync.Mutex
	cache   map[int][]byte
	budget  *cacheBudget
}

type cacheBudget struct {
	limit int64
	used  atomic.Int64
}

var errCorrupt = errors.New("lsm: corrupt table")

func openTable(path string, num uint64, smallest, largest []byte) (*table, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if st.Size() < footerSize {
		f.Close()
		return nil, errCorrupt
	}
	var foot [footerSize]byte
	if _, err := f.ReadAt(foot[:], st.Size()-footerSize); err != nil || binary.LittleEndian.Uint64(foot[32:]) != tableMagic {
		f.Close()
		return nil, errCorrupt
	}
	io, il := int64(binary.LittleEndian.Uint64(foot[0:])), int64(binary.LittleEndian.Uint64(foot[8:]))
	bo, bl := int64(binary.LittleEndian.Uint64(foot[16:])), int64(binary.LittleEndian.Uint64(foot[24:]))
	ib := make([]byte, il)
	bb := make([]byte, bl)
	if _, err := f.ReadAt(ib, io); err != nil {
		f.Close()
		return nil, err
	}
	if _, err := f.ReadAt(bb, bo); err != nil {
		f.Close()
		return nil, err
	}
	t := &table{num: num, f: f, size: st.Size(), bloom: &bloom{k: int(bb[0]), bits: bb[1:]}, smallest: smallest, largest: largest}
	for r := bytes.NewReader(ib); r.Len() > 0; {
		kl, _ := binary.ReadUvarint(r)
		k := make([]byte, kl)
		r.Read(k)
		seq, _ := binary.ReadUvarint(r)
		off, _ := binary.ReadUvarint(r)
		sz, _ := binary.ReadUvarint(r)
		t.index = append(t.index, indexEntry{first: k, seq: seq, off: int64(off), sz: int64(sz)})
	}
	return t, nil
}

func (t *table) close() error {
	t.cacheMu.Lock()
	for _, b := range t.cache {
		t.budget.used.Add(-int64(cap(b)))
	}
	t.cache = nil
	t.cacheMu.Unlock()
	return t.f.Close()
}

// blockBytes returns the CRC-verified raw bytes of block i, from the cache
// when present. The returned slice is shared and must not be mutated.
func (t *table) blockBytes(i int) ([]byte, error) {
	t.cacheMu.Lock()
	if b, ok := t.cache[i]; ok {
		t.cacheMu.Unlock()
		return b, nil
	}
	t.cacheMu.Unlock()
	ie := t.index[i]
	buf := make([]byte, ie.sz+4)
	if _, err := t.f.ReadAt(buf, ie.off); err != nil && err != io.EOF {
		return nil, err
	}
	if crc32.ChecksumIEEE(buf[:ie.sz]) != binary.LittleEndian.Uint32(buf[ie.sz:]) {
		return nil, fmt.Errorf("%w: block checksum (table %d)", errCorrupt, t.num)
	}
	buf = buf[:ie.sz]
	t.cacheMu.Lock()
	if _, raced := t.cache[i]; !raced && t.budget != nil {
		// Make room by dropping this table's blocks, in map (random) order.
		need := int64(cap(buf))
		for j, old := range t.cache {
			if t.budget.used.Load()+need <= t.budget.limit {
				break
			}
			delete(t.cache, j)
			t.budget.used.Add(-int64(cap(old)))
		}
		if t.budget.used.Load()+need <= t.budget.limit {
			if t.cache == nil {
				t.cache = make(map[int][]byte, 64)
			}
			t.cache[i] = buf
			t.budget.used.Add(need)
		}
	}
	t.cacheMu.Unlock()
	return buf, nil
}

// decodeBlock parses raw block bytes into entries whose key/val slices point
// into buf (zero-copy: one allocation for the entry slice).
func decodeBlock(buf []byte) []entry {
	return decodeBlockInto(buf, nil)
}

// decodeBlockInto is decodeBlock reusing the caller's entry slice: a scan
// over many blocks allocates the slice once, not once per block. Entries
// from the previous block are overwritten, so callers must copy anything
// they retain before advancing (Iterator and compaction both do).
func decodeBlockInto(buf []byte, reuse []entry) []entry {
	out := reuse[:0]
	if cap(out) < len(buf)/24+1 {
		out = make([]entry, 0, len(buf)/24+1)
	}
	for len(buf) > 0 {
		kl, n := binary.Uvarint(buf)
		if n <= 0 {
			break
		}
		buf = buf[n:]
		vl, n := binary.Uvarint(buf)
		if n <= 0 {
			break
		}
		buf = buf[n:]
		seq, n := binary.Uvarint(buf)
		if n <= 0 || len(buf) < n+1+int(kl)+int(vl) {
			break
		}
		buf = buf[n:]
		kd := kind(buf[0])
		buf = buf[1:]
		k, v := buf[:kl:kl], buf[kl:kl+vl:kl+vl]
		buf = buf[kl+vl:]
		out = append(out, entry{key: k, seq: seq, kind: kd, val: v})
	}
	return out
}

func (t *table) readBlock(i int) ([]entry, error) {
	buf, err := t.blockBytes(i)
	if err != nil {
		return nil, err
	}
	return decodeBlock(buf), nil
}

func (t *table) readBlockInto(i int, reuse []entry) ([]entry, error) {
	buf, err := t.blockBytes(i)
	if err != nil {
		return nil, err
	}
	return decodeBlockInto(buf, reuse), nil
}

// get returns the newest version of key with seq <= snap. It scans the raw
// block bytes in place: no entry slice and no per-entry copies.
func (t *table) get(key []byte, snap uint64) (entry, bool, error) {
	if !t.bloom.mayContain(key) {
		return entry{}, false, nil
	}
	// A key's versions are newest first and may span blocks, so start in the
	// last block that opens before the key, not one that opens on it.
	i := sort.Search(len(t.index), func(i int) bool { return bytes.Compare(t.index[i].first, key) >= 0 }) - 1
	if i < 0 {
		i = 0
	}
	for ; i < len(t.index); i++ {
		if bytes.Compare(t.index[i].first, key) > 0 {
			break
		}
		buf, err := t.blockBytes(i)
		if err != nil {
			return entry{}, false, err
		}
		for len(buf) > 0 {
			kl, n := binary.Uvarint(buf)
			if n <= 0 {
				break
			}
			buf = buf[n:]
			vl, n := binary.Uvarint(buf)
			if n <= 0 {
				break
			}
			buf = buf[n:]
			seq, n := binary.Uvarint(buf)
			if n <= 0 || len(buf) < n+1+int(kl)+int(vl) {
				break
			}
			buf = buf[n:]
			kd := kind(buf[0])
			buf = buf[1:]
			k, v := buf[:kl:kl], buf[kl:kl+vl:kl+vl]
			buf = buf[kl+vl:]
			if c := bytes.Compare(k, key); c > 0 {
				return entry{}, false, nil
			} else if c == 0 && seq <= snap {
				return entry{key: k, seq: seq, kind: kd, val: v}, true, nil
			}
		}
	}
	return entry{}, false, nil
}

// tableIter walks a table from the first entry with key >= start.
type tableIter struct {
	t     *table
	blk   int
	es    []entry
	pos   int
	err   error
	valid bool
}

func (t *table) iter(start []byte) *tableIter {
	it := &tableIter{t: t}
	i := 0
	if start != nil {
		i = sort.Search(len(t.index), func(i int) bool { return bytes.Compare(t.index[i].first, start) >= 0 }) - 1
		if i < 0 {
			i = 0
		}
	}
	it.blk = i - 1
	it.advanceBlock()
	for it.valid && start != nil && bytes.Compare(it.es[it.pos].key, start) < 0 {
		it.next()
	}
	return it
}

func (it *tableIter) advanceBlock() {
	it.blk++
	if it.blk >= len(it.t.index) {
		it.valid = false
		return
	}
	es, err := it.t.readBlockInto(it.blk, it.es)
	if err != nil {
		it.err, it.valid = err, false
		return
	}
	it.es, it.pos, it.valid = es, 0, len(es) > 0
}

func (it *tableIter) cur() *entry { return &it.es[it.pos] }

func (it *tableIter) next() {
	it.pos++
	if it.pos >= len(it.es) {
		it.advanceBlock()
	}
}
