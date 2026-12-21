package lsm

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/fnv"
	"io"
	"os"
	"sort"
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
	h := fnv.New64a()
	h.Write(key)
	a := h.Sum64()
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
	keys     [][]byte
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
		t.keys = append(t.keys, append([]byte(nil), e.key...))
		t.lastKey = append(t.lastKey[:0], e.key...)
	}
	var tmp [binary.MaxVarintLen64]byte
	for _, v := range []uint64{uint64(len(e.key)), uint64(len(e.val)), e.seq} {
		n := binary.PutUvarint(tmp[:], v)
		t.block.Write(tmp[:n])
	}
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
	bl := newBloom(len(t.keys))
	for _, k := range t.keys {
		bl.add(k)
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

func (t *table) close() error { return t.f.Close() }

func (t *table) readBlock(i int) ([]entry, error) {
	ie := t.index[i]
	buf := make([]byte, ie.sz+4)
	if _, err := t.f.ReadAt(buf, ie.off); err != nil && err != io.EOF {
		return nil, err
	}
	if crc32.ChecksumIEEE(buf[:ie.sz]) != binary.LittleEndian.Uint32(buf[ie.sz:]) {
		return nil, fmt.Errorf("%w: block checksum (table %d)", errCorrupt, t.num)
	}
	var out []entry
	r := bytes.NewReader(buf[:ie.sz])
	for r.Len() > 0 {
		kl, _ := binary.ReadUvarint(r)
		vl, _ := binary.ReadUvarint(r)
		seq, _ := binary.ReadUvarint(r)
		kd, _ := r.ReadByte()
		k := make([]byte, kl)
		v := make([]byte, vl)
		r.Read(k)
		r.Read(v)
		out = append(out, entry{key: k, seq: seq, kind: kind(kd), val: v})
	}
	return out, nil
}

// get returns the newest version of key with seq <= snap.
func (t *table) get(key []byte, snap uint64) (entry, bool, error) {
	if !t.bloom.mayContain(key) {
		return entry{}, false, nil
	}
	// The last block whose first key is <= key (a key's versions may begin in the block before).
	i := sort.Search(len(t.index), func(i int) bool { return bytes.Compare(t.index[i].first, key) > 0 }) - 1
	if i < 0 {
		i = 0
	}
	for ; i < len(t.index); i++ {
		if bytes.Compare(t.index[i].first, key) > 0 {
			break
		}
		es, err := t.readBlock(i)
		if err != nil {
			return entry{}, false, err
		}
		for _, e := range es {
			if c := bytes.Compare(e.key, key); c > 0 {
				return entry{}, false, nil
			} else if c == 0 && e.seq <= snap {
				return e, true, nil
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
		i = sort.Search(len(t.index), func(i int) bool { return bytes.Compare(t.index[i].first, start) > 0 }) - 1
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
	es, err := it.t.readBlock(it.blk)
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
