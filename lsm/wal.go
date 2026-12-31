package lsm

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
)

type wal struct {
	f *os.File
	w *bufio.Writer
}

func openWAL(path string) (*wal, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &wal{f: f, w: bufio.NewWriterSize(f, 1<<16)}, nil
}

func encodeBatch(firstSeq uint64, ops []batchOp) []byte {
	uvlen := func(v uint64) int {
		n := 1
		for v >= 0x80 {
			v >>= 7
			n++
		}
		return n
	}
	size := 8 + uvlen(uint64(len(ops)))
	for _, o := range ops {
		size += 1 + uvlen(uint64(len(o.key))) + uvlen(uint64(len(o.val))) + len(o.key) + len(o.val)
	}
	var b bytes.Buffer
	b.Grow(size)
	var tmp [binary.MaxVarintLen64]byte
	binary.LittleEndian.PutUint64(tmp[:8], firstSeq)
	b.Write(tmp[:8])
	n := binary.PutUvarint(tmp[:], uint64(len(ops)))
	b.Write(tmp[:n])
	for _, o := range ops {
		b.WriteByte(byte(o.kind))
		n = binary.PutUvarint(tmp[:], uint64(len(o.key)))
		b.Write(tmp[:n])
		n = binary.PutUvarint(tmp[:], uint64(len(o.val)))
		b.Write(tmp[:n])
		b.Write(o.key)
		b.Write(o.val)
	}
	return b.Bytes()
}

// append buffers one record; commit makes the buffered records as durable as
// the options ask.
func (w *wal) append(payload []byte) error {
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(hdr[4:], crc32.ChecksumIEEE(payload))
	w.w.Write(hdr[:])
	_, err := w.w.Write(payload)
	return err
}

func (w *wal) commit(o Options) error {
	if o.Buffered {
		return nil
	}
	if err := w.w.Flush(); err != nil {
		return err
	}
	switch o.Sync {
	case SyncData:
		return dataSync(w.f)
	case SyncFull:
		return w.f.Sync()
	}
	return nil
}

func (w *wal) close() error {
	w.w.Flush()
	w.f.Sync()
	return w.f.Close()
}

// replayWAL calls fn for every complete record; a torn or corrupt tail (a crash
// mid-write) ends the replay without error.
func replayWAL(path string, fn func(firstSeq uint64, ops []batchOp)) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	r := bufio.NewReader(f)
	for {
		var hdr [8]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return nil
		}
		n := binary.LittleEndian.Uint32(hdr[0:])
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil || crc32.ChecksumIEEE(payload) != binary.LittleEndian.Uint32(hdr[4:]) {
			return nil
		}
		first := binary.LittleEndian.Uint64(payload[:8])
		rest := payload[8:]
		cnt, m := binary.Uvarint(rest)
		if m <= 0 {
			return nil
		}
		rest = rest[m:]
		ops := make([]batchOp, 0, cnt)
		ok := true
		for i := uint64(0); i < cnt; i++ {
			if len(rest) < 1 {
				ok = false
				break
			}
			k := rest[0]
			rest = rest[1:]
			kl, n1 := binary.Uvarint(rest)
			if n1 <= 0 {
				ok = false
				break
			}
			rest = rest[n1:]
			vl, n2 := binary.Uvarint(rest)
			if n2 <= 0 || uint64(len(rest[n2:])) < kl+vl {
				ok = false
				break
			}
			rest = rest[n2:]
			// key/val slice into payload: the memtable owns them from here,
			// and payload is not reused.
			key, val := rest[:kl:kl], rest[kl:kl+vl:kl+vl]
			rest = rest[kl+vl:]
			ops = append(ops, batchOp{kind: kind(k), key: key, val: val})
		}
		if !ok {
			return nil
		}
		fn(first, ops)
	}
}
