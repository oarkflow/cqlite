package cqlite

import (
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Clean-checkpoint marker (db.clean): tells other handles/processes the
// checkpointed tx and WAL size so readers can detect cross-process
// commits. It is a fixed-size double-buffered file updated in place:
// two 64-byte slots, each "tx:walSize:crc" padded, writers alternate
// slots. Readers mmap it (unix) and parse without syscalls; a torn slot
// fails its CRC and the other slot wins. Legacy "tx:walSize" files parse
// as a fallback and are upgraded on first write.

const (
	markerSlotSize = 64
	markerFileSize = 2 * markerSlotSize
)

type markerMapping struct {
	data []byte
	file *os.File
}

func (d *DB) cleanCheckpointMarkerPath() string {
	if d.markerPath != "" {
		return d.markerPath
	}
	return filepath.Join(d.path, "db.clean")
}

// formatMarkerSlot renders one slot into dst (markerSlotSize bytes):
// zero-padded "tx:walSize:seq:crc32" space-padded to the slot size.
func formatMarkerSlot(tx uint64, walSize int64, seq uint64) []byte {
	return formatMarkerSlotInto(make([]byte, markerSlotSize), tx, walSize, seq)
}

func formatMarkerSlotInto(dst []byte, tx uint64, walSize int64, seq uint64) []byte {
	dst = dst[:markerSlotSize]
	for i := range dst {
		dst[i] = ' '
	}
	n := 0
	put := func(v uint64, width int) {
		var tmp [20]byte
		i := len(tmp)
		if v == 0 {
			i--
			tmp[i] = '0'
		}
		for v > 0 {
			i--
			tmp[i] = byte('0' + v%10)
			v /= 10
		}
		for pad := width - (len(tmp) - i); pad > 0; pad-- {
			dst[n] = '0'
			n++
		}
		n += copy(dst[n:], tmp[i:])
	}
	put(tx, 12)
	dst[n] = ':'
	n++
	if walSize < 0 {
		dst[n] = '-'
		n++
		put(uint64(-walSize), 11)
	} else {
		put(uint64(walSize), 12)
	}
	dst[n] = ':'
	n++
	put(seq, 8)
	body := dst[:n]
	dst[n] = ':'
	n++
	crc := crc32.ChecksumIEEE(body)
	const hexdigits = "0123456789abcdef"
	for shift := 28; shift >= 0; shift -= 4 {
		dst[n] = hexdigits[(crc>>uint(shift))&0xf]
		n++
	}
	dst[markerSlotSize-1] = '\n'
	return dst
}

func parseMarkerUint(b []byte) (uint64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	var v uint64
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		v = v*10 + uint64(c-'0')
	}
	return v, true
}

// parseMarkerSlot parses one slot without allocating: it is read on every
// commit's refresh check via the mmap.
func parseMarkerSlot(slot []byte) (tx uint64, walSize int64, seq uint64, ok bool) {
	lo, hi := 0, len(slot)
	for lo < hi && (slot[lo] == ' ' || slot[lo] == '\n' || slot[lo] == '\r' || slot[lo] == '\t') {
		lo++
	}
	for hi > lo && (slot[hi-1] == ' ' || slot[hi-1] == '\n' || slot[hi-1] == '\r' || slot[hi-1] == '\t') {
		hi--
	}
	slot = slot[lo:hi]
	var fields [4][]byte
	start := 0
	for i := 0; i < 3; i++ {
		j := start
		for j < len(slot) && slot[j] != ':' {
			j++
		}
		if j >= len(slot) {
			return 0, 0, 0, false
		}
		fields[i] = slot[start:j]
		start = j + 1
	}
	fields[3] = slot[start:]
	for _, c := range fields[3] {
		if c == ':' {
			return 0, 0, 0, false
		}
	}
	body := slot[:len(slot)-len(fields[3])-1]
	var crc uint64
	for _, c := range fields[3] {
		var digit byte
		switch {
		case c >= '0' && c <= '9':
			digit = c - '0'
		case c >= 'a' && c <= 'f':
			digit = c - 'a' + 10
		case c >= 'A' && c <= 'F':
			digit = c - 'A' + 10
		default:
			return 0, 0, 0, false
		}
		crc = crc<<4 | uint64(digit)
	}
	if len(fields[3]) == 0 || crc32.ChecksumIEEE(body) != uint32(crc) {
		return 0, 0, 0, false
	}
	var ok1, ok2, ok3 bool
	tx, ok1 = parseMarkerUint(fields[0])
	seq, ok3 = parseMarkerUint(fields[2])
	if len(fields[1]) > 0 && fields[1][0] == '-' {
		var v uint64
		v, ok2 = parseMarkerUint(fields[1][1:])
		walSize = -int64(v)
	} else {
		var v uint64
		v, ok2 = parseMarkerUint(fields[1])
		walSize = int64(v)
	}
	if !ok1 || !ok2 || !ok3 {
		return 0, 0, 0, false
	}
	return tx, walSize, seq, true
}

func parseMarkerData(data []byte) (uint64, int64, bool) {
	tx, walSize, _, ok := parseMarkerDataSeq(data)
	return tx, walSize, ok
}

// parseMarkerDataSeq extracts (tx, walSize, seq) from marker file
// contents, preferring the highest valid double-buffer slot, then legacy
// format (seq 0).
func parseMarkerDataSeq(data []byte) (uint64, int64, uint64, bool) {
	var bestTx, bestSeq uint64
	var bestWAL int64
	found := false
	for off := 0; off+markerSlotSize <= len(data); off += markerSlotSize {
		if tx, walSize, seq, ok := parseMarkerSlot(data[off : off+markerSlotSize]); ok {
			if !found || seq > bestSeq {
				bestTx, bestWAL, bestSeq, found = tx, walSize, seq, true
			}
		}
	}
	if found {
		return bestTx, bestWAL, bestSeq, true
	}
	fields := strings.SplitN(strings.TrimSpace(string(data)), ":", 2)
	if len(fields) != 2 {
		return 0, 0, 0, false
	}
	tx, err1 := strconv.ParseUint(strings.TrimSpace(fields[0]), 10, 64)
	walSize, err2 := strconv.ParseInt(strings.TrimSpace(fields[1]), 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, 0, false
	}
	return tx, walSize, 0, true
}

// markerData returns current marker contents via mmap when available,
// else a stat-cached file read.
func (d *DB) markerData() ([]byte, bool) {
	if mapped := d.markerMap.Load(); mapped != nil {
		return mapped.data, true
	}
	d.markerMu.Lock()
	defer d.markerMu.Unlock()
	if mapped := d.markerMap.Load(); mapped != nil {
		return mapped.data, true
	}
	if !d.markerMapFailed {
		d.tryMapMarkerLocked()
		if mapped := d.markerMap.Load(); mapped != nil {
			return mapped.data, true
		}
	}
	path := d.cleanCheckpointMarkerPath()
	info, err := os.Stat(path)
	if err != nil {
		d.markerCached = false
		return nil, false
	}
	if d.markerCached && info.Size() == d.markerSize && info.ModTime().Equal(d.markerMod) {
		return d.markerDataCached, true
	}
	data, err := os.ReadFile(path)
	if err != nil {
		d.markerCached = false
		return nil, false
	}
	d.markerCached = true
	d.markerSize = info.Size()
	d.markerMod = info.ModTime()
	d.markerDataCached = data
	return data, true
}

func (d *DB) tryMapMarkerLocked() {
	path := d.cleanCheckpointMarkerPath()
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		f, err = os.Open(path)
		if err != nil {
			d.markerMapFailed = true
			return
		}
	}
	info, err := f.Stat()
	if err != nil || info.Size() < markerFileSize {
		_ = f.Close()
		d.markerMapFailed = true
		return
	}
	mapped := mmapMarkerFile(f, markerFileSize)
	if mapped == nil {
		_ = f.Close()
		d.markerMapFailed = true
		return
	}
	d.markerMap.Store(&markerMapping{data: mapped, file: f})
}

func (d *DB) unmapMarker() {
	d.markerMu.Lock()
	defer d.markerMu.Unlock()
	if mapped := d.markerMap.Swap(nil); mapped != nil {
		munmapMarker(mapped.data)
		_ = mapped.file.Close()
	}
}

func (d *DB) cleanMarkerTx() (uint64, bool) {
	data, ok := d.markerData()
	if !ok {
		return 0, false
	}
	tx, _, _, ok := parseMarkerDataSeq(data)
	return tx, ok
}

// cleanMarkerTxSeq also returns the marker sequence. The sequence bumps
// on every marker write (dirty zeroing and each checkpoint), so a handle
// that sees it change knows another handle may have rotated the WAL file
// (checkpoint rename) and must reopen its WAL handle before appending:
// its open fd would otherwise write into the retained previous segment.
func (d *DB) cleanMarkerTxSeq() (uint64, uint64, bool) {
	data, ok := d.markerData()
	if !ok {
		return 0, 0, false
	}
	tx, _, seq, ok := parseMarkerDataSeq(data)
	return tx, seq, ok
}

func (d *DB) hasCleanCheckpointMarker() (bool, error) {
	if d.applied == 0 || d.applied != d.checkpointed {
		return false, nil
	}
	data, ok := d.markerData()
	if !ok {
		return false, nil
	}
	txid, walSize, _, ok := parseMarkerDataSeq(data)
	if !ok {
		return false, nil
	}
	currentWALSize, err := d.wal.Size()
	if err != nil {
		return false, err
	}
	return txid == d.applied && walSize == currentWALSize, nil
}

// writeMarkerSlot updates the marker in place, alternating slots so a
// concurrent mmap reader always sees one intact slot.
func (d *DB) writeMarkerSlot(tx uint64, walSize int64) error {
	path := d.cleanCheckpointMarkerPath()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	created := info.Size() == 0
	if info.Size() < markerFileSize {
		if err := f.Truncate(markerFileSize); err != nil {
			return err
		}
	}
	// Pick the slot not holding the newest sequence; write seq+1 there.
	slot := 0
	var seq uint64
	if data, ok := d.markerData(); ok {
		for off := 0; off+markerSlotSize <= len(data); off += markerSlotSize {
			if _, _, slotSeq, slotOK := parseMarkerSlot(data[off : off+markerSlotSize]); slotOK && slotSeq >= seq {
				seq = slotSeq
				slot = 1 - off/markerSlotSize
			}
		}
	}
	var slotBuf [markerSlotSize]byte
	if _, err := f.WriteAt(formatMarkerSlotInto(slotBuf[:], tx, walSize, seq+1), int64(slot*markerSlotSize)); err != nil {
		return err
	}
	d.markerSeqSeen, d.markerSeqKnown = seq+1, true
	if !d.syncOff() {
		if err := f.Sync(); err != nil {
			return err
		}
	}
	d.markerMu.Lock()
	d.markerCached = false
	d.markerMu.Unlock()
	if created {
		return syncDir(filepath.Dir(path))
	}
	return nil
}

func (d *DB) writeCleanCheckpointMarker(applied uint64) error {
	walSize, err := d.wal.Size()
	if err != nil {
		return err
	}
	if err := d.writeMarkerSlot(applied, walSize); err != nil {
		return err
	}
	d.clean = true
	return nil
}

func (d *DB) markDirty() error {
	if !d.clean {
		return nil
	}
	// Zero the marker in place (inode stays stable for mmap readers).
	if err := d.writeMarkerSlot(0, 0); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			d.clean = false
			return nil
		}
		return err
	}
	d.clean = false
	return nil
}
