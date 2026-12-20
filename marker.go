package cqlite

import (
	"errors"
	"fmt"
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

func formatMarkerSlot(tx uint64, walSize int64, seq uint64) []byte {
	body := fmt.Sprintf("%012d:%012d:%08d", tx, walSize, seq)
	slot := fmt.Sprintf("%s:%08x", body, crc32.ChecksumIEEE([]byte(body)))
	out := make([]byte, markerSlotSize)
	for i := range out {
		out[i] = ' '
	}
	copy(out, slot)
	out[markerSlotSize-1] = '\n'
	return out
}

func parseMarkerSlot(slot []byte) (tx uint64, walSize int64, seq uint64, ok bool) {
	fields := strings.Split(strings.TrimSpace(string(slot)), ":")
	if len(fields) != 4 {
		return 0, 0, 0, false
	}
	body := fields[0] + ":" + fields[1] + ":" + fields[2]
	crc, err := strconv.ParseUint(fields[3], 16, 32)
	if err != nil || crc32.ChecksumIEEE([]byte(body)) != uint32(crc) {
		return 0, 0, 0, false
	}
	tx, err1 := strconv.ParseUint(fields[0], 10, 64)
	walSize, err2 := strconv.ParseInt(fields[1], 10, 64)
	seq, err3 := strconv.ParseUint(fields[2], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil {
		return 0, 0, 0, false
	}
	return tx, walSize, seq, true
}

// parseMarkerData extracts (tx, walSize) from marker file contents,
// preferring the highest valid double-buffer slot, then legacy format.
func parseMarkerData(data []byte) (uint64, int64, bool) {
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
		return bestTx, bestWAL, true
	}
	fields := strings.SplitN(strings.TrimSpace(string(data)), ":", 2)
	if len(fields) != 2 {
		return 0, 0, false
	}
	tx, err1 := strconv.ParseUint(strings.TrimSpace(fields[0]), 10, 64)
	walSize, err2 := strconv.ParseInt(strings.TrimSpace(fields[1]), 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return tx, walSize, true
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
	tx, _, ok := parseMarkerData(data)
	return tx, ok
}

func (d *DB) hasCleanCheckpointMarker() (bool, error) {
	if d.applied == 0 || d.applied != d.checkpointed {
		return false, nil
	}
	data, ok := d.markerData()
	if !ok {
		return false, nil
	}
	txid, walSize, ok := parseMarkerData(data)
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
	if _, err := f.WriteAt(formatMarkerSlot(tx, walSize, seq+1), int64(slot*markerSlotSize)); err != nil {
		return err
	}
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
