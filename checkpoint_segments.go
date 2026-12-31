package cqlite

import (
	"fmt"
	"os"
	"sort"

	"github.com/oarkflow/cqlite/internal/btree"
	"github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/pager"
)

// Segment checkpointing: instead of rewriting a whole dirty table at
// every checkpoint, a checkpoint writes only the rows changed since the
// previous checkpoint as a new segment file. On load, segments merge in
// order (last wins per rowid); a tombstone record deletes the row. When
// segments accumulate (or most of the table changed) the checkpoint
// compacts: one full rewrite becomes the single base segment.
//
// This makes checkpoint cost O(changed rows) instead of O(table), which
// was the dominant cost for batch inserts and large-payload writes.

const segmentTombstone = "\xffcq-tombstone"

// maxTableSegments bounds segment files per table before compaction.
const maxTableSegments = 8

func cloneSegs(in map[string][]uint64) map[string][]uint64 {
	if in == nil {
		return nil
	}
	out := make(map[string][]uint64, len(in))
	for name, segs := range in {
		out[name] = append([]uint64(nil), segs...)
	}
	return out
}

// loadTableSegments loads a table from its checkpoint segments. A single
// segment keeps the lazy page path; multiple segments merge eagerly into
// lazy records (values still decode on demand).
func (d *DB) loadTableSegments(name string, schema *catalog.Table, segs []uint64) (*tableData, error) {
	if len(segs) == 0 {
		return &tableData{}, nil
	}
	if len(segs) == 1 {
		td, err := d.loadTablePagesLazy(name, schema, segs[0])
		if err == nil {
			d.newSidecarRef(name, td, segs)
		}
		return td, err
	}
	if d.mgr != nil {
		td, err := d.loadTableSegmentsStreaming(name, schema, segs)
		if err == nil {
			d.newSidecarRef(name, td, segs)
		}
		return td, err
	}
	merged := make(map[int64]pager.Record)
	order := make([]int64, 0)
	for _, gen := range segs {
		pg, err := d.tablePagerFor(name, gen)
		if err != nil {
			return nil, err
		}
		records, readErr := pg.ReadRecords()
		closeErr := pg.Close()
		if readErr != nil {
			return nil, fmt.Errorf("missing/corrupt checkpoint segment for %s generation %d: %w", name, gen, readErr)
		}
		if closeErr != nil {
			return nil, closeErr
		}
		for _, rec := range records {
			if string(rec.Values) == segmentTombstone {
				if _, ok := merged[rec.Key]; ok {
					delete(merged, rec.Key)
				}
				continue
			}
			if _, ok := merged[rec.Key]; !ok {
				order = append(order, rec.Key)
			}
			merged[rec.Key] = rec
		}
	}
	records := make([]pager.Record, 0, len(merged))
	for _, id := range order {
		if rec, ok := merged[id]; ok {
			records = append(records, rec)
		}
	}
	td := &tableData{lazyRecords: records, deferRuntime: true, baseRows: len(records)}
	d.newSidecarRef(name, td, segs)
	return td, nil
}

// writeTableSegment writes only the changed rows (ids) as a new segment
// file. Rows that are deleted or gone become tombstones.
func (d *DB) writeTableSegment(name string, schema *catalog.Table, table *tableData, dirtyIDs []int64, gen uint64) error {
	pg, err := d.tablePagerFor(name, gen)
	if err != nil {
		return err
	}
	defer pg.Close()
	// Dirty ids accumulate with duplicates between checkpoints; sort
	// and dedup once here instead of paying a map insert per commit.
	sorted := append([]int64(nil), dirtyIDs...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	unique := sorted[:0]
	var prev int64
	for i, id := range sorted {
		if i == 0 || id != prev {
			unique = append(unique, id)
			prev = id
		}
	}
	sorted = unique
	// Resolve changed rows by rowid lookup when the runtime describes
	// Rows: scanning the whole table to find a checkpoint's dirty rows
	// made segment checkpointing O(table) again. The scan remains for
	// staged/lazy tables whose runtime cannot answer.
	var byID map[int64]rowVersion
	lookup := table != nil && len(table.Pending) == 0 && !table.deferRuntime && table.rowids != nil
	if !lookup && table != nil {
		ids := make(map[int64]bool, len(sorted))
		for _, id := range sorted {
			ids[id] = true
		}
		byID = make(map[int64]rowVersion, len(sorted))
		for _, row := range table.Rows.All() {
			if ids[row.RowID] {
				byID[row.RowID] = row
			}
		}
		for _, row := range table.Pending {
			if ids[row.RowID] {
				byID[row.RowID] = row
			}
		}
	}
	rowFor := func(id int64) (rowVersion, bool) {
		if lookup {
			if pos, ok := table.lookupRowID(id); ok && pos >= 0 && pos < table.Rows.Len() {
				return table.Rows.At(pos), true
			}
			return rowVersion{}, false
		}
		row, ok := byID[id]
		return row, ok
	}
	w, err := pg.NewRecordWriter()
	if err != nil {
		return err
	}
	for _, id := range sorted {
		row, ok := rowFor(id)
		if !ok || row.Deleted != 0 {
			if err := w.Write(pager.Record{Key: id, Values: []byte(segmentTombstone)}); err != nil {
				_ = w.Close()
				return err
			}
			continue
		}
		data, err := encodeRowVersion(schema, row)
		if err != nil {
			_ = w.Close()
			return err
		}
		if err := w.Write(pager.Record{Key: id, Values: data}); err != nil {
			_ = w.Close()
			return err
		}
	}
	return w.Close()
}

// segmentCheckpointOK reports whether a dirty table can checkpoint as a
// delta segment rather than a full rewrite/compaction.
func (d *DB) segmentCheckpointOK(name string, table *tableData) bool {
	if d.dirtyTables == nil || d.dirtyFull[catalog.Normalize(name)] {
		return false
	}
	segs := d.tableSegs[name]
	if len(segs) == 0 || len(segs) >= maxTableSegments {
		return false
	}
	ids := d.dirtyRows[catalog.Normalize(name)]
	if len(ids) == 0 {
		return false
	}
	live := 0
	if table != nil {
		live = table.Rows.Len() + len(table.Pending)
		if live == 0 {
			live = table.baseRows
		}
	}
	// Compaction wins when most of the table changed anyway.
	if live > 0 && len(ids) > 1024 && len(ids)*2 > live {
		return false
	}
	return true
}

// loadTableSegmentsStreaming merges checkpoint segments (newest wins, tombstones
// delete) one record at a time. Decoded rows go straight into a spilling row
// store and the rowid map is a spilling B+tree, so memory stays near the limit
// however large the table is; the in-memory merge above holds every record.
func (d *DB) loadTableSegmentsStreaming(name string, schema *catalog.Table, segs []uint64) (*tableData, error) {
	td := &tableData{Rows: rowStore{mgr: d.mgr}}
	where := btree.New() // rowid -> position
	where.SetSpiller(d.mgr)
	find := func(id int64) (int, bool) {
		var pos int
		var ok bool
		where.View(encodeInt64Key(id), func(raw []byte) { pos, ok = decodeIntPosition(raw) })
		return pos, ok
	}
	tombstones := 0
	inserted := 0
	for _, gen := range segs {
		pg, err := d.tablePagerFor(name, gen)
		if err != nil {
			return nil, err
		}
		err = pg.EachRecord(func(rec pager.Record) error {
			pos, seen := find(rec.Key)
			if string(rec.Values) == segmentTombstone {
				if seen {
					td.Rows.Mut(pos).Deleted = 1
					tombstones++
				}
				return nil
			}
			row, derr := decodeRowVersionLazy(schema, rec.Values)
			if derr != nil {
				return derr
			}
			if seen {
				td.Rows.Set(pos, row)
				return nil
			}
			where.PutInt64(rec.Key, td.Rows.Len())
			td.Rows.Append(row)
			// This tree is private to the load, so its leaves would stay
			// pinned until the load ends: ~125 B per row, the largest part of
			// the open-time peak. Sealing hands the finished leaves to the
			// spill manager; the next write copies only the path it touches.
			if inserted++; inserted&(1<<10-1) == 0 {
				where.Seal()
			}
			return nil
		})
		closeErr := pg.Close()
		if err != nil {
			return nil, fmt.Errorf("missing/corrupt checkpoint segment for %s generation %d: %w", name, gen, err)
		}
		if closeErr != nil {
			return nil, closeErr
		}
	}
	if tombstones > 0 {
		live := rowStore{mgr: d.mgr}
		for _, row := range td.Rows.All() {
			if row.Deleted == 0 {
				live.Append(row)
			}
		}
		td.Rows = live
	}
	td.deferRuntime = true
	td.baseRows = td.Rows.Len()
	return td, nil
}

func fileExists(path string) bool {
	st, err := os.Stat(path)
	return err == nil && st.Mode().IsRegular()
}
