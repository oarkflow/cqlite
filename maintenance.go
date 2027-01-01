package cqlite

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/oarkflow/cqlite/internal/pager"
)

// IntegrityCheck verifies the database structure: checkpoint meta, table and
// index page files (checksums via pager reads), row codec decoding, index
// consistency against live rows, and foreign-key integrity. It returns a
// list of problems; an empty list means the database is healthy. This backs
// PRAGMA integrity_check / quick_check (quick skips index consistency).
func (d *DB) IntegrityCheck(ctx context.Context, quick bool) ([]string, error) {
	if err := d.refreshIfWALChanged(ctx); err != nil {
		return nil, err
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	var problems []string
	state := d.state
	for name, schema := range state.Catalog.Tables {
		data := state.Tables[name]
		if data == nil {
			problems = append(problems, fmt.Sprintf("table %s has no data entry", name))
			continue
		}
		// Verify checkpoint segment files decode (checksums via pager).
		segs := d.tableSegs[name]
		if len(segs) == 0 {
			if gen, ok := d.tableGens[name]; ok {
				segs = []uint64{gen}
			}
		}
		for _, gen := range segs {
			path := d.tablePagerPath(name, gen)
			if _, err := os.Stat(path); err == nil {
				pg, err := pager.OpenWithOptions(path, d.opts.PageSize, d.pagerOptions())
				if err != nil {
					problems = append(problems, fmt.Sprintf("table %s: open pages: %v", name, err))
				} else {
					records, err := pg.ReadRecords()
					if err != nil {
						problems = append(problems, fmt.Sprintf("table %s: read pages: %v", name, err))
					} else {
						for _, rec := range records {
							if string(rec.Values) == segmentTombstone {
								continue // a delta segment's record of a deleted row
							}
							if _, err := decodeRowVersion(schema, rec.Values); err != nil {
								problems = append(problems, fmt.Sprintf("table %s row %d: %v", name, rec.Key, err))
							}
						}
					}
					_ = pg.Close()
				}
			}
		}
		if data.deferRuntime && data.Rows.Len() == 0 {
			continue // lazy table verified via page file above
		}
		// Live-row validation + duplicate rowid / unique checks.
		seen := make(map[int64]bool)
		for _, row := range data.Rows.All() {
			if row.Deleted != 0 {
				continue
			}
			if seen[row.RowID] {
				problems = append(problems, fmt.Sprintf("table %s: duplicate rowid %d", name, row.RowID))
			}
			seen[row.RowID] = true
			row.ensureValues(schema)
			if err := validateRow(&state, schema, data, row.Values, row.RowID); err != nil {
				problems = append(problems, fmt.Sprintf("table %s row %d: %v", name, row.RowID, err))
			}
		}
		if !quick {
			for _, idx := range schema.Indexes {
				if !idx.Unique {
					continue
				}
				keys := make(map[string]int64)
				for _, row := range data.Rows.All() {
					if row.Deleted != 0 {
						continue
					}
					row.ensureValues(schema)
					key := fmt.Sprintf("%#v", indexKey(idx, row.Values))
					if prev, dup := keys[key]; dup {
						problems = append(problems, fmt.Sprintf("unique index %s on %s: duplicate key %s (rows %d, %d)", idx.Name, name, key, prev, row.RowID))
					}
					keys[key] = row.RowID
				}
			}
		}
	}
	// Foreign keys.
	if fkProblems, err := d.foreignKeyCheckLocked(); err == nil {
		problems = append(problems, fkProblems...)
	}
	sort.Strings(problems)
	return problems, nil
}

func (d *DB) foreignKeyCheckLocked() ([]string, error) {
	var problems []string
	state := &d.state
	for name, schema := range state.Catalog.Tables {
		if len(schema.ForeignKeys) == 0 {
			continue
		}
		data := state.Tables[name]
		if data == nil || (data.deferRuntime && data.Rows.Len() == 0) {
			continue
		}
		for _, fk := range schema.ForeignKeys {
			parent := state.Catalog.Tables[fk.RefTable]
			parentData := state.Tables[fk.RefTable]
			if parent == nil || parentData == nil {
				problems = append(problems, fmt.Sprintf("table %s: foreign key references missing table %s", name, fk.RefTable))
				continue
			}
			if parentData.deferRuntime && parentData.Rows.Len() == 0 {
				continue
			}
			parentKeys := make(map[string]bool)
			for _, prow := range parentData.Rows.All() {
				if prow.Deleted != 0 {
					continue
				}
				prow.ensureValues(parent)
				var parts []string
				for _, col := range fk.RefColumns {
					parts = append(parts, fmt.Sprintf("%#v", prow.Values[col]))
				}
				parentKeys[strings.Join(parts, "|")] = true
			}
			for _, row := range data.Rows.All() {
				if row.Deleted != 0 {
					continue
				}
				row.ensureValues(schema)
				var parts []string
				anyNull := false
				for _, col := range fk.Columns {
					v := row.Values[col]
					if v == nil {
						anyNull = true
					}
					parts = append(parts, fmt.Sprintf("%#v", v))
				}
				if anyNull {
					continue
				}
				if !parentKeys[strings.Join(parts, "|")] {
					problems = append(problems, fmt.Sprintf("table %s row %d: foreign key violation referencing %s", name, row.RowID, fk.RefTable))
				}
			}
		}
	}
	return problems, nil
}

// TableStats is the per-table statistics collected by ANALYZE.
type TableStats struct {
	Rows     int64            `json:"rows"`
	Distinct map[string]int64 `json:"distinct,omitempty"`
}

// Analyze collects table/index statistics used by EXPLAIN estimates and
// persisted in the checkpoint. Backs ANALYZE / PRAGMA optimize.
func (d *DB) Analyze(ctx context.Context) error {
	if d.opts.ReadOnly {
		return ErrReadOnly
	}
	if err := d.acquireWriteGate(ctx); err != nil {
		return err
	}
	defer d.releaseWriteGate()
	if err := d.acquireWriteLock(ctx); err != nil {
		return err
	}
	defer releaseDatabaseWriteLock(d.lock)
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.refreshWALLocked(); err != nil {
		return err
	}
	d.state.ensureRuntime()
	stats := make(map[string]*TableStats)
	for name, schema := range d.state.Catalog.Tables {
		data := d.state.Tables[name]
		ts := &TableStats{Distinct: make(map[string]int64)}
		if data != nil {
			distinct := make(map[string]map[string]bool)
			for _, idx := range schema.Indexes {
				for _, col := range idx.Columns {
					distinct[col] = make(map[string]bool)
				}
			}
			for _, row := range data.Rows.All() {
				if row.Deleted != 0 {
					continue
				}
				ts.Rows++
				if len(distinct) > 0 {
					row.ensureValues(schema)
					for col, set := range distinct {
						set[fmt.Sprintf("%#v", row.Values[col])] = true
					}
				}
			}
			for col, set := range distinct {
				ts.Distinct[col] = int64(len(set))
			}
		}
		stats[name] = ts
	}
	d.stats = stats
	// Persist via checkpoint.
	d.dirtyTables = nil
	return d.writeCheckpointPages(d.state, d.applied)
}

// Vacuum reclaims space: drops tombstoned rows, rewrites every table/index
// checkpoint file and truncates the WAL. Backs VACUUM (without INTO).
func (d *DB) Vacuum(ctx context.Context) error {
	if d.opts.ReadOnly {
		return ErrReadOnly
	}
	if err := d.acquireWriteGate(ctx); err != nil {
		return err
	}
	defer d.releaseWriteGate()
	if err := d.acquireWriteLock(ctx); err != nil {
		return err
	}
	defer releaseDatabaseWriteLock(d.lock)
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.refreshWALLocked(); err != nil {
		return err
	}
	d.state.ensureRuntime()
	for _, data := range d.state.Tables {
		if data == nil {
			continue
		}
		kept := make([]rowVersion, 0, data.Rows.Len())
		for _, row := range data.Rows.All() {
			if row.Deleted == 0 {
				kept = append(kept, row)
			}
		}
		data.Rows = newRowStore(kept)
	}
	d.state.rebuildRuntime()
	d.dirtyTables = nil // full rewrite
	d.retireDataFile()  // and, for paged storage, a fresh data file
	return d.writeCheckpointPages(d.state, d.applied)
}

// WALCheckpoint forces a checkpoint and WAL truncation, returning the
// checkpointed transaction id. Backs PRAGMA wal_checkpoint.
func (d *DB) WALCheckpoint(ctx context.Context) (uint64, error) {
	if err := d.Checkpoint(ctx); err != nil {
		return 0, err
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.checkpointed, nil
}

// DatabaseSize returns total on-disk bytes of the storage directory
// (or the single .cq file).
func (d *DB) DatabaseSize() (int64, error) {
	if d.singleFile != "" {
		// The .cq archive is only packed on Close; while the database is
		// open, report the live working storage instead.
		if info, err := os.Stat(d.singleFile); err == nil {
			return info.Size(), nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return 0, err
		}
	}
	var total int64
	err := filepath.Walk(d.path, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			total += info.Size()
		}
		return err
	})
	return total, err
}
