package cqlite

import (
	"encoding/binary"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/oarkflow/cqlite/internal/btree"
	"github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/pager"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
)

type rowVersion struct {
	RowID   int64          `json:"row_id"`
	Values  map[string]any `json:"values"`
	Pos     []any          `json:"pos,omitempty"`
	Created uint64         `json:"created"`
	Deleted uint64         `json:"deleted,omitempty"`
}

type positionArena struct {
	remaining []any
	chunkCap  int
}

func (a *positionArena) alloc(width int) []any {
	if width <= 0 {
		return nil
	}
	if len(a.remaining) < width {
		capacity := a.chunkCap
		if capacity == 0 {
			capacity = 256
			if capacity < width {
				capacity = width
			}
			a.chunkCap = width
			maxInt := int(^uint(0) >> 1)
			if width <= maxInt/1024 {
				a.chunkCap = width * 1024
			}
			// Cap the slab: a wide table's arena otherwise retains
			// width*1024 interface words (megabytes) per table clone.
			if a.chunkCap > 4096 {
				a.chunkCap = 4096
			}
			if a.chunkCap < capacity {
				a.chunkCap = capacity
			}
		}
		a.remaining = make([]any, capacity)
	}
	values := a.remaining[:width:width]
	a.remaining = a.remaining[width:]
	clear(values)
	return values
}

type tableData struct {
	Rows           rowStore           `json:"rows"`
	Pending        []rowVersion       `json:"-"`
	pendingCapHint int                `json:"-"`
	pendingRowID   map[int64]struct{} `json:"-"`
	pendingLast    int64              `json:"-"`
	pendingAsc     bool               `json:"-"`
	rowids         *btree.Tree        `json:"-"`
	// rowidsDense: Rows[i].RowID == rowidBase+i for every i, so rowids stays
	// empty and a rowid lookup is arithmetic (no ~100 B/row tree). Only
	// meaningful while rowids != nil.
	rowidsDense   bool
	rowidBase     int64
	indexes       map[string]*btree.Tree `json:"-"`
	positionArena positionArena          `json:"-"`
	baseRows      int                    `json:"-"`
	// runtimeStored: the index trees came from the data file with the rows.
	runtimeStored bool
	deferRuntime  bool `json:"-"`
	pendingShared bool `json:"-"`
	// treesValid: rowids/indexes were forked from a state whose Rows these
	// are, so folding Pending in is enough to make the runtime usable.
	treesValid   bool                        `json:"-"`
	lazyRecords  []pager.Record              `json:"-"`
	lazyPath     string                      `json:"-"`
	lazyPageSize int                         `json:"-"`
	lazyOpts     pager.Options               `json:"-"`
	lazyCount    int                         `json:"-"`
	pendIdx      map[string]*pendingKeyIndex `json:"-"`

	// sidecar names a persisted index file for the base segment this table was
	// loaded from; prepareIndexSidecar consumes it. loadedIdx holds the trees
	// it produced until rebuildRuntime installs them (loadedIdxRows is the live
	// row count they describe).
	sidecar       *indexSidecarRef       `json:"-"`
	sidecarWrite  *indexSidecarRef       `json:"-"` // write behind once the trees are built
	loadedIdx     map[string]*btree.Tree `json:"-"`
	loadedIdxRows int                    `json:"-"`
}

type persistedState struct {
	Catalog catalog.Catalog       `json:"catalog"`
	Tables  map[string]*tableData `json:"tables"`
	NextTx  uint64                `json:"next_tx"`
	Pragmas pragmaState           `json:"pragmas"`

	// ctes holds materialized CTE results visible to the statement currently
	// being executed. Query execution uses a shallow state view so this scratch
	// map stays private to one statement and is never serialized.
	ctes map[string]*cteMaterial

	// trig holds the OLD/NEW bindings of the trigger program running on this
	// state. A write holds the database lock for its whole execution (and a
	// transaction's writes state is private), so no reader can copy the state
	// while bindings are installed. Never serialized.
	trig map[string]map[string]any

	// cteBudget bounds the rows the recursive CTE named cteBudgetName may
	// produce while an outer LIMIT is being satisfied; cteTruncated reports that
	// the budget cut it short. Never serialized.
	cteBudget     int
	cteBudgetName string
	cteTruncated  bool

	// compositeRead is set only on an ephemeral state assembled for a SELECT
	// spanning multiple attached databases. It disables single-database fast
	// plans and makes table lookup honor schema-qualified names.
	compositeRead bool
	// leafKeep holds filters pushed into join inputs for the SELECT being built.
	leafKeep map[*ast.SimpleTable]*leafFilter
	// leafCovered reports that computeLeafFilters turned the whole WHERE into
	// per-table conditions.
	leafCovered bool
	leafColumns map[*ast.SimpleTable]map[string]uint8
	// scanWhere/scanArgs ask the next single-table scan to drop rows that
	// fail a side-effect-free WHERE before building their row context.
	scanWhere ast.Expr
	// mgr is the row-chunk spill manager of the owning database, if any.
	mgr *chunkMgr
	// aggPre answers aggregate calls from streamed accumulators (sql_stream_agg.go).
	aggPre map[*ast.FuncCall]any
	// litMemo caches evaluated literals during a streaming scan.
	litMemo map[*ast.Literal]any
	// scanSink, when set, receives each row of the next single-table scan
	// (on a reused map) instead of the scan materialising row contexts.
	scanSink    func(vals map[string]any) error
	scanSinkRef *ast.SimpleTable
	scanOrder   *scanOrder
	// deferred collects the violations of deferred foreign keys inside a
	// transaction; nil outside one, where every key is checked at once.
	deferred *[]deferredKey
	scanRef  *ast.SimpleTable
	scanArgs []any

	// outerRows is the correlated-subquery scope stack: each entry is the
	// outer query row visible inside a subquery. Never serialized.
	outerRows []map[string]any

	// subq caches uncorrelated subquery results for the running statement
	// (see subquery_cache.go). Never serialized.
	subq map[*ast.SelectStmt]*subqEntry

	// stmtArgs holds the bind arguments of the statement being executed so
	// nested SELECTs (derived tables, IN/EXISTS subqueries) can resolve their
	// placeholders. Never serialized.
	stmtArgs []any
	// namedKey/namedArgs memoise the named-argument map of stmtArgs.
	namedKey  []any
	namedArgs map[string]any

	// currentTables carries the FROM tables of the SELECT being evaluated
	// so comparisons can apply column collation and affinity.
	currentTables []*catalog.Table

	// conn holds per-connection counters for changes()/total_changes()/
	// last_insert_rowid(). Shared by pointer across state views.
	conn *connStats

	// returning captures RETURNING rows for the statement being executed,
	// shared by pointer across state clones so DB.Query can read them
	// after the write commits.
	returning *returningCapture
}

// returningCapture collects RETURNING output rows.
type returningCapture struct {
	cols []string
	rows [][]any
}

// connStats tracks SQLite connection counters.
type connStats struct {
	changes       atomic.Int64
	totalChanges  atomic.Int64
	lastInsertRow atomic.Int64
}

type checkpointMeta struct {
	Catalog    catalog.Catalog `json:"catalog"`
	NextTx     uint64          `json:"next_tx"`
	Pragmas    pragmaState     `json:"pragmas"`
	Applied    uint64          `json:"applied"`
	Generation uint64          `json:"generation,omitempty"`
	// Per-table/index checkpoint generations for incremental checkpointing.
	// Missing entries fall back to Generation (legacy checkpoints).
	TableGenerations map[string]uint64 `json:"table_generations,omitempty"`
	IndexGenerations map[string]uint64 `json:"index_generations,omitempty"`
	// TableSegments lists checkpoint segment generations per table,
	// oldest first; on load the last segment wins per rowid and a
	// tombstone record deletes the row. PrevTableSegments is the
	// previous checkpoint's segment set, kept on disk so a concurrent
	// loader holding the old meta still finds its files.
	TableSegments     map[string][]uint64 `json:"table_segments,omitempty"`
	PrevTableSegments map[string][]uint64 `json:"prev_table_segments,omitempty"`
	// Paged storage: the data file and where each table starts in it.
	DataFile   string                 `json:"data_file,omitempty"`
	DataBase   int64                  `json:"data_base,omitempty"`
	DataTables map[string]dataRef     `json:"data_tables,omitempty"`
	Stats      map[string]*TableStats `json:"stats,omitempty"`
}

type pragmaState struct {
	ForeignKeys bool   `json:"foreign_keys"`
	JournalMode string `json:"journal_mode"`
	Synchronous string `json:"synchronous"`
	UserVersion int64  `json:"user_version"`
	SchemaVer   int64  `json:"schema_version"`
	PageSize    int    `json:"page_size"`
	CacheSize   int    `json:"cache_size"`
	// Extended pragmas (v2).
	ApplicationID     int64 `json:"application_id,omitempty"`
	AutoVacuum        int64 `json:"auto_vacuum,omitempty"`
	WalAutocheckpoint int64 `json:"wal_autocheckpoint,omitempty"`
	BusyTimeoutMs     int64 `json:"busy_timeout_ms,omitempty"`
	SecureDelete      bool  `json:"secure_delete,omitempty"`
	RecursiveTriggers bool  `json:"recursive_triggers,omitempty"`
}

func newState() persistedState {
	return persistedState{
		Catalog: catalog.New(),
		Tables:  make(map[string]*tableData),
		NextTx:  1,
		Pragmas: pragmaState{JournalMode: "wal", Synchronous: "full", PageSize: 4096, CacheSize: 128},
	}
}

func (s persistedState) clone() persistedState {
	out := persistedState{
		// Sized maps. Views/VirtualTables/Triggers must be non-nil:
		// catalog Create* methods have value receivers, so a lazily
		// allocated map would be lost and CREATE VIEW would vanish.
		Catalog: catalog.Catalog{
			Tables:        make(map[string]*catalog.Table, len(s.Catalog.Tables)),
			Views:         make(map[string]*catalog.View, len(s.Catalog.Views)),
			VirtualTables: make(map[string]*catalog.VirtualTable, len(s.Catalog.VirtualTables)),
			Triggers:      make(map[string]*catalog.Trigger, len(s.Catalog.Triggers)),
		},
		Tables:        make(map[string]*tableData, len(s.Tables)),
		NextTx:        s.NextTx,
		Pragmas:       s.Pragmas,
		compositeRead: s.compositeRead,
		mgr:           s.mgr,
		deferred:      s.deferred,
	}
	for name, tbl := range s.Catalog.Tables {
		cp := *tbl
		cp.Columns = append([]catalog.Column(nil), tbl.Columns...)
		cp.PrimaryKeyColumns = append([]string(nil), tbl.PrimaryKeyColumns...)
		cp.Indexes = append([]catalog.Index(nil), tbl.Indexes...)
		out.Catalog.Tables[name] = &cp
	}
	for name, view := range s.Catalog.Views {
		cp := *view
		cp.Columns = append([]catalog.Column(nil), view.Columns...)
		out.Catalog.Views[name] = &cp
	}
	if len(s.Catalog.VirtualTables) > 0 {
		for name, vt := range s.Catalog.VirtualTables {
			cp := *vt
			cp.Columns = append([]string(nil), vt.Columns...)
			cp.Shadows = append([]string(nil), vt.Shadows...)
			if vt.ModuleKV != nil {
				cp.ModuleKV = make(map[string]string, len(vt.ModuleKV))
				for k, v := range vt.ModuleKV {
					cp.ModuleKV[k] = v
				}
			}
			out.Catalog.VirtualTables[name] = &cp
		}
	}
	if len(s.Catalog.Triggers) > 0 {
		for name, trg := range s.Catalog.Triggers {
			cp := *trg
			cp.UpdateOf = append([]string(nil), trg.UpdateOf...)
			out.Catalog.Triggers[name] = &cp
		}
	}
	// The forked index trees come from one allocation, not one each.
	trees := 0
	for _, data := range s.Tables {
		trees += 1 + len(data.indexes)
	}
	slab := make([]btree.Tree, trees)
	// Likewise the table headers.
	tables := make([]tableData, len(s.Tables))
	fork := func(tr *btree.Tree) *btree.Tree {
		f := &slab[0]
		slab = slab[1:]
		tr.ForkInto(f)
		return f
	}
	for name, data := range s.Tables {
		td := &tables[0]
		tables = tables[1:]
		*td = tableData{
			Rows: data.Rows.Fork(),
			// Staged rows are immutable after insertion. Cap the shared slice at
			// its length so the next append allocates and cannot overwrite another
			// transaction's pending rows.
			Pending:        data.Pending[:len(data.Pending):len(data.Pending)],
			pendingCapHint: data.pendingCapHint,
		}
		if len(data.lazyRecords) > 0 {
			// Records are read-only once loaded (materializeLazy only
			// drops the slice header on its own tableData), so clones
			// share them cap-limited instead of copying O(rows) headers
			// on every transaction begin / commit snapshot.
			td.lazyRecords = data.lazyRecords[:len(data.lazyRecords):len(data.lazyRecords)]
		}
		td.lazyPath = data.lazyPath
		td.lazyPageSize = data.lazyPageSize
		td.lazyCount = data.lazyCount
		td.lazyOpts = data.lazyOpts
		if len(data.pendingRowID) > 0 {
			td.pendingRowID = make(map[int64]struct{}, len(data.pendingRowID))
			for rowid := range data.pendingRowID {
				td.pendingRowID[rowid] = struct{}{}
			}
		}
		td.baseRows = data.Rows.Len()
		td.deferRuntime = true
		if (!data.deferRuntime || data.treesValid) && data.rowids != nil && data.indexes != nil &&
			len(data.lazyRecords) == 0 && data.lazyPath == "" {
			// The runtime structures are persistent: fork them in O(1). The
			// clone folds its pending rows into them on first use instead of
			// rebuilding them from every row.
			td.rowids = fork(data.rowids)
			td.rowidsDense, td.rowidBase = data.rowidsDense, data.rowidBase
			td.indexes = make(map[string]*btree.Tree, len(data.indexes))
			for name, tr := range data.indexes {
				td.indexes[name] = fork(tr)
			}
			td.treesValid = true
		} else {
			td.rowids = data.rowids
			td.rowidsDense, td.rowidBase = data.rowidsDense, data.rowidBase
			td.indexes = data.indexes
		}
		td.pendingShared = len(data.Pending) > 0
		td.pendingLast = data.pendingLast
		td.pendingAsc = data.pendingAsc
		data.pendingShared = len(data.Pending) > 0
		out.Tables[name] = td
	}
	return out
}

// cloneWithBase clones the state for a transaction's writes plus the
// read-only base snapshot conflict detection diffs against. The base is
// only ever read through diffTableData (Rows + Pending), so it needs no
// catalog copy, no index trees and no second row-store Fork: it shares
// the writes clone's chunks through its own chunk-pointer slice. Writes
// copy a chunk before modifying it (the Fork already revoked ownership),
// and the separate chunk slice means ownChunk/Append/Truncate on the
// writes side can never rewrite the base's view. This halves the
// per-Begin clone cost, which was O(tables + catalog) twice.
func (s persistedState) cloneWithBase() (writes, base persistedState) {
	writes = s.clone()
	base = persistedState{
		NextTx:  s.NextTx,
		Pragmas: s.Pragmas,
		Tables:  make(map[string]*tableData, len(writes.Tables)),
		mgr:     s.mgr,
	}
	for name, data := range writes.Tables {
		td := &tableData{
			Rows:          data.Rows.alias(),
			Pending:       data.Pending[:len(data.Pending):len(data.Pending)],
			baseRows:      data.baseRows,
			deferRuntime:  true,
			pendingShared: len(data.Pending) > 0,
			lazyPath:      data.lazyPath,
			lazyPageSize:  data.lazyPageSize,
			lazyCount:     data.lazyCount,
			lazyOpts:      data.lazyOpts,
		}
		if len(data.lazyRecords) > 0 {
			td.lazyRecords = data.lazyRecords[:len(data.lazyRecords):len(data.lazyRecords)]
		}
		base.Tables[name] = td
	}
	return writes, base
}

// snapshotForDiff is the commit path's "before" state: it is only read
// (delta-WAL diff, write-set diff, CDC diff) while the writer lock is
// held and the live state is not mutated until the commit is applied, so
// it shares the catalog and row chunks instead of cloning them. Table
// structs are copied so lazy materialization during the diff cannot
// disturb the live tableData, and each row store gets its own
// chunk-pointer slice. It must never be executed against or restored
// as the live state (that is what clone is for).
func (s persistedState) snapshotForDiff() persistedState {
	out := persistedState{
		Catalog: s.Catalog,
		NextTx:  s.NextTx,
		Pragmas: s.Pragmas,
		Tables:  make(map[string]*tableData, len(s.Tables)),
		mgr:     s.mgr,
	}
	for name, data := range s.Tables {
		if data == nil {
			out.Tables[name] = nil
			continue
		}
		td := &tableData{
			Rows:          data.Rows.alias(),
			Pending:       data.Pending[:len(data.Pending):len(data.Pending)],
			baseRows:      data.baseRows,
			deferRuntime:  data.deferRuntime,
			pendingShared: len(data.Pending) > 0,
			lazyPath:      data.lazyPath,
			lazyPageSize:  data.lazyPageSize,
			lazyCount:     data.lazyCount,
			lazyOpts:      data.lazyOpts,
		}
		if len(data.lazyRecords) > 0 {
			td.lazyRecords = data.lazyRecords[:len(data.lazyRecords):len(data.lazyRecords)]
		}
		out.Tables[name] = td
	}
	return out
}

// copyRow makes row pos safe to modify in place: its chunk becomes private to
// this state, and a chunk copy gives every row in it a private Pos and Values.
func (t *tableData) copyRow(pos int) {
	if t == nil || pos < 0 || pos >= t.Rows.Len() {
		return
	}
	t.Rows.Mut(pos)
}

func (t *tableData) copyRowForColumnUpdate(pos int, colIdx int, colName string, value any) {
	if t == nil || pos < 0 || pos >= t.Rows.Len() {
		return
	}
	row := t.Rows.Mut(pos)
	if colIdx >= 0 && colIdx < len(row.Pos) {
		row.Pos[colIdx] = value
	}
	if row.Values != nil {
		row.Values[colName] = value
	}
}

func (t *tableData) markRowDeleted(pos int, txid uint64) {
	if t == nil || pos < 0 || pos >= t.Rows.Len() {
		return
	}
	t.Rows.Mut(pos).Deleted = txid
}

func (t *tableData) runtimeDeferred() bool {
	return t != nil && (t.deferRuntime || len(t.lazyRecords) > 0 || t.lazyPath != "")
}

func cloneValues(in map[string]any) map[string]any {
	if in == nil {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func clonePositionedValues(in []any) []any {
	if in == nil {
		return nil
	}
	return append([]any(nil), in...)
}

func newRowVersion(schema *catalog.Table, rowid int64, values map[string]any, created uint64) rowVersion {
	return rowVersion{
		RowID:   rowid,
		Pos:     valuesToPositioned(schema, values),
		Created: created,
	}
}

func newPositionedRowVersion(rowid int64, values []any, created uint64) rowVersion {
	return rowVersion{
		RowID:   rowid,
		Pos:     values,
		Created: created,
	}
}

func valuesToPositioned(schema *catalog.Table, values map[string]any) []any {
	if schema == nil {
		return nil
	}
	pos := make([]any, len(schema.Columns))
	for i, col := range schema.Columns {
		pos[i] = values[col.Name]
	}
	return pos
}

func positionedToValues(schema *catalog.Table, pos []any) map[string]any {
	values := make(map[string]any, len(schema.Columns))
	for i, col := range schema.Columns {
		if i < len(pos) {
			values[col.Name] = pos[i]
		} else {
			values[col.Name] = nil
		}
	}
	return values
}

func (r *rowVersion) ensurePositioned(schema *catalog.Table) {
	if schema == nil {
		return
	}
	if len(r.Pos) == len(schema.Columns) {
		return
	}
	if r.Values == nil {
		// Already positional: pad or trim, never lose the values.
		pos := make([]any, len(schema.Columns))
		copy(pos, r.Pos)
		r.Pos = pos
		return
	}
	r.Pos = valuesToPositioned(schema, r.Values)
}

func (r *rowVersion) ensureValues(schema *catalog.Table) {
	if schema == nil {
		return
	}
	if r.Values != nil && len(r.Values) >= len(schema.Columns) {
		return
	}
	r.Values = positionedToValues(schema, r.positionedValues())
}

func (r rowVersion) value(schema *catalog.Table, col string) any {
	if col == "rowid" || col == "_rowid_" || col == "oid" {
		return r.RowID
	}
	if schema != nil {
		if _, idx, ok := schema.Column(col); ok && idx >= 0 && idx < len(r.Pos) {
			return r.Pos[idx]
		}
	}
	if r.Values == nil {
		return nil
	}
	return r.Values[col]
}

func (r rowVersion) positionalAt(idx int) (any, bool) {
	if idx >= 0 && idx < len(r.Pos) {
		return r.Pos[idx], true
	}
	return nil, false
}

// syncPositioned moves an edited value map back into Pos. Stored rows keep only
// the positional form: a map per row would more than double their memory.
func (r *rowVersion) syncPositioned(schema *catalog.Table) {
	if schema == nil || r.Values == nil {
		return
	}
	r.Pos = valuesToPositioned(schema, r.Values)
	r.Values = nil
}

func (r *rowVersion) positionedValues() []any {
	return r.Pos
}

func (s *persistedState) rebuildRuntime() {
	s.materializePending()
	for name, data := range s.Tables {
		if tbl := s.Catalog.Tables[name]; tbl != nil {
			data.prepareIndexSidecar(tbl) // before the rows are materialised
			data.materializeLazy(tbl)
			data.rebuildRuntime(tbl)
		}
	}
}

func (s *persistedState) deferRuntime() {
	for _, data := range s.Tables {
		if data == nil || data.runtimeStored {
			continue
		}
		data.rowids = nil
		data.indexes = nil
		data.baseRows = data.Rows.Len()
		data.deferRuntime = true
	}
}

func (s *persistedState) hasDeferredRuntime() bool {
	for _, data := range s.Tables {
		if data != nil && data.deferRuntime {
			return true
		}
	}
	return false
}

func (s *persistedState) ensureRuntime() {
	if !s.hasDeferredRuntime() {
		return
	}
	for _, data := range s.Tables {
		if data != nil && data.deferRuntime && !data.canFoldPending() {
			s.rebuildRuntime()
			return
		}
	}
	for name, data := range s.Tables {
		if data == nil || !data.deferRuntime {
			continue
		}
		if schema := s.Catalog.Tables[name]; schema != nil {
			data.materializePending(schema)
		}
		data.deferRuntime = false
		data.treesValid = false
	}
}

// canFoldPending reports whether the runtime structures already describe Rows,
// so staged rows can simply be added to them.
func (t *tableData) canFoldPending() bool {
	return t.treesValid && t.rowids != nil && t.indexes != nil && len(t.lazyRecords) == 0 && t.lazyPath == ""
}

func (s *persistedState) materializePending() {
	for name, data := range s.Tables {
		if tbl := s.Catalog.Tables[name]; tbl != nil {
			data.materializePending(tbl)
		}
	}
}

// pendingKeyIndex maps index keys to positions in tableData.Pending so a
// uniqueness check against staged inserts is a lookup, not a scan. It is built
// incrementally (Pending only grows between materializations) and discarded
// when the slice is replaced or shrinks.
type pendingKeyIndex struct {
	built int
	base  *rowVersion
	keys  map[string][]int
}

// pendingMatches returns the positions in Pending whose index key is key. The
// caller must still verify each row: it may have been deleted since.
func (t *tableData) pendingMatches(schema *catalog.Table, idx catalog.Index, key string) []int {
	// Keys here are equalityKey, not the btree's: pending rows are matched the
	// way valuesEqual would match them.
	if len(t.Pending) == 0 {
		return nil
	}
	if t.pendIdx == nil {
		t.pendIdx = map[string]*pendingKeyIndex{}
	}
	pi := t.pendIdx[idx.Name]
	if pi == nil || pi.base != &t.Pending[0] || pi.built > len(t.Pending) {
		pi = &pendingKeyIndex{keys: map[string][]int{}}
		t.pendIdx[idx.Name] = pi
	}
	for ; pi.built < len(t.Pending); pi.built++ {
		row := t.Pending[pi.built]
		row.ensureValues(schema)
		k := equalityKey(schema, idx.Columns, row.Values)
		pi.keys[k] = append(pi.keys[k], pi.built)
	}
	pi.base = &t.Pending[0]
	return pi.keys[key]
}

func (t *tableData) stageRow(schema *catalog.Table, row rowVersion) int {
	if t.deferRuntime {
		if len(t.Pending) == 0 && cap(t.Pending) == 0 && t.pendingCapHint > 0 {
			t.Pending = make([]rowVersion, 0, t.pendingCapHint)
		}
		t.Pending = append(t.Pending, row)
		t.trackPendingRowID(row.RowID)
		return t.Rows.Len() + len(t.Pending) - 1
	}
	t.Rows.Append(row)
	pos := t.Rows.Len() - 1
	t.addRuntime(schema, pos)
	return pos
}

func (t *tableData) materializePending(schema *catalog.Table) {
	if t == nil || len(t.Pending) == 0 {
		return
	}
	start := t.Rows.Len()
	if t.deferRuntime && t.canFoldPending() {
		// The trees describe Rows already: keep them in step as rows arrive.
		t.deferRuntime = false
		defer func() { t.deferRuntime = true }()
	}
	if t.pendingShared {
		// Another state staged the same rows: give this one private copies.
		for i := range t.Pending {
			r := t.Pending[i]
			r.Pos = clonePositionedValues(r.Pos)
			r.Values = cloneValues(r.Values)
			t.Rows.Append(r)
		}
		t.pendingShared = false
	} else {
		t.Rows.AppendSlice(t.Pending)
	}
	t.Pending = nil
	t.pendIdx = nil
	t.pendingRowID = nil
	t.pendingLast = 0
	t.pendingAsc = false
	for i := start; i < t.Rows.Len(); i++ {
		t.addRuntime(schema, i)
	}
}

func (t *tableData) trackPendingRowID(rowid int64) {
	if len(t.Pending) == 1 {
		t.pendingLast = rowid
		t.pendingAsc = true
		return
	}
	if t.pendingAsc && rowid > t.pendingLast {
		t.pendingLast = rowid
		return
	}
	t.ensurePendingRowIDMap()
	t.pendingRowID[rowid] = struct{}{}
	t.pendingAsc = false
}

func (t *tableData) ensurePendingRowIDMap() {
	if t.pendingRowID != nil {
		return
	}
	t.pendingRowID = make(map[int64]struct{}, len(t.Pending))
	for _, row := range t.Pending {
		t.pendingRowID[row.RowID] = struct{}{}
	}
}

func (t *tableData) pendingRowIDConflict(rowid int64) bool {
	if len(t.Pending) == 0 {
		return false
	}
	if t.pendingAsc && rowid > t.pendingLast {
		return false
	}
	if t.pendingRowID != nil {
		_, ok := t.pendingRowID[rowid]
		return ok
	}
	for _, row := range t.Pending {
		if row.Deleted == 0 && row.RowID == rowid {
			return true
		}
	}
	return false
}

func (t *tableData) rebuildRuntime(schema *catalog.Table) {
	t.materializeLazy(schema)
	// Persisted index trees are only valid for the exact rows they were
	// written for: re-check, then take them or rebuild as usual.
	loaded := t.loadedIdx
	t.loadedIdx = nil
	if loaded != nil && (t.Rows.Len() != t.loadedIdxRows || len(t.Pending) != 0) {
		loaded = nil
	}
	t.treesValid = false
	t.rowids = t.newTree()
	t.rowidsDense, t.rowidBase = denseRowIDs(&t.Rows)
	t.indexes = make(map[string]*btree.Tree, len(schema.Indexes))
	t.baseRows = t.Rows.Len()
	t.deferRuntime = false
	// rowsShared is intentionally preserved: Rows may still alias another
	// state's slice (transaction snapshot), and copyRow relies on the flag
	// to copy-on-write. Clearing it here leaked uncommitted updates into
	// the source state and made delta-WAL diffs miss changes.
	forEachRuntimeIndex(schema, func(idx catalog.Index) {
		if len(idx.Columns) > 0 {
			if tr := loaded[idx.Name]; tr != nil {
				t.indexes[idx.Name] = tr
			} else {
				t.indexes[idx.Name] = t.newTree()
			}
		}
	})
	if loaded != nil {
		for _, name := range sidecarIndexNames(schema) {
			if loaded[name] == nil {
				loaded = nil // not every index came from the file: rebuild all
				break
			}
		}
		if loaded == nil {
			forEachRuntimeIndex(schema, func(idx catalog.Index) {
				if len(idx.Columns) > 0 {
					t.indexes[idx.Name] = t.newTree()
				}
			})
		}
	}
	anyDeleted := false
	for i, row := range t.Rows.All() {
		if r := t.Rows.Ref(i); r.Values == nil && len(r.Pos) == len(schema.Columns) {
			// Nothing to change; a stored chunk must not be written in place.
		} else if t.Rows.at(i>>rowChunkShift).disk.Load() != nil {
			t.Rows.Mut(i).ensurePositioned(schema)
		} else {
			r.ensurePositioned(schema)
		}
		row = t.Rows.At(i)
		if !t.rowidsDense {
			// A tombstone never takes a rowid over from a live row: an update
			// can move a live row onto a deleted one's id from further back.
			taken := false
			if row.Deleted != 0 {
				p, ok := t.lookupRowID(row.RowID)
				taken = ok && t.Rows.At(p).Deleted == 0
			}
			if !taken {
				t.addRowIDPosition(row.RowID, i)
			}
		}
		if row.Deleted != 0 {
			anyDeleted = true
			continue
		}
		if loaded != nil {
			continue
		}
		forEachRuntimeIndex(schema, func(idx catalog.Index) {
			if len(idx.Columns) > 0 {
				t.addIndexPosition(schema, idx, i)
			}
		})
		// Leaves the build still owns cannot spill: hand finished ones to the
		// memory limit as it goes instead of holding whole indexes.
		if t.Rows.mgr != nil && i&(1<<13-1) == 1<<13-1 {
			t.sealTrees()
			t.Rows.mgr.enforce(nil)
		}
	}
	if w := t.sidecarWrite; w != nil {
		t.sidecarWrite = nil
		if loaded == nil && !anyDeleted && t.Rows.Len() == w.rows && len(t.Pending) == 0 {
			_ = t.writeIndexSidecar(w, schema) // optional: failure only costs a rebuild next time
		}
	}
}

func (t *tableData) materializeLazy(schema *catalog.Table) error {
	if t == nil || (len(t.lazyRecords) == 0 && t.lazyPath == "") {
		return nil
	}
	if len(t.lazyRecords) == 0 {
		// Decode as the pages are read, straight into the row store.
		pg, err := pager.OpenWithOptions(t.lazyPath, t.lazyPageSize, t.lazyOpts)
		if err != nil {
			return err
		}
		rows := rowStore{mgr: t.Rows.mgr}
		err = pg.EachRecord(func(rec pager.Record) error {
			row, derr := decodeRowVersionLazy(schema, rec.Values)
			if derr != nil {
				return derr
			}
			rows.Append(row)
			return nil
		})
		closeErr := pg.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		t.Rows = rows
		t.lazyPath, t.lazyPageSize, t.lazyCount = "", 0, 0
		return nil
	}
	records := t.lazyRecords
	rows := rowStore{mgr: t.Rows.mgr}
	for _, rec := range records {
		row, err := decodeRowVersionLazy(schema, rec.Values)
		if err != nil {
			return err
		}
		rows.Append(row)
	}
	t.Rows = rows
	t.lazyRecords = nil
	t.lazyPath = ""
	t.lazyPageSize = 0
	t.lazyCount = 0
	return nil
}

func (t *tableData) lazyRowByID(schema *catalog.Table, rowid int64) (rowVersion, bool, error) {
	if t == nil || (len(t.lazyRecords) == 0 && t.lazyPath == "") {
		return rowVersion{}, false, nil
	}
	for _, rec := range t.lazyRecords {
		if rec.Key != rowid {
			continue
		}
		row, err := decodeRowVersionLazy(schema, rec.Values)
		if err != nil {
			return rowVersion{}, false, err
		}
		return row, true, nil
	}
	if t.lazyPath != "" && rowid > 0 && rowid <= int64(t.lazyCount) {
		pg, err := pager.OpenWithOptions(t.lazyPath, t.lazyPageSize, t.lazyOpts)
		if err != nil {
			return rowVersion{}, false, err
		}
		rec, ok, err := pg.ReadRecordAtOrdinal(int(rowid - 1))
		closeErr := pg.Close()
		if err != nil {
			return rowVersion{}, false, err
		}
		if closeErr != nil {
			return rowVersion{}, false, closeErr
		}
		if ok && rec.Key == rowid {
			row, err := decodeRowVersionLazy(schema, rec.Values)
			if err != nil {
				return rowVersion{}, false, err
			}
			return row, true, nil
		}
	}
	return rowVersion{}, false, nil
}

func (t *tableData) addRuntime(schema *catalog.Table, pos int) {
	if t.deferRuntime {
		// The trees no longer describe Rows: they must be rebuilt, not
		// reused as if the row were in them.
		t.treesValid = false
		return
	}
	if t.rowids == nil || t.indexes == nil {
		t.rebuildRuntime(schema)
		return
	}
	if pos < 0 || pos >= t.Rows.Len() {
		return
	}
	row := t.Rows.At(pos)
	t.addRowIDPosition(row.RowID, pos)
	if row.Deleted != 0 {
		return
	}
	// forEachRuntimeIndex inlined: a closure here escapes per row.
	for _, idx := range schema.Indexes {
		if len(idx.Columns) > 0 {
			t.addIndexPosition(schema, idx, pos)
		}
	}
	for _, c := range schema.Columns {
		if idx, ok := uniqueColumnIndex(schema, c); ok {
			t.addIndexPosition(schema, idx, pos)
		}
		if idx, ok := orderedColumnIndex(schema, c); ok {
			t.addIndexPosition(schema, idx, pos)
		}
	}
	for _, idx := range schema.Indexes {
		if sh, ok := uniqueIndexShadow(schema, idx); ok {
			t.addIndexPosition(schema, sh, pos)
		}
	}
}

// uniqueColumnPrefix names the runtime-only indexes that back column-level
// UNIQUE and non-rowid single-column PRIMARY KEY constraints. They are never
// stored in the catalog; they are built and maintained with the real indexes
// so a uniqueness check is a lookup instead of a scan of every row.
const uniqueColumnPrefix = "\x00uq:"

// valueEqualityKey is a string that is equal for two values exactly when the
// engine's own comparison (valuesEqual) calls them equal under collation. That
// comparison is looser than the stored representation: numbers compare as
// float64 whatever their type, text that parses as a number compares as that
// number ('1' = '1.0' = 1), and NOCASE / RTRIM fold text. Anything keyed by
// this function can therefore stand in for a scan with valuesEqual.
func valueEqualityKey(collation string, v any) string {
	// Only numbers fold together: text '1' and '1.0' are distinct values.
	_, isText := v.(string)
	if f, ok := asFloat(v); ok && !isText {
		if f == 0 {
			f = 0 // -0 == 0
		}
		return "n:" + strconv.FormatFloat(f, 'g', -1, 64)
	}
	switch x := v.(type) {
	case nil:
		return "z:"
	case string:
		switch strings.ToUpper(collation) {
		case "NOCASE":
			x = asciiLower(x)
		case "RTRIM":
			x = strings.TrimRight(x, " ")
		}
		return "s:" + x
	case []byte:
		return "x:" + string(x)
	}
	return "o:" + fmt.Sprintf("%#v", v)
}

// equalityKey is valueEqualityKey over several columns.
func equalityKey(t *catalog.Table, cols []string, values map[string]any) string {
	if len(cols) == 1 {
		return valueEqualityKey(columnCollation(t, cols[0]), values[cols[0]])
	}
	parts := make([]string, len(cols))
	for i, c := range cols {
		parts[i] = valueEqualityKey(columnCollation(t, c), values[c])
	}
	return strings.Join(parts, "\x00")
}

// uniqueColumnIndex describes the runtime index for a column's uniqueness
// constraint. Its keys are valueEqualityKey, so a lookup finds exactly the rows
// a scan with valuesEqual would, for any collation and column type. The one
// column that gets none is an INTEGER PRIMARY KEY, which is the rowid.
func uniqueColumnIndex(t *catalog.Table, col catalog.Column) (catalog.Index, bool) {
	if t == nil || !(col.Unique || isSingleColumnPrimaryKey(t, col.Name)) {
		return catalog.Index{}, false
	}
	if !t.WithoutRowID && col.Name == integerPrimaryKeyColumn(t) {
		return catalog.Index{}, false // the rowid is its own index
	}
	// Expression carries the collation for indexRuntimeKey; these indexes are
	// never stored in the catalog, so it is not mistaken for an expression index.
	return catalog.Index{Name: runtimeIndexName(uniqueColumnPrefix, col.Name), Columns: singleColumnSlice(col.Name), Unique: true, Expression: col.Collation}, true
}

// singleColumnSlices interns []string{name} for uniqueColumnIndex, which
// runs per inserted row. Callers only read the slice (appending would
// reallocate: cap == len).
var singleColumnSlices sync.Map // string -> []string

func singleColumnSlice(name string) []string {
	if v, ok := singleColumnSlices.Load(name); ok {
		return v.([]string)
	}
	actual, _ := singleColumnSlices.LoadOrStore(name, []string{name})
	return actual.([]string)
}

// runtimeIndexNames interns runtime-only index names: uniqueColumnIndex
// and uniqueIndexShadow run per inserted row (through addRuntime), and
// concatenating the name allocated a string every time. The cache is
// bounded by the distinct index/column names a process ever sees.
var runtimeIndexNames sync.Map // [2]string{prefix, name} -> string

func runtimeIndexName(prefix, name string) string {
	key := [2]string{prefix, name}
	if v, ok := runtimeIndexNames.Load(key); ok {
		return v.(string)
	}
	actual, _ := runtimeIndexNames.LoadOrStore(key, prefix+name)
	return actual.(string)
}

// uniqueIndexPrefix names the runtime-only twin of a declared UNIQUE index. The
// declared index's own btree keys values by exact type, which is not how the
// engine compares them ('1' = '1.0', NOCASE folds case); the twin is keyed by
// valueEqualityKey, so a lookup finds exactly the rows a scan would.
const uniqueIndexPrefix = "\x00ux:"

func uniqueIndexShadow(t *catalog.Table, idx catalog.Index) (catalog.Index, bool) {
	if !idx.Unique || len(idx.Columns) == 0 || idx.Expression != "" {
		return catalog.Index{}, false
	}
	// Expression holds one collation per column, comma separated. The
	// common all-default case needs no slice or join: indexRuntimeKeyFrom
	// reads empty collations back out of the commas.
	expr := ""
	for i, c := range idx.Columns {
		coll := columnCollation(t, c)
		if coll == "" {
			continue
		}
		colls := make([]string, len(idx.Columns))
		for j, c2 := range idx.Columns {
			colls[j] = strings.ToUpper(columnCollation(t, c2))
		}
		_ = i
		expr = strings.Join(colls, ",")
		break
	}
	if expr == "" && len(idx.Columns) > 1 {
		// Literal commas: strings.Repeat would allocate per call, and
		// this runs per inserted row through forEachRuntimeIndex.
		switch len(idx.Columns) {
		case 2:
			expr = ","
		case 3:
			expr = ",,"
		case 4:
			expr = ",,,"
		default:
			expr = strings.Repeat(",", len(idx.Columns)-1)
		}
	}
	return catalog.Index{Name: runtimeIndexName(uniqueIndexPrefix, idx.Name), Columns: idx.Columns, Unique: true, Expression: expr}, true
}

// forEachRuntimeIndex visits the table's declared indexes plus the
// runtime-only ones, in runtimeIndexes order, without building the slice:
// addRuntime runs it per inserted row.
func forEachRuntimeIndex(t *catalog.Table, fn func(catalog.Index)) {
	for _, ix := range t.Indexes {
		fn(ix)
	}
	for _, c := range t.Columns {
		if ix, ok := uniqueColumnIndex(t, c); ok {
			fn(ix)
		}
		if ix, ok := orderedColumnIndex(t, c); ok {
			fn(ix)
		}
	}
	for _, ix := range t.Indexes {
		if sh, ok := uniqueIndexShadow(t, ix); ok {
			fn(sh)
		}
	}
}

// runtimeIndexes is the table's declared indexes plus the runtime-only ones.
func runtimeIndexes(t *catalog.Table) []catalog.Index {
	var extra []catalog.Index
	for _, c := range t.Columns {
		if ix, ok := uniqueColumnIndex(t, c); ok {
			extra = append(extra, ix)
		}
		if ix, ok := orderedColumnIndex(t, c); ok {
			extra = append(extra, ix)
		}
	}
	for _, ix := range t.Indexes {
		if sh, ok := uniqueIndexShadow(t, ix); ok {
			extra = append(extra, sh)
		}
	}
	if len(extra) == 0 {
		return t.Indexes
	}
	return append(append(make([]catalog.Index, 0, len(t.Indexes)+len(extra)), t.Indexes...), extra...)
}

// denseRowIDs reports whether rows hold consecutive rowids in position order,
// and the first rowid. An empty table is dense (the base is set by its first row).
func denseRowIDs(rows *rowStore) (bool, int64) {
	if rows.Len() == 0 {
		return true, 0
	}
	base := rows.Ref(0).RowID
	for i, r := range rows.All() {
		if r.RowID != base+int64(i) {
			return false, 0
		}
	}
	return true, base
}

// newTree makes an empty index tree whose leaves spill with the table's rows.
func (t *tableData) newTree() *btree.Tree {
	tr := btree.New()
	if t.Rows.mgr != nil {
		tr.SetSpiller(t.Rows.mgr)
	}
	return tr
}

// sealTrees makes the table's index trees immutable so their leaves can spill.
func (t *tableData) sealTrees() {
	if t.Rows.mgr != nil {
		defer t.Rows.mgr.resetStall()
	}
	if t.rowids != nil {
		t.rowids.Seal()
	}
	for _, tr := range t.indexes {
		tr.Seal()
	}
}

func (t *tableData) addRowIDPosition(rowid int64, pos int) {
	if t.rowids == nil {
		t.rowids = t.newTree()
		t.rowidsDense = false
	}
	if t.rowidsDense {
		if pos == 0 {
			t.rowidBase = rowid
			return
		}
		if rowid == t.rowidBase+int64(pos) {
			return
		}
		t.undenseRowIDs(pos)
	}
	t.rowids.PutInt64(rowid, pos)
}

// undenseRowIDs switches to the tree for the first n rows (the tree may be
// shared with another state, so it is replaced, never written).
func (t *tableData) undenseRowIDs(n int) {
	tr := t.newTree()
	if n > t.Rows.Len() {
		n = t.Rows.Len()
	}
	for i := 0; i < n; i++ {
		tr.PutInt64(t.Rows.Ref(i).RowID, i)
	}
	t.rowids = tr
	t.rowidsDense = false
}

// appendDenseRowIDs records n appended rows (positions start..start+n-1) when
// they continue the dense run; it reports false when the tree is needed.
func (t *tableData) appendDenseRowIDs(start, n int, rowID func(i int) int64) bool {
	if !t.rowidsDense || t.rowids == nil || n == 0 {
		return false
	}
	base := t.rowidBase
	if start == 0 {
		base = rowID(0)
	}
	for i := 0; i < n; i++ {
		if rowID(i) != base+int64(start+i) {
			return false
		}
	}
	t.rowidBase = base
	return true
}

func (t *tableData) lookupRowID(rowid int64) (int, bool) {
	if t == nil || t.rowids == nil {
		return 0, false
	}
	if t.rowidsDense {
		p := rowid - t.rowidBase
		if p >= 0 && p < int64(t.Rows.Len()) && t.Rows.Ref(int(p)).RowID == rowid {
			return int(p), true
		}
		return 0, false
	}
	var (
		pos int
		ok  bool
	)
	if !t.rowids.View(encodeInt64Key(rowid), func(raw []byte) {
		pos, ok = decodeIntPosition(raw)
	}) {
		return 0, false
	}
	if ok && pos >= 0 && pos < t.Rows.Len() && t.Rows.Ref(pos).RowID != rowid {
		return 0, false // stale: that row has since moved to another key
	}
	return pos, ok
}

// rowBefore is the row at pos as it was before a change in place.
type rowBefore struct {
	pos int
	row rowVersion
}

// reindexLimit is how many changed rows are worth reindexing one by one;
// past it, rebuilding the indexes is cheaper. Each one is held until the
// statement ends, so a memory limit caps the number.
func (t *tableData) reindexLimit() int {
	n := max(t.Rows.Len()/8, 1)
	if t.Rows.mgr != nil {
		n = min(n, 4096)
	}
	return n
}

// reindexRows moves the changed positions from the index keys their rows had
// to the keys they have now, rewriting each affected entry once. Positions
// stay in ascending order, as a rebuild leaves them. It reports false, having
// done nothing, when the indexes need a rebuild instead.
func (t *tableData) reindexRows(schema *catalog.Table, changed []rowBefore) bool {
	if t.deferRuntime || t.rowids == nil || t.indexes == nil || len(changed) > t.reindexLimit() {
		return false
	}
	indexes := runtimeIndexes(schema)
	for _, idx := range indexes {
		if len(idx.Columns) > 0 && t.indexes[idx.Name] == nil {
			return false
		}
	}
	for i := range changed {
		changed[i].row.ensurePositioned(schema)
	}
	for _, idx := range indexes {
		if len(idx.Columns) == 0 {
			continue
		}
		// key -> position -> whether the entry should list it.
		edits := map[string]map[int]bool{}
		edit := func(key []byte, pos int, listed bool) {
			m := edits[string(key)]
			if m == nil {
				m = map[int]bool{}
				edits[string(key)] = m
			}
			m[pos] = listed
		}
		for _, c := range changed {
			old, row := c.row, t.Rows.At(c.pos)
			before := appendIndexRuntimeKeyRow(nil, idx, schema, old)
			after := appendIndexRuntimeKeyRow(nil, idx, schema, row)
			was, is := old.Deleted == 0, row.Deleted == 0
			// An entry whose key did not change is left alone.
			if was && is && string(before) == string(after) {
				continue
			}
			if was {
				edit(before, c.pos, false)
			}
			if is {
				edit(after, c.pos, true)
			}
		}
		for key, m := range edits {
			t.editIndexEntry(idx.Name, []byte(key), m)
		}
	}
	return true
}

func (t *tableData) editIndexEntry(indexName string, key []byte, edits map[int]bool) {
	tr := t.indexes[indexName]
	var positions []int
	tr.View(key, func(raw []byte) {
		positions = make([]int, 0, len(raw)/8+len(edits))
		eachEncodedIndexPosition(raw, func(p int) bool {
			if _, edited := edits[p]; !edited {
				positions = append(positions, p)
			}
			return true
		})
	})
	for p, listed := range edits {
		if listed {
			positions = append(positions, p)
		}
	}
	if len(positions) == 0 {
		tr.Delete(key)
		return
	}
	slices.Sort(positions)
	tr.Put(key, encodeIndexPositions(positions))
}

// rowIDMove is a row whose rowid an UPDATE changed.
type rowIDMove struct {
	old, new int64
	pos      int
}

// moveRowIDs re-keys the moved rows in the rowid tree, leaving every other
// entry and every index (which hold positions, not rowids) as they are.
// Rebuilding them instead costs O(table) for each statement. It reports false
// when a rebuild is the right tool: nothing moved, the runtime structures are
// not current, or so much moved that rebuilding is no slower.
func (t *tableData) moveRowIDs(moves []rowIDMove) bool {
	if len(moves) == 0 || len(moves) > t.Rows.Len()/4 || t.deferRuntime || t.rowids == nil || t.indexes == nil {
		return false
	}
	if t.rowidsDense {
		t.undenseRowIDs(t.Rows.Len())
	}
	// Give up every old key before taking new ones, so rows can swap. An
	// entry is only removed if it still names the row that moved.
	for _, m := range moves {
		key, holds := encodeInt64Key(m.old), false
		t.rowids.View(key, func(raw []byte) {
			pos, ok := decodeIntPosition(raw)
			holds = ok && pos == m.pos
		})
		if holds {
			t.rowids.Delete(key)
		}
	}
	for _, m := range moves {
		if t.Rows.Ref(m.pos).RowID == m.new {
			t.rowids.PutInt64(m.new, m.pos)
		}
	}
	return true
}

// denseRange returns the positions [lo, hi) holding rowids in [start, end).
func (t *tableData) denseRange(start, end *int64) (lo, hi int) {
	n := int64(t.Rows.Len())
	l, h := int64(0), n
	if start != nil && *start > t.rowidBase {
		l = *start - t.rowidBase
	}
	if end != nil {
		if *end <= t.rowidBase {
			h = 0
		} else if e := *end - t.rowidBase; e < n {
			h = e
		}
	}
	if l > n {
		l = n
	}
	if h < l {
		h = l
	}
	return int(l), int(h)
}

func (t *tableData) rangeRowIDs(start *int64, end *int64) []int {
	if t == nil || t.rowids == nil {
		return nil
	}
	if t.rowidsDense {
		lo, hi := t.denseRange(start, end)
		out := make([]int, 0, hi-lo)
		for p := lo; p < hi; p++ {
			out = append(out, p)
		}
		return out
	}
	var startKey, endKey []byte
	if start != nil {
		startKey = encodeInt64Key(*start)
	}
	if end != nil {
		endKey = encodeInt64Key(*end)
	}
	out := []int{} // not nil: a range holding no row needs no scan either
	t.rowids.ViewScan(startKey, endKey, func(_, raw []byte) bool {
		if pos, ok := decodeIntPosition(raw); ok {
			out = append(out, pos)
		}
		return true
	})
	return out
}

func (t *tableData) eachRangeRowID(start *int64, end *int64, fn func(int) bool) bool {
	if t == nil || t.rowids == nil {
		return false
	}
	if t.rowidsDense {
		lo, hi := t.denseRange(start, end)
		for p := lo; p < hi; p++ {
			if !fn(p) {
				break
			}
		}
		return true
	}
	var startKey, endKey []byte
	if start != nil {
		startKey = encodeInt64Key(*start)
	}
	if end != nil {
		endKey = encodeInt64Key(*end)
	}
	t.rowids.ViewScan(startKey, endKey, func(_, raw []byte) bool {
		pos, ok := decodeIntPosition(raw)
		if !ok {
			return true
		}
		return fn(pos)
	})
	return true
}

func (t *tableData) addIndexPosition(schema *catalog.Table, idx catalog.Index, pos int) {
	if pos < 0 || pos >= t.Rows.Len() {
		return
	}
	tr := t.indexes[idx.Name]
	if tr == nil {
		tr = t.newTree()
		t.indexes[idx.Name] = tr
	}
	// Build the key in a stack buffer; only a brand-new tree entry needs
	// an owned copy, the append-to-existing path just probes with it.
	var small [64]byte
	key := appendIndexRuntimeKeyRow(small[:0], idx, schema, t.Rows.At(pos))
	var suffix [8]byte
	binary.LittleEndian.PutUint64(suffix[:], uint64(pos))
	if tr.AppendValue(key, suffix[:]) {
		return
	}
	// The key and its position list share one allocation.
	entry := make([]byte, len(key)+16)
	n := copy(entry, key)
	binary.LittleEndian.PutUint64(entry[n:], 1)
	binary.LittleEndian.PutUint64(entry[n+8:], uint64(pos))
	tr.PutOwned(entry[:n:n], entry[n:])
}

func (t *tableData) lookupIndexPositions(indexName, key string) []int {
	if t == nil || t.indexes == nil || t.indexes[indexName] == nil {
		return nil
	}
	var out []int
	if !t.indexes[indexName].View([]byte(key), func(raw []byte) {
		out = decodeIndexPositions(raw)
	}) {
		return nil
	}
	return out
}

func (t *tableData) eachIndexPosition(indexName, key string, fn func(int) bool) {
	t.eachIndexPositionBytes(indexName, []byte(key), fn)
}

func (t *tableData) eachIndexPositionBytes(indexName string, key []byte, fn func(int) bool) {
	if t == nil || t.indexes == nil || t.indexes[indexName] == nil {
		return
	}
	t.indexes[indexName].View(key, func(raw []byte) {
		eachEncodedIndexPosition(raw, fn)
	})
}

func (t *tableData) rangeIndexPositions(indexName string, start, end []byte) []int {
	if t == nil || t.indexes == nil || t.indexes[indexName] == nil {
		return nil
	}
	var out []int
	t.indexes[indexName].ViewScan(start, end, func(_, raw []byte) bool {
		eachEncodedIndexPosition(raw, func(pos int) bool {
			out = append(out, pos)
			return true
		})
		return true
	})
	return out
}

func (t *tableData) eachRangeIndexPosition(indexName string, start, end []byte, fn func(int) bool) bool {
	if t == nil || t.indexes == nil || t.indexes[indexName] == nil {
		return false
	}
	t.indexes[indexName].ViewScan(start, end, func(_, raw []byte) bool {
		keepGoing := true
		eachEncodedIndexPosition(raw, func(pos int) bool {
			keepGoing = fn(pos)
			return keepGoing
		})
		return keepGoing
	})
	return true
}

func indexRuntimeKey(idx catalog.Index, values map[string]any) string {
	return indexRuntimeKeyFrom(idx, func(col string) any { return values[col] })
}

func indexRuntimeKeyRow(idx catalog.Index, schema *catalog.Table, row rowVersion) string {
	return indexRuntimeKeyFrom(idx, func(col string) any { return row.value(schema, col) })
}

func indexRuntimeKeyFrom(idx catalog.Index, value func(string) any) string {
	if strings.HasPrefix(idx.Name, uniqueColumnPrefix) && len(idx.Columns) == 1 {
		return valueEqualityKey(idx.Expression, value(idx.Columns[0]))
	}
	if strings.HasPrefix(idx.Name, uniqueIndexPrefix) {
		// Expression holds one collation per column, comma separated.
		colls := strings.Split(idx.Expression, ",")
		parts := make([]string, len(idx.Columns))
		for i, c := range idx.Columns {
			coll := ""
			if i < len(colls) {
				coll = colls[i]
			}
			parts[i] = valueEqualityKey(coll, value(c))
		}
		return strings.Join(parts, "\x00")
	}
	if len(idx.Columns) == 1 {
		return runtimeValueKey(value(idx.Columns[0]))
	}
	// Each column's key is length-prefixed, so a probe on the leading column
	// alone is a prefix scan of the tree.
	var small [64]byte
	key := small[:0]
	for _, col := range idx.Columns {
		start := len(key)
		key = append(key, 0, 0, 0, 0)
		key = appendRuntimeKey(key, value(col))
		n := uint32(len(key) - start - 4)
		key[start], key[start+1], key[start+2], key[start+3] = byte(n>>24), byte(n>>16), byte(n>>8), byte(n)
	}
	return string(key)
}

// appendValueEqualityKey is valueEqualityKey appended to dst.
func appendValueEqualityKey(dst []byte, collation string, v any) []byte {
	if _, isText := v.(string); !isText {
		if f, ok := asFloat(v); ok {
			if f == 0 {
				f = 0 // -0 == 0
			}
			dst = append(dst, "n:"...)
			return strconv.AppendFloat(dst, f, 'g', -1, 64)
		}
	}
	switch x := v.(type) {
	case nil:
		return append(dst, "z:"...)
	case string:
		switch strings.ToUpper(collation) {
		case "NOCASE":
			x = asciiLower(x)
		case "RTRIM":
			x = strings.TrimRight(x, " ")
		}
		dst = append(dst, "s:"...)
		return append(dst, x...)
	case []byte:
		dst = append(dst, "x:"...)
		return append(dst, x...)
	}
	dst = append(dst, "o:"...)
	return append(dst, fmt.Sprintf("%#v", v)...)
}

// appendIndexRuntimeKeyRow is indexRuntimeKeyRow appended to dst, so the
// per-insert index maintenance builds no intermediate string.
func appendIndexRuntimeKeyRow(dst []byte, idx catalog.Index, schema *catalog.Table, row rowVersion) []byte {
	value := func(col string) any { return row.value(schema, col) }
	if strings.HasPrefix(idx.Name, uniqueColumnPrefix) && len(idx.Columns) == 1 {
		return appendValueEqualityKey(dst, idx.Expression, value(idx.Columns[0]))
	}
	if strings.HasPrefix(idx.Name, uniqueIndexPrefix) {
		// Expression holds one collation per column, comma separated;
		// walk it without splitting into a slice.
		expr := idx.Expression
		for i, c := range idx.Columns {
			if i > 0 {
				dst = append(dst, 0)
			}
			coll := expr
			if j := strings.IndexByte(expr, ','); j >= 0 {
				coll, expr = expr[:j], expr[j+1:]
			} else {
				expr = ""
			}
			dst = appendValueEqualityKey(dst, coll, value(c))
		}
		return dst
	}
	if len(idx.Columns) == 1 {
		return appendRuntimeKey(dst, value(idx.Columns[0]))
	}
	for _, col := range idx.Columns {
		start := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		dst = appendRuntimeKey(dst, value(col))
		n := uint32(len(dst) - start - 4)
		dst[start], dst[start+1], dst[start+2], dst[start+3] = byte(n>>24), byte(n>>16), byte(n>>8), byte(n)
	}
	return dst
}

// compositeKeyPart appends one column's key, preceded by its 4-byte length.
func compositeKeyPart(buf []byte, part string) []byte {
	n := uint32(len(part))
	buf = append(buf, byte(n>>24), byte(n>>16), byte(n>>8), byte(n))
	return append(buf, part...)
}

// prefixEnd is the smallest key greater than every key that starts with p
// (nil when there is none).
func prefixEnd(p []byte) []byte {
	e := append([]byte(nil), p...)
	for i := len(e) - 1; i >= 0; i-- {
		e[i]++
		if e[i] != 0 {
			return e[:i+1]
		}
	}
	return nil
}

// eachIndexPrefix calls fn for every position under keys that start with prefix.
func (t *tableData) eachIndexPrefix(indexName string, prefix []byte, fn func(int) bool) {
	if t == nil || t.indexes == nil || t.indexes[indexName] == nil {
		return
	}
	stop := false
	t.indexes[indexName].ViewScan(prefix, prefixEnd(prefix), func(_, raw []byte) bool {
		eachEncodedIndexPosition(raw, func(pos int) bool {
			if !fn(pos) {
				stop = true
				return false
			}
			return true
		})
		return !stop
	})
}

func runtimeValueKey(v any) string {
	var small [24]byte
	return string(appendRuntimeKey(small[:0], v))
}

// appendRuntimeKey appends runtimeValueKey(v) to dst without building the
// intermediate strings.
func appendRuntimeKey(dst []byte, v any) []byte {
	switch x := v.(type) {
	case nil:
		return append(dst, "n:"...)
	case int:
		return appendIntKey(dst, int64(x))
	case int64:
		return appendIntKey(dst, x)
	case float64:
		dst = append(dst, "f:"...)
		return strconv.AppendFloat(dst, x, 'g', -1, 64)
	case string:
		dst = append(dst, "s:"...)
		return append(dst, x...)
	case bool:
		if x {
			return append(dst, "b:1"...)
		}
		return append(dst, "b:0"...)
	case []byte:
		dst = append(dst, "x:"...)
		return append(dst, x...)
	default:
		return append(dst, fmt.Sprintf("%#v", v)...)
	}
}

func appendIntKey(dst []byte, v int64) []byte {
	u := uint64(v) ^ (uint64(1) << 63)
	return append(dst, 'i', ':', byte(u>>56), byte(u>>48), byte(u>>40), byte(u>>32), byte(u>>24), byte(u>>16), byte(u>>8), byte(u))
}

func encodeIndexPositions(positions []int) []byte {
	out := make([]byte, 8+len(positions)*8)
	binary.LittleEndian.PutUint64(out[0:8], uint64(len(positions)))
	for i, pos := range positions {
		binary.LittleEndian.PutUint64(out[8+i*8:16+i*8], uint64(pos))
	}
	return out
}

func encodeInt64Key(v int64) []byte {
	var out [8]byte
	binary.BigEndian.PutUint64(out[:], uint64(v)^(uint64(1)<<63))
	return out[:]
}

func encodeIntPosition(pos int) []byte {
	var out [8]byte
	binary.LittleEndian.PutUint64(out[:], uint64(pos))
	return out[:]
}

func decodeIntPosition(data []byte) (int, bool) {
	if len(data) != 8 {
		return 0, false
	}
	return int(binary.LittleEndian.Uint64(data)), true
}

// A posting list is an 8-byte header followed by 8 bytes a position. The
// count is the list's length, not the header's: appends share buffers between
// snapshots (btree.AppendValue), so nothing already written may change.
func decodeIndexPositions(data []byte) []int {
	if len(data) < 8 {
		return nil
	}
	n := (len(data) - 8) / 8
	out := make([]int, n)
	for i := 0; i < n; i++ {
		out[i] = int(binary.LittleEndian.Uint64(data[8+i*8 : 16+i*8]))
	}
	return out
}

func eachEncodedIndexPosition(data []byte, fn func(int) bool) {
	if len(data) < 8 {
		return
	}
	n := (len(data) - 8) / 8
	for i := 0; i < n; i++ {
		if !fn(int(binary.LittleEndian.Uint64(data[8+i*8 : 16+i*8]))) {
			return
		}
	}
}

// pendingRowIDConflictErr returns err when a staged row already has rowid id.
func (t *tableData) pendingRowIDConflictErr(err error, id int64) error {
	if t.pendingRowIDConflict(id) {
		return err
	}
	return nil
}
