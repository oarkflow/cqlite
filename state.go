package cqlite

import (
	"encoding/binary"
	"fmt"
	"strconv"
	"strings"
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
	chunkCap int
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
	Rows           []rowVersion                `json:"rows"`
	Pending        []rowVersion                `json:"-"`
	pendingCapHint int                         `json:"-"`
	pendingRowID   map[int64]struct{}          `json:"-"`
	pendingLast    int64                       `json:"-"`
	pendingAsc     bool                        `json:"-"`
	rowids         *btree.Tree                 `json:"-"`
	indexes        map[string]*btree.Tree      `json:"-"`
	positionArena  positionArena               `json:"-"`
	baseRows       int                         `json:"-"`
	deferRuntime   bool                        `json:"-"`
	rowsShared     bool                        `json:"-"`
	lazyRecords    []pager.Record              `json:"-"`
	lazyPath       string                      `json:"-"`
	lazyPageSize   int                         `json:"-"`
	lazyOpts       pager.Options               `json:"-"`
	lazyCount      int                         `json:"-"`
	pendIdx        map[string]*pendingKeyIndex `json:"-"`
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
	leafKeep    map[*ast.SimpleTable]*leafFilter
	leafColumns map[*ast.SimpleTable]map[string]uint8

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
	TableSegments     map[string][]uint64    `json:"table_segments,omitempty"`
	PrevTableSegments map[string][]uint64    `json:"prev_table_segments,omitempty"`
	Stats             map[string]*TableStats `json:"stats,omitempty"`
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
		Catalog:       catalog.New(),
		Tables:        make(map[string]*tableData, len(s.Tables)),
		NextTx:        s.NextTx,
		Pragmas:       s.Pragmas,
		compositeRead: s.compositeRead,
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
		out.Catalog.VirtualTables = make(map[string]*catalog.VirtualTable, len(s.Catalog.VirtualTables))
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
		out.Catalog.Triggers = make(map[string]*catalog.Trigger, len(s.Catalog.Triggers))
		for name, trg := range s.Catalog.Triggers {
			cp := *trg
			cp.UpdateOf = append([]string(nil), trg.UpdateOf...)
			out.Catalog.Triggers[name] = &cp
		}
	}
	for name, data := range s.Tables {
		td := &tableData{
			Rows: data.Rows[:len(data.Rows):len(data.Rows)],
			// Staged rows are immutable after insertion. Cap the shared slice at
			// its length so the next append allocates and cannot overwrite another
			// transaction's pending rows.
			Pending:        data.Pending[:len(data.Pending):len(data.Pending)],
			pendingCapHint: data.pendingCapHint,
		}
		if len(data.lazyRecords) > 0 {
			td.lazyRecords = append([]pager.Record(nil), data.lazyRecords...)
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
		td.rowids = data.rowids
		td.indexes = data.indexes
		td.baseRows = len(data.Rows)
		td.deferRuntime = true
		td.rowsShared = true
		td.pendingLast = data.pendingLast
		td.pendingAsc = data.pendingAsc
		data.rowsShared = true
		out.Tables[name] = td
	}
	return out
}

func (t *tableData) copyRow(pos int) {
	if t == nil || pos < 0 || pos >= len(t.Rows) {
		return
	}
	if t.rowsShared {
		rows := make([]rowVersion, len(t.Rows))
		copy(rows, t.Rows)
		t.Rows = rows
		t.rowsShared = false
	}
	t.Rows[pos].Values = cloneValues(t.Rows[pos].Values)
	t.Rows[pos].Pos = clonePositionedValues(t.Rows[pos].Pos)
}

func (t *tableData) copyRowForColumnUpdate(pos int, colIdx int, colName string, value any) {
	if t == nil || pos < 0 || pos >= len(t.Rows) {
		return
	}
	cloneRowValues := t.rowsShared
	if t.rowsShared {
		rows := make([]rowVersion, len(t.Rows))
		copy(rows, t.Rows)
		t.Rows = rows
		t.rowsShared = false
	}
	row := &t.Rows[pos]
	if cloneRowValues {
		row.Pos = clonePositionedValues(row.Pos)
	}
	if colIdx >= 0 && colIdx < len(row.Pos) {
		row.Pos[colIdx] = value
	}
	if row.Values != nil {
		if cloneRowValues {
			row.Values = cloneValues(row.Values)
		}
		row.Values[colName] = value
	}
}

func (t *tableData) markRowDeleted(pos int, txid uint64) {
	if t == nil || pos < 0 || pos >= len(t.Rows) {
		return
	}
	if t.rowsShared {
		rows := make([]rowVersion, len(t.Rows))
		copy(rows, t.Rows)
		t.Rows = rows
		t.rowsShared = false
	}
	t.Rows[pos].Deleted = txid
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
		Values:  values,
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

func (r *rowVersion) syncPositioned(schema *catalog.Table) {
	if schema == nil {
		return
	}
	r.Pos = valuesToPositioned(schema, r.Values)
}

func (r *rowVersion) positionedValues() []any {
	return r.Pos
}

func (s *persistedState) rebuildRuntime() {
	s.materializePending()
	for name, data := range s.Tables {
		if tbl := s.Catalog.Tables[name]; tbl != nil {
			data.materializeLazy(tbl)
			data.rebuildRuntime(tbl)
		}
	}
}

func (s *persistedState) deferRuntime() {
	for _, data := range s.Tables {
		if data == nil {
			continue
		}
		data.rowids = nil
		data.indexes = nil
		data.baseRows = len(data.Rows)
		data.deferRuntime = true
		data.rowsShared = false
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
	if s.hasDeferredRuntime() {
		s.rebuildRuntime()
	}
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
		return len(t.Rows) + len(t.Pending) - 1
	}
	t.Rows = append(t.Rows, row)
	pos := len(t.Rows) - 1
	t.addRuntime(schema, pos)
	return pos
}

func (t *tableData) materializePending(schema *catalog.Table) {
	if t == nil || len(t.Pending) == 0 {
		return
	}
	if t.rowsShared {
		rows := make([]rowVersion, len(t.Rows), len(t.Rows)+len(t.Pending))
		copy(rows, t.Rows)
		t.Rows = rows
		t.rowsShared = false
	}
	start := len(t.Rows)
	t.Rows = append(t.Rows, t.Pending...)
	t.Pending = nil
	t.pendIdx = nil
	t.pendingRowID = nil
	t.pendingLast = 0
	t.pendingAsc = false
	for i := start; i < len(t.Rows); i++ {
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
	t.rowids = btree.New()
	t.indexes = make(map[string]*btree.Tree, len(schema.Indexes))
	t.baseRows = len(t.Rows)
	t.deferRuntime = false
	// rowsShared is intentionally preserved: Rows may still alias another
	// state's slice (transaction snapshot), and copyRow relies on the flag
	// to copy-on-write. Clearing it here leaked uncommitted updates into
	// the source state and made delta-WAL diffs miss changes.
	idxs := runtimeIndexes(schema)
	for _, idx := range idxs {
		if len(idx.Columns) > 0 {
			t.indexes[idx.Name] = btree.New()
		}
	}
	for i, row := range t.Rows {
		t.Rows[i].ensurePositioned(schema)
		row = t.Rows[i]
		t.addRowIDPosition(row.RowID, i)
		if row.Deleted != 0 {
			continue
		}
		for _, idx := range idxs {
			if len(idx.Columns) == 0 {
				continue
			}
			t.addIndexPosition(schema, idx, i)
		}
	}
}

func (t *tableData) materializeLazy(schema *catalog.Table) error {
	if t == nil || (len(t.lazyRecords) == 0 && t.lazyPath == "") {
		return nil
	}
	records := t.lazyRecords
	if len(records) == 0 {
		pg, err := pager.OpenWithOptions(t.lazyPath, t.lazyPageSize, t.lazyOpts)
		if err != nil {
			return err
		}
		records, err = pg.ReadRecords()
		closeErr := pg.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
	}
	rows := make([]rowVersion, 0, len(records))
	for _, rec := range records {
		row, err := decodeRowVersionLazy(schema, rec.Values)
		if err != nil {
			return err
		}
		rows = append(rows, row)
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
		return
	}
	if t.rowids == nil || t.indexes == nil {
		t.rebuildRuntime(schema)
		return
	}
	if pos < 0 || pos >= len(t.Rows) {
		return
	}
	row := t.Rows[pos]
	t.addRowIDPosition(row.RowID, pos)
	if row.Deleted != 0 {
		return
	}
	for _, idx := range runtimeIndexes(schema) {
		if len(idx.Columns) == 0 {
			continue
		}
		t.addIndexPosition(schema, idx, pos)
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
	if f, ok := asFloat(v); ok {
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
			x = strings.ToLower(x)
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
	return catalog.Index{Name: uniqueColumnPrefix + col.Name, Columns: []string{col.Name}, Unique: true, Expression: col.Collation}, true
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
	colls := make([]string, len(idx.Columns))
	for i, c := range idx.Columns {
		colls[i] = strings.ToUpper(columnCollation(t, c))
	}
	return catalog.Index{Name: uniqueIndexPrefix + idx.Name, Columns: idx.Columns, Unique: true, Expression: strings.Join(colls, ",")}, true
}

// runtimeIndexes is the table's declared indexes plus the runtime-only ones.
func runtimeIndexes(t *catalog.Table) []catalog.Index {
	var extra []catalog.Index
	for _, c := range t.Columns {
		if ix, ok := uniqueColumnIndex(t, c); ok {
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

func (t *tableData) addRowIDPosition(rowid int64, pos int) {
	if t.rowids == nil {
		t.rowids = btree.New()
	}
	t.rowids.PutInt64(rowid, pos)
}

func (t *tableData) lookupRowID(rowid int64) (int, bool) {
	if t == nil || t.rowids == nil {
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
	return pos, ok
}

func (t *tableData) rangeRowIDs(start *int64, end *int64) []int {
	if t == nil || t.rowids == nil {
		return nil
	}
	var startKey, endKey []byte
	if start != nil {
		startKey = encodeInt64Key(*start)
	}
	if end != nil {
		endKey = encodeInt64Key(*end)
	}
	var out []int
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
	if pos < 0 || pos >= len(t.Rows) {
		return
	}
	tr := t.indexes[idx.Name]
	if tr == nil {
		tr = btree.New()
		t.indexes[idx.Name] = tr
	}
	key := []byte(indexRuntimeKeyRow(idx, schema, t.Rows[pos]))
	var prefix [8]byte
	var suffix [8]byte
	found := false
	tr.View(key, func(positions []byte) {
		if len(positions) < len(prefix) {
			return
		}
		count := binary.LittleEndian.Uint64(positions[:8])
		if count > uint64((len(positions)-len(prefix))/8) || count == ^uint64(0) {
			return
		}
		binary.LittleEndian.PutUint64(prefix[:], count+1)
		binary.LittleEndian.PutUint64(suffix[:], uint64(pos))
		found = true
	})
	if found && tr.AppendValue(key, prefix[:], suffix[:]) {
		return
	}
	tr.PutOwned(key, encodeIndexPositions([]int{pos}))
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
	key := make([]any, 0, len(idx.Columns))
	for _, col := range idx.Columns {
		key = append(key, value(col))
	}
	return fmt.Sprintf("%#v", key)
}

func runtimeValueKey(v any) string {
	switch x := v.(type) {
	case nil:
		return "n:"
	case int:
		return "i:" + string(encodeInt64Key(int64(x)))
	case int64:
		return "i:" + string(encodeInt64Key(x))
	case float64:
		return "f:" + strconv.FormatFloat(x, 'g', -1, 64)
	case string:
		return "s:" + x
	case bool:
		if x {
			return "b:1"
		}
		return "b:0"
	case []byte:
		return "x:" + string(x)
	default:
		return fmt.Sprintf("%#v", v)
	}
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

func decodeIndexPositions(data []byte) []int {
	if len(data) < 8 {
		return nil
	}
	count := binary.LittleEndian.Uint64(data[:8])
	if count > uint64((len(data)-8)/8) {
		return nil
	}
	n := int(count)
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
	count := binary.LittleEndian.Uint64(data[:8])
	if count > uint64((len(data)-8)/8) {
		return
	}
	n := int(count)
	for i := 0; i < n; i++ {
		if !fn(int(binary.LittleEndian.Uint64(data[8+i*8 : 16+i*8]))) {
			return
		}
	}
}
