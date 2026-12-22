package cqlite

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unsafe"

	"github.com/oarkflow/cqlite/internal/btree"
	"github.com/oarkflow/cqlite/internal/catalog"
)

// Bulk positioned inserts and the ephemeral scratch database.
//
// A bulk insert takes rows already in table-column order (flat, row-major)
// and stores them without a statement parse, a row map, or a per-value
// clone per row: the positional values for the whole batch are carved from
// one []any slab and every retained text/blob byte is copied into shared
// byte slabs, so a batch costs a handful of allocations however many rows
// it holds. The copy is what makes the ownership rule simple: the caller
// may mutate or reuse flat and any []byte in it as soon as the call
// returns, and stored rows never alias caller memory (the same guarantee
// the per-row insert path gives by cloning each string and blob).
//
// Semantics match running INSERT INTO t VALUES (?, ...) once per row in
// one transaction, in order: the same coercion and affinity, the same
// rowid assignment, the same constraint errors. One difference is
// atomicity: a bulk insert either stores every row or none of them, even
// when the error is on the last row. Tables whose inserts need work the
// slab path cannot do in bulk (unique columns or indexes other than an
// INTEGER PRIMARY KEY, CHECK constraints, generated columns, foreign keys
// under enforcement, triggers, virtual tables) fall back to the ordinary
// per-row insert machinery on a cloned state, swapped in only on success,
// so the atomicity and the results are the same and only the cost differs.

// byteSlab copies retained text/blob bytes into shared chunks. A value
// handed out from the slab is never written again, so strings may view the
// chunk bytes directly; chunking bounds how much one surviving value can
// retain.
type byteSlab struct {
	cur  []byte
	next int // size of the next chunk to allocate
}

const bulkSlabChunkMax = 4 << 20

func newByteSlab(total int) *byteSlab {
	s := &byteSlab{next: 64 << 10}
	if total > 0 {
		size := min(total, bulkSlabChunkMax)
		s.cur = make([]byte, 0, size)
		s.next = min(max(size*2, 64<<10), bulkSlabChunkMax)
	}
	return s
}

func (s *byteSlab) take(n int) []byte {
	if cap(s.cur)-len(s.cur) < n {
		size := max(s.next, n)
		s.cur = make([]byte, 0, size)
		s.next = min(max(size*2, 64<<10), bulkSlabChunkMax)
	}
	b := s.cur[len(s.cur) : len(s.cur)+n : len(s.cur)+n]
	s.cur = s.cur[:len(s.cur)+n]
	return b
}

func (s *byteSlab) bytes(b []byte) []byte {
	if len(b) == 0 {
		return []byte{}
	}
	if len(b) > bulkSlabChunkMax {
		return append([]byte(nil), b...)
	}
	out := s.take(len(b))
	copy(out, b)
	return out
}

func (s *byteSlab) str(v string) string {
	if v == "" {
		return ""
	}
	if len(v) > bulkSlabChunkMax {
		return strings.Clone(v)
	}
	out := s.take(len(v))
	copy(out, v)
	return unsafe.String(&out[0], len(out))
}

// coerceBulk is coerce with the retention copy done by the slab instead of
// a fresh clone per value. It must stay behaviourally identical to coerce:
// same stored value, same error. The one structural difference is that a
// []byte bind is not cloned up front by normalizeSQLiteBindValue; it is
// carried through and copied by the slab only if it is what gets stored.
// owned is the ownership-transfer mode: the caller guarantees the values
// are canonical storage values it will not mutate or retain (typically a
// query result being moved into another table), so a string the coercion
// leaves unchanged is stored as the very interface value passed in, with
// no copy and no re-boxing. Blobs are still slab-copied even then: a
// []byte result handed back out could otherwise alias the source table's
// stored blob, which safe Go code could mutate.
func coerceBulk(col catalog.Column, v any, strict bool, slab *byteSlab, owned bool) (any, error) {
	switch v.(type) {
	case int64, string:
		// Already canonical; the slab copy happens below if retained.
	case []byte:
		if v.([]byte) == nil {
			v = nil
		}
	default:
		var err error
		v, err = normalizeSQLiteBindValue(v)
		if err != nil {
			return nil, err
		}
	}
	if v == nil {
		if col.NotNull && col.PrimaryKey {
			if base := declBase(col.DeclType); base == "INTEGER" || base == "SERIAL" || base == "BIGSERIAL" {
				return nil, nil
			}
		}
		if col.NotNull {
			return nil, fmt.Errorf("column %s cannot be null", col.Name)
		}
		return nil, nil
	}
	if col.Type == catalog.JSON {
		var document string
		switch value := v.(type) {
		case string:
			document = value
		case []byte:
			document = unsafe.String(unsafe.SliceData(value), len(value))
		default:
			return nil, fmt.Errorf("cannot store %T in JSON column %s", v, col.Name)
		}
		if !validJSONString(document) {
			return nil, fmt.Errorf("invalid JSON for column %s", col.Name)
		}
		if owned {
			if _, isStr := v.(string); isStr {
				return v, nil
			}
		}
		return slab.str(document), nil
	}
	if ev, handled, err := coerceExtended(col, v, strict); handled {
		if err != nil {
			return nil, err
		}
		if owned && sameScalarValue(ev, v) {
			return v, nil
		}
		return slabValue(ev, slab), nil
	}
	if !strict {
		return applyAffinityBulk(col, v, slab, owned), nil
	}
	if !strictDeclAllowed(col) {
		return nil, fmt.Errorf("unsupported STRICT column type: %s", col.DeclType)
	}
	switch col.Type {
	case catalog.Any:
		return slabValueOwned(v, slab, owned), nil
	case catalog.Integer:
		if i, ok := asInt(v); ok {
			if owned {
				if _, isI64 := v.(int64); isI64 {
					return v, nil
				}
			}
			return i, nil
		}
	case catalog.Real:
		if f, ok := asFloat(v); ok {
			if owned {
				if _, isF64 := v.(float64); isF64 {
					return v, nil
				}
			}
			return f, nil
		}
	case catalog.Text:
		if s, ok := v.(string); ok {
			if owned {
				return v, nil
			}
			return slab.str(s), nil
		}
		return slab.str(fmt.Sprint(v)), nil
	case catalog.JSON:
		return slabValueOwned(v, slab, owned), nil // handled above; retained for exhaustive type handling
	case catalog.Blob:
		if x, ok := v.([]byte); ok {
			return slab.bytes(x), nil
		}
	}
	return nil, fmt.Errorf("cannot store %T in %s column %s", v, col.Type, col.Name)
}

// slabValue copies a retained string/blob into the slab; scalars pass
// through. Values produced by a conversion (a formatted number, canonical
// extended text) are already freshly owned, but copying them into the slab
// costs no allocation and keeps one ownership rule for everything stored.
// sameScalarValue reports whether a coercion result is the input value
// unchanged (same type and content), so owned mode may store the input
// interface value itself. Blobs never qualify: they are always copied.
func sameScalarValue(ev, v any) bool {
	switch x := ev.(type) {
	case string:
		y, ok := v.(string)
		return ok && x == y
	case int64:
		y, ok := v.(int64)
		return ok && x == y
	case float64:
		y, ok := v.(float64)
		return ok && x == y
	case bool:
		y, ok := v.(bool)
		return ok && x == y
	case nil:
		return v == nil
	}
	return false
}

func slabValueOwned(v any, slab *byteSlab, owned bool) any {
	if owned {
		if _, isStr := v.(string); isStr {
			return v
		}
	}
	return slabValue(v, slab)
}

func slabValue(v any, slab *byteSlab) any {
	switch x := v.(type) {
	case string:
		return slab.str(x)
	case []byte:
		return slab.bytes(x)
	}
	return v
}

// applyAffinityBulk is applyAffinity with text results slab-copied instead
// of allocated per value.
func applyAffinityBulk(col catalog.Column, v any, slab *byteSlab, owned bool) any {
	if v == nil {
		return nil
	}
	switch col.Type {
	case catalog.Integer:
		if _, ok := v.(int64); ok {
			return v
		}
		if _, ok := v.(int); ok {
			return v
		}
		if i, ok := asInt(v); ok {
			return i
		}
	case catalog.Real:
		if _, ok := v.(float64); ok {
			return v
		}
		if f, ok := asFloat(v); ok {
			return f
		}
	case catalog.Text, catalog.JSON:
		switch x := v.(type) {
		case string:
			if owned {
				return v
			}
			return slab.str(x)
		case []byte:
			return slab.str(unsafe.String(unsafe.SliceData(x), len(x)))
		default:
			return slab.str(fmt.Sprint(v))
		}
	case catalog.Numeric:
		if _, ok := v.(int64); ok {
			return v
		}
		if _, ok := v.(float64); ok {
			return v
		}
		if i, ok := asInt(v); ok {
			return i
		}
		if f, ok := asFloat(v); ok {
			return f
		}
	}
	return slabValueOwned(v, slab, owned)
}

// bulkEligible reports whether the slab path can store rows into t with
// exactly the per-row insert semantics. Anything it cannot prove falls
// back; see the package comment at the top of this file.
func bulkEligible(s *persistedState, t *catalog.Table) bool {
	if _, isVT := hasVirtualTables(s, t.Name); isVT {
		return false
	}
	for _, trg := range s.Catalog.Triggers {
		if catalog.Normalize(trg.Table) == catalog.Normalize(t.Name) {
			return false
		}
	}
	if len(t.Checks) > 0 {
		return false
	}
	if s.Pragmas.ForeignKeys && len(t.ForeignKeys) > 0 {
		return false
	}
	ipk := integerPrimaryKeyColumn(t)
	for _, col := range t.Columns {
		if col.Check != "" || col.Generated != "" {
			return false
		}
		if s.Pragmas.ForeignKeys && col.References != nil {
			return false
		}
		if (col.PrimaryKey || col.Unique) && col.Name != ipk {
			return false
		}
	}
	for _, idx := range t.Indexes {
		if idx.Unique {
			return false
		}
	}
	return true
}

type bulkBatch struct {
	rows      []rowVersion
	nextRowID int64
	lastID    int64
}

// bulkPrepare coerces and validates every row without touching the state,
// so a failure anywhere leaves the table exactly as it was.
func bulkPrepare(ctx context.Context, s *persistedState, t *catalog.Table, data *tableData, flat []any, width int, owned bool) (*bulkBatch, error) {
	n := len(flat) / width
	total := 0
	for _, v := range flat {
		switch x := v.(type) {
		case string:
			if !owned {
				total += len(x)
			}
		case []byte:
			total += len(x)
		}
	}
	slab := newByteSlab(total)
	pos := make([]any, len(flat))
	rows := make([]rowVersion, n)
	pkName := integerPrimaryKeyColumn(t)
	pkIndex := -1
	for i, col := range t.Columns {
		if col.Name == pkName {
			pkIndex = i
		}
	}
	// Existing-rowid membership for the INTEGER PRIMARY KEY check. The
	// runtime tree is trustworthy only when it describes Rows; when it
	// does not (deferred runtime without folded trees) scan Rows once
	// into the batch set instead of trusting a stale tree.
	var seen map[int64]struct{}
	trustTree := data.rowids != nil && (!data.deferRuntime || data.treesValid)
	if pkIndex >= 0 && n > 0 {
		seen = make(map[int64]struct{}, n)
		if !trustTree {
			for _, row := range data.Rows.All() {
				if row.Deleted == 0 {
					seen[row.RowID] = struct{}{}
				}
			}
		}
	}
	nextRowID := t.NextRowID
	var lastID int64
	// A non-integer value in an INTEGER PRIMARY KEY column is stored as
	// given (the rowid is assigned separately) and duplicates are judged
	// by value equality, not rowid. Track those values lazily; the
	// common all-integer batch never allocates this.
	var seenPK map[string]struct{}
	for r := 0; r < n; r++ {
		if r&0xFFF == 0 && r > 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		src := flat[r*width : (r+1)*width]
		dst := pos[r*width : (r+1)*width : (r+1)*width]
		rowid := nextRowID
		for i, col := range t.Columns {
			cv, err := coerceBulk(col, src[i], t.Strict, slab, owned)
			if err != nil {
				return nil, err
			}
			if col.NotNull && cv == nil && (col.Name != pkName || t.WithoutRowID) {
				return nil, fmt.Errorf("column %s cannot be null", col.Name)
			}
			dst[i] = cv
		}
		if pkIndex >= 0 {
			if dst[pkIndex] == nil && !t.WithoutRowID {
				dst[pkIndex] = rowid
			} else if id, ok := asInt(dst[pkIndex]); ok {
				rowid = id
			} else if dst[pkIndex] != nil {
				if seenPK == nil {
					seenPK = map[string]struct{}{}
					for _, row := range data.Rows.All() {
						if row.Deleted == 0 {
							if v := rowColumn(t, row, pkName); v != nil {
								if _, isInt := asInt(v); !isInt {
									seenPK[valueEqualityKey("", v)] = struct{}{}
								}
							}
						}
					}
					for _, row := range data.Pending {
						if row.Deleted == 0 {
							if v := rowColumn(t, row, pkName); v != nil {
								if _, isInt := asInt(v); !isInt {
									seenPK[valueEqualityKey("", v)] = struct{}{}
								}
							}
						}
					}
				}
				key := valueEqualityKey("", dst[pkIndex])
				if _, dup := seenPK[key]; dup {
					return nil, fmt.Errorf("unique constraint failed: %s.%s", t.Name, pkName)
				}
				seenPK[key] = struct{}{}
			}
			if _, dup := seen[rowid]; dup {
				return nil, fmt.Errorf("unique constraint failed: %s.%s", t.Name, pkName)
			}
			if trustTree {
				if p, ok := data.lookupRowID(rowid); ok && p >= 0 && p < data.Rows.Len() && data.Rows.Ref(p).Deleted == 0 {
					return nil, fmt.Errorf("unique constraint failed: %s.%s", t.Name, pkName)
				}
			}
			if data.pendingRowIDConflict(rowid) {
				return nil, fmt.Errorf("unique constraint failed: %s.%s", t.Name, pkName)
			}
			seen[rowid] = struct{}{}
		}
		rows[r] = newPositionedRowVersion(rowid, dst, s.NextTx)
		if rowid >= nextRowID {
			nextRowID = rowid + 1
		}
		lastID = rowid
	}
	return &bulkBatch{rows: rows, nextRowID: nextRowID, lastID: lastID}, nil
}

// bulkStageLive appends prepared rows to Rows and brings the runtime
// structures up to date. When the table was empty the rowid and index
// trees are built with a wide order, so building them costs a node per
// few hundred rows instead of a node per few dozen; the trees are
// ordinary btrees afterwards (fork, spill and lookup semantics unchanged,
// only the node width differs). Spilling tables keep the default order:
// their leaf accounting assumes it.
func bulkStageLive(t *catalog.Table, data *tableData, rows []rowVersion) {
	start := data.Rows.Len()
	empty := start == 0 && len(data.Pending) == 0
	data.Rows.AppendSlice(rows)
	if empty && data.Rows.mgr == nil && len(rows) > 256 {
		order := min(max(len(rows)/2, 256), 2048)
		data.rowids = btree.NewWithOrder(order)
		data.rowidsDense, data.rowidBase = denseRowIDs(&data.Rows)
		if !data.rowidsDense {
			for i := range rows {
				data.rowids.PutInt64(rows[i].RowID, i)
			}
		}
		data.indexes = make(map[string]*btree.Tree, len(t.Indexes))
		for _, idx := range runtimeIndexes(t) {
			if len(idx.Columns) == 0 {
				continue
			}
			tr := btree.NewWithOrder(order)
			data.indexes[idx.Name] = tr
			positions := map[string][]int{}
			for i := range rows {
				if rows[i].Deleted != 0 {
					continue
				}
				key := indexRuntimeKeyRow(idx, t, rows[i])
				positions[key] = append(positions[key], i)
			}
			for key, ps := range positions {
				tr.PutOwned([]byte(key), encodeIndexPositions(ps))
			}
		}
		data.baseRows = data.Rows.Len()
		data.deferRuntime = false
		data.treesValid = false
		return
	}
	for i := range rows {
		data.addRuntime(t, start+i)
	}
}

// bulkInsertState is the shared core. stage decides where prepared rows
// land and how the caller records them (pending run, op log, or nothing
// for a scratch state); it is called only after every row validated.
func bulkInsertState(ctx context.Context, s *persistedState, table string, flat []any, width int, owned bool,
	stage func(t *catalog.Table, data *tableData, batch *bulkBatch) error) (Result, error) {
	if width <= 0 {
		return Result{}, errors.New("bulk insert: width must be positive")
	}
	if len(flat)%width != 0 {
		return Result{}, fmt.Errorf("bulk insert: %d values is not a whole number of %d-column rows", len(flat), width)
	}
	t, data, err := tableForWrite(s, table)
	if err != nil {
		return Result{}, err
	}
	if width != len(t.Columns) {
		return Result{}, fmt.Errorf("bulk insert: table %s has %d columns, width is %d", t.Name, len(t.Columns), width)
	}
	n := len(flat) / width
	if n == 0 {
		return Result{}, nil
	}
	if !bulkEligible(s, t) {
		return bulkInsertFallback(ctx, s, t, flat, width, stage)
	}
	batch, err := bulkPrepare(ctx, s, t, data, flat, width, owned)
	if err != nil {
		return Result{}, err
	}
	if err := stage(t, data, batch); err != nil {
		return Result{}, err
	}
	t.NextRowID = batch.nextRowID
	return Result{RowsAffected: int64(n), LastInsertID: batch.lastID}, nil
}

// bulkInsertFallback runs the ordinary per-row insert machinery on a
// cloned state and swaps it in only when every row succeeded, preserving
// bulk atomicity for tables the slab path does not cover (including
// trigger side effects on other tables, which the clone captures).
func bulkInsertFallback(ctx context.Context, s *persistedState, t *catalog.Table, flat []any, width int,
	stage func(t *catalog.Table, data *tableData, batch *bulkBatch) error) (Result, error) {
	clone := s.clone()
	ct, cdata, err := tableForWrite(&clone, t.Name)
	if err != nil {
		return Result{}, err
	}
	n := len(flat) / width
	// fastInsertValues does not fire triggers or route to a virtual
	// table module; those tables take the general executor per row.
	_, isVT := hasVirtualTables(s, t.Name)
	general := isVT
	for _, trg := range s.Catalog.Triggers {
		if catalog.Normalize(trg.Table) == catalog.Normalize(t.Name) {
			general = true
		}
	}
	var lastID int64
	for r := 0; r < n; r++ {
		if r&0xFFF == 0 && r > 0 {
			if err := ctx.Err(); err != nil {
				return Result{}, err
			}
		}
		row := flat[r*width : (r+1)*width]
		if general {
			res, err := execute(ctx, &clone, insertSQLForTable(ct), row...)
			if err != nil {
				return Result{}, err
			}
			if res.LastInsertID != 0 {
				lastID = res.LastInsertID
			}
			continue
		}
		res, fast, err := fastInsertValues(&clone, ct.Name, row)
		if err != nil {
			return Result{}, err
		}
		if !fast {
			// fastInsertValues declines only on a column-count mismatch,
			// which the width check already excluded; keep a general
			// path anyway so a future decline cannot drop rows.
			res, err = execute(ctx, &clone, insertSQLForTable(ct), row...)
			if err != nil {
				return Result{}, err
			}
		}
		if res.LastInsertID != 0 {
			lastID = res.LastInsertID
		}
	}
	// The clone's runtime trees do not describe rows the general insert
	// path appended directly to Rows while runtime was deferred.
	// Invalidate them so the next validation scans and the next query
	// rebuilds, instead of trusting a stale (possibly empty) tree.
	for _, data := range clone.Tables {
		if data == nil {
			continue
		}
		data.deferRuntime = true
		data.treesValid = false
		data.rowids = nil
		data.indexes = nil
		data.baseRows = 0
	}
	// Swap the clone in. Fields that belong to the live state rather than
	// the data (connection stats, spill manager, statement scratch) stay.
	s.Catalog = clone.Catalog
	s.Tables = clone.Tables
	s.NextTx = clone.NextTx
	s.Pragmas = clone.Pragmas
	nt, ndata, err := tableForWrite(s, t.Name)
	if err != nil {
		return Result{}, err
	}
	_ = cdata
	// The rows are already stored; stage only records them for the
	// caller (op log). A nil batch tells stage there is nothing to add.
	if err := stage(nt, ndata, nil); err != nil {
		return Result{}, err
	}
	return Result{RowsAffected: int64(n), LastInsertID: lastID}, nil
}

// bulkGuardSQL is the statement a bulk insert is authorised as, so policy
// and authorizer checks see the same write a per-row INSERT would be.
func bulkGuardSQL(table string, width int) string {
	return "INSERT INTO " + quoteBulkIdent(table) + " VALUES (" +
		strings.TrimSuffix(strings.Repeat("?, ", max(width, 1)), ", ") + ")"
}

func quoteBulkIdent(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

// BulkInsert inserts flat (row-major, width values per row, in table
// column order) into table in one transaction. It is equivalent to
// INSERT INTO table VALUES (?, ...) per row, atomically: on error no row
// from the call is stored. The caller may reuse or mutate flat and any
// []byte in it after the call returns.
func (d *DB) BulkInsert(ctx context.Context, table string, flat []any, width int) (Result, error) {
	return d.bulkInsert(ctx, table, flat, width, false)
}

func (d *DB) bulkInsert(ctx context.Context, table string, flat []any, width int, owned bool) (Result, error) {
	if err := d.checkOpen(); err != nil {
		return Result{}, err
	}
	guard := bulkGuardSQL(table, width)
	if err := d.guardPolicies(ctx, guard); err != nil {
		return Result{}, err
	}
	if _, err := d.guardStatement(guard, nil); err != nil {
		return Result{}, err
	}
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		return Result{}, err
	}
	res, err := tx.bulkInsert(ctx, table, flat, width, owned)
	if err != nil {
		tx.Rollback()
		return Result{}, err
	}
	if err := tx.CommitContext(ctx); err != nil {
		return Result{}, err
	}
	return res, nil
}

// BulkInsert inserts flat into table inside this transaction, with the
// same semantics as DB.BulkInsert. On error the transaction is unchanged
// by the call and may continue or roll back as the caller chooses.
func (tx *Tx) BulkInsert(ctx context.Context, table string, flat []any, width int) (Result, error) {
	if err := tx.check(); err != nil {
		return Result{}, err
	}
	guard := bulkGuardSQL(table, width)
	if err := tx.db.guardPolicies(ctx, guard); err != nil {
		return Result{}, err
	}
	if tx.readOnly {
		return Result{}, ErrReadOnly
	}
	if _, err := tx.db.guardStatement(guard, nil); err != nil {
		return Result{}, err
	}
	return tx.bulkInsert(ctx, table, flat, width, false)
}

// BulkInsertOwned is BulkInsert with ownership transfer: the caller
// guarantees flat holds canonical storage values (nil, int64, float64,
// string, []byte) that it will not retain or mutate afterwards, as when
// moving a query result into another table. Text the coercion leaves
// unchanged is then stored without copying or re-boxing; blobs are still
// copied, so a blob read back out never aliases the source. Mutating a
// transferred string's backing bytes (only possible through unsafe) or
// reusing flat concurrently with the call breaks the contract.
func (d *DB) BulkInsertOwned(ctx context.Context, table string, flat []any, width int) (Result, error) {
	return d.bulkInsert(ctx, table, flat, width, true)
}

// BulkInsertOwned is Tx.BulkInsert with ownership transfer; see
// DB.BulkInsertOwned for the contract.
func (tx *Tx) BulkInsertOwned(ctx context.Context, table string, flat []any, width int) (Result, error) {
	if err := tx.check(); err != nil {
		return Result{}, err
	}
	guard := bulkGuardSQL(table, width)
	if err := tx.db.guardPolicies(ctx, guard); err != nil {
		return Result{}, err
	}
	if tx.readOnly {
		return Result{}, ErrReadOnly
	}
	if _, err := tx.db.guardStatement(guard, nil); err != nil {
		return Result{}, err
	}
	return tx.bulkInsert(ctx, table, flat, width, true)
}

func (tx *Tx) bulkInsert(ctx context.Context, table string, flat []any, width int, owned bool) (Result, error) {
	stage := func(t *catalog.Table, data *tableData, batch *bulkBatch) error {
		if batch == nil {
			// Fallback rows are already stored in the swapped-in state.
			// Record them as ordinary insert ops so WAL replay and
			// conflict detection see exactly what happened.
			tx.flushPendingInsertLogs()
			sql := insertSQLForTable(t)
			// Copy retained bytes: the op log is read at commit, after
			// the caller may have mutated its []byte values.
			total := 0
			for _, v := range flat {
				switch x := v.(type) {
				case string:
					total += len(x)
				case []byte:
					total += len(x)
				}
			}
			slab := newByteSlab(total)
			copied := make([]any, len(flat))
			for i, v := range flat {
				copied[i] = slabValue(v, slab)
			}
			for r := 0; r < len(flat)/width; r++ {
				tx.ops = append(tx.ops, logicalRecord{SQL: sql, Args: tx.copyLogArgs(copied[r*width : (r+1)*width])})
			}
			return nil
		}
		if data.deferRuntime {
			// Stage as pending inserts and record one run, exactly as a
			// run of fast per-row inserts is recorded: commit encodes
			// the batch from Pending, and a later flush expands the run
			// into ops if other statements need the op log.
			index := len(data.Pending)
			if cap(data.Pending)-len(data.Pending) < len(batch.rows) && !data.pendingShared {
				grown := make([]rowVersion, len(data.Pending), len(data.Pending)+len(batch.rows))
				copy(grown, data.Pending)
				data.Pending = grown
			}
			data.Pending = append(data.Pending, batch.rows...)
			for _, row := range batch.rows {
				data.trackPendingRowID(row.RowID)
			}
			if len(tx.ops) == 0 {
				if m := len(tx.pendingInserts); m > 0 && tx.pendingInserts[m-1].table == t.Name &&
					tx.pendingInserts[m-1].index+tx.pendingInserts[m-1].count == index {
					tx.pendingInserts[m-1].count += len(batch.rows)
				} else {
					tx.pendingInserts = append(tx.pendingInserts, pendingInsertRun{table: t.Name, index: index, count: len(batch.rows)})
				}
				return nil
			}
			tx.flushPendingInsertLogs()
			return nil
		}
		// Runtime is live: rows land in Rows with runtime maintained, and
		// the op log records them (args share the slab bytes, which the
		// caller cannot mutate).
		tx.flushPendingInsertLogs()
		bulkStageLive(t, data, batch.rows)
		sql := insertSQLForTable(t)
		for _, row := range batch.rows {
			tx.ops = append(tx.ops, logicalRecord{SQL: sql, Args: tx.copyLogArgs(row.positionedValues())})
		}
		return nil
	}
	return bulkInsertState(ctx, &tx.writes, table, flat, width, owned, stage)
}

// ScratchDB is an ephemeral in-memory database with no file, WAL, lock or
// checkpoint behind it: state lives in memory and Close discards it. It
// exists for work that builds a throwaway database, queries it and throws
// it away (the shard gather fallback is the motivating case), where
// opening a ":memory:" DB would pay for a temporary directory, WAL and
// pager files, a transaction clone and a checkpoint on close, all for
// data that is never committed.
//
// A ScratchDB is not safe for concurrent use; use it from one goroutine
// at a time, like a Tx. Exec and Query run the ordinary statement
// machinery against the in-memory state, so SQL semantics are the same
// as on a DB; there is no durability, authorizer, policy enforcement or
// attached-database support.
type ScratchDB struct {
	state  persistedState
	closed bool
}

// NewScratchDB returns an empty ephemeral database.
func NewScratchDB() *ScratchDB {
	return &ScratchDB{state: newState()}
}

func (s *ScratchDB) check() error {
	if s == nil || s.closed {
		return errors.New("scratch database is closed")
	}
	return nil
}

// Exec runs one statement (typically CREATE TABLE) against the scratch
// state.
func (s *ScratchDB) Exec(ctx context.Context, query string, args ...any) (Result, error) {
	if err := s.check(); err != nil {
		return Result{}, err
	}
	s.state.materializePending()
	return execute(ctx, &s.state, query, args...)
}

// BulkInsert inserts flat into table; see DB.BulkInsert for semantics.
func (s *ScratchDB) BulkInsert(ctx context.Context, table string, flat []any, width int) (Result, error) {
	return s.bulkInsert(ctx, table, flat, width, false)
}

// BulkInsertOwned inserts flat with ownership transfer; see
// DB.BulkInsertOwned for the contract.
func (s *ScratchDB) BulkInsertOwned(ctx context.Context, table string, flat []any, width int) (Result, error) {
	return s.bulkInsert(ctx, table, flat, width, true)
}

func (s *ScratchDB) bulkInsert(ctx context.Context, table string, flat []any, width int, owned bool) (Result, error) {
	if err := s.check(); err != nil {
		return Result{}, err
	}
	stage := func(t *catalog.Table, data *tableData, batch *bulkBatch) error {
		if batch == nil {
			return nil // fallback rows already stored
		}
		if data.deferRuntime && !data.treesValid {
			// Runtime will be rebuilt from Rows on first use; staging
			// into Rows keeps that rebuild the only runtime cost.
			data.Rows.AppendSlice(batch.rows)
			return nil
		}
		bulkStageLive(t, data, batch.rows)
		return nil
	}
	return bulkInsertState(ctx, &s.state, table, flat, width, owned, stage)
}

// Query runs a read against the scratch state. Returned rows are
// materialized values; they stay valid after Close.
func (s *ScratchDB) Query(ctx context.Context, query string, args ...any) (*Rows, error) {
	if err := s.check(); err != nil {
		return nil, err
	}
	s.state.materializePending()
	view := s.state
	view.ctes = nil
	return queryRows(ctx, &view, query, args...)
}

// Close discards the scratch state. It is idempotent.
func (s *ScratchDB) Close() error {
	if s == nil || s.closed {
		return nil
	}
	s.closed = true
	s.state = persistedState{}
	return nil
}
