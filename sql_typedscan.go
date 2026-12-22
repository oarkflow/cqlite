package cqlite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/internal/catalog"
)

// Typed column scans.
//
// Query materialises a result as []any rows: a flat block of interface
// values plus, on the ORDER BY path, a header slice per row. For a
// caller that only reads a few columns of a large table and folds them
// into its own typed structures — the graph package's count/filter
// fast path is the motivating case, scanning every node and edge —
// that materialisation was the whole remaining cost: ~1.13MB allocated
// to count matching edges over 5k nodes / 25k edges, for a one-integer
// answer.
//
// ScanTableColumns streams the named columns of one plain table to a
// callback as typed values in a reused slice: no SQL parse, no row
// contexts, no []any result. It is a full scan in storage order (the
// order SELECT without ORDER BY returns), skipping deleted rows, with
// an optional single-column equality filter evaluated exactly as
// `eqColumn = ?` would be (column affinity and collation included).
//
// It is not a general query: views, virtual tables, attached schemas
// and expressions are errors, and the caller falls back to Query.
// Row policies, the authorizer, query timeout and the result-row
// limit apply as they do to Query. The callback runs under the read
// lock and must not call back into the database (and must not retain
// the slice or mutate a Blob value).

// ColumnValueKind is the SQLite storage class of a ColumnValue.
type ColumnValueKind uint8

const (
	ColumnNull ColumnValueKind = iota
	ColumnInt
	ColumnFloat
	ColumnText
	ColumnBlob
)

// ColumnValue is one typed column value. Only the field matching Kind
// is meaningful.
type ColumnValue struct {
	Kind  ColumnValueKind
	Int   int64
	Float float64
	Text  string
	Blob  []byte
}

// ScanTableColumns streams columns of table to fn, one call per live
// row. When eqColumn is non-empty, only rows where eqColumn = eqValue
// (SQL equality, so a NULL eqValue matches nothing) are delivered.
func (d *DB) ScanTableColumns(ctx context.Context, table string, columns []string, eqColumn string, eqValue any, fn func(vals []ColumnValue) error) error {
	sql := scanTableSQL(table, columns, eqColumn)
	if err := d.guardPolicies(ctx, sql); err != nil {
		return err
	}
	start := time.Now()
	kind, err := d.guardStatement(sql, scanArgs(eqColumn, eqValue))
	if err != nil {
		d.audit(kind, sql, 0, err, start)
		return err
	}
	ctx, cancel := d.withQueryTimeout(ctx)
	defer cancel()
	if err := d.checkOpen(); err != nil {
		d.audit(kind, sql, 0, err, start)
		return err
	}
	d.explicitMu.Lock()
	if tx := d.explicitTx; tx != nil {
		d.explicitMu.Unlock()
		return tx.ScanTableColumns(ctx, table, columns, eqColumn, eqValue, fn)
	}
	d.explicitMu.Unlock()
	if err := d.refreshIfWALChanged(ctx); err != nil {
		d.audit(kind, sql, 0, err, start)
		return err
	}
	// Materialise deferred/lazy runtime for the target table under the
	// write lock, as queryLocal does, then scan under the read lock.
	for {
		d.mu.RLock()
		data := d.state.Tables[catalog.Normalize(table)]
		if data == nil || !data.runtimeDeferred() {
			break
		}
		d.mu.RUnlock()
		d.mu.Lock()
		d.state.ensureRuntime()
		if data := d.state.Tables[catalog.Normalize(table)]; data != nil && data.runtimeDeferred() {
			d.state.rebuildRuntime()
		}
		d.mu.Unlock()
	}
	defer d.mu.RUnlock()
	stateView := d.state
	stateView.ctes = nil
	n, err := scanTableColumnsState(ctx, &stateView, table, columns, eqColumn, eqValue, d.opts.MaxResultRows, fn)
	d.audit(kind, sql, n, err, start)
	return err
}

// ScanTableColumns is ScanTableColumns inside a transaction: it sees
// the transaction's own writes.
func (t *Tx) ScanTableColumns(ctx context.Context, table string, columns []string, eqColumn string, eqValue any, fn func(vals []ColumnValue) error) error {
	sql := scanTableSQL(table, columns, eqColumn)
	if err := t.db.guardPolicies(ctx, sql); err != nil {
		return err
	}
	if err := t.check(); err != nil {
		return err
	}
	ctx, cancel := t.db.withQueryTimeout(ctx)
	defer cancel()
	t.writes.materializePending()
	t.writes.ensureRuntime()
	if data := t.writes.Tables[catalog.Normalize(table)]; data != nil && data.runtimeDeferred() {
		t.writes.rebuildRuntime()
	}
	stateView := t.writes
	stateView.ctes = nil
	_, err := scanTableColumnsState(ctx, &stateView, table, columns, eqColumn, eqValue, t.db.opts.MaxResultRows, fn)
	return err
}

func scanArgs(eqColumn string, eqValue any) []any {
	if eqColumn == "" {
		return nil
	}
	return []any{eqValue}
}

// scanTableSQL renders the equivalent SELECT for policy/authorizer
// checks and audit. Identifiers are quoted; the value stays a bind.
func scanTableSQL(table string, columns []string, eqColumn string) string {
	cols := make([]string, len(columns))
	for i, c := range columns {
		cols[i] = quoteIdent(catalog.Normalize(c))
	}
	sql := "SELECT " + strings.Join(cols, ", ") + " FROM " + quoteIdent(catalog.Normalize(table))
	if eqColumn != "" {
		sql += " WHERE " + quoteIdent(catalog.Normalize(eqColumn)) + " = ?"
	}
	return sql
}

func scanTableColumnsState(ctx context.Context, s *persistedState, table string, columns []string, eqColumn string, eqValue any, maxRows int, fn func(vals []ColumnValue) error) (int64, error) {
	if fn == nil {
		return 0, errors.New("ScanTableColumns: nil callback")
	}
	if len(columns) == 0 {
		return 0, errors.New("ScanTableColumns: no columns")
	}
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	default:
	}
	name := catalog.Normalize(table)
	if _, isVT := hasVirtualTables(s, table); isVT {
		return 0, fmt.Errorf("ScanTableColumns: %s is a virtual table", table)
	}
	if isSchemaTableName(table) {
		return 0, fmt.Errorf("ScanTableColumns: %s is not a plain table", table)
	}
	t, ok := s.Catalog.Table(table)
	if !ok {
		if _, viewOK := s.Catalog.View(table); viewOK {
			return 0, fmt.Errorf("ScanTableColumns: %s is a view", table)
		}
		return 0, fmt.Errorf("table does not exist: %s", table)
	}
	data := s.Tables[name]
	if data == nil {
		return 0, nil // catalogued but never written: no rows
	}
	if data.runtimeDeferred() {
		return 0, fmt.Errorf("ScanTableColumns: %s runtime not materialised", table)
	}
	// Resolve columns to positional indexes (-1 = rowid).
	idxs := make([]int, len(columns))
	for i, col := range columns {
		c := catalog.Normalize(col)
		if c == "rowid" || c == "_rowid_" || c == "oid" {
			idxs[i] = -1
			continue
		}
		_, idx, found := t.Column(c)
		if !found {
			return 0, fmt.Errorf("no such column: %s", col)
		}
		idxs[i] = idx
	}
	eqIdx := -2 // -2 = no filter, -1 = rowid
	var eqCol string
	var eqWant any
	if eqColumn != "" {
		eqCol = catalog.Normalize(eqColumn)
		if eqCol == "rowid" || eqCol == "_rowid_" || eqCol == "oid" {
			eqIdx = -1
		} else if _, idx, found := t.Column(eqCol); found {
			eqIdx = idx
		} else {
			return 0, fmt.Errorf("no such column: %s", eqColumn)
		}
		eqWant = coerceForColumn(t, eqCol, eqValue)
	}
	collate := "BINARY"
	if eqIdx >= 0 {
		collate = columnCollation(t, eqCol)
	}
	vals := make([]ColumnValue, len(columns))
	var delivered int64
	scan := func(row rowVersion) error {
		if row.Deleted != 0 {
			return nil
		}
		if eqIdx != -2 {
			if eqWant == nil {
				return nil // col = NULL is never true
			}
			var rv any
			if eqIdx == -1 {
				rv = row.RowID
			} else if v, ok := row.positionalAt(eqIdx); ok {
				rv = v
			} else {
				rv = row.value(t, eqCol)
			}
			if rv == nil {
				return nil
			}
			if c, ok := compareSQLite(rv, eqWant, collate); !ok || c != 0 {
				return nil
			}
		}
		for i, idx := range idxs {
			if idx == -1 {
				vals[i] = ColumnValue{Kind: ColumnInt, Int: row.RowID}
				continue
			}
			var v any
			if pv, ok := row.positionalAt(idx); ok {
				v = pv
			} else {
				v = row.value(t, t.Columns[idx].Name)
			}
			cv, err := columnValueOf(v)
			if err != nil {
				return err
			}
			vals[i] = cv
		}
		delivered++
		if maxRows > 0 && delivered > int64(maxRows) {
			return fmt.Errorf("%w: %d rows exceeds limit %d", ErrLimitExceeded, delivered, maxRows)
		}
		if delivered&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		return fn(vals)
	}
	for _, row := range data.Rows.All() {
		if err := scan(row); err != nil {
			return delivered, err
		}
	}
	// Staged inserts not yet folded into Rows are still table rows.
	for i := range data.Pending {
		if err := scan(data.Pending[i]); err != nil {
			return delivered, err
		}
	}
	return delivered, nil
}

// columnValueOf converts a stored value to its SQLite storage class.
// Stored values are canonical (write paths coerce), so anything else
// is reported loudly instead of being silently re-typed.
func columnValueOf(v any) (ColumnValue, error) {
	switch x := v.(type) {
	case nil:
		return ColumnValue{Kind: ColumnNull}, nil
	case int64:
		return ColumnValue{Kind: ColumnInt, Int: x}, nil
	case int:
		return ColumnValue{Kind: ColumnInt, Int: int64(x)}, nil
	case int8:
		return ColumnValue{Kind: ColumnInt, Int: int64(x)}, nil
	case int16:
		return ColumnValue{Kind: ColumnInt, Int: int64(x)}, nil
	case int32:
		return ColumnValue{Kind: ColumnInt, Int: int64(x)}, nil
	case uint8:
		return ColumnValue{Kind: ColumnInt, Int: int64(x)}, nil
	case uint16:
		return ColumnValue{Kind: ColumnInt, Int: int64(x)}, nil
	case uint32:
		return ColumnValue{Kind: ColumnInt, Int: int64(x)}, nil
	case bool:
		if x {
			return ColumnValue{Kind: ColumnInt, Int: 1}, nil
		}
		return ColumnValue{Kind: ColumnInt}, nil
	case float64:
		return ColumnValue{Kind: ColumnFloat, Float: x}, nil
	case float32:
		return ColumnValue{Kind: ColumnFloat, Float: float64(x)}, nil
	case string:
		return ColumnValue{Kind: ColumnText, Text: x}, nil
	case []byte:
		return ColumnValue{Kind: ColumnBlob, Blob: x}, nil
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return ColumnValue{Kind: ColumnInt, Int: i}, nil
		}
		if f, err := x.Float64(); err == nil {
			return ColumnValue{Kind: ColumnFloat, Float: f}, nil
		}
	}
	return ColumnValue{}, fmt.Errorf("ScanTableColumns: unsupported stored value type %T", v)
}
