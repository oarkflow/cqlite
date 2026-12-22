package cqlite

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/internal/catalog"
)

// Replication and local-first synchronisation.
//
// Both build on the durable change log (EnableChangeLog): every change is
// shipped to the other database as a log entry and applied there by primary
// key, in one transaction together with the position reached, so a transfer
// that is interrupted resumes without gaps or repeats.
//
//   - Replicate copies changes one way (primary -> read replica).
//   - Sync exchanges changes both ways (an offline-capable client and a server,
//     or any two peers). Conflicts on the same row are resolved last-writer-
//     wins by the time of the change (ties go to the peer with the larger name),
//     which is a deterministic, convergent rule for row-level state. It is not
//     a substitute for application-level reconciliation of values like balances
//     or stock: two offline decrements of the same counter keep only one.
//
// Changes a peer sent are logged with that peer as their origin and are never
// sent back to it; they are forwarded to other peers, so a server can relay
// between its clients.

// SyncOptions configures Sync and Replicate.
type SyncOptions struct {
	// Tables to synchronise (default: every table that has logged changes).
	Tables []string
	// Batch bounds the entries moved per transaction (default 500).
	Batch int
}

func (o *SyncOptions) batch() int {
	if o.Batch <= 0 {
		return 500
	}
	return o.Batch
}

// SyncResult counts what a transfer did.
type SyncResult struct {
	Applied int // changes written
	Skipped int // changes ignored because the local row was newer
}

// Replicate applies the primary's changes since the last call to the replica,
// as peer name "primary". Run it periodically (or in a loop) to follow it.
func Replicate(ctx context.Context, primary, replica *DB, name string, opts SyncOptions) (SyncResult, error) {
	return pull(ctx, replica, primary, name, "primary:"+name, opts)
}

// Sync pulls a's new changes into b and b's into a. nameA and nameB identify
// the two peers (they must be distinct and stable across calls).
func Sync(ctx context.Context, a, b *DB, nameA, nameB string, opts SyncOptions) (SyncResult, error) {
	if nameA == "" || nameB == "" || nameA == nameB {
		return SyncResult{}, fmt.Errorf("Sync needs two distinct peer names")
	}
	r1, err := pull(ctx, a, b, nameA, nameB, opts)
	if err != nil {
		return r1, err
	}
	r2, err := pull(ctx, b, a, nameB, nameA, opts)
	return SyncResult{Applied: r1.Applied + r2.Applied, Skipped: r1.Skipped + r2.Skipped}, err
}

// pull moves src's log entries into dst. self is dst's own peer name, peer is
// src's.
func pull(ctx context.Context, dst, src *DB, self, peer string, opts SyncOptions) (SyncResult, error) {
	var res SyncResult
	if err := dst.ensureLog(ctx); err != nil {
		return res, err
	}
	if err := src.ensureLog(ctx); err != nil {
		return res, err
	}
	cursorName := "sync:" + peer
	pos, err := dst.LogCursor(ctx, cursorName)
	if err != nil {
		return res, err
	}
	for {
		entries, err := src.ReadLog(ctx, pos, opts.batch(), opts.Tables...)
		if err != nil {
			return res, err
		}
		if len(entries) == 0 {
			return res, nil
		}
		last := entries[len(entries)-1].Cursor
		ship := entries
		for i, e := range entries {
			if e.Origin == self { // came from dst originally
				ship = make([]LogEntry, 0, len(entries)-1)
				ship = append(ship, entries[:i]...)
				for _, e2 := range entries[i+1:] {
					if e2.Origin != self {
						ship = append(ship, e2)
					}
				}
				break
			}
		}
		applied, skipped, err := applyEntries(ctx, dst, self, peer, cursorName, last, ship)
		if err != nil {
			return res, err
		}
		res.Applied += applied
		res.Skipped += skipped
		pos = last
	}
}

// entryKey identifies a row by its primary-key values. It is an internal
// map key (built the same way for local and incoming rows), so it uses a
// compact type-tagged encoding instead of JSON: numbers compare equal
// across int64/float64 as they did under JSON marshalling, strings are
// length-prefixed so composite keys cannot collide.
func entryKey(pk []string, row map[string]any) string {
	var small [64]byte
	b := small[:0]
	for i, c := range pk {
		if i > 0 {
			b = append(b, 0)
		}
		b = appendKeyPart(b, row[c])
	}
	return string(b)
}

// keyFromVals is entryKey for positional pk values (in pk order).
func keyFromVals(vals []any) string {
	var small [64]byte
	b := small[:0]
	for i, v := range vals {
		if i > 0 {
			b = append(b, 0)
		}
		b = appendKeyPart(b, v)
	}
	return string(b)
}

// tableEntryKey is table + "\x00" + entryKey in one allocation.
func tableEntryKey(table string, pk []string, row map[string]any) string {
	var small [96]byte
	b := append(small[:0], table...)
	b = append(b, 0)
	for i, c := range pk {
		if i > 0 {
			b = append(b, 0)
		}
		b = appendKeyPart(b, row[c])
	}
	return string(b)
}

func appendKeyPart(b []byte, v any) []byte {
	switch x := v.(type) {
	case nil:
		return append(b, 'n')
	case string:
		b = append(b, 's')
		b = strconv.AppendInt(b, int64(len(x)), 10)
		b = append(b, ':')
		return append(b, x...)
	case int64:
		b = append(b, 'i')
		return strconv.AppendInt(b, x, 10)
	case int:
		b = append(b, 'i')
		return strconv.AppendInt(b, int64(x), 10)
	case float64:
		if x == float64(int64(x)) && x >= -9e15 && x <= 9e15 {
			b = append(b, 'i')
			return strconv.AppendInt(b, int64(x), 10)
		}
		b = append(b, 'f')
		return strconv.AppendFloat(b, x, 'g', -1, 64)
	case bool:
		if x {
			return append(b, 't')
		}
		return append(b, 'f')
	case []byte:
		b = append(b, 'b')
		b = strconv.AppendInt(b, int64(len(x)), 10)
		b = append(b, ':')
		return append(b, x...)
	}
	j, _ := json.Marshal(v)
	b = append(b, 'j')
	return append(b, j...)
}

// tableApply caches the statements applyEntries runs per table, built once
// per batch instead of rebuilt (with fmt.Sprintf and maps) per entry.
type tableApply struct {
	name       string // canonical table name on the destination
	schema     *catalog.Table
	pk, cols   []string
	pkIdx      []int    // index of each pk column in cols
	pkTypes    []string // declared type of each pk column
	pkCollate  []string
	generated  bool      // any generated column (batched apply refuses these)
	logTrig    [3]bool   // change-log triggers present: insert, update, delete
	logTrigSQL [3]string // their CREATE TRIGGER statements, for drop/recreate
	upsert     string    // INSERT ... ON CONFLICT(pk) DO UPDATE/NOTHING (one row)
	upsertHead string    // INSERT INTO t(cols) VALUES
	upsertTail string    // ON CONFLICT ... suffix ("" without a pk)
	rowPH      string    // "(?, ?, ...)" for one row
	deletePK   string
	deleteHead string // DELETE FROM t WHERE pk IN (  /  WHERE (a, b) IN (
	deleteRows string // no-pk: delete one exactly-matching row
	current    string // SELECT cols FROM t WHERE pk = ?
}

func newTableApply(t *catalog.Table, pk []string) *tableApply {
	cols := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		cols[i] = c.Name
	}
	ta := &tableApply{name: t.Name, schema: t, pk: pk, cols: cols}
	isPK := make(map[string]bool, len(pk))
	for _, c := range pk {
		isPK[c] = true
	}
	for _, c := range pk {
		for i, col := range t.Columns {
			if col.Name == c {
				ta.pkIdx = append(ta.pkIdx, i)
				ta.pkTypes = append(ta.pkTypes, string(col.Type))
				ta.pkCollate = append(ta.pkCollate, col.Collation)
				break
			}
		}
	}
	for _, c := range t.Columns {
		if c.Generated != "" {
			ta.generated = true
		}
	}
	names := make([]string, len(cols))
	ph := make([]string, len(cols))
	var sets []string
	for i, c := range cols {
		names[i] = quoteIdent(c)
		ph[i] = "?"
		if !isPK[c] {
			sets = append(sets, quoteIdent(c)+" = excluded."+quoteIdent(c))
		}
	}
	ta.rowPH = "(" + strings.Join(ph, ", ") + ")"
	ta.upsertHead = fmt.Sprintf("INSERT INTO %s(%s) VALUES ", quoteIdent(t.Name), strings.Join(names, ", "))
	if len(pk) > 0 {
		pkq := make([]string, len(pk))
		where := make([]string, len(pk))
		for i, c := range pk {
			pkq[i] = quoteIdent(c)
			where[i] = quoteIdent(c) + " = ?"
		}
		if len(sets) == 0 {
			ta.upsertTail = " ON CONFLICT(" + strings.Join(pkq, ", ") + ") DO NOTHING"
		} else {
			ta.upsertTail = " ON CONFLICT(" + strings.Join(pkq, ", ") + ") DO UPDATE SET " + strings.Join(sets, ", ")
		}
		ta.deletePK = fmt.Sprintf("DELETE FROM %s WHERE %s", quoteIdent(t.Name), strings.Join(where, " AND "))
		ta.current = fmt.Sprintf("SELECT %s FROM %s WHERE %s", strings.Join(names, ", "), quoteIdent(t.Name), strings.Join(where, " AND "))
		if len(pk) == 1 {
			ta.deleteHead = fmt.Sprintf("DELETE FROM %s WHERE %s IN (", quoteIdent(t.Name), pkq[0])
		} else {
			ta.deleteHead = fmt.Sprintf("DELETE FROM %s WHERE (%s) IN (", quoteIdent(t.Name), strings.Join(pkq, ", "))
		}
	} else {
		where := make([]string, len(cols))
		for i, c := range cols {
			where[i] = quoteIdent(c) + " IS ?"
		}
		ta.deleteRows = fmt.Sprintf("DELETE FROM %s WHERE rowid IN (SELECT rowid FROM %s WHERE %s LIMIT 1)",
			quoteIdent(t.Name), quoteIdent(t.Name), strings.Join(where, " AND "))
	}
	ta.upsert = ta.upsertHead + ta.rowPH + ta.upsertTail
	return ta
}

// apply runs one row change with the cached statements (the same statements
// applyRowChange builds per call).
func (ta *tableApply) apply(ctx context.Context, tx *Tx, ch RowChange) error {
	if ch.Op == "delete" {
		if len(ta.pk) == 0 {
			args := make([]any, len(ta.cols))
			for i, c := range ta.cols {
				args[i] = sqlArg(ch.Before[c])
			}
			_, err := tx.Exec(ctx, ta.deleteRows, args...)
			return err
		}
		args := make([]any, len(ta.pk))
		for i, c := range ta.pk {
			args[i] = sqlArg(ch.Before[c])
		}
		_, err := tx.Exec(ctx, ta.deletePK, args...)
		return err
	}
	args := make([]any, len(ta.cols))
	for i, c := range ta.cols {
		args[i] = sqlArg(ch.After[c])
	}
	_, err := tx.Exec(ctx, ta.upsert, args...)
	return err
}

// currentVals reads the row with row's primary key, positionally.
func (ta *tableApply) currentVals(ctx context.Context, tx *Tx, row map[string]any) ([]any, bool, error) {
	args := make([]any, len(ta.pk))
	for i, c := range ta.pk {
		args[i] = row[c]
	}
	rows, err := tx.Query(ctx, ta.current, args...)
	if err != nil {
		return nil, false, err
	}
	if r, ok := rows.Next(); ok {
		return r, true, nil
	}
	return nil, false, nil
}

// sameVals reports whether positional row vals (in ta.cols order) equals the
// decoded log row after, with sameRow's JSON equality for the common scalar
// types and a sameRow fallback for anything exotic.
func (ta *tableApply) sameVals(vals []any, after map[string]any) bool {
	if len(after) != len(ta.cols) {
		return false
	}
	for i, c := range ta.cols {
		av, ok := after[c]
		if !ok {
			return false
		}
		if eq, comparable := jsonScalarEqual(vals[i], av); !comparable {
			// Exotic type pairing ([]byte vs text, nested JSON): decide by
			// the original JSON comparison.
			cur := make(map[string]any, len(ta.cols))
			for j, c2 := range ta.cols {
				cur[c2] = vals[j]
			}
			return sameRow(cur, after)
		} else if !eq {
			return false
		}
	}
	return true
}

// jsonScalarEqual compares two scalar values as JSON marshalling would;
// comparable=false means the pairing needs the full JSON comparison.
func jsonScalarEqual(a, b any) (equal, comparable bool) {
	switch x := a.(type) {
	case nil:
		return b == nil, true
	case string:
		y, ok := b.(string)
		return ok && x == y, ok || b == nil
	case int64:
		switch y := b.(type) {
		case int64:
			return x == y, true
		case float64:
			return float64(x) == y, true
		case nil:
			return false, true
		}
	case float64:
		switch y := b.(type) {
		case float64:
			return x == y, true
		case int64:
			return x == float64(y), true
		case nil:
			return false, true
		}
	case bool:
		y, ok := b.(bool)
		return ok && x == y, ok || b == nil
	}
	return false, false
}

// applyBatch is the shared preparation for one applyEntries call: per-table
// cached statements, per-entry row keys, and the destination stamps that
// could beat an incoming change.
type applyBatch struct {
	tables     map[string]*tableApply
	pks        map[string][]string
	keys       []string // per entry: table + "\x00" + entryKey ("" for no-pk tables)
	local      map[string][]localStamp
	strategies map[string]map[string]string
	fast       bool // batched apply is provably equivalent for this batch
	direct     bool // direct positioned apply is provably equivalent too
}

func applyEntries(ctx context.Context, dst *DB, self, peer, cursorName string, newPos int64, entries []LogEntry) (applied, skipped int, err error) {
	strategies, err := dst.mergeStrategies(ctx)
	if err != nil {
		return 0, 0, err
	}
	b := &applyBatch{
		tables:     map[string]*tableApply{},
		pks:        map[string][]string{},
		keys:       make([]string, len(entries)),
		strategies: strategies,
		fast:       true,
	}
	for _, e := range entries {
		if _, ok := b.tables[e.Table]; ok {
			continue
		}
		t, terr := dst.userTable(e.Table)
		if terr != nil {
			return 0, 0, fmt.Errorf("replica is missing table %s: %w", e.Table, terr)
		}
		pk := pkColumns(t) // may be empty: such tables merge as multisets
		b.tables[e.Table] = newTableApply(t, pk)
		b.pks[e.Table] = pk
	}
	dst.annotateApplyTables(b)
	for i, e := range entries {
		ta := b.tables[e.Table]
		if len(ta.pk) == 0 {
			continue
		}
		row := e.After
		if e.Op == "delete" {
			row = e.Before
		}
		if !b.direct {
			// Batched apply keys its state map by entry key; direct
			// apply needs keys only to look up local stamps, so it
			// builds them lazily below.
			b.keys[i] = tableEntryKey(e.Table, ta.pk, row)
		}
		if b.fast && !pkValuesNatural(ta, row) {
			b.fast = false
		}
	}
	if !b.fast {
		b.direct = false
		// Direct was assumed when keys were skipped; batched apply
		// needs them after all.
		ensureEntryKeys(b, entries)
	}
	local, err := localStamps(ctx, dst, entries, b, self)
	if err != nil {
		return 0, 0, err
	}
	b.local = local
	if len(local) > 0 {
		ensureEntryKeys(b, entries)
	}
	if b.direct {
		// Direct writes cannot replay onto a newer state, so a commit
		// conflict retries the whole batch (decisions and local stamps
		// recomputed) instead of failing the transfer.
		for attempt := 0; ; attempt++ {
			applied, skipped, err := applyEntriesDirect(ctx, dst, peer, cursorName, newPos, entries, b)
			if errors.Is(err, errDirectNotApplicable) {
				ensureEntryKeys(b, entries)
				break // schema moved under us: batched apply below
			}
			if !errors.Is(err, ErrConflict) || attempt >= 100 {
				return applied, skipped, err
			}
			select {
			case <-ctx.Done():
				return 0, 0, ctx.Err()
			case <-time.After(time.Duration(attempt%8+1) * 100 * time.Microsecond):
			}
			local, err := localStamps(ctx, dst, entries, b, self)
			if err != nil {
				return 0, 0, err
			}
			b.local = local
			if len(local) > 0 {
				ensureEntryKeys(b, entries)
			}
		}
	}
	if b.fast {
		return applyEntriesBatched(ctx, dst, peer, cursorName, newPos, entries, b)
	}
	return applyEntriesPerEntry(ctx, dst, peer, cursorName, newPos, entries, b)
}

// ensureEntryKeys builds any missing per-entry keys (direct apply
// defers them until local stamps prove they are needed).
func ensureEntryKeys(b *applyBatch, entries []LogEntry) {
	for i, e := range entries {
		ta := b.tables[e.Table]
		if len(ta.pk) == 0 || b.keys[i] != "" {
			continue
		}
		row := e.After
		if e.Op == "delete" {
			row = e.Before
		}
		b.keys[i] = tableEntryKey(e.Table, ta.pk, row)
	}
}

// annotateApplyTables records which change-log triggers each destination
// table has and clears b.fast when the schema makes batched apply
// non-equivalent to per-entry apply: generated columns (the upsert would
// name them), a non-binary pk collation (database equality would match
// rows the Go-side key keeps apart), any trigger other than the table's
// own change-log triggers (it could read _cq_origin or write the log), a
// trigger on _cq_log itself, or a cascading foreign key into a batch table
// (cascade writes would add log rows the batch cannot attribute).
func (d *DB) annotateApplyTables(b *applyBatch) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	cat := d.state.Catalog
	for _, ta := range b.tables {
		if len(ta.pk) == 0 {
			continue
		}
		if ta.generated {
			b.fast = false
		}
		for _, coll := range ta.pkCollate {
			if coll != "" && !strings.EqualFold(coll, "binary") {
				b.fast = false
			}
		}
		for i, suffix := range []string{"i", "u", "d"} {
			trig, ok := cat.TriggerByName("_cq_log_" + ta.name + "_" + suffix)
			ta.logTrig[i] = ok
			if ok {
				ta.logTrigSQL[i] = trig.SQL
				// Batched apply drops these triggers inside its
				// transaction and writes the log rows itself, so it
				// must be able to recreate them exactly and know they
				// do nothing beyond the standard log insert.
				if !standardLogTrigger(trig.SQL) {
					b.fast = false
				}
			}
		}
	}
	for name, trig := range cat.Triggers {
		if trig.Table == catalog.Normalize("_cq_log") {
			b.fast = false
			continue
		}
		for _, ta := range b.tables {
			if len(ta.pk) == 0 || trig.Table != catalog.Normalize(ta.name) {
				continue
			}
			isLog := false
			for _, suffix := range []string{"i", "u", "d"} {
				if name == catalog.Normalize("_cq_log_"+ta.name+"_"+suffix) {
					isLog = true
				}
			}
			if !isLog {
				b.fast = false
			}
		}
	}
	for _, t := range cat.Tables {
		for _, c := range t.Columns {
			if c.References == nil {
				continue
			}
			action := strings.ToLower(c.References.OnDelete + " " + c.References.OnUpdate)
			if !strings.Contains(action, "cascade") && !strings.Contains(action, "set ") {
				continue
			}
			for _, ta := range b.tables {
				if len(ta.pk) > 0 && catalog.Normalize(c.References.RefTable) == catalog.Normalize(ta.name) {
					b.fast = false
				}
			}
		}
	}
	b.direct = b.fast && d.directAllowed() && directApplyShape(&d.state, b)
}

var (
	logCols     = []string{"seq", "ts", "tbl", "op", "before", "after", "origin"}
	logPK       = []string{"seq"}
	cursorsCols = []string{"name", "position"}
	cursorsPK   = []string{"name"}
	originCols  = []string{"origin", "ts"}
)

// directApplyShape reports whether every table in the batch, plus the
// system tables direct apply writes, has a shape whose writes need no
// executor enforcement beyond coerce/not-null (which direct apply runs
// itself): single integer primary key, no indexes, unique columns,
// checks, foreign keys (in or out), generated columns, or triggers
// other than the standard change-log ones batched apply already
// verified. Anything else keeps the batched SQL apply.
func directApplyShape(s *persistedState, b *applyBatch) bool {
	if _, _, ok := directSysTable(s, "_cq_log", logCols, logPK, nil); !ok {
		return false
	}
	if _, _, ok := directSysTable(s, "_cq_cursors", cursorsCols, cursorsPK, cursorsPK); !ok {
		return false
	}
	if _, _, ok := directSysTable(s, "_cq_origin", originCols, nil, nil); !ok {
		return false
	}
	for _, ta := range b.tables {
		if !directUserTable(s, ta) {
			return false
		}
	}
	// No foreign key may reference a batch table: a direct delete or
	// update would skip the executor's FK actions and checks.
	for _, t := range s.Catalog.Tables {
		for _, c := range t.Columns {
			if c.References == nil {
				continue
			}
			for _, ta := range b.tables {
				if catalog.Normalize(c.References.RefTable) == catalog.Normalize(ta.name) {
					return false
				}
			}
		}
		for _, fk := range t.ForeignKeys {
			for _, ta := range b.tables {
				if catalog.Normalize(fk.RefTable) == catalog.Normalize(ta.name) {
					return false
				}
			}
		}
	}
	return true
}

func directUserTable(s *persistedState, ta *tableApply) bool {
	if len(ta.pk) != 1 {
		return false
	}
	tbl, ok := s.Catalog.Table(ta.name)
	if !ok || tbl.WithoutRowID || len(tbl.Indexes) > 0 || len(tbl.Checks) > 0 || len(tbl.ForeignKeys) > 0 {
		return false
	}
	if integerPrimaryKeyColumn(tbl) != ta.pk[0] || len(tbl.Columns) != len(ta.cols) {
		return false
	}
	for i, c := range tbl.Columns {
		if c.Name != ta.cols[i] || c.Generated != "" || c.Check != "" || c.References != nil || c.Unique {
			return false
		}
	}
	data := s.Tables[tbl.Name]
	if data == nil || len(data.lazyRecords) > 0 || data.lazyPath != "" {
		return false
	}
	for name, trig := range s.Catalog.Triggers {
		if trig.Table != catalog.Normalize(ta.name) {
			continue
		}
		isLog := false
		for _, suffix := range []string{"i", "u", "d"} {
			if name == catalog.Normalize("_cq_log_"+ta.name+"_"+suffix) {
				isLog = true
			}
		}
		if !isLog {
			return false
		}
	}
	return true
}

// standardLogTrigger reports whether a change-log trigger body is the
// single standard log insert EnableChangeLog creates (nothing else to
// preserve when batched apply drops and recreates it).
func standardLogTrigger(sql string) bool {
	return sql != "" && strings.Count(sql, ";") == 1 &&
		strings.Contains(sql, "INSERT INTO _cq_log") &&
		strings.Contains(sql, "json_object(") &&
		strings.Contains(sql, "_cq_origin")
}

// pkValuesNatural reports whether the entry's pk values have the types the
// destination columns store, so a bulk IN (...) load keyed in Go finds
// exactly the rows per-entry "WHERE pk = ?" would. A value column affinity
// would convert (an int for a TEXT pk, a numeric string for an INTEGER pk,
// a bool, a nested JSON value) makes the batch take the per-entry path.
func pkValuesNatural(ta *tableApply, row map[string]any) bool {
	for i, c := range ta.pk {
		if i >= len(ta.pkTypes) {
			return false
		}
		switch row[c].(type) {
		case nil:
			// A NULL pk may be auto-assigned on insert and cannot be
			// re-read by key for the log row; per-entry apply handles it.
			return false
		case int64, int, float64:
			switch ta.pkTypes[i] {
			case "INTEGER", "NUMERIC", "REAL", "BLOB", "ANY":
			default:
				return false
			}
		case string, []byte:
			switch ta.pkTypes[i] {
			case "TEXT", "JSON", "BLOB", "ANY":
			default:
				return false
			}
		default:
			return false
		}
	}
	return true
}

// pendingWrite is one decided write waiting in a segment.
type pendingWrite struct {
	e        LogEntry
	change   RowChange
	curFound bool  // the row existed when the decision was made
	curVals  []any // stored row before the write (log before-image), if curFound
}

// loadRowsByKey loads the stored row for each representative pk in reps,
// keyed by entryKey. It avoids WHERE pk IN (...): in this engine an IN
// list whose values are mostly absent (the common replication case: new
// rows) falls back to a full scan evaluating the list per row, which is
// orders of magnitude more allocation than the alternatives. A bounded
// range scan on the first pk column covers the wanted keys when they
// share a comparable type; anything it cannot prove absent (range wider
// than the limit, mixed pk types) is checked with per-key pk = ? probes,
// which take the index path.
func loadRowsByKey(ctx context.Context, tx *Tx, ta *tableApply, reps []map[string]any) (map[string][]any, error) {
	out := make(map[string][]any, len(reps))
	if len(reps) == 0 {
		return out, nil
	}
	wanted := make(map[string]map[string]any, len(reps))
	for _, row := range reps {
		wanted[entryKey(ta.pk, row)] = row
	}
	// Range scan on the first pk column, if every wanted value shares a
	// comparable type.
	first := ta.pk[0]
	var lo, hi any
	rangeOK := true
	for _, row := range reps {
		v := row[first]
		switch x := v.(type) {
		case int64:
			if lo == nil {
				lo, hi = x, x
			} else if l, ok := lo.(int64); ok {
				if x < l {
					lo = x
				}
				if x > hi.(int64) {
					hi = x
				}
			} else {
				rangeOK = false
			}
		case int:
			if lo == nil {
				lo, hi = int64(x), int64(x)
			} else if l, ok := lo.(int64); ok {
				if int64(x) < l {
					lo = int64(x)
				}
				if int64(x) > hi.(int64) {
					hi = int64(x)
				}
			} else {
				rangeOK = false
			}
		case string:
			if lo == nil {
				lo, hi = x, x
			} else if l, ok := lo.(string); ok {
				if x < l {
					lo = x
				}
				if x > hi.(string) {
					hi = x
				}
			} else {
				rangeOK = false
			}
		case float64:
			if lo == nil {
				lo, hi = x, x
			} else if l, ok := lo.(float64); ok {
				if x < l {
					lo = x
				}
				if x > hi.(float64) {
					hi = x
				}
			} else {
				rangeOK = false
			}
		default:
			rangeOK = false
		}
		if !rangeOK {
			break
		}
	}
	if rangeOK {
		limit := 4*len(reps) + 64
		names := make([]string, len(ta.cols))
		for i, c := range ta.cols {
			names[i] = quoteIdent(c)
		}
		q := fmt.Sprintf("SELECT %s FROM %s WHERE %s >= ? AND %s <= ? LIMIT %d",
			strings.Join(names, ", "), quoteIdent(ta.name), quoteIdent(first), quoteIdent(first), limit)
		rows, err := tx.Query(ctx, q, lo, hi)
		if err != nil {
			return nil, err
		}
		scanned := 0
		for r, ok := rows.Next(); ok; r, ok = rows.Next() {
			scanned++
			vals := make([]any, len(ta.pk))
			for k, idx := range ta.pkIdx {
				if idx < len(r) {
					vals[k] = r[idx]
				}
			}
			if key := keyFromVals(vals); wanted[key] != nil {
				out[key] = append([]any(nil), r...)
			}
		}
		if scanned < limit {
			return out, nil // range exhausted: missing keys are absent
		}
		// Range truncated: prove the remaining keys one by one below.
	}
	for key, row := range wanted {
		if _, ok := out[key]; ok {
			continue
		}
		vals, found, err := ta.currentVals(ctx, tx, row)
		if err != nil {
			return nil, err
		}
		if found {
			out[key] = append([]any(nil), vals...)
		}
	}
	return out, nil
}

// applyEntriesDirect is applyEntriesBatched with the writes done
// directly on the transaction state: decisions are the batched path's
// decisions (same local stamps, same desired-state and merge-strategy
// rules), but each write is a positioned row insert/update/delete plus
// its change-log row, instead of a multi-row upsert through the SQL
// executor, a re-read of the written rows, and a multi-row log insert.
// The change-log triggers are left in place and simply never fire,
// because no statement writes the tables; the log rows written here
// are the ones the triggers would have written (entry ts, stored
// before/after images, peer origin), in entry order. The gate
// (directApplyShape, rechecked on the transaction state) proves no
// constraint, index, foreign key or trigger beyond coerce/not-null —
// both run here — can observe the difference. A commit conflict is
// returned for the caller to retry; errDirectNotApplicable falls back
// to batched apply.
func applyEntriesDirect(ctx context.Context, dst *DB, peer, cursorName string, newPos int64, entries []LogEntry, b *applyBatch) (applied, skipped int, err error) {
	if !dst.directAllowed() {
		return 0, 0, errDirectNotApplicable
	}
	tx, err := dst.Begin(ctx, TxOptions{})
	if err != nil {
		return 0, 0, err
	}
	fail := func(e error) (int, int, error) { tx.Rollback(); return 0, 0, e }
	s := &tx.writes
	s.ensureRuntime()
	if !directApplyShape(s, b) {
		return fail(errDirectNotApplicable)
	}
	logTbl, logData, _ := directSysTable(s, "_cq_log", logCols, logPK, nil)
	curTbl, curData, _ := directSysTable(s, "_cq_cursors", cursorsCols, cursorsPK, cursorsPK)
	_, orgData, _ := directSysTable(s, "_cq_origin", originCols, nil, nil)
	tx.markDirect()
	// Batched apply leaves _cq_origin empty; do the same.
	for pos := 0; pos < orgData.Rows.Len(); pos++ {
		if row := orgData.Rows.At(pos); row.Deleted == 0 {
			row.Deleted = s.NextTx
			orgData.Rows.Set(pos, row)
		}
	}
	type directTable struct {
		ta   *tableApply
		tbl  *catalog.Table
		data *tableData
	}
	tables := make(map[string]*directTable, len(b.tables))
	for name, ta := range b.tables {
		tbl, _ := s.Catalog.Table(ta.name)
		tables[name] = &directTable{ta: ta, tbl: tbl, data: s.Tables[tbl.Name]}
	}
	writeLog := func(ta *tableApply, e LogEntry, op string, curVals, afterVals []any) {
		seq := logTbl.NextRowID
		logTbl.NextRowID++
		posVals := logData.positionArena.alloc(len(logCols))
		posVals[0], posVals[1], posVals[2], posVals[3] = seq, e.TS, ta.name, op
		if op != "insert" {
			posVals[4] = logRowJSON(ta.cols, curVals)
		}
		if op != "delete" {
			posVals[5] = logRowJSON(ta.cols, afterVals)
		}
		posVals[6] = peer
		logData.stageRow(logTbl, rowVersion{RowID: seq, Pos: posVals, Created: s.NextTx})
	}
	for i, e := range entries {
		dt := tables[e.Table]
		ta := dt.ta
		row := e.After
		if e.Op == "delete" {
			row = e.Before
		}
		rowid, ok := asInt(row[ta.pk[0]])
		if !ok {
			return fail(errDirectNotApplicable)
		}
		strat := b.strategies[strings.ToLower(e.Table)]
		newer := localIsNewer(b.local, e, b.keys[i], peer)
		if newer && len(strat) == 0 {
			skipped++
			continue
		}
		pos, found := dt.data.lookupRowID(rowid)
		curFound := found && dt.data.Rows.At(pos).Deleted == 0
		var curVals []any
		cur := func() []any {
			if curVals == nil && curFound {
				r := dt.data.Rows.At(pos)
				curVals = make([]any, len(ta.cols))
				for j, c := range ta.cols {
					curVals[j] = sysCol(r, j, c)
				}
			}
			return curVals
		}
		if len(strat) == 0 && ((e.Op == "delete" && !curFound) || (e.Op != "delete" && curFound && ta.sameVals(cur(), e.After))) {
			continue
		}
		change := RowChange{Op: e.Op, Before: e.Before, After: e.After}
		if len(strat) > 0 && e.Op != "delete" && curFound {
			curMap := make(map[string]any, len(ta.cols))
			for j, c := range ta.cols {
				curMap[c] = cur()[j]
			}
			merged := mergeWithStrategies(curMap, e.Before, e.After, strat, newer)
			if sameRow(merged, curMap) {
				skipped++
				continue
			}
			change = RowChange{Op: "update", Before: curMap, After: merged}
		} else if newer {
			skipped++
			continue
		}
		if change.Op == "delete" {
			r := dt.data.Rows.At(pos)
			r.Deleted = s.NextTx
			dt.data.Rows.Set(pos, r)
			if ta.logTrig[2] {
				writeLog(ta, e, "delete", cur(), nil)
			}
			applied++
			continue
		}
		// Coerce the whole row before writing anything, as the upsert
		// would: a constraint failure leaves no partial row.
		posVals := dt.data.positionArena.alloc(len(ta.cols))
		for j, col := range dt.tbl.Columns {
			v, cerr := coerce(col, sqlArg(change.After[col.Name]), dt.tbl.Strict)
			if cerr != nil {
				return fail(fmt.Errorf("applying %s %s: %w", e.Op, e.Table, cerr))
			}
			posVals[j] = v
		}
		if pkv, ok := asInt(posVals[ta.pkIdx[0]]); !ok || pkv != rowid {
			return fail(errDirectNotApplicable)
		}
		op := "insert"
		if curFound {
			op = "update"
			sysSetPos(dt.data, pos, ta.cols, posVals)
		} else {
			dt.data.stageRow(dt.tbl, rowVersion{RowID: rowid, Pos: posVals, Created: s.NextTx})
			if rowid >= dt.tbl.NextRowID {
				dt.tbl.NextRowID = rowid + 1
			}
		}
		if (op == "insert" && ta.logTrig[0]) || (op == "update" && ta.logTrig[1]) {
			writeLog(ta, e, op, cur(), posVals)
		}
		applied++
	}
	// Cursor upsert, as the batched path's final statement.
	curPos := -1
	for pos := 0; pos < curData.Rows.Len(); pos++ {
		r := curData.Rows.At(pos)
		if r.Deleted == 0 && strVal(sysCol(r, 0, "name")) == cursorName {
			curPos = pos
			break
		}
	}
	if curPos >= 0 {
		sysSetCols(curData, curPos, cursorsCols, 1, newPos)
	} else {
		rowid := curTbl.NextRowID
		curTbl.NextRowID++
		posVals := curData.positionArena.alloc(len(cursorsCols))
		posVals[0], posVals[1] = cursorName, newPos
		curData.stageRow(curTbl, rowVersion{
			RowID:   rowid,
			Pos:     posVals,
			Values:  map[string]any{"name": cursorName, "position": newPos},
			Created: s.NextTx,
		})
	}
	if err := tx.Commit(); err != nil {
		return 0, 0, err
	}
	return applied, skipped, nil
}

// applyEntriesBatched is applyEntries with the per-entry core statements
// batched: the current rows for every key in the batch are loaded with a
// few IN (...) queries, decisions are made sequentially against that state
// (exactly as the per-entry path decides against the transaction), and
// consecutive writes to one table are flushed as chunked multi-row
// upserts / IN deletes in the same single transaction.
//
// Two details keep it equivalent to per-entry apply:
//   - A key written earlier in the batch is re-read from the transaction
//     before its next decision, because column affinity may have stored a
//     different representation than the incoming JSON value.
//   - Firing the change-log trigger per row is the expensive part, and
//     it would stamp every row with the single _cq_origin ts. So the
//     batch tables' standard log triggers are dropped inside the
//     transaction, each chunk writes the log rows itself in one
//     multi-row insert (each entry's own ts, stored before/after
//     images), and the triggers are recreated before commit. A rollback
//     restores them, and other connections see the old schema until
//     commit.
func applyEntriesBatched(ctx context.Context, dst *DB, peer, cursorName string, newPos int64, entries []LogEntry, b *applyBatch) (applied, skipped int, err error) {
	tx, err := dst.Begin(ctx, TxOptions{})
	if err != nil {
		return 0, 0, err
	}
	fail := func(e error) (int, int, error) { tx.Rollback(); return 0, 0, e }
	if _, err := tx.Exec(ctx, `DELETE FROM _cq_origin`); err != nil {
		return fail(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO _cq_origin(origin, ts) VALUES (?, 0)`, peer); err != nil {
		return fail(err)
	}
	originTS := int64(0)
	setOriginTS := func(ts int64) error {
		if ts == originTS {
			return nil
		}
		originTS = ts
		_, err := tx.Exec(ctx, `UPDATE _cq_origin SET ts = ?`, ts)
		return err
	}
	// Drop the batch tables' log triggers for the duration of the
	// transaction; flush writes their log rows in bulk and they are
	// recreated below before commit.
	var dropped []string
	for _, ta := range b.tables {
		if len(ta.pk) == 0 {
			continue
		}
		for i, suffix := range []string{"i", "u", "d"} {
			if !ta.logTrig[i] {
				continue
			}
			if _, err := tx.Exec(ctx, `DROP TRIGGER `+quoteIdent("_cq_log_"+ta.name+"_"+suffix)); err != nil {
				return fail(err)
			}
			dropped = append(dropped, ta.logTrigSQL[i])
		}
	}
	// Bulk-load the current row for every distinct pk in the batch.
	state := map[string][]any{}
	for table, ta := range b.tables {
		if len(ta.pk) == 0 {
			continue
		}
		seen := map[string]bool{}
		var reps []map[string]any
		for i, e := range entries {
			if e.Table != table || seen[b.keys[i]] {
				continue
			}
			seen[b.keys[i]] = true
			row := e.After
			if e.Op == "delete" {
				row = e.Before
			}
			reps = append(reps, row)
		}
		found, err := loadRowsByKey(ctx, tx, ta, reps)
		if err != nil {
			return fail(err)
		}
		for key, vals := range found {
			state[table+"\x00"+key] = vals
		}
	}
	dirty := map[string]bool{}
	var segTable string
	var segDelete bool
	var seg []pendingWrite
	flush := func() error {
		if len(seg) == 0 {
			return nil
		}
		ta := b.tables[segTable]
		var q strings.Builder
		args := make([]any, 0, len(seg)*len(ta.cols))
		if segDelete {
			q.WriteString(ta.deleteHead)
			for j, w := range seg {
				if j > 0 {
					q.WriteString(", ")
				}
				if len(ta.pk) > 1 {
					q.WriteString("(")
					for k := range ta.pk {
						if k > 0 {
							q.WriteString(", ")
						}
						q.WriteString("?")
					}
					q.WriteString(")")
				} else {
					q.WriteString("?")
				}
				for _, c := range ta.pk {
					args = append(args, sqlArg(w.change.Before[c]))
				}
			}
			q.WriteString(")")
		} else {
			q.WriteString(ta.upsertHead)
			for j, w := range seg {
				if j > 0 {
					q.WriteString(", ")
				}
				q.WriteString(ta.rowPH)
				for _, c := range ta.cols {
					args = append(args, sqlArg(w.change.After[c]))
				}
			}
			q.WriteString(ta.upsertTail)
		}
		if _, err := tx.Exec(ctx, q.String(), args...); err != nil {
			return fmt.Errorf("applying %s %s: %w", seg[0].e.Op, segTable, err)
		}
		// Write the change-log rows the dropped triggers would have
		// written, in one multi-row insert: each entry's own ts, the
		// stored before-image, and the stored after-image re-read from
		// the transaction (column affinity may have converted values).
		// Only ops whose trigger was present are logged, as before.
		type loggedWrite struct {
			w  pendingWrite
			op string
		}
		var logged []loggedWrite
		for _, w := range seg {
			switch {
			case segDelete:
				if ta.logTrig[2] {
					logged = append(logged, loggedWrite{w, "delete"})
				}
			case w.curFound:
				if ta.logTrig[1] {
					logged = append(logged, loggedWrite{w, "update"})
				}
			default:
				if ta.logTrig[0] {
					logged = append(logged, loggedWrite{w, "insert"})
				}
			}
		}
		if len(logged) > 0 {
			var afterVals map[string][]any
			if !segDelete {
				reps := make([]map[string]any, len(logged))
				for j, lw := range logged {
					reps[j] = lw.w.change.After
				}
				var err error
				afterVals, err = loadRowsByKey(ctx, tx, ta, reps)
				if err != nil {
					return err
				}
			}
			var q strings.Builder
			q.WriteString(`INSERT INTO _cq_log(ts, tbl, op, before, after, origin) VALUES `)
			args := make([]any, 0, len(logged)*3)
			for j, lw := range logged {
				if j > 0 {
					q.WriteString(", ")
				}
				args = append(args, lw.w.e.TS)
				q.WriteString("(?, ")
				q.WriteString(litSQL(ta.name))
				q.WriteString(", ")
				q.WriteString(litSQL(lw.op))
				q.WriteString(", ")
				if lw.op == "insert" {
					q.WriteString("NULL")
				} else {
					q.WriteString("?")
					args = append(args, logRowJSON(ta.cols, lw.w.curVals))
				}
				q.WriteString(", ")
				if lw.op == "delete" {
					q.WriteString("NULL")
				} else {
					row := lw.w.change.After
					vals := make([]any, len(ta.pk))
					for k, c := range ta.pk {
						vals[k] = row[c]
					}
					stored, ok := afterVals[keyFromVals(vals)]
					if !ok {
						return fmt.Errorf("applying %s %s: written row not found for change log", lw.w.e.Op, segTable)
					}
					q.WriteString("?")
					args = append(args, logRowJSON(ta.cols, stored))
				}
				q.WriteString(", ")
				q.WriteString(litSQL(peer))
				q.WriteString(")")
			}
			if _, err := tx.Exec(ctx, q.String(), args...); err != nil {
				return fmt.Errorf("applying %s %s: %w", seg[0].e.Op, segTable, err)
			}
		}
		seg = seg[:0]
		return nil
	}
	for i, e := range entries {
		ta := b.tables[e.Table]
		row := e.After
		if e.Op == "delete" {
			row = e.Before
		}
		if len(ta.pk) == 0 {
			// No key: rows are a multiset and every change is applied once, in
			// order (an update is "remove the old row, add the new one").
			if err := flush(); err != nil {
				return fail(err)
			}
			if err := setOriginTS(e.TS); err != nil {
				return fail(err)
			}
			if e.Op != "insert" {
				if err := ta.apply(ctx, tx, RowChange{Op: "delete", Before: e.Before}); err != nil {
					return fail(err)
				}
			}
			if e.Op != "delete" {
				if err := ta.apply(ctx, tx, RowChange{Op: "insert", After: e.After}); err != nil {
					return fail(err)
				}
			}
			applied++
			continue
		}
		skey := b.keys[i]
		if dirty[skey] {
			if err := flush(); err != nil {
				return fail(err)
			}
			curVals, curFound, err := ta.currentVals(ctx, tx, row)
			if err != nil {
				return fail(err)
			}
			if curFound {
				state[skey] = append([]any(nil), curVals...)
			} else {
				delete(state, skey)
			}
			dirty[skey] = false
		}
		strat := b.strategies[strings.ToLower(e.Table)]
		// Last writer wins: skip when the destination already holds a newer
		// change to this row (ties: the larger peer name wins).
		newer := localIsNewer(b.local, e, skey, peer)
		if newer && len(strat) == 0 {
			skipped++
			continue
		}
		// Already in the desired state (a change that travelled round a relay)?
		curVals, curFound := state[skey]
		if len(strat) == 0 && ((e.Op == "delete" && !curFound) || (e.Op != "delete" && curFound && ta.sameVals(curVals, e.After))) {
			continue
		}
		change := RowChange{Op: e.Op, Before: e.Before, After: e.After}
		if len(strat) > 0 && e.Op != "delete" && curFound {
			// Column strategies merge the change into the local row instead of
			// overwriting it; other columns stay last-writer-wins.
			cur := make(map[string]any, len(ta.cols))
			for j, c := range ta.cols {
				cur[c] = curVals[j]
			}
			merged := mergeWithStrategies(cur, e.Before, e.After, strat, newer)
			if sameRow(merged, cur) {
				skipped++
				continue
			}
			change = RowChange{Op: "update", Before: cur, After: merged}
		} else if newer {
			skipped++
			continue
		}
		isDelete := change.Op == "delete"
		chunkRows := 480 / len(ta.cols)
		if isDelete {
			chunkRows = 128 / len(ta.pk)
		}
		if chunkRows < 1 {
			chunkRows = 1
		}
		if len(seg) > 0 && (segTable != e.Table || segDelete != isDelete || len(seg) >= chunkRows) {
			if err := flush(); err != nil {
				return fail(err)
			}
		}
		if len(seg) == 0 {
			segTable, segDelete = e.Table, isDelete
		}
		seg = append(seg, pendingWrite{e: e, change: change, curFound: curFound, curVals: curVals})
		if isDelete {
			delete(state, skey)
		} else {
			vals := make([]any, len(ta.cols))
			for j, c := range ta.cols {
				vals[j] = change.After[c]
			}
			state[skey] = vals
		}
		dirty[skey] = true
		applied++
	}
	if err := flush(); err != nil {
		return fail(err)
	}
	for _, sql := range dropped {
		if _, err := tx.Exec(ctx, sql); err != nil {
			return fail(err)
		}
	}
	if _, err := tx.Exec(ctx, `DELETE FROM _cq_origin`); err != nil {
		return fail(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO _cq_cursors(name, position) VALUES (?, ?) ON CONFLICT(name) DO UPDATE SET position = excluded.position`, cursorName, newPos); err != nil {
		return fail(err)
	}
	return applied, skipped, tx.Commit()
}

// logRowJSON renders a stored row as the change-log trigger's
// json_object(col, NEW.col, ...) would: column order preserved, JSON text
// stored in a column embedded as JSON, integral floats as integers, blobs
// as text. It is the before/after image batched apply writes itself.
func logRowJSON(cols []string, vals []any) string {
	b := make([]byte, 0, 64)
	b = append(b, '{')
	for i, c := range cols {
		if i > 0 {
			b = append(b, ',')
		}
		b = appendLogJSONString(b, c)
		b = append(b, ':')
		var v any
		if i < len(vals) {
			v = vals[i]
		}
		b = appendLogValue(b, v)
	}
	return string(append(b, '}'))
}

func appendLogValue(b []byte, v any) []byte {
	switch x := v.(type) {
	case nil:
		return append(b, "null"...)
	case bool:
		if x {
			return append(b, "true"...)
		}
		return append(b, "false"...)
	case int64:
		return strconv.AppendInt(b, x, 10)
	case int:
		return strconv.AppendInt(b, int64(x), 10)
	case float64:
		if x == float64(int64(x)) && x >= -9e15 && x <= 9e15 {
			return strconv.AppendInt(b, int64(x), 10)
		}
		j, err := json.Marshal(x)
		if err != nil { // NaN/Inf: json_object stores null
			return append(b, "null"...)
		}
		return append(b, j...)
	case string:
		if t := strings.TrimSpace(x); len(t) > 0 && (t[0] == '[' || t[0] == '{') && json.Valid([]byte(x)) {
			var buf bytes.Buffer
			if err := json.Compact(&buf, []byte(x)); err == nil {
				return append(b, buf.String()...)
			}
		}
		return appendLogJSONString(b, x)
	case []byte:
		return appendLogJSONString(b, string(x))
	case json.Number:
		return append(b, x...)
	default:
		j, err := json.Marshal(v)
		if err != nil {
			return append(b, "null"...)
		}
		return append(b, j...)
	}
}

// appendLogJSONString appends s as a JSON string literal. Invalid UTF-8
// becomes U+FFFD, as it does through the trigger's json_object.
func appendLogJSONString(b []byte, s string) []byte {
	b = append(b, '"')
	for _, r := range s {
		switch r {
		case '"':
			b = append(b, '\\', '"')
		case '\\':
			b = append(b, '\\', '\\')
		case '\n':
			b = append(b, '\\', 'n')
		case '\r':
			b = append(b, '\\', 'r')
		case '\t':
			b = append(b, '\\', 't')
		case '\b':
			b = append(b, '\\', 'b')
		case '\f':
			b = append(b, '\\', 'f')
		default:
			if r < 0x20 {
				b = append(b, fmt.Sprintf("\\u%04x", r)...)
			} else {
				b = append(b, string(r)...)
			}
		}
	}
	return append(b, '"')
}

// applyEntriesPerEntry is the original one-statement-per-entry apply, kept
// for batches whose schema or pk value types make batched apply
// non-equivalent (see annotateApplyTables and pkValuesNatural).
func applyEntriesPerEntry(ctx context.Context, dst *DB, peer, cursorName string, newPos int64, entries []LogEntry, b *applyBatch) (applied, skipped int, err error) {
	tx, err := dst.Begin(ctx, TxOptions{})
	if err != nil {
		return 0, 0, err
	}
	fail := func(e error) (int, int, error) { tx.Rollback(); return 0, 0, e }
	if _, err := tx.Exec(ctx, `DELETE FROM _cq_origin`); err != nil {
		return fail(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO _cq_origin(origin, ts) VALUES (?, 0)`, peer); err != nil {
		return fail(err)
	}
	originTS := int64(0)
	setOriginTS := func(ts int64) error {
		if ts == originTS {
			return nil
		}
		originTS = ts
		_, err := tx.Exec(ctx, `UPDATE _cq_origin SET ts = ?`, ts)
		return err
	}
	for i, e := range entries {
		ta := b.tables[e.Table]
		row := e.After
		if e.Op == "delete" {
			row = e.Before
		}
		if len(ta.pk) == 0 {
			// No key: rows are a multiset and every change is applied once, in
			// order (an update is "remove the old row, add the new one").
			if err := setOriginTS(e.TS); err != nil {
				return fail(err)
			}
			if e.Op != "insert" {
				if err := ta.apply(ctx, tx, RowChange{Op: "delete", Before: e.Before}); err != nil {
					return fail(err)
				}
			}
			if e.Op != "delete" {
				if err := ta.apply(ctx, tx, RowChange{Op: "insert", After: e.After}); err != nil {
					return fail(err)
				}
			}
			applied++
			continue
		}
		strat := b.strategies[strings.ToLower(e.Table)]
		// Last writer wins: skip when the destination already holds a newer
		// change to this row (ties: the larger peer name wins).
		newer := localIsNewer(b.local, e, b.keys[i], peer)
		if newer && len(strat) == 0 {
			skipped++
			continue
		}
		// Already in the desired state (a change that travelled round a relay)?
		curVals, curFound, err := ta.currentVals(ctx, tx, row)
		if err != nil {
			return fail(err)
		}
		if len(strat) == 0 && ((e.Op == "delete" && !curFound) || (e.Op != "delete" && curFound && ta.sameVals(curVals, e.After))) {
			continue
		}
		change := RowChange{Op: e.Op, Before: e.Before, After: e.After}
		if len(strat) > 0 && e.Op != "delete" && curFound {
			// Column strategies merge the change into the local row instead of
			// overwriting it; other columns stay last-writer-wins.
			cur := make(map[string]any, len(ta.cols))
			for j, c := range ta.cols {
				cur[c] = curVals[j]
			}
			merged := mergeWithStrategies(cur, e.Before, e.After, strat, newer)
			if sameRow(merged, cur) {
				skipped++
				continue
			}
			change = RowChange{Op: "update", Before: cur, After: merged}
		} else if newer {
			skipped++
			continue
		}
		if err := setOriginTS(e.TS); err != nil {
			return fail(err)
		}
		if err := ta.apply(ctx, tx, change); err != nil {
			return fail(fmt.Errorf("applying %s %s: %w", e.Op, e.Table, err))
		}
		applied++
	}
	if _, err := tx.Exec(ctx, `DELETE FROM _cq_origin`); err != nil {
		return fail(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO _cq_cursors(name, position) VALUES (?, ?) ON CONFLICT(name) DO UPDATE SET position = excluded.position`, cursorName, newPos); err != nil {
		return fail(err)
	}
	return applied, skipped, tx.Commit()
}

// localStamp is when, and by whom, the destination changed a row.
type localStamp struct {
	ts     int64
	origin string
}

// localStamps reads the destination's log once for a whole batch and indexes
// the changes that could beat an incoming one (table + key -> stamps),
// instead of re-reading the log for every entry. It queries per table with
// that table's earliest incoming ts, so unrelated tables and older history
// are not decoded. Only the newest stamp per origin is kept per row: an
// older stamp from the same origin can never beat a change the newer one
// does not.
func localStamps(ctx context.Context, dst *DB, entries []LogEntry, b *applyBatch, self string) (map[string][]localStamp, error) {
	out := map[string][]localStamp{}
	if len(entries) == 0 {
		return out, nil
	}
	minTS := map[string]int64{}
	for _, e := range entries {
		if cur, ok := minTS[e.Table]; !ok || e.TS < cur {
			minTS[e.Table] = e.TS
		}
	}
	add := func(skey string, ts int64, origin string) {
		stamps := out[skey]
		for i, st := range stamps {
			if st.origin == origin {
				if ts > st.ts {
					stamps[i].ts = ts
					out[skey] = stamps
				}
				return
			}
		}
		out[skey] = append(stamps, localStamp{ts: ts, origin: origin})
	}
	addRow := func(table string, pk []string, ts int64, origin string, before, after any) {
		// Only the pk fields identify the stamped row; decode just
		// those instead of the whole row image.
		vals, ok := decodeLogPKVals(after, pk)
		if !ok {
			vals, ok = decodeLogPKVals(before, pk)
		}
		if !ok {
			row := decodeLogMap(after)
			if row == nil {
				row = decodeLogMap(before)
			}
			if row == nil {
				return
			}
			vals = make([]any, len(pk))
			for i, c := range pk {
				vals[i] = row[c]
			}
		}
		var small [96]byte
		key := append(small[:0], table...)
		key = append(key, 0)
		for i, v := range vals {
			if i > 0 {
				key = append(key, 0)
			}
			key = appendKeyPart(key, v)
		}
		add(string(key), ts, origin)
	}
	// Direct scan of the log table when it has its created shape: the
	// SQL form evaluates its WHERE parameters per scanned row.
	if dst.directShapeOK("_cq_log", logCols, logPK, nil) {
		if err := dst.refreshIfWALChanged(ctx); err != nil {
			return nil, err
		}
		dst.mu.RLock()
		if _, data, ok := directSysTable(&dst.state, "_cq_log", logCols, logPK, nil); ok && len(data.Pending) == 0 {
			for pos := 0; pos < data.Rows.Len(); pos++ {
				r := data.Rows.At(pos)
				if r.Deleted != 0 {
					continue
				}
				table := strVal(sysCol(r, 2, "tbl"))
				pk, wanted := b.pks[table]
				if !wanted || len(pk) == 0 {
					continue
				}
				ts := toInt64(sysCol(r, 1, "ts"))
				if ts < minTS[table] {
					continue
				}
				origin := self
				if o := sysCol(r, 6, "origin"); o != nil {
					origin = strVal(o)
				}
				addRow(table, pk, ts, origin, sysCol(r, 4, "before"), sysCol(r, 5, "after"))
			}
			dst.mu.RUnlock()
			return out, nil
		}
		dst.mu.RUnlock()
	}
	for table, pk := range b.pks {
		if len(pk) == 0 {
			continue
		}
		rows, err := dst.Query(ctx, `SELECT ts, origin, before, after FROM _cq_log WHERE tbl = ? AND ts >= ? ORDER BY seq`, table, minTS[table])
		if err != nil {
			return nil, err
		}
		for r, ok := rows.Next(); ok; r, ok = rows.Next() {
			origin := self
			if r[1] != nil {
				origin = strVal(r[1])
			}
			addRow(table, pk, toInt64(r[0]), origin, r[2], r[3])
		}
	}
	return out, nil
}

// localIsNewer reports whether the destination holds a change to the same row
// that beats e under last-writer-wins (ties: the larger peer name wins).
// skey is the entry's table + "\x00" + entryKey.
func localIsNewer(local map[string][]localStamp, e LogEntry, skey, peer string) bool {
	for _, st := range local[skey] {
		origin := st.origin
		if origin == peer && st.ts == e.TS {
			continue // the very change being re-applied
		}
		if st.ts > e.TS || (st.ts == e.TS && strings.Compare(origin, peer) > 0) {
			return true
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// Column merge strategies
// ---------------------------------------------------------------------------

// Merge strategies for SetMergeStrategy.
const (
	// MergeCounter treats the column as a counter: a remote change contributes
	// its delta (new - old) to the local value, so concurrent increments and
	// decrements on different peers all count.
	MergeCounter = "counter"
	// MergeMax and MergeMin keep the larger / smaller of the two values.
	MergeMax = "max"
	MergeMin = "min"
	// MergeSet treats a column holding a JSON array as a set: concurrent
	// additions are unioned (removals are not propagated; use LWW for that).
	MergeSet = "set"
)

const mergeDDL = `CREATE TABLE IF NOT EXISTS _cq_merge (tbl TEXT NOT NULL, col TEXT NOT NULL, strategy TEXT NOT NULL, PRIMARY KEY (tbl, col))`

// SetMergeStrategy chooses how Sync and Replicate merge concurrent changes of
// one column. Without a strategy a column follows its row's last-writer-wins
// rule, under which two offline decrements of the same counter keep only one;
// with MergeCounter both are applied. Set the same strategy on every peer.
//
// Counter and set merges are applied once per change, so peers must be
// connected as a tree (clients around one server, or a chain). In a mesh where
// a change can reach a peer by two routes it would be counted twice.
func (d *DB) SetMergeStrategy(ctx context.Context, table, column, strategy string) error {
	switch strategy {
	case MergeCounter, MergeMax, MergeMin, MergeSet, "lww":
	default:
		return fmt.Errorf("unknown merge strategy %q", strategy)
	}
	t, err := d.userTable(table)
	if err != nil {
		return err
	}
	found := false
	for _, c := range t.Columns {
		if strings.EqualFold(c.Name, column) {
			found = true
		}
	}
	if !found {
		return fmt.Errorf("no column %s.%s", table, column)
	}
	if err := d.ensureLog(ctx); err != nil {
		return err
	}
	if strategy == "lww" {
		_, err = d.Exec(ctx, `DELETE FROM _cq_merge WHERE tbl = ? AND col = ?`, strings.ToLower(table), strings.ToLower(column))
		return err
	}
	_, err = d.Exec(ctx, `INSERT INTO _cq_merge(tbl, col, strategy) VALUES (?, ?, ?) ON CONFLICT(tbl, col) DO UPDATE SET strategy = excluded.strategy`,
		strings.ToLower(table), strings.ToLower(column), strategy)
	return err
}

// mergeStrategies returns table -> column -> strategy (lower-case names).
func (d *DB) mergeStrategies(ctx context.Context) (map[string]map[string]string, error) {
	if err := d.ensureLog(ctx); err != nil {
		return nil, err
	}
	rows, err := d.Query(ctx, `SELECT tbl, col, strategy FROM _cq_merge`)
	if err != nil {
		return nil, err
	}
	out := map[string]map[string]string{}
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		t := strVal(r[0])
		if out[t] == nil {
			out[t] = map[string]string{}
		}
		out[t][strVal(r[1])] = strVal(r[2])
	}
	return out, nil
}

// mergeWithStrategies builds the row that results from folding a remote change
// (before -> after) into the local row cur.
func mergeWithStrategies(cur, before, after map[string]any, strat map[string]string, localNewer bool) map[string]any {
	out := make(map[string]any, len(cur))
	for k, v := range cur {
		out[k] = v
	}
	for col, remote := range after {
		s, special := strat[strings.ToLower(col)]
		if !special {
			if !localNewer {
				out[col] = remote
			}
			continue
		}
		old := before[col]
		if sameRow(map[string]any{"v": old}, map[string]any{"v": remote}) && before != nil {
			continue // this column did not change remotely
		}
		local := cur[col]
		switch s {
		case MergeCounter:
			out[col] = addNumbers(local, remote, 1)
			if before != nil && old != nil {
				out[col] = addNumbers(out[col], old, -1)
			}
		case MergeMax:
			if local == nil || toFloat(remote) > toFloat(local) {
				out[col] = remote
			}
		case MergeMin:
			if local == nil || toFloat(remote) < toFloat(local) {
				out[col] = remote
			}
		case MergeSet:
			out[col] = unionJSONArrays(local, remote)
		}
	}
	return out
}

func unionJSONArrays(a, b any) any {
	asList := func(v any) []any {
		switch x := v.(type) {
		case []any: // the change log embeds JSON text as a JSON array
			return x
		case string:
			var l []any
			_ = json.Unmarshal([]byte(x), &l)
			return l
		}
		return nil
	}
	xs, ys := asList(a), asList(b)
	seen := map[string]bool{}
	var out []any
	for _, v := range append(xs, ys...) {
		k, _ := json.Marshal(v)
		if !seen[string(k)] {
			seen[string(k)] = true
			out = append(out, v)
		}
	}
	text, _ := jsonText(out)
	return text
}

// ApplyRemote applies change-log entries received from the named peer (for
// instance over HTTP), last-writer-wins, together with the peer's position, in
// one transaction. self is this database's own peer name. It returns what it
// did; entries that originated from self are ignored. Pass the cursor of the
// last entry of the batch as upTo, and use PeerCursor to find where to resume.
func (d *DB) ApplyRemote(ctx context.Context, self, peer string, upTo int64, entries []LogEntry) (SyncResult, error) {
	if err := d.ensureLog(ctx); err != nil {
		return SyncResult{}, err
	}
	ship := entries
	for i, e := range entries {
		if e.Origin == self { // came from this peer originally
			ship = make([]LogEntry, 0, len(entries)-1)
			ship = append(ship, entries[:i]...)
			for _, e2 := range entries[i+1:] {
				if e2.Origin != self {
					ship = append(ship, e2)
				}
			}
			break
		}
	}
	applied, skipped, err := applyEntries(ctx, d, self, peer, "sync:"+peer, upTo, ship)
	return SyncResult{Applied: applied, Skipped: skipped}, err
}

// PeerCursor returns the last cursor of peer's log that ApplyRemote stored.
func (d *DB) PeerCursor(ctx context.Context, peer string) (int64, error) {
	return d.LogCursor(ctx, "sync:"+peer)
}
