package cqlite

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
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
	if err := dst.ensureSys(ctx, "log", logDDL, cursorDDL, originDDL, mergeDDL); err != nil {
		return res, err
	}
	if err := src.ensureSys(ctx, "log", logDDL, cursorDDL, originDDL, mergeDDL); err != nil {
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
		var ship []LogEntry
		for _, e := range entries {
			if e.Origin == self { // came from dst originally
				continue
			}
			ship = append(ship, e)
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

func entryKey(pk []string, row map[string]any) string {
	parts := make([]any, len(pk))
	for i, c := range pk {
		parts[i] = row[c]
	}
	b, _ := json.Marshal(parts)
	return string(b)
}

func applyEntries(ctx context.Context, dst *DB, self, peer, cursorName string, newPos int64, entries []LogEntry) (applied, skipped int, err error) {
	strategies, err := dst.mergeStrategies(ctx)
	if err != nil {
		return 0, 0, err
	}
	tx, err := dst.Begin(ctx, TxOptions{})
	if err != nil {
		return 0, 0, err
	}
	fail := func(e error) (int, int, error) { tx.Rollback(); return 0, 0, e }
	pks := map[string][]string{}
	cols := map[string][]string{}
	for _, e := range entries {
		if _, ok := pks[e.Table]; ok {
			continue
		}
		t, terr := dst.userTable(e.Table)
		if terr != nil {
			return fail(fmt.Errorf("replica is missing table %s: %w", e.Table, terr))
		}
		pks[e.Table] = pkColumns(t) // may be empty: such tables merge as multisets

		for _, c := range t.Columns {
			cols[e.Table] = append(cols[e.Table], c.Name)
		}
	}
	local, err := localStamps(ctx, dst, entries, pks, self)
	if err != nil {
		return fail(err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM _cq_origin`); err != nil {
		return fail(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO _cq_origin(origin, ts) VALUES (?, 0)`, peer); err != nil {
		return fail(err)
	}
	for _, e := range entries {
		row := e.After
		if e.Op == "delete" {
			row = e.Before
		}
		pk := pks[e.Table]
		if len(pk) == 0 {
			// No key: rows are a multiset and every change is applied once, in
			// order (an update is "remove the old row, add the new one").
			if _, err := tx.Exec(ctx, `UPDATE _cq_origin SET ts = ?`, e.TS); err != nil {
				return fail(err)
			}
			if e.Op != "insert" {
				if err := applyRowChange(ctx, tx, e.Table, nil, cols[e.Table], RowChange{Op: "delete", Before: e.Before}); err != nil {
					return fail(err)
				}
			}
			if e.Op != "delete" {
				if err := applyRowChange(ctx, tx, e.Table, nil, cols[e.Table], RowChange{Op: "insert", After: e.After}); err != nil {
					return fail(err)
				}
			}
			applied++
			continue
		}
		key := entryKey(pk, row)
		strat := strategies[strings.ToLower(e.Table)]
		// Last writer wins: skip when the destination already holds a newer
		// change to this row (ties: the larger peer name wins).
		newer := localIsNewer(local, e, key, peer)
		if newer && len(strat) == 0 {
			skipped++
			continue
		}
		// Already in the desired state (a change that travelled round a relay)?
		cur, err := currentRow(ctx, tx, e.Table, pk, row)
		if err != nil {
			return fail(err)
		}
		if len(strat) == 0 && ((e.Op == "delete" && cur == nil) || (e.Op != "delete" && cur != nil && sameRow(cur, e.After))) {
			continue
		}
		change := RowChange{Op: e.Op, Before: e.Before, After: e.After}
		if len(strat) > 0 && e.Op != "delete" && cur != nil {
			// Column strategies merge the change into the local row instead of
			// overwriting it; other columns stay last-writer-wins.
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
		if _, err := tx.Exec(ctx, `UPDATE _cq_origin SET ts = ?`, e.TS); err != nil {
			return fail(err)
		}
		if err := applyRowChange(ctx, tx, e.Table, pk, cols[e.Table], change); err != nil {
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
// the changes that could beat an incoming one (table + key -> stamps), instead
// of re-reading the log for every entry.
func localStamps(ctx context.Context, dst *DB, entries []LogEntry, pks map[string][]string, self string) (map[string][]localStamp, error) {
	out := map[string][]localStamp{}
	if len(entries) == 0 {
		return out, nil
	}
	minTS := entries[0].TS
	for _, e := range entries {
		if e.TS < minTS {
			minTS = e.TS
		}
	}
	rows, err := dst.queryMaps(ctx, `SELECT tbl, ts, origin, before, after FROM _cq_log WHERE ts >= ? ORDER BY seq`, minTS)
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		table := fmt.Sprint(r["tbl"])
		pk, ok := pks[table]
		if !ok || len(pk) == 0 {
			continue
		}
		row := decodeJSONMap(r["after"])
		if row == nil {
			row = decodeJSONMap(r["before"])
		}
		if row == nil {
			continue
		}
		origin := self
		if r["origin"] != nil {
			origin = fmt.Sprint(r["origin"])
		}
		k := table + "\x00" + entryKey(pk, row)
		out[k] = append(out[k], localStamp{ts: toInt64(r["ts"]), origin: origin})
	}
	return out, nil
}

// localIsNewer reports whether the destination holds a change to the same row
// that beats e under last-writer-wins (ties: the larger peer name wins).
func localIsNewer(local map[string][]localStamp, e LogEntry, key, peer string) bool {
	for _, st := range local[e.Table+"\x00"+key] {
		if st.origin == peer && st.ts == e.TS {
			continue // the very change being re-applied
		}
		if st.ts > e.TS || (st.ts == e.TS && strings.Compare(st.origin, peer) > 0) {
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
	if err := d.ensureSys(ctx, "log", logDDL, cursorDDL, originDDL, mergeDDL); err != nil {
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
	if err := d.ensureSys(ctx, "log", logDDL, cursorDDL, originDDL, mergeDDL); err != nil {
		return nil, err
	}
	rows, err := d.queryMaps(ctx, `SELECT tbl, col, strategy FROM _cq_merge`)
	if err != nil {
		return nil, err
	}
	out := map[string]map[string]string{}
	for _, r := range rows {
		t := fmt.Sprint(r["tbl"])
		if out[t] == nil {
			out[t] = map[string]string{}
		}
		out[t][fmt.Sprint(r["col"])] = fmt.Sprint(r["strategy"])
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

// currentRow reads the row with row's primary key as the transaction sees it.
func currentRow(ctx context.Context, tx *Tx, table string, pk []string, row map[string]any) (map[string]any, error) {
	where := make([]string, len(pk))
	args := make([]any, len(pk))
	for i, c := range pk {
		where[i] = quoteIdent(c) + " = ?"
		args[i] = row[c]
	}
	rows, err := tx.Query(ctx, fmt.Sprintf("SELECT * FROM %s WHERE %s", quoteIdent(table), strings.Join(where, " AND ")), args...)
	if err != nil {
		return nil, err
	}
	ms := rowsToMaps(rows)
	if len(ms) == 0 {
		return nil, nil
	}
	return ms[0], nil
}

// ApplyRemote applies change-log entries received from the named peer (for
// instance over HTTP), last-writer-wins, together with the peer's position, in
// one transaction. self is this database's own peer name. It returns what it
// did; entries that originated from self are ignored. Pass the cursor of the
// last entry of the batch as upTo, and use PeerCursor to find where to resume.
func (d *DB) ApplyRemote(ctx context.Context, self, peer string, upTo int64, entries []LogEntry) (SyncResult, error) {
	if err := d.ensureSys(ctx, "log", logDDL, cursorDDL, originDDL, mergeDDL); err != nil {
		return SyncResult{}, err
	}
	var ship []LogEntry
	for _, e := range entries {
		if e.Origin != self {
			ship = append(ship, e)
		}
	}
	applied, skipped, err := applyEntries(ctx, d, self, peer, "sync:"+peer, upTo, ship)
	return SyncResult{Applied: applied, Skipped: skipped}, err
}

// PeerCursor returns the last cursor of peer's log that ApplyRemote stored.
func (d *DB) PeerCursor(ctx context.Context, peer string) (int64, error) {
	return d.LogCursor(ctx, "sync:"+peer)
}
