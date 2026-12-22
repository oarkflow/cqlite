package cqlite

import (
	"bytes"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/oarkflow/cqlite/internal/catalog"
)

// Change operation names carried by ChangeEvent.Op.
const (
	ChangeInsert = "insert"
	ChangeUpdate = "update"
	ChangeDelete = "delete"
)

// ChangeEvent is one row-level change delivered to CDC subscribers. Before
// is nil for inserts, After is nil for deletes, and both are set for
// updates. The maps are copies owned by the receiver.
type ChangeEvent struct {
	TxID   uint64
	Table  string
	Op     string // ChangeInsert, ChangeUpdate or ChangeDelete
	RowID  int64
	Before map[string]any
	After  map[string]any
}

// Subscription is a handle to a CDC subscription. Events arrive on C.
// Delivery is non-blocking: if the subscriber falls behind and the channel
// buffer fills, events are dropped and counted in Dropped rather than
// stalling the writer.
type Subscription struct {
	// C receives change events until Close is called.
	C <-chan ChangeEvent

	db      *DB
	ch      chan ChangeEvent
	dropped atomic.Uint64
	once    sync.Once
}

// Dropped returns how many events were discarded because the subscription
// buffer was full.
func (s *Subscription) Dropped() uint64 {
	return s.dropped.Load()
}

// Close unsubscribes and closes C. It is safe to call more than once.
func (s *Subscription) Close() {
	s.once.Do(func() {
		if hub := loadCDCHub(s.db); hub != nil {
			hub.mu.Lock()
			delete(hub.subs, s)
			empty := len(hub.subs) == 0
			// Closing under hub.mu is safe: emitChanges only sends while
			// holding hub.mu, so no send can race with this close.
			close(s.ch)
			hub.mu.Unlock()
			if empty {
				cdcRegistry.CompareAndDelete(s.db, hub)
			}
			return
		}
		close(s.ch)
	})
}

// cdcHub is the per-database subscriber set. Hubs live in a package-level
// registry keyed by *DB so subscriptions work without extra DB fields.
type cdcHub struct {
	mu   sync.Mutex
	subs map[*Subscription]struct{}
}

var cdcRegistry sync.Map // map[*DB]*cdcHub

func loadCDCHub(db *DB) *cdcHub {
	if v, ok := cdcRegistry.Load(db); ok {
		return v.(*cdcHub)
	}
	return nil
}

func cdcHubFor(db *DB) *cdcHub {
	hub := &cdcHub{subs: make(map[*Subscription]struct{})}
	actual, _ := cdcRegistry.LoadOrStore(db, hub)
	return actual.(*cdcHub)
}

// SubscribeHandle registers a CDC subscription with the given channel buffer
// size (negative means unbuffered) and returns its handle. Call Close on the
// handle to unsubscribe. Events are produced by emitChanges, which the core
// commit path calls with the pre- and post-commit states.
func (d *DB) SubscribeHandle(buffer int) *Subscription {
	if buffer < 0 {
		buffer = 0
	}
	ch := make(chan ChangeEvent, buffer)
	sub := &Subscription{C: ch, db: d, ch: ch}
	hub := cdcHubFor(d)
	hub.mu.Lock()
	hub.subs[sub] = struct{}{}
	hub.mu.Unlock()
	return sub
}

// Subscribe registers a CDC subscription and returns its event channel plus
// a cancel function that unsubscribes and closes the channel. Use
// SubscribeHandle when the dropped-event count is needed.
func (d *DB) Subscribe(buffer int) (<-chan ChangeEvent, func()) {
	sub := d.SubscribeHandle(buffer)
	return sub.C, sub.Close
}

// hasSubscribers reports whether any CDC subscription is active. The commit
// path can use it to skip state diffing entirely when nobody is listening.
func (d *DB) hasSubscribers() bool {
	hub := loadCDCHub(d)
	if hub == nil {
		return false
	}
	hub.mu.Lock()
	defer hub.mu.Unlock()
	return len(hub.subs) > 0
}

// emitChanges diffs two committed states and delivers one ChangeEvent per
// inserted, updated or deleted row to every subscriber, in table-name then
// rowid order. Delivery never blocks: a full subscription buffer drops the
// event and increments that subscription's Dropped counter.
//
// It is called by the core commit path after a transaction is durable; it is
// also safe to call directly with any two state snapshots.
func (d *DB) emitChanges(oldState, newState persistedState, txid uint64) {
	hub := loadCDCHub(d)
	if hub == nil {
		return
	}
	hub.mu.Lock()
	hasSubs := len(hub.subs) > 0
	hub.mu.Unlock()
	if !hasSubs {
		return
	}
	events := diffStates(oldState, newState, txid)
	if len(events) == 0 {
		return
	}
	hub.mu.Lock()
	defer hub.mu.Unlock()
	for sub := range hub.subs {
		for _, ev := range events {
			if cap(sub.ch) > 0 && len(sub.ch) >= cap(sub.ch) {
				sub.dropped.Add(1)
				continue
			}
			// Each subscriber gets its own copies of the row maps.
			ev.Before = cloneChangeValues(ev.Before)
			ev.After = cloneChangeValues(ev.After)
			select {
			case sub.ch <- ev:
			default:
				sub.dropped.Add(1)
			}
		}
	}
}

func diffStates(oldState, newState persistedState, txid uint64) []ChangeEvent {
	return diffStatesOnly(oldState, newState, txid, nil)
}

// diffStatesOnly is diffStates restricted to the named (normalized) tables;
// nil means every table.
func diffStatesOnly(oldState, newState persistedState, txid uint64, only map[string]bool) []ChangeEvent {
	tableSet := make(map[string]bool)
	for name := range oldState.Tables {
		tableSet[name] = true
	}
	for name := range newState.Tables {
		tableSet[name] = true
	}
	for name := range oldState.Catalog.Tables {
		tableSet[name] = true
	}
	for name := range newState.Catalog.Tables {
		tableSet[name] = true
	}
	tables := make([]string, 0, len(tableSet))
	for name := range tableSet {
		if only == nil || only[name] {
			tables = append(tables, name)
		}
	}
	sort.Strings(tables)

	var events []ChangeEvent
	for _, name := range tables {
		schema := newState.Catalog.Tables[name]
		if schema == nil {
			schema = oldState.Catalog.Tables[name]
		}
		oldRows := cdcLiveRows(oldState, name, schema)
		newRows := cdcLiveRows(newState, name, schema)
		if oldRows == nil && newRows == nil {
			continue
		}
		rowIDs := make(map[int64]bool, len(oldRows)+len(newRows))
		for id := range oldRows {
			rowIDs[id] = true
		}
		for id := range newRows {
			rowIDs[id] = true
		}
		ids := make([]int64, 0, len(rowIDs))
		for id := range rowIDs {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		for _, id := range ids {
			before, wasLive := oldRows[id]
			after, isLive := newRows[id]
			switch {
			case wasLive && !isLive:
				events = append(events, ChangeEvent{TxID: txid, Table: name, Op: ChangeDelete, RowID: id, Before: before})
			case !wasLive && isLive:
				events = append(events, ChangeEvent{TxID: txid, Table: name, Op: ChangeInsert, RowID: id, After: after})
			case wasLive && isLive && !changeValuesEqual(before, after):
				events = append(events, ChangeEvent{TxID: txid, Table: name, Op: ChangeUpdate, RowID: id, Before: before, After: after})
			}
		}
	}
	return events
}

// cdcLiveRows returns live rows of one table keyed by rowid, with values as
// column-name maps. It returns nil when the table's rows cannot be read
// (for example a lazy checkpoint that fails to materialize), so the diff
// skips the table instead of reporting phantom deletes.
func cdcLiveRows(state persistedState, name string, schema *catalog.Table) map[int64]map[string]any {
	data := state.Tables[name]
	if data == nil {
		return map[int64]map[string]any{}
	}
	if len(data.lazyRecords) > 0 || data.lazyPath != "" {
		// Work on a shallow copy so materializing does not mutate the
		// caller's state.
		cp := *data
		if schema == nil || cp.materializeLazy(schema) != nil {
			return nil
		}
		data = &cp
	}
	out := make(map[int64]map[string]any)
	for _, row := range liveRows(data) {
		out[row.RowID] = rowValuesMap(schema, row)
	}
	return out
}

func rowValuesMap(schema *catalog.Table, row rowVersion) map[string]any {
	if schema != nil && len(schema.Columns) > 0 {
		out := make(map[string]any, len(schema.Columns))
		for i, col := range schema.Columns {
			out[col.Name] = cloneChangeValue(rowColumnValue(schema, row, i, col.Name))
		}
		return out
	}
	return cloneChangeValues(row.Values)
}

func cloneChangeValues(in map[string]any) map[string]any {
	if in == nil {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = cloneChangeValue(v)
	}
	return out
}

func cloneChangeValue(v any) any {
	if b, ok := v.([]byte); ok && b != nil {
		return append([]byte(nil), b...)
	}
	return v
}

func changeValuesEqual(a, b map[string]any) bool {
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok || !changeValueEqual(av, bv) {
			return false
		}
	}
	return true
}

// changeValueEqual compares values across the numeric types the engine may
// store (int, int64, float64, ...) so a type-only change is not an update.
func changeValueEqual(a, b any) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	if ab, ok := a.([]byte); ok {
		bb, ok := b.([]byte)
		return ok && bytes.Equal(ab, bb)
	}
	if ai, aIsInt := changeInt(a); aIsInt {
		if bi, bIsInt := changeInt(b); bIsInt {
			return ai == bi
		}
	}
	if af, aIsNum := changeFloat(a); aIsNum {
		bf, bIsNum := changeFloat(b)
		return bIsNum && af == bf
	}
	return a == b
}

func changeInt(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int8:
		return int64(n), true
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case uint8:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint32:
		return int64(n), true
	case bool:
		if n {
			return 1, true
		}
		return 0, true
	}
	return 0, false
}

func changeFloat(v any) (float64, bool) {
	if i, ok := changeInt(v); ok {
		return float64(i), true
	}
	switch n := v.(type) {
	case float32:
		return float64(n), true
	case float64:
		return n, true
	case uint:
		return float64(n), true
	case uint64:
		return float64(n), true
	}
	return 0, false
}

// emitSimpleChanges delivers CDC events for the fast simple-plan path,
// where the rollback record carries the exact changed rows. This closes
// the old gap where simple-plan commits produced no CDC events.
func (d *DB) emitSimpleChanges(txid uint64, table string, rollback *simpleDirectRollback, changedList []int64) {
	if len(changedList) == 0 || !d.hasSubscribers() {
		return
	}
	// The set is built only when a subscriber actually listens; the
	// commit path passes a slice to avoid two maps per autocommit.
	changedIDs := make(map[int64]bool, len(changedList))
	for _, id := range changedList {
		changedIDs[id] = true
	}
	name := catalog.Normalize(table)
	schema := d.state.Catalog.Tables[name]
	data := d.state.Tables[name]
	if schema == nil || data == nil {
		return
	}
	// Before-images from the first recorded mutation per rowid.
	beforeRows := make(map[int64]rowRollback)
	for _, change := range rollback.changes {
		if change.table != name {
			continue
		}
		if _, ok := beforeRows[change.row.RowID]; !ok {
			beforeRows[change.row.RowID] = change
		}
	}
	// After-images from current state (Rows + Pending, last wins).
	afterRows := make(map[int64]rowVersion, len(changedIDs))
	for _, row := range data.Rows.All() {
		if changedIDs[row.RowID] {
			afterRows[row.RowID] = row
		}
	}
	for _, row := range data.Pending {
		if changedIDs[row.RowID] {
			afterRows[row.RowID] = row
		}
	}
	ids := make([]int64, 0, len(changedIDs))
	for id := range changedIDs {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	var events []ChangeEvent
	for _, id := range ids {
		change, wasLive := beforeRows[id]
		after, exists := afterRows[id]
		isLive := exists && after.Deleted == 0
		var before map[string]any
		if wasLive {
			before = rowValuesMap(schema, change.row)
			if change.columnIndex >= 0 && change.columnName != "" {
				// Pos was mutated in place; restore the old value.
				before[change.columnName] = cloneChangeValue(change.oldValue)
			}
		}
		switch {
		case wasLive && !isLive:
			events = append(events, ChangeEvent{TxID: txid, Table: name, Op: ChangeDelete, RowID: id, Before: before})
		case !wasLive && isLive:
			events = append(events, ChangeEvent{TxID: txid, Table: name, Op: ChangeInsert, RowID: id, After: rowValuesMap(schema, after)})
		case wasLive && isLive:
			afterMap := rowValuesMap(schema, after)
			if !changeValuesEqual(before, afterMap) {
				events = append(events, ChangeEvent{TxID: txid, Table: name, Op: ChangeUpdate, RowID: id, Before: before, After: afterMap})
			}
		}
	}
	if len(events) == 0 {
		return
	}
	hub := loadCDCHub(d)
	if hub == nil {
		return
	}
	hub.mu.Lock()
	defer hub.mu.Unlock()
	for sub := range hub.subs {
		for _, ev := range events {
			if cap(sub.ch) > 0 && len(sub.ch) >= cap(sub.ch) {
				sub.dropped.Add(1)
				continue
			}
			ev.Before = cloneChangeValues(ev.Before)
			ev.After = cloneChangeValues(ev.After)
			select {
			case sub.ch <- ev:
			default:
				sub.dropped.Add(1)
			}
		}
	}
}
