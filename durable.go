package cqlite

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oarkflow/cqlite/internal/catalog"
)

// ---------------------------------------------------------------------------
// Durable change log
//
// EnableChangeLog installs AFTER INSERT/UPDATE/DELETE triggers that append a
// row to _cq_log inside the writing transaction, so a change and its log entry
// commit (or roll back) together and survive restarts. Consumers read the log
// by cursor; a named consumer's position is stored in the database, so a
// restarted process resumes exactly where it stopped (at-least-once delivery).
// ---------------------------------------------------------------------------

// LogEntry is one committed row change from the durable change log.
type LogEntry struct {
	Cursor int64          `json:"cursor"`
	TS     int64          `json:"ts_us"`
	Table  string         `json:"table"`
	Op     string         `json:"op"` // insert, update, delete
	Before map[string]any `json:"before,omitempty"`
	After  map[string]any `json:"after,omitempty"`
	// Origin names the peer a change was received from by Sync/Replicate; it
	// is empty for changes made locally.
	Origin string `json:"origin,omitempty"`
}

const logDDL = `CREATE TABLE IF NOT EXISTS _cq_log (seq INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER, tbl TEXT, op TEXT, before TEXT, after TEXT, origin TEXT)`
const originDDL = `CREATE TABLE IF NOT EXISTS _cq_origin (origin TEXT, ts INTEGER)`
const cursorDDL = `CREATE TABLE IF NOT EXISTS _cq_cursors (name TEXT PRIMARY KEY, position INTEGER NOT NULL)`

func jsonObjectExpr(prefix string, cols []string) string {
	parts := make([]string, 0, len(cols)*2)
	for _, c := range cols {
		parts = append(parts, litSQL(c), prefix+"."+quoteIdent(c))
	}
	return "json_object(" + strings.Join(parts, ", ") + ")"
}

// EnableChangeLog starts logging changes of the given tables. It is
// idempotent and may be called again after a schema change to refresh the
// triggers.
func (d *DB) EnableChangeLog(ctx context.Context, tables ...string) error {
	if err := d.ensureLog(ctx); err != nil {
		return err
	}
	for _, name := range tables {
		t, err := d.userTable(name)
		if err != nil {
			return err
		}
		cols := make([]string, len(t.Columns))
		for i, c := range t.Columns {
			cols[i] = c.Name
		}
		ins := func(op, before, after string) string {
			return fmt.Sprintf(`INSERT INTO _cq_log(ts, tbl, op, before, after, origin) VALUES (COALESCE((SELECT ts FROM _cq_origin LIMIT 1), cq_now_us()), %s, %s, %s, %s, (SELECT origin FROM _cq_origin LIMIT 1))`,
				litSQL(t.Name), litSQL(op), before, after)
		}
		trig := func(suffix, event, body string) []string {
			n := quoteIdent("_cq_log_" + t.Name + "_" + suffix)
			return []string{
				"DROP TRIGGER IF EXISTS " + n,
				fmt.Sprintf("CREATE TRIGGER %s AFTER %s ON %s BEGIN %s; END", n, event, quoteIdent(t.Name), body),
			}
		}
		var stmts []string
		stmts = append(stmts, trig("i", "INSERT", ins("insert", "NULL", jsonObjectExpr("NEW", cols)))...)
		stmts = append(stmts, trig("u", "UPDATE", ins("update", jsonObjectExpr("OLD", cols), jsonObjectExpr("NEW", cols)))...)
		stmts = append(stmts, trig("d", "DELETE", ins("delete", jsonObjectExpr("OLD", cols), "NULL"))...)
		if err := d.execAll(ctx, stmts...); err != nil {
			return err
		}
	}
	return nil
}

// DisableChangeLog stops logging a table (existing entries are kept).
func (d *DB) DisableChangeLog(ctx context.Context, table string) error {
	for _, s := range []string{"i", "u", "d"} {
		if _, err := d.Exec(ctx, "DROP TRIGGER IF EXISTS "+quoteIdent("_cq_log_"+table+"_"+s)); err != nil {
			return err
		}
	}
	return nil
}

// sysReady reports whether the named system tables already exist, letting
// hot paths skip ensureSys (a sync.Map probe plus a mutex) once they do.
func (d *DB) sysReady(names ...string) bool {
	for _, n := range names {
		if !d.tableExists(n) {
			return false
		}
	}
	return true
}

func (d *DB) ensureLog(ctx context.Context) error {
	if d.sysReady("_cq_log", "_cq_cursors", "_cq_origin", "_cq_merge") {
		return nil
	}
	return d.ensureSys(ctx, "log", logDDL, cursorDDL, originDDL, mergeDDL)
}

func (d *DB) ensureEventsFast(ctx context.Context) error {
	if d.sysReady("_cq_events", "_cq_deliveries", "_cq_groups") {
		return nil
	}
	return d.EnableEvents(ctx)
}

// ReadLog returns up to limit entries with a cursor greater than after,
// optionally restricted to some tables.
func (d *DB) ReadLog(ctx context.Context, after int64, limit int, tables ...string) ([]LogEntry, error) {
	if err := d.ensureLog(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 1000
	}
	q := `SELECT seq, ts, tbl, op, before, after, origin FROM _cq_log WHERE seq > ?`
	args := []any{after}
	if len(tables) > 0 {
		ph := make([]string, len(tables))
		for i, t := range tables {
			ph[i] = "?"
			args = append(args, t)
		}
		q += " AND tbl IN (" + strings.Join(ph, ",") + ")"
	}
	q += " ORDER BY seq LIMIT " + strconv.Itoa(limit)
	rows, err := d.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	out := make([]LogEntry, 0, limit)
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		e := LogEntry{
			Cursor: toInt64(r[0]), TS: toInt64(r[1]), Table: strVal(r[2]), Op: strVal(r[3]),
			Before: decodeLogMap(r[4]), After: decodeLogMap(r[5]),
		}
		if r[6] != nil {
			e.Origin = strVal(r[6])
		}
		out = append(out, e)
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// TrimLog deletes log entries up to and including cursor.
func (d *DB) TrimLog(ctx context.Context, cursor int64) error {
	if err := d.ensureLog(ctx); err != nil {
		return err
	}
	_, err := d.Exec(ctx, `DELETE FROM _cq_log WHERE seq <= ?`, cursor)
	return err
}

// LogCursor returns the stored position of a named consumer (0 when new).
func (d *DB) LogCursor(ctx context.Context, name string) (int64, error) {
	if err := d.ensureLog(ctx); err != nil {
		return 0, err
	}
	v, ok, err := d.queryOne(ctx, `SELECT position FROM _cq_cursors WHERE name = ?`, name)
	if err != nil || !ok {
		return 0, err
	}
	return toInt64(v), nil
}

// SetLogCursor stores a consumer's position (to rewind or fast-forward it).
func (d *DB) SetLogCursor(ctx context.Context, name string, pos int64) error {
	if err := d.ensureLog(ctx); err != nil {
		return err
	}
	_, err := d.Exec(ctx, `INSERT INTO _cq_cursors(name, position) VALUES (?, ?) ON CONFLICT(name) DO UPDATE SET position = excluded.position`, name, pos)
	return err
}

// ConsumeOptions tunes ConsumeLog and Consume.
type ConsumeOptions struct {
	Tables      []string      // ConsumeLog: restrict to these tables
	Batch       int           // ConsumeLog: entries per handler call (default 100)
	Poll        time.Duration // idle wait between polls (default 25ms)
	MaxAttempts int           // handler failures before giving up (default 5)
	Backoff     time.Duration // base retry delay, doubled per attempt (default 100ms)
	Visibility  time.Duration // Consume: how long a claimed message is invisible to others (default 30s)
	// FromEnd makes a brand-new consumer start at the current end of the log
	// instead of the beginning.
	FromEnd bool
}

func (o *ConsumeOptions) defaults() {
	if o.Batch <= 0 {
		o.Batch = 100
	}
	if o.Poll <= 0 {
		o.Poll = 25 * time.Millisecond
	}
	if o.MaxAttempts <= 0 {
		o.MaxAttempts = 5
	}
	if o.Backoff <= 0 {
		o.Backoff = 100 * time.Millisecond
	}
	if o.Visibility <= 0 {
		o.Visibility = 30 * time.Second
	}
}

// ErrConsumerStopped is returned by ConsumeLog and Consume when the handler
// keeps failing and the attempts are exhausted for a log batch.
var ErrConsumerStopped = errors.New("consumer stopped after repeated handler failures")

// ConsumeLog delivers the change log to handler, in order, as a durable named
// subscription: the position is stored after each successful batch, so after a
// crash or restart delivery resumes from the last acknowledged entry
// (at-least-once: a batch may be delivered again if the process died before
// its position was saved). It blocks until ctx is cancelled. A batch that
// keeps failing stops the consumer with ErrConsumerStopped so the position
// never skips an entry.
func (d *DB) ConsumeLog(ctx context.Context, name string, opts ConsumeOptions, handler func(context.Context, []LogEntry) error) error {
	opts.defaults()
	if ctx.Err() != nil {
		return nil
	}
	pos, err := d.LogCursor(ctx, name)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	if pos == 0 && opts.FromEnd {
		v, _, err := d.queryOne(ctx, `SELECT COALESCE(MAX(seq), 0) FROM _cq_log`)
		if err != nil {
			return err
		}
		pos = toInt64(v)
		if err := d.SetLogCursor(ctx, name, pos); err != nil {
			return err
		}
	}
	for {
		entries, err := d.ReadLog(ctx, pos, opts.Batch, opts.Tables...)
		if err != nil {
			return err
		}
		if len(entries) == 0 {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(opts.Poll):
			}
			continue
		}
		var herr error
		for attempt := 0; attempt < opts.MaxAttempts; attempt++ {
			if herr = handler(ctx, entries); herr == nil {
				break
			}
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(opts.Backoff << attempt):
			}
		}
		if herr != nil {
			return fmt.Errorf("%w: %v", ErrConsumerStopped, herr)
		}
		pos = entries[len(entries)-1].Cursor
		if err := d.SetLogCursor(ctx, name, pos); err != nil {
			return err
		}
	}
}

// ---------------------------------------------------------------------------
// Events: transactional outbox, durable streams and consumer groups
// ---------------------------------------------------------------------------

const eventsDDL = `CREATE TABLE IF NOT EXISTS _cq_events (id INTEGER PRIMARY KEY AUTOINCREMENT, topic TEXT NOT NULL, ekey TEXT, payload TEXT, ts INTEGER, available_at INTEGER)`
const eventsIdx = `CREATE INDEX IF NOT EXISTS _cq_events_topic ON _cq_events(topic, id)`
const groupsDDL = `CREATE TABLE IF NOT EXISTS _cq_groups (grp TEXT NOT NULL, topic TEXT NOT NULL, low INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (grp, topic))`

// Claims and acks address a delivery by event id; the (grp, event_id) key
// cannot be probed by its second column alone.
const deliveriesIdx = `CREATE INDEX IF NOT EXISTS _cq_deliveries_event ON _cq_deliveries(event_id)`

const deliveriesDDL = `CREATE TABLE IF NOT EXISTS _cq_deliveries (grp TEXT NOT NULL, event_id INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, claimed_until INTEGER NOT NULL DEFAULT 0, done INTEGER NOT NULL DEFAULT 0, dead INTEGER NOT NULL DEFAULT 0, last_error TEXT, PRIMARY KEY (grp, event_id))`

// EnableEvents creates the event tables. Call it once at start-up; Tx.Emit
// needs it to have run.
func (d *DB) EnableEvents(ctx context.Context) error {
	return d.ensureSys(ctx, "events", eventsDDL, eventsIdx, deliveriesDDL, deliveriesIdx, groupsDDL)
}

// Message is one event delivered to a consumer.
type Message struct {
	ID       int64           `json:"id"`
	Topic    string          `json:"topic"`
	Key      string          `json:"key,omitempty"`
	Payload  json.RawMessage `json:"payload"`
	TS       int64           `json:"ts_us"`
	Attempts int             `json:"attempts"`
}

// Decode unmarshals the payload into v.
func (m Message) Decode(v any) error { return json.Unmarshal(m.Payload, v) }

// EmitOptions refines Emit.
type EmitOptions struct {
	Key string    // optional partition/ordering key, carried to consumers
	At  time.Time // deliver no earlier than this (scheduled event)
}

type execer interface {
	Exec(ctx context.Context, query string, args ...any) (Result, error)
}

func emitVia(ctx context.Context, x execer, topic string, payload any, opts []EmitOptions) (int64, error) {
	var o EmitOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	text, err := jsonText(payload)
	if err != nil {
		return 0, err
	}
	now := nowMicros()
	avail := now
	if !o.At.IsZero() {
		avail = o.At.UnixMicro()
	}
	res, err := x.Exec(ctx, `INSERT INTO _cq_events(topic, ekey, payload, ts, available_at) VALUES (?, ?, ?, ?, ?)`, topic, nullIfEmpty(o.Key), text, now, avail)
	if err != nil {
		return 0, err
	}
	return res.LastInsertID, nil
}

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// Emit appends an event to a topic.
func (d *DB) Emit(ctx context.Context, topic string, payload any, opts ...EmitOptions) (int64, error) {
	if err := d.ensureEventsFast(ctx); err != nil {
		return 0, err
	}
	return emitVia(ctx, d, topic, payload, opts)
}

// Emit appends an event inside the transaction: it is published if and only if
// the transaction commits (the transactional outbox pattern). Call
// DB.EnableEvents once beforehand.
func (t *Tx) Emit(ctx context.Context, topic string, payload any, opts ...EmitOptions) (int64, error) {
	if !t.db.tableExists("_cq_events") {
		return 0, errors.New("call DB.EnableEvents before Tx.Emit")
	}
	return emitVia(ctx, t, topic, payload, opts)
}

// claimMu serialises RETURNING claim writes per database. The core
// captures RETURNING rows in shared DB state, so two concurrent
// RETURNING writes can hand each other's rows to the wrong caller;
// claims must not race each other through it. (A goroutine-safe
// RETURNING in the core would remove the need for this lock.)
var claimMuRegistry sync.Map // map[*DB]*sync.Mutex

func (d *DB) claimMu() *sync.Mutex {
	mu, _ := claimMuRegistry.LoadOrStore(d, &sync.Mutex{})
	return mu.(*sync.Mutex)
}

// queryClaimIDs runs a claim write with RETURNING and collects the won
// event ids. A write through Query does not get Exec's autocommit
// conflict retry, so retry ErrConflict here the same way: the statement
// either committed (ids returned) or did not apply at all.
func (d *DB) queryClaimIDs(ctx context.Context, q string, args []any, won map[int64]bool) error {
	for attempt := 0; ; attempt++ {
		mu := d.claimMu()
		mu.Lock()
		rows, err := d.Query(ctx, q, args...)
		mu.Unlock()
		if err == nil {
			for r, ok := rows.Next(); ok; r, ok = rows.Next() {
				won[toInt64(r[0])] = true
			}
			return nil
		}
		if !errors.Is(err, ErrConflict) || attempt >= 100 {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt%8+1) * 100 * time.Microsecond):
		}
	}
}

// ---------------------------------------------------------------------------
// Direct system-table writes
//
// The claim/ack hot paths write only the engine's own _cq_* tables, whose
// schema EnableEvents/EnableChangeLog created. Running those writes
// through the SQL executor costs tens of allocations per row (statement
// clone, expression evaluation per scanned row, RETURNING capture,
// index-key strings). When the table still has exactly the created
// shape — same columns and primary key, no triggers, checks, foreign
// keys, generated or unique columns, no unique indexes — the same
// compare-and-set writes are done directly on the state under the
// writer lock (mutateDirect), which is the same atomicity the SQL
// statements had. Any deviation, and any statement observer (see
// directAllowed), keeps the SQL path.
// ---------------------------------------------------------------------------

var errDirectNotApplicable = errors.New("direct system-table write not applicable")

var (
	deliveriesCols = []string{"grp", "event_id", "attempts", "claimed_until", "done", "dead", "last_error"}
	deliveriesPK   = []string{"grp", "event_id"}
	groupsCols     = []string{"grp", "topic", "low"}
	groupsPK       = []string{"grp", "topic"}
)

// directSysTable returns the catalog entry and data for a system table
// whose shape is exactly cols/pk with nothing else for the executor to
// enforce. indexCols lists the columns declared indexes may cover
// (inserts maintain them; updates here never change those columns).
func directSysTable(s *persistedState, name string, cols, pk, indexCols []string) (*catalog.Table, *tableData, bool) {
	tbl, ok := s.Catalog.Table(name)
	if !ok {
		return nil, nil, false
	}
	data := s.Tables[tbl.Name]
	if data == nil || len(data.lazyRecords) > 0 || data.lazyPath != "" {
		return nil, nil, false
	}
	if len(tbl.Columns) != len(cols) || len(tbl.Checks) > 0 || len(tbl.ForeignKeys) > 0 {
		return nil, nil, false
	}
	for i, c := range tbl.Columns {
		if c.Name != cols[i] || c.Generated != "" || c.Check != "" || c.References != nil || c.Unique {
			return nil, nil, false
		}
	}
	gotPK := pkColumns(tbl)
	if len(gotPK) != len(pk) {
		return nil, nil, false
	}
	for i := range pk {
		if gotPK[i] != pk[i] {
			return nil, nil, false
		}
	}
	for _, idx := range tbl.Indexes {
		if idx.Partial || idx.Expression != "" || idx.Where != "" {
			return nil, nil, false
		}
		if idx.Unique {
			// A unique index on exactly the primary key (the one a
			// composite PRIMARY KEY creates) enforces nothing beyond
			// the key check the direct write already does.
			if len(idx.Columns) != len(pk) {
				return nil, nil, false
			}
			for _, c := range idx.Columns {
				found := false
				for _, pc := range pk {
					if c == pc {
						found = true
					}
				}
				if !found {
					return nil, nil, false
				}
			}
		}
		for _, c := range idx.Columns {
			allowed := false
			for _, ac := range indexCols {
				if c == ac {
					allowed = true
				}
			}
			if !allowed {
				return nil, nil, false
			}
		}
	}
	if tableHasAnyTrigger(s, name) {
		return nil, nil, false
	}
	return tbl, data, true
}

// directShapeOK is directSysTable as a pre-check under the read lock, so
// a non-applicable schema never pays for mutateDirect's clone. The
// authoritative check runs again inside the mutation.
func (d *DB) directShapeOK(name string, cols, pk, indexCols []string) bool {
	if !d.directAllowed() {
		return false
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	_, _, ok := directSysTable(&d.state, name, cols, pk, indexCols)
	return ok
}

func sysCol(row rowVersion, idx int, name string) any {
	if idx < len(row.Pos) {
		return row.Pos[idx]
	}
	return row.Values[name]
}

// sysSetCols replaces the row at pos with a copy carrying the given
// column updates (index/value pairs), keeping whichever of Pos/Values
// the row had. It writes through Rows.Set rather than Mut: Mut clones
// the row's Pos and Values on first write to a shared chunk and, after
// a few rows, materialises private copies for every shared row in the
// chunk — hundreds of map clones for a 64-row ack. Set copies only the
// rows actually updated (Pos from the table arena, Values cloned).
func sysSetCols(data *tableData, pos int, cols []string, updates ...any) {
	old := data.Rows.At(pos)
	row := old
	if len(old.Pos) == len(cols) {
		pos2 := data.positionArena.alloc(len(cols))
		copy(pos2, old.Pos)
		row.Pos = pos2
	} else if old.Values != nil {
		pos2 := data.positionArena.alloc(len(cols))
		for i, c := range cols {
			pos2[i] = old.Values[c]
		}
		row.Pos = pos2
	}
	if old.Values != nil {
		row.Values = cloneValues(old.Values)
	}
	for i := 0; i+1 < len(updates); i += 2 {
		idx := updates[i].(int)
		if idx < len(row.Pos) {
			row.Pos[idx] = updates[i+1]
		}
		if row.Values != nil {
			row.Values[cols[idx]] = updates[i+1]
		}
	}
	data.Rows.Set(pos, row)
}

// sysSetPos replaces the row at pos with posVals as its Pos, keeping a
// cloned Values map in step when the row had one. Like sysSetCols it
// writes through Rows.Set, so no shared-chunk materialisation.
func sysSetPos(data *tableData, pos int, cols []string, posVals []any) {
	old := data.Rows.At(pos)
	row := old
	row.Pos = posVals
	if old.Values != nil {
		row.Values = cloneValues(old.Values)
		for i, c := range cols {
			if i < len(posVals) {
				row.Values[c] = posVals[i]
			}
		}
	}
	data.Rows.Set(pos, row)
}

// findDelivery returns the position of the live (grp, eventID) delivery
// row, or -1. It probes the event_id index when present (verifying the
// row, as every index consumer does) and scans otherwise.
func findDelivery(tbl *catalog.Table, data *tableData, grp string, eventID int64) int {
	match := func(pos int) bool {
		if pos < 0 || pos >= data.Rows.Len() {
			return false
		}
		row := data.Rows.At(pos)
		return row.Deleted == 0 &&
			strVal(sysCol(row, 0, "grp")) == grp &&
			toInt64(sysCol(row, 1, "event_id")) == eventID
	}
	if data.indexes != nil {
		for _, idx := range tbl.Indexes {
			if len(idx.Columns) == 1 && idx.Columns[0] == "event_id" && data.indexes[idx.Name] != nil {
				found := -1
				var small [24]byte
				data.eachIndexPositionBytes(idx.Name, appendRuntimeKey(small[:0], eventID), func(pos int) bool {
					if match(pos) {
						found = pos
						return false
					}
					return true
				})
				return found
			}
		}
	}
	for pos := 0; pos < data.Rows.Len(); pos++ {
		if match(pos) {
			return pos
		}
	}
	return -1
}

// claimCand is one claim candidate: a fresh event (no delivery row) or an
// expired claim to take over, with the attempts count the scan observed.
type claimCand struct {
	id       int64
	attempts int64
	fresh    bool
}

// directClaim applies one claim round — park exhausted, insert fresh,
// take over expired — as a single direct mutation, filling won with the
// event ids this worker claimed. handled=false keeps the SQL path. The
// guards are the SQL statements' guards, evaluated under the writer
// lock, so exactly one racing worker wins each message.
func (d *DB) directClaim(ctx context.Context, group string, cands, park []claimCand, until, now int64, won map[int64]bool) (handled bool, err error) {
	if !d.directShapeOK("_cq_deliveries", deliveriesCols, deliveriesPK, deliveriesPK) {
		return false, nil
	}
	_, err = d.mutateDirect(ctx, func(s *persistedState) (bool, error) {
		tbl, data, ok := directSysTable(s, "_cq_deliveries", deliveriesCols, deliveriesPK, deliveriesPK)
		if !ok {
			return false, errDirectNotApplicable
		}
		changed := false
		for _, c := range park {
			pos := findDelivery(tbl, data, group, c.id)
			if pos < 0 {
				continue
			}
			row := data.Rows.At(pos)
			if toInt64(sysCol(row, 4, "done")) == 0 && toInt64(sysCol(row, 2, "attempts")) == c.attempts {
				sysSetCols(data, pos, deliveriesCols, 5, int64(1))
				changed = true
			}
		}
		for _, c := range cands {
			if c.fresh {
				if findDelivery(tbl, data, group, c.id) >= 0 {
					continue // another worker claimed it first
				}
				rowid := tbl.NextRowID
				tbl.NextRowID++
				posVals := data.positionArena.alloc(len(deliveriesCols))
				posVals[0], posVals[1], posVals[2], posVals[3] = group, c.id, int64(1), until
				posVals[4], posVals[5], posVals[6] = int64(0), int64(0), nil
				data.stageRow(tbl, rowVersion{
					RowID:   rowid,
					Pos:     posVals,
					Values:  map[string]any{"grp": group, "event_id": c.id, "attempts": int64(1), "claimed_until": until, "done": int64(0), "dead": int64(0), "last_error": nil},
					Created: s.NextTx,
				})
				won[c.id] = true
				changed = true
				continue
			}
			pos := findDelivery(tbl, data, group, c.id)
			if pos < 0 {
				continue
			}
			row := data.Rows.At(pos)
			if toInt64(sysCol(row, 4, "done")) != 0 || toInt64(sysCol(row, 5, "dead")) != 0 ||
				toInt64(sysCol(row, 3, "claimed_until")) > now ||
				toInt64(sysCol(row, 2, "attempts")) != c.attempts {
				continue
			}
			sysSetCols(data, pos, deliveriesCols, 2, c.attempts+1, 3, until)
			won[c.id] = true
			changed = true
		}
		return changed, nil
	})
	if errors.Is(err, errDirectNotApplicable) {
		return false, nil
	}
	return true, err
}

// directDeliveriesUpdate applies update to each listed delivery row of
// group that guard accepts, in one direct mutation, returning how many
// rows changed. handled=false keeps the SQL path.
func (d *DB) directDeliveriesUpdate(ctx context.Context, group string, ids []int64,
	guard func(row rowVersion) bool, update func(data *tableData, pos int)) (n int, handled bool, err error) {
	if !d.directShapeOK("_cq_deliveries", deliveriesCols, deliveriesPK, deliveriesPK) {
		return 0, false, nil
	}
	_, err = d.mutateDirect(ctx, func(s *persistedState) (bool, error) {
		tbl, data, ok := directSysTable(s, "_cq_deliveries", deliveriesCols, deliveriesPK, deliveriesPK)
		if !ok {
			return false, errDirectNotApplicable
		}
		for _, id := range ids {
			pos := findDelivery(tbl, data, group, id)
			if pos < 0 || (guard != nil && !guard(data.Rows.At(pos))) {
				continue
			}
			update(data, pos)
			n++
		}
		return n > 0, nil
	})
	if errors.Is(err, errDirectNotApplicable) {
		return 0, false, nil
	}
	return n, true, err
}

// claim takes the next deliverable message of topic for group, or nil.
//
// Claims are compare-and-set statements on the delivery row, so they are
// atomic across goroutines, handles and processes sharing the database file:
// of several workers racing for one message exactly one's UPDATE/INSERT
// affects a row, and the others move on to the next candidate.
//
// Cost: the scan starts after the group's "low-water mark" (every event up to
// it is finished), is a primary-key range scan of the events table, and reads
// the matching delivery rows with one range query. There is no join, so the
// cost depends on the number of unfinished events, not on the history.
func (d *DB) claim(ctx context.Context, topic, group string, opts ConsumeOptions) (*Message, error) {
	msgs, err := d.claimN(ctx, topic, group, opts, 1)
	if err != nil || len(msgs) == 0 {
		return nil, err
	}
	return msgs[0], nil
}

// claimN claims up to n deliverable messages in one scan. Consume uses it
// so the scan queries are amortised over a batch instead of repeated per
// message; Poll keeps the single-message claim.
func (d *DB) claimN(ctx context.Context, topic, group string, opts ConsumeOptions, n int) ([]*Message, error) {
	low, lowExists, err := d.groupLowExists(ctx, group, topic)
	if err != nil {
		return nil, err
	}
	var out []*Message
	from := low
	const batch = 64
	type event struct {
		id, ts, avail int64
		key, payload  string
		hasKey        bool
	}
	type delivery struct {
		attempts, claimedUntil int64
		done, dead             bool
	}
	evs := make([]event, 0, batch)
	state := make(map[int64]delivery, batch)
	for {
		now := nowMicros()
		rows, err := d.Query(ctx, `SELECT id, ekey, payload, ts, available_at FROM _cq_events WHERE id > ? AND topic = ? ORDER BY id LIMIT 64`, from, topic)
		if err != nil {
			return out, err
		}
		evs = evs[:0]
		for r, ok := rows.Next(); ok; r, ok = rows.Next() {
			e := event{id: toInt64(r[0]), payload: strVal(r[2]), ts: toInt64(r[3]), avail: toInt64(r[4])}
			if r[1] != nil {
				e.key, e.hasKey = strVal(r[1]), true
			}
			evs = append(evs, e)
		}
		if len(evs) == 0 {
			return out, nil
		}
		last := evs[len(evs)-1].id
		drows, err := d.Query(ctx, `SELECT event_id, attempts, claimed_until, done, dead FROM _cq_deliveries WHERE grp = ? AND event_id > ? AND event_id <= ?`, group, from, last)
		if err != nil {
			return out, err
		}
		clear(state)
		for r, ok := drows.Next(); ok; r, ok = drows.Next() {
			state[toInt64(r[0])] = delivery{
				attempts: toInt64(r[1]), claimedUntil: toInt64(r[2]),
				done: toInt64(r[3]) == 1, dead: toInt64(r[4]) == 1,
			}
		}
		// Advance the low-water mark over the finished prefix, but only in
		// strides: setGroupLow is several statements, and a lagging mark is
		// only a rescan cost, never a correctness issue (finished events are
		// skipped below either way).
		prefix := true
		newLow := low
		for _, e := range evs {
			if dl, ok := state[e.id]; prefix && ok && (dl.done || dl.dead) {
				newLow = e.id
			} else {
				prefix = false
			}
		}
		// Only in strides, or when the whole scanned window is finished:
		// advancing is a transaction that contends with claims and acks,
		// and a lagging mark only costs rescanning the finished prefix.
		if newLow-low >= 4*batch || (prefix && len(evs) < batch && newLow == last && newLow > low) {
			d.setGroupLowExists(ctx, group, topic, newLow, lowExists)
			low, lowExists = newLow, true
		}
		// Claim in scan order, in bulk: fresh events go through one
		// multi-row INSERT ... ON CONFLICT DO NOTHING RETURNING (the
		// returned ids are exactly the claims this worker won), expired
		// claims through one compare-and-set UPDATE ... RETURNING, and
		// exhausted events are parked dead with one UPDATE. Candidates are
		// collected only until this call's quota could be filled; if a
		// racing worker wins some of them, collection resumes where it
		// stopped, so the messages returned are the same ones the
		// per-message claim loop would have returned.
		until := now + opts.Visibility.Microseconds()
		idx := 0
		for len(out) < n && idx < len(evs) {
			type candidate struct {
				e        event
				attempts int64
				fresh    bool
			}
			var cands []candidate
			var park []candidate
			for idx < len(evs) && len(cands) < n-len(out) {
				e := evs[idx]
				idx++
				if e.avail > now {
					continue
				}
				dl, claimed := state[e.id]
				var attempts int64
				if claimed {
					if dl.done || dl.dead || dl.claimedUntil > now {
						continue
					}
					attempts = dl.attempts
				}
				if int(attempts) >= opts.MaxAttempts {
					// Park it as dead (only if nobody changed it meanwhile).
					if claimed {
						park = append(park, candidate{e: e, attempts: attempts})
					}
					continue
				}
				cands = append(cands, candidate{e: e, attempts: attempts, fresh: !claimed})
			}
			if len(cands) == 0 && len(park) == 0 {
				break
			}
			won := make(map[int64]bool, len(cands))
			// One direct mutation for the whole round when the
			// deliveries table has its created shape; the SQL
			// statements below are the fallback.
			{
				dc := make([]claimCand, len(cands))
				for j, c := range cands {
					dc[j] = claimCand{id: c.e.id, attempts: c.attempts, fresh: c.fresh}
				}
				dp := make([]claimCand, len(park))
				for j, c := range park {
					dp[j] = claimCand{id: c.e.id, attempts: c.attempts}
				}
				handled, err := d.directClaim(ctx, group, dc, dp, until, now, won)
				if err != nil {
					return out, err
				}
				if handled {
					for _, c := range cands {
						if !won[c.e.id] {
							continue
						}
						out = append(out, &Message{ID: c.e.id, Topic: topic, Key: c.e.key, Payload: json.RawMessage(c.e.payload), TS: c.e.ts, Attempts: int(c.attempts) + 1})
					}
					continue
				}
			}
			if len(park) > 0 {
				var q strings.Builder
				q.WriteString(`UPDATE _cq_deliveries SET dead = 1 WHERE grp = ? AND done = 0 AND (`)
				args := make([]any, 0, 1+2*len(park))
				args = append(args, group)
				for j, c := range park {
					if j > 0 {
						q.WriteString(" OR ")
					}
					q.WriteString(`(event_id = ? AND attempts = ?)`)
					args = append(args, c.e.id, c.attempts)
				}
				q.WriteString(`)`)
				d.Exec(ctx, q.String(), args...)
			}
			if len(cands) == 0 {
				break
			}
			// Fresh claims: one multi-row insert; RETURNING names the winners.
			fresh := 0
			for _, c := range cands {
				if c.fresh {
					fresh++
				}
			}
			if fresh > 0 {
				var q strings.Builder
				q.WriteString(`INSERT INTO _cq_deliveries(grp, event_id, attempts, claimed_until) VALUES `)
				args := make([]any, 0, fresh*3)
				j := 0
				for _, c := range cands {
					if !c.fresh {
						continue
					}
					if j > 0 {
						q.WriteString(", ")
					}
					q.WriteString(`(?, ?, 1, ?)`)
					args = append(args, group, c.e.id, until)
					j++
				}
				q.WriteString(` ON CONFLICT(grp, event_id) DO NOTHING RETURNING event_id`)
				if err := d.queryClaimIDs(ctx, q.String(), args, won); err != nil {
					return out, err
				}
			}
			// Expired claims: one compare-and-set update; RETURNING names
			// the winners. The attempts guard keeps a claim another worker
			// already renewed from being taken.
			if expired := len(cands) - fresh; expired > 0 {
				var q strings.Builder
				q.WriteString(`UPDATE _cq_deliveries SET attempts = attempts + 1, claimed_until = ? WHERE grp = ? AND done = 0 AND dead = 0 AND claimed_until <= ? AND (`)
				args := make([]any, 0, 3+2*expired)
				args = append(args, until, group, now)
				j := 0
				for _, c := range cands {
					if c.fresh {
						continue
					}
					if j > 0 {
						q.WriteString(" OR ")
					}
					q.WriteString(`(event_id = ? AND attempts = ?)`)
					args = append(args, c.e.id, c.attempts)
					j++
				}
				q.WriteString(`) RETURNING event_id`)
				if err := d.queryClaimIDs(ctx, q.String(), args, won); err != nil {
					return out, err
				}
			}
			for _, c := range cands {
				if !won[c.e.id] {
					continue // another worker took it
				}
				out = append(out, &Message{ID: c.e.id, Topic: topic, Key: c.e.key, Payload: json.RawMessage(c.e.payload), TS: c.e.ts, Attempts: int(c.attempts) + 1})
			}
		}
		if len(out) >= n || len(evs) < batch {
			return out, nil // quota filled, or scanned everything there is
		}
		from = last
	}
}

func (d *DB) groupLow(ctx context.Context, group, topic string) (int64, error) {
	low, _, err := d.groupLowExists(ctx, group, topic)
	return low, err
}

func (d *DB) groupLowExists(ctx context.Context, group, topic string) (low int64, exists bool, err error) {
	// Direct read of the groups table (refreshed first, as queryLocal
	// does) instead of a full statement per claim scan.
	if d.directShapeOK("_cq_groups", groupsCols, groupsPK, groupsPK) {
		if err := d.refreshIfWALChanged(ctx); err != nil {
			return 0, false, err
		}
		d.mu.RLock()
		if _, data, ok := directSysTable(&d.state, "_cq_groups", groupsCols, groupsPK, groupsPK); ok && len(data.Pending) == 0 {
			for pos := 0; pos < data.Rows.Len(); pos++ {
				row := data.Rows.At(pos)
				if row.Deleted == 0 && strVal(sysCol(row, 0, "grp")) == group && strVal(sysCol(row, 1, "topic")) == topic {
					low = toInt64(sysCol(row, 2, "low"))
					d.mu.RUnlock()
					return low, true, nil
				}
			}
			d.mu.RUnlock()
			return 0, false, nil
		}
		d.mu.RUnlock()
	}
	rows, err := d.Query(ctx, `SELECT low FROM _cq_groups WHERE grp = ? AND topic = ?`, group, topic)
	if err != nil {
		return 0, false, err
	}
	if r, ok := rows.Next(); ok && len(r) > 0 {
		return toInt64(r[0]), true, nil
	}
	return 0, false, nil
}

// setGroupLow advances the group's low-water mark to low, but only if every
// event of the topic after the current mark, up to low, is finished (done or dead)
// at the moment the statement runs. A worker computes the new mark from delivery
// rows it read a little earlier; if the operator has retried a dead letter since,
// that event is no longer finished, and advancing the mark over it would hide the
// retried event from every consumer for good. The check and the write are one
// statement, so there is no gap for that to slip through. exists says the
// group row is already there, so the insert-or-ignore can be skipped.
var (
	eventsCols = []string{"id", "topic", "ekey", "payload", "ts", "available_at"}
	eventsPK   = []string{"id"}
)

// directSetGroupLow is setGroupLowExists as one direct mutation: the
// finished-prefix verification and the mark advance happen under the
// writer lock, so a concurrent RetryDeadLetter either committed first
// (the event reads unfinished and the mark stops short) or goes second
// (and moves the mark back) — the transaction path's guarantee without
// the transaction. handled=false keeps the transaction path.
func (d *DB) directSetGroupLow(ctx context.Context, group, topic string, low int64) bool {
	if !d.directShapeOK("_cq_groups", groupsCols, groupsPK, groupsPK) ||
		!d.directShapeOK("_cq_deliveries", deliveriesCols, deliveriesPK, deliveriesPK) ||
		!d.directShapeOK("_cq_events", eventsCols, eventsPK, []string{"topic", "id"}) {
		return false
	}
	_, err := d.mutateDirect(ctx, func(s *persistedState) (bool, error) {
		gtbl, gdata, ok1 := directSysTable(s, "_cq_groups", groupsCols, groupsPK, groupsPK)
		_, ddata, ok2 := directSysTable(s, "_cq_deliveries", deliveriesCols, deliveriesPK, deliveriesPK)
		_, edata, ok3 := directSysTable(s, "_cq_events", eventsCols, eventsPK, []string{"topic", "id"})
		if !ok1 || !ok2 || !ok3 {
			return false, errDirectNotApplicable
		}
		pos := -1
		var cur int64
		for i := 0; i < gdata.Rows.Len(); i++ {
			row := gdata.Rows.At(i)
			if row.Deleted == 0 && strVal(sysCol(row, 0, "grp")) == group && strVal(sysCol(row, 1, "topic")) == topic {
				pos, cur = i, toInt64(sysCol(row, 2, "low"))
				break
			}
		}
		if cur >= low {
			return false, nil
		}
		// Every event of the topic in (cur, low] must be finished.
		var want []int64
		for i := 0; i < edata.Rows.Len(); i++ {
			row := edata.Rows.At(i)
			if row.Deleted != 0 || strVal(sysCol(row, 1, "topic")) != topic {
				continue
			}
			if id := toInt64(sysCol(row, 0, "id")); id > cur && id <= low {
				want = append(want, id)
			}
		}
		if len(want) > 0 {
			finished := make(map[int64]bool, len(want))
			for i := 0; i < ddata.Rows.Len(); i++ {
				row := ddata.Rows.At(i)
				if row.Deleted != 0 || strVal(sysCol(row, 0, "grp")) != group {
					continue
				}
				if id := toInt64(sysCol(row, 1, "event_id")); id > cur && id <= low &&
					(toInt64(sysCol(row, 4, "done")) == 1 || toInt64(sysCol(row, 5, "dead")) == 1) {
					finished[id] = true
				}
			}
			for _, id := range want {
				if !finished[id] {
					return false, nil
				}
			}
		}
		if pos < 0 {
			rowid := gtbl.NextRowID
			gtbl.NextRowID++
			posVals := gdata.positionArena.alloc(len(groupsCols))
			posVals[0], posVals[1], posVals[2] = group, topic, low
			gdata.stageRow(gtbl, rowVersion{
				RowID:   rowid,
				Pos:     posVals,
				Values:  map[string]any{"grp": group, "topic": topic, "low": low},
				Created: s.NextTx,
			})
		} else {
			sysSetCols(gdata, pos, groupsCols, 2, low)
		}
		return true, nil
	})
	return !errors.Is(err, errDirectNotApplicable)
}

func (d *DB) setGroupLow(ctx context.Context, group, topic string, low int64) {
	d.setGroupLowExists(ctx, group, topic, low, false)
}

func (d *DB) setGroupLowExists(ctx context.Context, group, topic string, low int64, exists bool) {
	if d.directSetGroupLow(ctx, group, topic, low) {
		return
	}
	// Verify and advance in one transaction: every event of the topic in
	// (cur, low] must have a finished delivery. RetryDeadLetter runs in a
	// transaction too, so a concurrent retry either commits first (this
	// transaction then conflicts or sees the event unfinished and stops
	// short of it) or goes second (and moves the mark back). A lagging
	// mark is only a rescan cost, so any failure here is ignored.
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		return
	}
	defer tx.Rollback()
	if !exists {
		if _, err := tx.Exec(ctx, `INSERT INTO _cq_groups(grp, topic, low) VALUES (?, ?, 0) ON CONFLICT(grp, topic) DO NOTHING`, group, topic); err != nil {
			return
		}
	}
	rows, err := tx.Query(ctx, `SELECT low FROM _cq_groups WHERE grp = ? AND topic = ?`, group, topic)
	if err != nil {
		return
	}
	var cur int64
	found := false
	if r, ok := rows.Next(); ok && len(r) > 0 {
		cur, found = toInt64(r[0]), true
	}
	if !found || cur >= low {
		return
	}
	erows, err := tx.Query(ctx, `SELECT id FROM _cq_events WHERE topic = ? AND id > ? AND id <= ?`, topic, cur, low)
	if err != nil {
		return
	}
	var eventIDs []int64
	for r, ok := erows.Next(); ok; r, ok = erows.Next() {
		eventIDs = append(eventIDs, toInt64(r[0]))
	}
	if len(eventIDs) > 0 {
		drows, err := tx.Query(ctx, `SELECT event_id, done, dead FROM _cq_deliveries WHERE grp = ? AND event_id > ? AND event_id <= ?`, group, cur, low)
		if err != nil {
			return
		}
		finished := make(map[int64]bool, len(eventIDs))
		for r, ok := drows.Next(); ok; r, ok = drows.Next() {
			if toInt64(r[1]) == 1 || toInt64(r[2]) == 1 {
				finished[toInt64(r[0])] = true
			}
		}
		for _, id := range eventIDs {
			if !finished[id] {
				return
			}
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE _cq_groups SET low = ? WHERE grp = ? AND topic = ? AND low = ?`, low, group, topic, cur); err != nil {
		return
	}
	tx.Commit()
}

// Consume delivers the events of topic to handler as a member of a consumer
// group: every event goes to one handler call per group, and several Consume
// loops (workers) of the same group share the work. Different groups each see
// every event. A handler error schedules a retry with exponential backoff;
// after MaxAttempts the event is parked as a dead letter (see DeadLetters).
// Delivery is at-least-once. It blocks until ctx is cancelled.
//
// Workers coordinate through compare-and-set claims in the database, so they
// may run in any number of goroutines, DB handles or processes that share the
// database file.
func (d *DB) Consume(ctx context.Context, topic, group string, opts ConsumeOptions, handler func(context.Context, Message) error) error {
	opts.defaults()
	if ctx.Err() != nil {
		return nil
	}
	if err := d.ensureEventsFast(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	// Acks are flushed in bulk (one UPDATE ... IN (...) per chunk of
	// handled messages) instead of one statement per message. Delivery is
	// still at-least-once: a crash before a flush redelivers the handled
	// but unacked messages, exactly as a crash before a per-message ack
	// did, just with a wider window bounded by the chunk size.
	var ackIDs []int64
	flushAcks := func(ctx context.Context) error {
		if len(ackIDs) == 0 {
			return nil
		}
		if _, handled, err := d.directDeliveriesUpdate(ctx, group, ackIDs, nil, func(data *tableData, pos int) {
			sysSetCols(data, pos, deliveriesCols, 4, int64(1), 6, nil)
		}); handled {
			if err == nil {
				ackIDs = ackIDs[:0]
			}
			return err
		}
		ph := make([]string, len(ackIDs))
		args := make([]any, 0, len(ackIDs)+1)
		args = append(args, group)
		for i, id := range ackIDs {
			ph[i] = "?"
			args = append(args, id)
		}
		_, err := d.Exec(ctx, `UPDATE _cq_deliveries SET done = 1, last_error = NULL WHERE grp = ? AND event_id IN (`+strings.Join(ph, ",")+`)`, args...)
		if err == nil {
			ackIDs = ackIDs[:0]
		}
		return err
	}
	for {
		if ctx.Err() != nil {
			return nil
		}
		// Claim a batch per scan; messages are still handled one at a
		// time, in order. If ctx is cancelled mid-batch the handled
		// messages are acked and the unhandled claims are released so
		// another worker can take them immediately instead of waiting
		// out the visibility timeout.
		msgs, err := d.claimN(ctx, topic, group, opts, 64)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if len(msgs) == 0 {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(opts.Poll):
			}
			continue
		}
		for i, msg := range msgs {
			if ctx.Err() != nil {
				// Best effort on a cancelled context, as releaseClaims
				// does: acking finished work is not cancelled with the
				// consumer.
				flushAcks(context.Background())
				d.releaseClaims(ctx, group, msgs[i:])
				return nil
			}
			if herr := handler(ctx, *msg); herr != nil {
				retryAt := nowMicros() + (opts.Backoff << min(msg.Attempts-1, 16)).Microseconds()
				_, handled, derr := d.directDeliveriesUpdate(ctx, group, []int64{msg.ID}, nil, func(data *tableData, pos int) {
					sysSetCols(data, pos, deliveriesCols, 3, retryAt, 6, herr.Error())
				})
				if !handled {
					_, derr = d.Exec(ctx, `UPDATE _cq_deliveries SET claimed_until = ?, last_error = ? WHERE grp = ? AND event_id = ?`, retryAt, herr.Error(), group, msg.ID)
				}
				if derr != nil && ctx.Err() == nil {
					err := derr
					flushAcks(ctx)
					d.releaseClaims(ctx, group, msgs[i+1:])
					return err
				}
				continue
			}
			ackIDs = append(ackIDs, msg.ID)
			if len(ackIDs) >= 64 {
				ackCtx := ctx
				if ctx.Err() != nil {
					ackCtx = context.Background()
				}
				if err := flushAcks(ackCtx); err != nil && ctx.Err() == nil {
					d.releaseClaims(ctx, group, msgs[i+1:])
					return err
				}
			}
		}
		ackCtx := ctx
		if ctx.Err() != nil {
			ackCtx = context.Background()
		}
		if err := flushAcks(ackCtx); err != nil && ctx.Err() == nil {
			return err
		}
	}
}

// releaseClaims makes claimed-but-unhandled messages visible again at once.
func (d *DB) releaseClaims(ctx context.Context, group string, msgs []*Message) {
	if len(msgs) == 0 {
		return
	}
	ids := make([]int64, len(msgs))
	for i, m := range msgs {
		ids[i] = m.ID
	}
	if _, handled, _ := d.directDeliveriesUpdate(context.Background(), group, ids,
		func(row rowVersion) bool {
			return toInt64(sysCol(row, 4, "done")) == 0 && toInt64(sysCol(row, 5, "dead")) == 0
		},
		func(data *tableData, pos int) {
			sysSetCols(data, pos, deliveriesCols, 3, int64(0))
		}); handled {
		return
	}
	ph := make([]string, len(msgs))
	args := make([]any, 0, len(msgs)+1)
	args = append(args, group)
	for i, m := range msgs {
		ph[i] = "?"
		args = append(args, m.ID)
	}
	// Best effort on a cancelled context: use a fresh one so the release
	// itself is not cancelled with the consumer.
	d.Exec(context.Background(), `UPDATE _cq_deliveries SET claimed_until = 0 WHERE grp = ? AND done = 0 AND dead = 0 AND event_id IN (`+strings.Join(ph, ",")+`)`, args...)
}

// DeadLetter is an event a group gave up on.
type DeadLetter struct {
	Message   Message
	Group     string
	LastError string
}

// DeadLetters lists events that exhausted their attempts for a group.
func (d *DB) DeadLetters(ctx context.Context, topic, group string) ([]DeadLetter, error) {
	if err := d.EnableEvents(ctx); err != nil {
		return nil, err
	}
	rows, err := d.queryMaps(ctx, `SELECT e.id AS id, e.ekey AS ekey, e.payload AS payload, e.ts AS ts, dl.attempts AS attempts, dl.last_error AS err
		FROM _cq_deliveries dl JOIN _cq_events e ON e.id = dl.event_id WHERE dl.grp = ? AND e.topic = ? AND dl.dead = 1 ORDER BY e.id`, group, topic)
	if err != nil {
		return nil, err
	}
	var out []DeadLetter
	for _, r := range rows {
		m := Message{ID: toInt64(r["id"]), Topic: topic, Payload: json.RawMessage(fmt.Sprint(r["payload"])), TS: toInt64(r["ts"]), Attempts: int(toInt64(r["attempts"]))}
		if r["ekey"] != nil {
			m.Key = fmt.Sprint(r["ekey"])
		}
		le := ""
		if r["err"] != nil {
			le = fmt.Sprint(r["err"])
		}
		out = append(out, DeadLetter{Message: m, Group: group, LastError: le})
	}
	return out, nil
}

// RetryDeadLetter puts a dead event back in the queue for its group.
func (d *DB) RetryDeadLetter(ctx context.Context, group string, eventID int64) error {
	// Consumers skip everything at or below the group's low-water mark, and the
	// mark moves past finished events, dead ones included. The dead delivery must
	// stop counting as finished and the mark must move back to just before the
	// event (never forward: a mark that is already lower stays where it is). Both
	// happen in one transaction, so a worker advancing the mark at the same moment
	// either goes first (this transaction then conflicts and runs again, seeing
	// the new mark) or goes second (and finds the event unfinished and stops
	// short of it). A crash leaves either the dead letter or the retried event,
	// never an event behind the mark with no delivery row.
	var err error
	for attempt := 0; attempt < 200; attempt++ {
		if err = d.retryDeadLetterOnce(ctx, group, eventID); !errors.Is(err, ErrConflict) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(1+attempt%5) * time.Millisecond):
		}
	}
	return err
}

func (d *DB) retryDeadLetterOnce(ctx context.Context, group string, eventID int64) error {
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		return err
	}
	rows, err := tx.Query(ctx, `SELECT topic FROM _cq_events WHERE id = ?`, eventID)
	if err != nil {
		tx.Rollback()
		return err
	}
	var topic any
	if r, ok := rows.Next(); ok {
		topic = r[0]
	}
	if topic != nil {
		if _, err := tx.Exec(ctx, `UPDATE _cq_groups SET low = ? WHERE grp = ? AND topic = ? AND low >= ?`, eventID-1, group, fmt.Sprint(topic), eventID); err != nil {
			tx.Rollback()
			return err
		}
	}
	if _, err := tx.Exec(ctx, `DELETE FROM _cq_deliveries WHERE grp = ? AND event_id = ? AND dead = 1`, group, eventID); err != nil {
		tx.Rollback()
		return err
	}
	return tx.Commit()
}

// PurgeEvents deletes events of topic older than the given age that every
// listed group has finished with (or all of them when no group is listed).
func (d *DB) PurgeEvents(ctx context.Context, topic string, olderThan time.Duration) (int64, error) {
	if err := d.EnableEvents(ctx); err != nil {
		return 0, err
	}
	cut := nowMicros() - olderThan.Microseconds()
	res, err := d.Exec(ctx, `DELETE FROM _cq_events WHERE topic = ? AND ts < ?`, topic, cut)
	return res.RowsAffected, err
}

// WebhookHandler returns a Consume handler that POSTs each event as JSON to
// url. Requests carry X-Event-ID and, when secret is set, X-Signature:
// "sha256=" + hex(HMAC-SHA256(secret, body)). Any non-2xx response is a
// failure, so Consume's retry/backoff/dead-letter policy applies.
func WebhookHandler(url, secret string, client *http.Client) func(context.Context, Message) error {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return func(ctx context.Context, m Message) error {
		body, err := json.Marshal(m)
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(string(body)))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Event-ID", strconv.FormatInt(m.ID, 10))
		if secret != "" {
			mac := hmac.New(sha256.New, []byte(secret))
			mac.Write(body)
			req.Header.Set("X-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16))
		if resp.StatusCode < 200 || resp.StatusCode > 299 {
			return fmt.Errorf("webhook returned %s", resp.Status)
		}
		return nil
	}
}

// VerifyWebhookSignature checks an X-Signature header against a body.
func VerifyWebhookSignature(secret string, body []byte, header string) bool {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	want := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	return hmac.Equal([]byte(want), []byte(header))
}

// ---------------------------------------------------------------------------
// Scheduled jobs
// ---------------------------------------------------------------------------

const jobsDDL = `CREATE TABLE IF NOT EXISTS _cq_jobs (name TEXT PRIMARY KEY, every_us INTEGER NOT NULL, sql TEXT NOT NULL, next_run INTEGER NOT NULL, last_run INTEGER, runs INTEGER NOT NULL DEFAULT 0, last_error TEXT)`

// ScheduleJob registers (or replaces) a job that runs sql every interval
// while RunJobs is running. Its state lives in the database, so schedules
// survive restarts.
func (d *DB) ScheduleJob(ctx context.Context, name string, every time.Duration, sql string) error {
	if every <= 0 {
		return errors.New("job interval must be positive")
	}
	if err := d.ensureSys(ctx, "jobs", jobsDDL); err != nil {
		return err
	}
	_, err := d.Exec(ctx, `INSERT INTO _cq_jobs(name, every_us, sql, next_run) VALUES (?, ?, ?, ?)
		ON CONFLICT(name) DO UPDATE SET every_us = excluded.every_us, sql = excluded.sql, next_run = excluded.next_run`,
		name, every.Microseconds(), sql, nowMicros()+every.Microseconds())
	return err
}

// UnscheduleJob removes a job.
func (d *DB) UnscheduleJob(ctx context.Context, name string) error {
	if err := d.ensureSys(ctx, "jobs", jobsDDL); err != nil {
		return err
	}
	_, err := d.Exec(ctx, `DELETE FROM _cq_jobs WHERE name = ?`, name)
	return err
}

// JobStatus describes a scheduled job.
type JobStatus struct {
	Name      string
	Every     time.Duration
	SQL       string
	NextRun   time.Time
	LastRun   time.Time
	Runs      int64
	LastError string
}

// Jobs lists the scheduled jobs.
func (d *DB) Jobs(ctx context.Context) ([]JobStatus, error) {
	if err := d.ensureSys(ctx, "jobs", jobsDDL); err != nil {
		return nil, err
	}
	rows, err := d.queryMaps(ctx, `SELECT name, every_us, sql, next_run, last_run, runs, last_error FROM _cq_jobs ORDER BY name`)
	if err != nil {
		return nil, err
	}
	var out []JobStatus
	for _, r := range rows {
		j := JobStatus{Name: fmt.Sprint(r["name"]), Every: time.Duration(toInt64(r["every_us"])) * time.Microsecond,
			SQL: fmt.Sprint(r["sql"]), NextRun: time.UnixMicro(toInt64(r["next_run"])), Runs: toInt64(r["runs"])}
		if r["last_run"] != nil {
			j.LastRun = time.UnixMicro(toInt64(r["last_run"]))
		}
		if r["last_error"] != nil {
			j.LastError = fmt.Sprint(r["last_error"])
		}
		out = append(out, j)
	}
	return out, nil
}

// RunDueJobs runs every job whose time has come once and returns how many ran.
func (d *DB) RunDueJobs(ctx context.Context) (int, error) {
	if !d.tableExists("_cq_jobs") {
		if err := d.ensureSys(ctx, "jobs", jobsDDL); err != nil {
			return 0, err
		}
	}
	now := nowMicros()
	rows, err := d.Query(ctx, `SELECT name, every_us, sql, next_run FROM _cq_jobs WHERE next_run <= ? ORDER BY next_run`, now)
	if err != nil {
		return 0, err
	}
	type dueJob struct {
		name    string
		every   int64
		sql     string
		nextRun int64
	}
	var due []dueJob
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		due = append(due, dueJob{strVal(r[0]), toInt64(r[1]), strVal(r[2]), toInt64(r[3])})
	}
	ran := 0
	for _, job := range due {
		_, jerr := d.Exec(ctx, job.sql)
		var errText any
		if jerr != nil {
			errText = jerr.Error()
		}
		// Next run is anchored to the schedule, not to when the job finished.
		next := job.nextRun + job.every
		if next <= now {
			next = now + job.every
		}
		if _, err := d.Exec(ctx, `UPDATE _cq_jobs SET next_run = ?, last_run = ?, runs = runs + 1, last_error = ? WHERE name = ?`, next, now, errText, job.name); err != nil {
			return ran, err
		}
		ran++
	}
	return ran, nil
}

// RunJobs runs due jobs every poll interval (default 1s) until ctx is cancelled.
func (d *DB) RunJobs(ctx context.Context, poll time.Duration) error {
	if poll <= 0 {
		poll = time.Second
	}
	for {
		if _, err := d.RunDueJobs(ctx); err != nil && ctx.Err() == nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(poll):
		}
	}
}

// BackfillChangeLog appends an "insert" entry for every row currently in the
// table, so a consumer or peer that starts from the beginning of the log also
// receives data that existed before logging was enabled.
func (d *DB) BackfillChangeLog(ctx context.Context, table string) error {
	if err := d.EnableChangeLog(ctx, table); err != nil {
		return err
	}
	t, err := d.userTable(table)
	if err != nil {
		return err
	}
	cols := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		cols[i] = c.Name
	}
	_, err = d.Exec(ctx, fmt.Sprintf(`INSERT INTO _cq_log(ts, tbl, op, before, after) SELECT cq_now_us(), %s, 'insert', NULL, %s FROM %s`,
		litSQL(t.Name), jsonObjectExpr(quoteIdent(t.Name), cols), quoteIdent(t.Name)))
	return err
}

// ForwardLog turns the change log into events: for every logged change of the
// given tables it emits an event on topic ({"table","op","before","after",
// "cursor"}), as durable consumer name. Attach Consume handlers, webhooks
// (WebhookHandler) or StartWorkflowOnEvent to that topic. It blocks until ctx
// is cancelled and resumes after restarts.
func (d *DB) ForwardLog(ctx context.Context, name, topic string, tables ...string) error {
	if err := d.EnableEvents(ctx); err != nil {
		return err
	}
	return d.ConsumeLog(ctx, name, ConsumeOptions{Tables: tables}, func(ctx context.Context, es []LogEntry) error {
		tx, err := d.Begin(ctx, TxOptions{})
		if err != nil {
			return err
		}
		// One multi-row insert per chunk instead of one statement per
		// entry; payload, key and timestamps are per entry, as emitVia
		// would have written them, and the batch still commits (or rolls
		// back) as one transaction with the consumer position.
		const chunk = 32
		for start := 0; start < len(es); start += chunk {
			end := min(start+chunk, len(es))
			var q strings.Builder
			q.WriteString(`INSERT INTO _cq_events(topic, ekey, payload, ts, available_at) VALUES `)
			args := make([]any, 0, (end-start)*5)
			for j := start; j < end; j++ {
				e := es[j]
				text, err := jsonText(map[string]any{"table": e.Table, "op": e.Op, "before": e.Before, "after": e.After, "cursor": e.Cursor})
				if err != nil {
					tx.Rollback()
					return err
				}
				if j > start {
					q.WriteString(", ")
				}
				q.WriteString(`(?, ?, ?, ?, ?)`)
				now := nowMicros()
				args = append(args, topic, nullIfEmpty(e.Table), text, now, now)
			}
			if _, err := tx.Exec(ctx, q.String(), args...); err != nil {
				tx.Rollback()
				return err
			}
		}
		return tx.Commit()
	})
}

// Poll claims the next deliverable message of topic for group without running
// a handler, for consumers that pull (such as the HTTP API). It returns nil
// when nothing is ready. The message stays invisible to the group for
// opts.Visibility; Ack it when done or Nack it to retry sooner. A message
// that is neither acked nor nacked reappears after the visibility timeout.
func (d *DB) Poll(ctx context.Context, topic, group string, opts ConsumeOptions) (*Message, error) {
	opts.defaults()
	if err := d.ensureEventsFast(ctx); err != nil {
		return nil, err
	}
	return d.claim(ctx, topic, group, opts)
}

// Ack marks a polled message as processed for group.
func (d *DB) Ack(ctx context.Context, group string, id int64) error {
	if n, handled, err := d.directDeliveriesUpdate(ctx, group, []int64{id}, nil, func(data *tableData, pos int) {
		sysSetCols(data, pos, deliveriesCols, 4, int64(1), 6, nil)
	}); handled {
		if err == nil && n == 0 {
			return fmt.Errorf("message %d was not claimed by group %q", id, group)
		}
		return err
	}
	res, err := d.Exec(ctx, `UPDATE _cq_deliveries SET done = 1, last_error = NULL WHERE grp = ? AND event_id = ?`, group, id)
	if err == nil && res.RowsAffected == 0 {
		return fmt.Errorf("message %d was not claimed by group %q", id, group)
	}
	return err
}

// Nack reports a failed polled message: it becomes visible again after delay
// (immediately when zero) and counts toward the dead-letter limit.
func (d *DB) Nack(ctx context.Context, group string, id int64, reason string, delay time.Duration) error {
	until := nowMicros() + delay.Microseconds()
	if n, handled, err := d.directDeliveriesUpdate(ctx, group, []int64{id},
		func(row rowVersion) bool { return toInt64(sysCol(row, 4, "done")) == 0 },
		func(data *tableData, pos int) {
			sysSetCols(data, pos, deliveriesCols, 3, until, 6, reason)
		}); handled {
		if err == nil && n == 0 {
			return fmt.Errorf("message %d is not pending for group %q", id, group)
		}
		return err
	}
	res, err := d.Exec(ctx, `UPDATE _cq_deliveries SET claimed_until = ?, last_error = ? WHERE grp = ? AND event_id = ? AND done = 0`,
		until, reason, group, id)
	if err == nil && res.RowsAffected == 0 {
		return fmt.Errorf("message %d is not pending for group %q", id, group)
	}
	return err
}

// ---------------------------------------------------------------------------
// Fast JSON object decoding for change-log rows
// ---------------------------------------------------------------------------

// decodeLogMap is decodeJSONMap without encoding/json's decoder machinery:
// a single recursive-descent pass producing the same map[string]any with
// int64 for integral numbers. Anything it cannot parse exactly (invalid
// JSON, exotic escapes, deep nesting) falls back to decodeJSONMap, so the
// result is identical either way.
func decodeLogMap(raw any) map[string]any {
	var s string
	switch x := raw.(type) {
	case nil:
		return nil
	case string:
		s = x
	case []byte:
		s = string(x)
	default:
		return nil
	}
	if s == "" {
		return nil
	}
	p := &logJSONParser{s: s}
	p.ws()
	v, ok := p.value(0)
	if !ok {
		return decodeJSONMap(raw)
	}
	m, isMap := v.(map[string]any)
	if !isMap {
		return nil // decodeJSONMap into a map fails for non-objects too
	}
	return m
}

// decodeLogPKVals extracts only the pk fields of a log row image, in pk
// order, without building the row map: localStamps reads the whole
// destination log per batch and needs nothing else. ok=false means the
// image is not a plain JSON object this parser accepts, and the caller
// falls back to decodeLogMap (identical result, more allocation).
func decodeLogPKVals(raw any, pk []string) ([]any, bool) {
	var s string
	switch x := raw.(type) {
	case string:
		s = x
	case []byte:
		s = string(x)
	default:
		return nil, false
	}
	if s == "" {
		return nil, false
	}
	p := &logJSONParser{s: s}
	p.ws()
	if p.i >= len(p.s) || p.s[p.i] != '{' {
		return nil, false
	}
	p.i++
	vals := make([]any, len(pk))
	p.ws()
	if p.i < len(p.s) && p.s[p.i] == '}' {
		p.i++
		return vals, true
	}
	for {
		p.ws()
		k, ok := p.str()
		if !ok {
			return nil, false
		}
		p.ws()
		if p.i >= len(p.s) || p.s[p.i] != ':' {
			return nil, false
		}
		p.i++
		p.ws()
		slot := -1
		for i, c := range pk {
			if c == k {
				slot = i
			}
		}
		if slot >= 0 {
			v, ok := p.value(1)
			if !ok {
				return nil, false
			}
			vals[slot] = v
		} else if !p.skipValue(1) {
			return nil, false
		}
		p.ws()
		if p.i >= len(p.s) {
			return nil, false
		}
		if p.s[p.i] == ',' {
			p.i++
			continue
		}
		if p.s[p.i] == '}' {
			p.i++
			return vals, true
		}
		return nil, false
	}
}

// skipValue advances past one JSON value without building it.
func (p *logJSONParser) skipValue(depth int) bool {
	if depth > 100 || p.i >= len(p.s) {
		return false
	}
	switch c := p.s[p.i]; {
	case c == '{':
		p.i++
		p.ws()
		if p.i < len(p.s) && p.s[p.i] == '}' {
			p.i++
			return true
		}
		for {
			p.ws()
			if _, ok := p.str(); !ok {
				return false
			}
			p.ws()
			if p.i >= len(p.s) || p.s[p.i] != ':' {
				return false
			}
			p.i++
			p.ws()
			if !p.skipValue(depth + 1) {
				return false
			}
			p.ws()
			if p.i >= len(p.s) {
				return false
			}
			if p.s[p.i] == ',' {
				p.i++
				continue
			}
			if p.s[p.i] == '}' {
				p.i++
				return true
			}
			return false
		}
	case c == '[':
		p.i++
		p.ws()
		if p.i < len(p.s) && p.s[p.i] == ']' {
			p.i++
			return true
		}
		for {
			p.ws()
			if !p.skipValue(depth + 1) {
				return false
			}
			p.ws()
			if p.i >= len(p.s) {
				return false
			}
			if p.s[p.i] == ',' {
				p.i++
				continue
			}
			if p.s[p.i] == ']' {
				p.i++
				return true
			}
			return false
		}
	case c == '"':
		_, ok := p.str()
		return ok
	case c == 't':
		if strings.HasPrefix(p.s[p.i:], "true") {
			p.i += 4
			return true
		}
	case c == 'f':
		if strings.HasPrefix(p.s[p.i:], "false") {
			p.i += 5
			return true
		}
	case c == 'n':
		if strings.HasPrefix(p.s[p.i:], "null") {
			p.i += 4
			return true
		}
	default:
		_, ok := p.number(depth)
		return ok
	}
	return false
}

type logJSONParser struct {
	s string
	i int
}

func (p *logJSONParser) ws() {
	for p.i < len(p.s) {
		switch p.s[p.i] {
		case ' ', '\t', '\n', '\r':
			p.i++
		default:
			return
		}
	}
}

func (p *logJSONParser) value(depth int) (any, bool) {
	if depth > 100 || p.i >= len(p.s) {
		return nil, false
	}
	switch c := p.s[p.i]; {
	case c == '{':
		p.i++
		m := map[string]any{}
		p.ws()
		if p.i < len(p.s) && p.s[p.i] == '}' {
			p.i++
			return m, true
		}
		for {
			p.ws()
			k, ok := p.str()
			if !ok {
				return nil, false
			}
			p.ws()
			if p.i >= len(p.s) || p.s[p.i] != ':' {
				return nil, false
			}
			p.i++
			p.ws()
			v, ok := p.value(depth + 1)
			if !ok {
				return nil, false
			}
			m[k] = v
			p.ws()
			if p.i >= len(p.s) {
				return nil, false
			}
			if p.s[p.i] == ',' {
				p.i++
				continue
			}
			if p.s[p.i] == '}' {
				p.i++
				return m, true
			}
			return nil, false
		}
	case c == '[':
		p.i++
		var out []any
		p.ws()
		if p.i < len(p.s) && p.s[p.i] == ']' {
			p.i++
			return []any{}, true
		}
		for {
			p.ws()
			v, ok := p.value(depth + 1)
			if !ok {
				return nil, false
			}
			out = append(out, v)
			p.ws()
			if p.i >= len(p.s) {
				return nil, false
			}
			if p.s[p.i] == ',' {
				p.i++
				continue
			}
			if p.s[p.i] == ']' {
				p.i++
				return out, true
			}
			return nil, false
		}
	case c == '"':
		return p.str()
	case c == 't':
		if strings.HasPrefix(p.s[p.i:], "true") {
			p.i += 4
			return true, true
		}
	case c == 'f':
		if strings.HasPrefix(p.s[p.i:], "false") {
			p.i += 5
			return false, true
		}
	case c == 'n':
		if strings.HasPrefix(p.s[p.i:], "null") {
			p.i += 4
			return nil, true
		}
	default:
		return p.number(depth)
	}
	return nil, false
}

// str parses a JSON string. The common no-escape case returns a substring.
func (p *logJSONParser) str() (string, bool) {
	if p.i >= len(p.s) || p.s[p.i] != '"' {
		return "", false
	}
	start := p.i + 1
	for j := start; j < len(p.s); j++ {
		switch c := p.s[j]; {
		case c == '"':
			p.i = j + 1
			return p.s[start:j], true
		case c == '\\':
			return p.strEscaped(start, j)
		case c < 0x20:
			return "", false
		}
	}
	return "", false
}

func (p *logJSONParser) strEscaped(start, esc int) (string, bool) {
	var b strings.Builder
	b.WriteString(p.s[start:esc])
	for j := esc; j < len(p.s); {
		c := p.s[j]
		if c == '"' {
			p.i = j + 1
			return b.String(), true
		}
		if c < 0x20 {
			return "", false
		}
		if c != '\\' {
			b.WriteByte(c)
			j++
			continue
		}
		j++
		if j >= len(p.s) {
			return "", false
		}
		switch p.s[j] {
		case '"', '\\', '/':
			b.WriteByte(p.s[j])
			j++
		case 'b':
			b.WriteByte('\b')
			j++
		case 'f':
			b.WriteByte('\f')
			j++
		case 'n':
			b.WriteByte('\n')
			j++
		case 'r':
			b.WriteByte('\r')
			j++
		case 't':
			b.WriteByte('\t')
			j++
		case 'u':
			r, n, ok := p.unicodeEscape(j)
			if !ok {
				return "", false
			}
			b.WriteRune(r)
			j = n
		default:
			return "", false
		}
	}
	return "", false
}

// unicodeEscape decodes \uXXXX at s[j]=='u', combining surrogate pairs the
// way encoding/json does (lone surrogates become U+FFFD).
func (p *logJSONParser) unicodeEscape(j int) (rune, int, bool) {
	hex4 := func(at int) (int, bool) {
		if at+4 > len(p.s) {
			return 0, false
		}
		v := 0
		for k := 0; k < 4; k++ {
			c := p.s[at+k]
			v <<= 4
			switch {
			case c >= '0' && c <= '9':
				v |= int(c - '0')
			case c >= 'a' && c <= 'f':
				v |= int(c-'a') + 10
			case c >= 'A' && c <= 'F':
				v |= int(c-'A') + 10
			default:
				return 0, false
			}
		}
		return v, true
	}
	v, ok := hex4(j + 1)
	if !ok {
		return 0, 0, false
	}
	j += 5
	if v >= 0xD800 && v < 0xDC00 { // high surrogate: look for the low half
		if j+1 < len(p.s) && p.s[j] == '\\' && p.s[j+1] == 'u' {
			if lo, ok := hex4(j + 2); ok && lo >= 0xDC00 && lo < 0xE000 {
				return rune(0x10000 + (v-0xD800)<<10 + (lo - 0xDC00)), j + 6, true
			}
		}
		return unicodeReplacement, j, true
	}
	if v >= 0xDC00 && v < 0xE000 {
		return unicodeReplacement, j, true
	}
	return rune(v), j, true
}

const unicodeReplacement = '�'

// number parses a JSON number with decodeJSONMap's typing: direct object
// values become int64 when integral (float64 otherwise); numbers nested
// inside arrays/objects stay json.Number, exactly as decodeJSONMap's
// top-level-only normalisation left them.
func (p *logJSONParser) number(depth int) (any, bool) {
	start := p.i
	if p.i < len(p.s) && p.s[p.i] == '-' {
		p.i++
	}
	if p.i >= len(p.s) || p.s[p.i] < '0' || p.s[p.i] > '9' {
		return nil, false
	}
	if p.s[p.i] == '0' {
		p.i++ // a leading zero stands alone ("01" is not JSON)
	} else {
		for p.i < len(p.s) && p.s[p.i] >= '0' && p.s[p.i] <= '9' {
			p.i++
		}
	}
	isFloat := false
	if p.i < len(p.s) && p.s[p.i] == '.' {
		isFloat = true
		p.i++
		frac := 0
		for p.i < len(p.s) && p.s[p.i] >= '0' && p.s[p.i] <= '9' {
			p.i++
			frac++
		}
		if frac == 0 {
			return nil, false
		}
	}
	if p.i < len(p.s) && (p.s[p.i] == 'e' || p.s[p.i] == 'E') {
		isFloat = true
		p.i++
		if p.i < len(p.s) && (p.s[p.i] == '+' || p.s[p.i] == '-') {
			p.i++
		}
		exp := 0
		for p.i < len(p.s) && p.s[p.i] >= '0' && p.s[p.i] <= '9' {
			p.i++
			exp++
		}
		if exp == 0 {
			return nil, false
		}
	}
	text := p.s[start:p.i]
	if depth > 1 {
		return json.Number(text), true
	}
	if !isFloat {
		if n, err := strconv.ParseInt(text, 10, 64); err == nil {
			return n, true
		}
	}
	f, _ := strconv.ParseFloat(text, 64)
	return f, true
}
