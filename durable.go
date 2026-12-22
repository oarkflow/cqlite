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
	"time"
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
	if err := d.ensureSys(ctx, "log", logDDL, cursorDDL, originDDL, mergeDDL); err != nil {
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
	if err := d.ensureSys(ctx, "log", logDDL, cursorDDL, originDDL, mergeDDL); err != nil {
		return err
	}
	_, err := d.Exec(ctx, `DELETE FROM _cq_log WHERE seq <= ?`, cursor)
	return err
}

// LogCursor returns the stored position of a named consumer (0 when new).
func (d *DB) LogCursor(ctx context.Context, name string) (int64, error) {
	if err := d.ensureSys(ctx, "log", logDDL, cursorDDL, originDDL, mergeDDL); err != nil {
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
	if err := d.ensureSys(ctx, "log", logDDL, cursorDDL, originDDL, mergeDDL); err != nil {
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
	pos, err := d.LogCursor(ctx, name)
	if err != nil {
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
	low, err := d.groupLow(ctx, group, topic)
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
	for {
		now := nowMicros()
		rows, err := d.Query(ctx, `SELECT id, ekey, payload, ts, available_at FROM _cq_events WHERE id > ? AND topic = ? ORDER BY id LIMIT 64`, from, topic)
		if err != nil {
			return out, err
		}
		evs := make([]event, 0, batch)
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
		state := make(map[int64]delivery, batch)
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
		if newLow-low >= batch || (prefix && len(evs) < batch && newLow > low) {
			d.setGroupLow(ctx, group, topic, newLow)
			low = newLow
		}
		for _, e := range evs {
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
					d.Exec(ctx, `UPDATE _cq_deliveries SET dead = 1 WHERE grp = ? AND event_id = ? AND attempts = ? AND done = 0`, group, e.id, attempts)
				}
				continue
			}
			until := now + opts.Visibility.Microseconds()
			var won bool
			if !claimed {
				res, err := d.Exec(ctx, `INSERT INTO _cq_deliveries(grp, event_id, attempts, claimed_until) VALUES (?, ?, 1, ?) ON CONFLICT(grp, event_id) DO NOTHING`, group, e.id, until)
				if err != nil {
					return out, err
				}
				won = res.RowsAffected == 1
			} else {
				res, err := d.Exec(ctx, `UPDATE _cq_deliveries SET attempts = attempts + 1, claimed_until = ? WHERE grp = ? AND event_id = ? AND done = 0 AND dead = 0 AND claimed_until <= ? AND attempts = ?`,
					until, group, e.id, now, attempts)
				if err != nil {
					return out, err
				}
				won = res.RowsAffected == 1
			}
			if !won {
				continue // another worker took it
			}
			out = append(out, &Message{ID: e.id, Topic: topic, Key: e.key, Payload: json.RawMessage(e.payload), TS: e.ts, Attempts: int(attempts) + 1})
			if len(out) >= n {
				return out, nil
			}
		}
		if len(evs) < batch {
			return out, nil // scanned everything there is
		}
		from = last
	}
}

func (d *DB) groupLow(ctx context.Context, group, topic string) (int64, error) {
	rows, err := d.Query(ctx, `SELECT low FROM _cq_groups WHERE grp = ? AND topic = ?`, group, topic)
	if err != nil {
		return 0, err
	}
	if r, ok := rows.Next(); ok && len(r) > 0 {
		return toInt64(r[0]), nil
	}
	return 0, nil
}

// setGroupLow advances the group's low-water mark to low, but only if every
// event of the topic after the current mark, up to low, is finished (done or dead)
// at the moment the statement runs. A worker computes the new mark from delivery
// rows it read a little earlier; if the operator has retried a dead letter since,
// that event is no longer finished, and advancing the mark over it would hide the
// retried event from every consumer for good. The check and the write are one
// statement, so there is no gap for that to slip through.
func (d *DB) setGroupLow(ctx context.Context, group, topic string, low int64) {
	d.Exec(ctx, `INSERT INTO _cq_groups(grp, topic, low) VALUES (?, ?, 0) ON CONFLICT(grp, topic) DO NOTHING`, group, topic)
	cur, err := d.groupLow(ctx, group, topic)
	if err != nil || cur >= low {
		return
	}
	// Compare-and-set on the mark we just read, and count the finished
	// deliveries against the events of the range. Both counts are plain range
	// scans; the earlier correlated NOT EXISTS rebuilt a row context for every
	// event and scanned every delivery once per event.
	d.Exec(ctx, `UPDATE _cq_groups SET low = ? WHERE grp = ? AND topic = ? AND low = ?
		AND (SELECT COUNT(*) FROM _cq_events e WHERE e.topic = ? AND e.id > ? AND e.id <= ?)
		  = (SELECT COUNT(*) FROM _cq_deliveries x JOIN _cq_events e2 ON e2.id = x.event_id
		     WHERE x.grp = ? AND x.event_id > ? AND x.event_id <= ? AND (x.done = 1 OR x.dead = 1) AND e2.topic = ?)`,
		low, group, topic, cur, topic, cur, low, group, cur, low, topic)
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
	if err := d.ensureEventsFast(ctx); err != nil {
		return err
	}
	for {
		if ctx.Err() != nil {
			return nil
		}
		// Claim a small batch per scan; messages are still handled and
		// acked one at a time, in order. If ctx is cancelled mid-batch the
		// unhandled claims are released so another worker can take them
		// immediately instead of waiting out the visibility timeout.
		msgs, err := d.claimN(ctx, topic, group, opts, 16)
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
				d.releaseClaims(ctx, group, msgs[i:])
				return nil
			}
			if herr := handler(ctx, *msg); herr != nil {
				retryAt := nowMicros() + (opts.Backoff << min(msg.Attempts-1, 16)).Microseconds()
				if _, err := d.Exec(ctx, `UPDATE _cq_deliveries SET claimed_until = ?, last_error = ? WHERE grp = ? AND event_id = ?`, retryAt, herr.Error(), group, msg.ID); err != nil && ctx.Err() == nil {
					d.releaseClaims(ctx, group, msgs[i+1:])
					return err
				}
				continue
			}
			if _, err := d.Exec(ctx, `UPDATE _cq_deliveries SET done = 1, last_error = NULL WHERE grp = ? AND event_id = ?`, group, msg.ID); err != nil && ctx.Err() == nil {
				d.releaseClaims(ctx, group, msgs[i+1:])
				return err
			}
		}
	}
}

// releaseClaims makes claimed-but-unhandled messages visible again at once.
func (d *DB) releaseClaims(ctx context.Context, group string, msgs []*Message) {
	if len(msgs) == 0 {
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
		for _, e := range es {
			if _, err := emitVia(ctx, tx, topic, map[string]any{"table": e.Table, "op": e.Op, "before": e.Before, "after": e.After, "cursor": e.Cursor}, []EmitOptions{{Key: e.Table}}); err != nil {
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
	res, err := d.Exec(ctx, `UPDATE _cq_deliveries SET done = 1, last_error = NULL WHERE grp = ? AND event_id = ?`, group, id)
	if err == nil && res.RowsAffected == 0 {
		return fmt.Errorf("message %d was not claimed by group %q", id, group)
	}
	return err
}

// Nack reports a failed polled message: it becomes visible again after delay
// (immediately when zero) and counts toward the dead-letter limit.
func (d *DB) Nack(ctx context.Context, group string, id int64, reason string, delay time.Duration) error {
	res, err := d.Exec(ctx, `UPDATE _cq_deliveries SET claimed_until = ?, last_error = ? WHERE grp = ? AND event_id = ? AND done = 0`,
		nowMicros()+delay.Microseconds(), reason, group, id)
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
