package cqlite

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

// ---------------------------------------------------------------------------
// Key-value namespaces with expiry
// ---------------------------------------------------------------------------

// KV is a key-value namespace stored in a table, with optional expiry.
type KV struct {
	db   *DB
	tbl  string
	ttl  time.Duration
	init bool
}

// KV returns the namespace ns (created on first use). A positive defaultTTL
// expires entries that long after they are written; expired entries are
// invisible immediately and removed by Sweep.
func (d *DB) KV(ns string, defaultTTL time.Duration) *KV {
	return &KV{db: d, tbl: "_cq_kv_" + strings.ToLower(ns), ttl: defaultTTL}
}

func (k *KV) ensure(ctx context.Context) error {
	if !identRe.MatchString(strings.TrimPrefix(k.tbl, "_cq_kv_")) {
		return fmt.Errorf("invalid namespace")
	}
	return k.db.ensureSys(ctx, k.tbl, fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (k TEXT PRIMARY KEY, v TEXT, expires INTEGER)`, quoteIdent(k.tbl)))
}

// Put stores value (any JSON-encodable value) under key. A ttl argument
// overrides the namespace default; zero or negative means no expiry.
func (k *KV) Put(ctx context.Context, key string, value any, ttl ...time.Duration) error {
	if err := k.ensure(ctx); err != nil {
		return err
	}
	text, err := jsonText(value)
	if err != nil {
		return err
	}
	d := k.ttl
	if len(ttl) > 0 {
		d = ttl[0]
	}
	var exp any
	if d > 0 {
		exp = nowTime().Add(d).UnixMicro()
	}
	_, err = k.db.Exec(ctx, fmt.Sprintf(`INSERT INTO %s(k, v, expires) VALUES (?, ?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v, expires = excluded.expires`, quoteIdent(k.tbl)), key, text, exp)
	return err
}

// Get decodes the value under key into dst; ok is false when it is missing or expired.
func (k *KV) Get(ctx context.Context, key string, dst any) (ok bool, err error) {
	if err := k.ensure(ctx); err != nil {
		return false, err
	}
	rows, err := k.db.queryMaps(ctx, fmt.Sprintf(`SELECT v FROM %s WHERE k = ? AND (expires IS NULL OR expires > ?)`, quoteIdent(k.tbl)), key, nowMicros())
	if err != nil || len(rows) == 0 {
		return false, err
	}
	return true, json.Unmarshal([]byte(fmt.Sprint(rows[0]["v"])), dst)
}

// Delete removes key.
func (k *KV) Delete(ctx context.Context, key string) error {
	if err := k.ensure(ctx); err != nil {
		return err
	}
	_, err := k.db.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE k = ?`, quoteIdent(k.tbl)), key)
	return err
}

// Sweep deletes expired entries and returns how many there were.
func (k *KV) Sweep(ctx context.Context) (int64, error) {
	if err := k.ensure(ctx); err != nil {
		return 0, err
	}
	res, err := k.db.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE expires IS NOT NULL AND expires <= ?`, quoteIdent(k.tbl)), nowMicros())
	return res.RowsAffected, err
}

// ---------------------------------------------------------------------------
// Optimistic concurrency
// ---------------------------------------------------------------------------

// VersionConflict is returned by UpdateVersioned when the row changed since
// the caller read it.
type VersionConflict struct {
	Expected, Actual int64
}

func (e *VersionConflict) Error() string {
	return fmt.Sprintf("version conflict: expected %d, row is at %d", e.Expected, e.Actual)
}

// UpdateVersioned updates the row identified by key (column -> value) only if
// its "version" column still equals expected, incrementing the version in the
// same statement. Read the row, change it, and retry on *VersionConflict:
//
//	err := db.UpdateVersioned(ctx, "products", map[string]any{"id": 7}, 7, map[string]any{"stock": 10})
func (d *DB) UpdateVersioned(ctx context.Context, table string, key map[string]any, expected int64, set map[string]any) error {
	if len(key) == 0 || len(set) == 0 {
		return errors.New("key and set must not be empty")
	}
	var sets, where []string
	var args, wargs []any
	for _, c := range sortedCols(set) {
		sets = append(sets, quoteIdent(c)+" = ?")
		args = append(args, set[c])
	}
	for _, c := range sortedCols(key) {
		where = append(where, quoteIdent(c)+" = ?")
		wargs = append(wargs, key[c])
	}
	q := fmt.Sprintf(`UPDATE %s SET %s, version = version + 1 WHERE %s AND version = ?`, quoteIdent(table), strings.Join(sets, ", "), strings.Join(where, " AND "))
	res, err := d.Exec(ctx, q, append(append(args, wargs...), expected)...)
	if err != nil {
		return err
	}
	if res.RowsAffected == 1 {
		return nil
	}
	v, ok, err := d.queryOne(ctx, fmt.Sprintf(`SELECT version FROM %s WHERE %s`, quoteIdent(table), strings.Join(where, " AND ")), wargs...)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("no such row in %s", table)
	}
	return &VersionConflict{Expected: expected, Actual: toInt64(v)}
}

// ---------------------------------------------------------------------------
// Import / export
// ---------------------------------------------------------------------------

// ExportCSV writes the result of a query as CSV with a header row.
func (d *DB) ExportCSV(ctx context.Context, w io.Writer, query string, args ...any) (int, error) {
	rows, err := d.Query(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	cw := csv.NewWriter(w)
	if err := cw.Write(rows.Columns); err != nil {
		return 0, err
	}
	n := 0
	for _, r := range expandRows(rows) {
		rec := make([]string, len(r))
		for i, v := range r {
			if v != nil {
				rec[i] = textOf(v)
			}
		}
		if err := cw.Write(rec); err != nil {
			return n, err
		}
		n++
	}
	cw.Flush()
	return n, cw.Error()
}

// ExportJSONL writes one JSON object per row.
func (d *DB) ExportJSONL(ctx context.Context, w io.Writer, query string, args ...any) (int, error) {
	rows, err := d.Query(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	enc := json.NewEncoder(w)
	n := 0
	for _, m := range rowsToMaps(rows) {
		if err := enc.Encode(m); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

// ImportCSV loads CSV (first row = column names, which must exist in table)
// into table in one transaction. Empty fields become NULL.
func (d *DB) ImportCSV(ctx context.Context, r io.Reader, table string) (int, error) {
	cr := csv.NewReader(r)
	header, err := cr.Read()
	if err != nil {
		return 0, err
	}
	var rows []map[string]any
	for {
		rec, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return 0, err
		}
		m := map[string]any{}
		for i, c := range header {
			if i < len(rec) && rec[i] != "" {
				m[c] = parseScalar(rec[i])
			} else {
				m[c] = nil
			}
		}
		rows = append(rows, m)
	}
	return d.importRows(ctx, table, header, rows)
}

// ImportJSONL loads one JSON object per line into table in one transaction.
func (d *DB) ImportJSONL(ctx context.Context, r io.Reader, table string) (int, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	var rows []map[string]any
	var header []string
	seen := map[string]bool{}
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		m := decodeJSONMap(line)
		if m == nil {
			return 0, fmt.Errorf("line %d is not a JSON object", len(rows)+1)
		}
		for c := range m {
			if !seen[c] {
				seen[c] = true
				header = append(header, c)
			}
		}
		rows = append(rows, m)
	}
	if err := sc.Err(); err != nil {
		return 0, err
	}
	return d.importRows(ctx, table, header, rows)
}

func parseScalar(s string) any {
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return i
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return f
	}
	return s
}

func (d *DB) importRows(ctx context.Context, table string, header []string, rows []map[string]any) (int, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		return 0, err
	}
	q := make([]string, len(header))
	ph := make([]string, len(header))
	for i, c := range header {
		q[i], ph[i] = quoteIdent(c), "?"
	}
	stmt := fmt.Sprintf("INSERT INTO %s(%s) VALUES (%s)", quoteIdent(table), strings.Join(q, ", "), strings.Join(ph, ", "))
	for i, m := range rows {
		args := make([]any, len(header))
		for j, c := range header {
			args[j] = m[c]
		}
		if _, err := tx.Exec(ctx, stmt, args...); err != nil {
			tx.Rollback()
			return 0, fmt.Errorf("row %d: %w", i+1, err)
		}
	}
	return len(rows), tx.Commit()
}

// ---------------------------------------------------------------------------
// Time series helper
// ---------------------------------------------------------------------------

func init() { RegisterFunction("time_bucket", fnTimeBucket) }

var bucketUnits = map[string]time.Duration{
	"second": time.Second, "minute": time.Minute, "hour": time.Hour, "day": 24 * time.Hour, "week": 7 * 24 * time.Hour,
}

// time_bucket('5 minutes', ts) rounds ts down to a multiple of the interval
// (aligned to the epoch; weeks align to Thursday 1970-01-01). ts may be unix
// seconds (an integer, result is an integer) or 'YYYY-MM-DD HH:MM:SS' text
// (result in the same format).
func fnTimeBucket(args []any) (any, error) {
	if len(args) != 2 {
		return nil, errors.New("time_bucket expects (interval, timestamp)")
	}
	if args[0] == nil || args[1] == nil {
		return nil, nil
	}
	f := strings.Fields(strings.ToLower(textOf(args[0])))
	if len(f) == 1 {
		f = []string{"1", f[0]}
	}
	n, err := strconv.Atoi(f[0])
	if err != nil || n <= 0 || len(f) != 2 {
		return nil, fmt.Errorf("invalid interval %q", textOf(args[0]))
	}
	unit, ok := bucketUnits[strings.TrimSuffix(f[1], "s")]
	if !ok {
		return nil, fmt.Errorf("unknown interval unit %q", f[1])
	}
	step := int64(time.Duration(n) * unit / time.Second)
	switch ts := args[1].(type) {
	case int64:
		return ts - mod(ts, step), nil
	case float64:
		s := int64(ts)
		return s - mod(s, step), nil
	default:
		layouts := []string{"2006-01-02 15:04:05", "2006-01-02T15:04:05Z", "2006-01-02"}
		txt := textOf(ts)
		for _, l := range layouts {
			if t, err := time.Parse(l, txt); err == nil {
				s := t.Unix()
				s -= mod(s, step)
				return time.Unix(s, 0).UTC().Format("2006-01-02 15:04:05"), nil
			}
		}
		return nil, fmt.Errorf("cannot parse timestamp %q", txt)
	}
}

func mod(a, m int64) int64 {
	r := a % m
	if r < 0 {
		r += m
	}
	return r
}
