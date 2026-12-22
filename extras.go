package cqlite

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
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
	// Statements built once instead of fmt.Sprintf per call.
	putSQL, getSQL, delSQL, sweepSQL string
}

// KV returns the namespace ns (created on first use). A positive defaultTTL
// expires entries that long after they are written; expired entries are
// invisible immediately and removed by Sweep.
func (d *DB) KV(ns string, defaultTTL time.Duration) *KV {
	tbl := "_cq_kv_" + strings.ToLower(ns)
	q := quoteIdent(tbl)
	return &KV{db: d, tbl: tbl, ttl: defaultTTL,
		putSQL:   fmt.Sprintf(`INSERT INTO %s(k, v, expires) VALUES (?, ?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v, expires = excluded.expires`, q),
		getSQL:   fmt.Sprintf(`SELECT v FROM %s WHERE k = ? AND (expires IS NULL OR expires > ?)`, q),
		delSQL:   fmt.Sprintf(`DELETE FROM %s WHERE k = ?`, q),
		sweepSQL: fmt.Sprintf(`DELETE FROM %s WHERE expires IS NOT NULL AND expires <= ?`, q),
	}
}

func (k *KV) ensure(ctx context.Context) error {
	if k.init || k.db.tableExists(k.tbl) {
		k.init = true
		return nil
	}
	if !identRe.MatchString(strings.TrimPrefix(k.tbl, "_cq_kv_")) {
		return fmt.Errorf("invalid namespace")
	}
	if err := k.db.ensureSys(ctx, k.tbl, fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (k TEXT PRIMARY KEY, v TEXT, expires INTEGER)`, quoteIdent(k.tbl))); err != nil {
		return err
	}
	k.init = true
	return nil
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
	_, err = k.db.Exec(ctx, k.putSQL, key, text, exp)
	return err
}

// Get decodes the value under key into dst; ok is false when it is missing or expired.
func (k *KV) Get(ctx context.Context, key string, dst any) (ok bool, err error) {
	if err := k.ensure(ctx); err != nil {
		return false, err
	}
	rows, err := k.db.Query(ctx, k.getSQL, key, nowMicros())
	if err != nil {
		return false, err
	}
	r, found := rows.Next()
	if !found {
		return false, nil
	}
	switch v := r[0].(type) {
	case string:
		return true, json.Unmarshal([]byte(v), dst)
	case []byte:
		return true, json.Unmarshal(v, dst)
	}
	return true, json.Unmarshal([]byte(strVal(r[0])), dst)
}

// Delete removes key.
func (k *KV) Delete(ctx context.Context, key string) error {
	if err := k.ensure(ctx); err != nil {
		return err
	}
	_, err := k.db.Exec(ctx, k.delSQL, key)
	return err
}

// Sweep deletes expired entries and returns how many there were.
func (k *KV) Sweep(ctx context.Context) (int64, error) {
	if err := k.ensure(ctx); err != nil {
		return 0, err
	}
	res, err := k.db.Exec(ctx, k.sweepSQL, nowMicros())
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
	// Written directly into a reusable buffer: encoding/csv plus a
	// []string record and a formatted string per field allocated several
	// objects per row for what is a byte stream. Quoting follows
	// encoding/csv's fieldNeedsQuotes exactly.
	bw := bufio.NewWriterSize(w, 32<<10)
	var line, field []byte
	writeRow := func(vals []any, cols []string) error {
		line = line[:0]
		n := len(cols)
		if vals != nil {
			n = len(vals)
		}
		for i := 0; i < n; i++ {
			if i > 0 {
				line = append(line, ',')
			}
			field = field[:0]
			if vals != nil {
				field = appendCSVValue(field, vals[i])
			} else {
				field = append(field, cols[i]...)
			}
			line = appendCSVField(line, field)
		}
		line = append(line, '\n')
		_, err := bw.Write(line)
		return err
	}
	if err := writeRow(nil, rows.Columns); err != nil {
		return 0, err
	}
	n := 0
	for {
		r, ok := rows.Next()
		if !ok {
			break
		}
		if err := writeRow(r, nil); err != nil {
			return n, err
		}
		n++
	}
	if err := bw.Flush(); err != nil {
		return n, err
	}
	return n, nil
}

// appendCSVValue formats one value as textOf did, into dst.
func appendCSVValue(dst []byte, v any) []byte {
	switch x := v.(type) {
	case nil:
		return dst
	case string:
		return append(dst, x...)
	case []byte:
		return append(dst, x...)
	case bool:
		if x {
			return append(dst, '1')
		}
		return append(dst, '0')
	case int:
		return strconv.AppendInt(dst, int64(x), 10)
	case int64:
		return strconv.AppendInt(dst, x, 10)
	case float64:
		return strconv.AppendFloat(dst, x, 'g', -1, 64)
	default:
		return append(dst, textOf(v)...)
	}
}

// appendCSVField appends field with encoding/csv quoting rules.
func appendCSVField(dst, field []byte) []byte {
	needs := false
	if len(field) == 0 {
		needs = false
	} else if string(field) == `\.` {
		needs = true
	} else if r, _ := utf8.DecodeRune(field); unicode.IsSpace(r) {
		// encoding/csv quotes a field whose first rune is any space.
		needs = true
	} else {
		for _, c := range field {
			if c == ',' || c == '"' || c == '\r' || c == '\n' {
				needs = true
				break
			}
		}
	}
	if !needs {
		return append(dst, field...)
	}
	dst = append(dst, '"')
	for _, c := range field {
		if c == '"' {
			dst = append(dst, '"')
		}
		dst = append(dst, c)
	}
	return append(dst, '"')
}

// ExportJSONL writes one JSON object per row.
func (d *DB) ExportJSONL(ctx context.Context, w io.Writer, query string, args ...any) (int, error) {
	rows, err := d.Query(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	// Keys in encoding/json's map order (sorted); duplicate column names
	// collapse last-wins, as they did through a map.
	order := make([]int, 0, len(rows.Columns))
	seen := make(map[string]bool, len(rows.Columns))
	for i := len(rows.Columns) - 1; i >= 0; i-- {
		if !seen[rows.Columns[i]] {
			seen[rows.Columns[i]] = true
			order = append(order, i)
		}
	}
	sort.Slice(order, func(a, b int) bool { return rows.Columns[order[a]] < rows.Columns[order[b]] })
	keys := make([][]byte, len(order))
	for i, col := range order {
		keys[i] = appendJSONString(nil, rows.Columns[col])
	}
	bw := bufio.NewWriterSize(w, 32<<10)
	var line []byte
	n := 0
	for {
		r, ok := rows.Next()
		if !ok {
			break
		}
		line = line[:0]
		line = append(line, '{')
		for i, col := range order {
			if i > 0 {
				line = append(line, ',')
			}
			line = append(line, keys[i]...)
			line = append(line, ':')
			var v any
			if col < len(r) {
				v = r[col]
			}
			line = appendJSONValue(line, v)
		}
		line = append(line, '}', '\n')
		if _, err := bw.Write(line); err != nil {
			return n, err
		}
		n++
	}
	if err := bw.Flush(); err != nil {
		return n, err
	}
	return n, nil
}

// ImportCSV loads CSV (first row = column names, which must exist in table)
// into table in one transaction. Empty fields become NULL.
func (d *DB) ImportCSV(ctx context.Context, r io.Reader, table string) (int, error) {
	cr := csv.NewReader(r)
	// Field strings are freshly allocated by encoding/csv even with
	// ReuseRecord (only the record slice is reused), so retained text
	// values stay valid; the header slice is copied before reuse.
	cr.ReuseRecord = true
	rec, err := cr.Read()
	if err != nil {
		return 0, err
	}
	header := append([]string(nil), rec...)
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		return 0, err
	}
	stmt := d.importStmt(table, header)
	args := make([]any, len(header))
	n := 0
	for {
		rec, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			tx.Rollback()
			return 0, err
		}
		for i := range header {
			if i < len(rec) && rec[i] != "" {
				args[i] = parseScalar(rec[i])
			} else {
				args[i] = nil
			}
		}
		if _, err := tx.Exec(ctx, stmt, args...); err != nil {
			tx.Rollback()
			return 0, fmt.Errorf("row %d: %w", n+1, err)
		}
		n++
	}
	if n == 0 {
		tx.Rollback()
		return 0, nil
	}
	return n, tx.Commit()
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
		m := decodeLogMap(line)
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

// parseScalar converts a CSV field to an integer, a float, or text.
// The syntax is classified first so ordinary text ("name123") does not pay
// for two failed strconv parses and their error allocations per field;
// anything the classifier does not recognise as plainly numeric keeps the
// original ParseInt-then-ParseFloat behaviour.
func parseScalar(s string) any {
	if isIntSyntax(s) {
		if i, err := strconv.ParseInt(s, 10, 64); err == nil {
			return i
		}
		// Overflow: the original fell through to ParseFloat.
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return f
		}
		return s
	}
	if isFloatSyntax(s) {
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return f
		}
		return s
	}
	if strings.Contains(s, "_") {
		if i, err := strconv.ParseInt(s, 10, 64); err == nil {
			return i
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return f
		}
	}
	return s
}

func isIntSyntax(s string) bool {
	if s == "" {
		return false
	}
	i := 0
	if s[0] == '+' || s[0] == '-' {
		i++
	}
	if i == len(s) {
		return false
	}
	for ; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isFloatSyntax(s string) bool {
	rest := s
	if rest != "" && (rest[0] == '+' || rest[0] == '-') {
		rest = rest[1:]
	}
	switch strings.ToLower(rest) {
	case "inf", "infinity", "nan":
		return true
	}
	if len(rest) > 2 && rest[0] == '0' && (rest[1] == 'x' || rest[1] == 'X') {
		// Hexadecimal float: 0x1.8p1 (the p exponent is required).
		body := rest[2:]
		p := strings.IndexAny(body, "pP")
		if p <= 0 {
			return false
		}
		mant, exp := body[:p], body[p+1:]
		if exp != "" && (exp[0] == '+' || exp[0] == '-') {
			exp = exp[1:]
		}
		if !isIntSyntax(exp) || strings.ContainsAny(exp, "+-") {
			return false
		}
		digits := 0
		for i := 0; i < len(mant); i++ {
			c := mant[i]
			if c == '.' {
				continue
			}
			if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F') {
				return false
			}
			digits++
		}
		return digits > 0 && strings.Count(mant, ".") <= 1
	}
	i, digits, dot := 0, 0, false
	for i < len(rest) && (rest[i] >= '0' && rest[i] <= '9' || rest[i] == '.') {
		if rest[i] == '.' {
			if dot {
				return false
			}
			dot = true
		} else {
			digits++
		}
		i++
	}
	if digits == 0 {
		return false
	}
	if i == len(rest) {
		return dot
	}
	if rest[i] != 'e' && rest[i] != 'E' {
		return false
	}
	exp := rest[i+1:]
	if exp != "" && (exp[0] == '+' || exp[0] == '-') {
		exp = exp[1:]
	}
	return exp != "" && isIntSyntax(exp) && !strings.ContainsAny(exp, "+-")
}

// importStmt builds the INSERT for an import. When the header is exactly
// the table's columns in order (the common bulk-load shape), the bare
// VALUES form is used so each row takes the positioned fast insert and
// the pending-row WAL path instead of a full parse per row; it inserts
// the same values into the same columns. Anything else keeps the
// explicit column list.
func (d *DB) importStmt(table string, header []string) string {
	if isBareIdentifier(table) {
		if t, err := d.userTable(table); err == nil && len(t.Columns) == len(header) {
			full := true
			for i, col := range t.Columns {
				if col.Generated != "" || !strings.EqualFold(col.Name, header[i]) {
					full = false
					break
				}
			}
			if full {
				var b strings.Builder
				b.WriteString("INSERT INTO ")
				b.WriteString(table)
				b.WriteString(" VALUES (")
				for i := range header {
					if i > 0 {
						b.WriteString(", ")
					}
					b.WriteByte('?')
				}
				b.WriteByte(')')
				return b.String()
			}
		}
	}
	var b strings.Builder
	b.WriteString("INSERT INTO ")
	b.WriteString(quoteIdent(table))
	b.WriteByte('(')
	for i, c := range header {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(quoteIdent(c))
	}
	b.WriteString(") VALUES (")
	for i := range header {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteByte('?')
	}
	b.WriteByte(')')
	return b.String()
}

func (d *DB) importRows(ctx context.Context, table string, header []string, rows []map[string]any) (int, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		return 0, err
	}
	stmt := d.importStmt(table, header)
	args := make([]any, len(header))
	for i, m := range rows {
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
	step, err := parseBucketInterval(textOf(args[0]))
	if err != nil {
		return nil, err
	}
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

// parseBucketInterval parses "5 minutes" / "hour" without allocating,
// with the same acceptance and error messages as the Fields/ToLower parse
// it replaces (ASCII case-insensitive; anything else falls back to it).
func parseBucketInterval(s string) (int64, error) {
	orig := s
	s = strings.TrimSpace(s)
	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	n := 1
	rest := s
	if i > 0 && i < len(s) && (s[i] == ' ' || s[i] == '\t' || s[i] == '\r' || s[i] == '\n') {
		v, err := strconv.Atoi(s[:i])
		if err != nil {
			return 0, fmt.Errorf("invalid interval %q", orig)
		}
		n = v
		rest = strings.TrimSpace(s[i:])
	}
	if n <= 0 || rest == "" || strings.ContainsAny(rest, " \t\r\n") {
		// A signed or multi-word interval: let the original parse decide.
		return parseBucketIntervalSlow(orig)
	}
	unit, ok := bucketUnitFold(rest)
	if !ok {
		// Distinguish "unknown unit" from a malformed interval exactly as
		// the original did: it reports the unit word it found.
		return parseBucketIntervalSlow(orig)
	}
	return int64(time.Duration(n) * unit / time.Second), nil
}

func bucketUnitFold(s string) (time.Duration, bool) {
	if len(s) > 1 && (s[len(s)-1] == 's' || s[len(s)-1] == 'S') {
		s = s[:len(s)-1]
	}
	for name, unit := range bucketUnits {
		if strings.EqualFold(s, name) {
			return unit, true
		}
	}
	return 0, false
}

func parseBucketIntervalSlow(s string) (int64, error) {
	f := strings.Fields(strings.ToLower(s))
	if len(f) == 1 {
		f = []string{"1", f[0]}
	}
	if len(f) != 2 {
		return 0, fmt.Errorf("invalid interval %q", s)
	}
	n, err := strconv.Atoi(f[0])
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("invalid interval %q", s)
	}
	unit, ok := bucketUnits[strings.TrimSuffix(f[1], "s")]
	if !ok {
		return 0, fmt.Errorf("unknown interval unit %q", f[1])
	}
	return int64(time.Duration(n) * unit / time.Second), nil
}

func mod(a, m int64) int64 {
	r := a % m
	if r < 0 {
		r += m
	}
	return r
}
