package cqlite

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
	"unsafe"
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
//
// Fields are scanned in place over a reusable record buffer instead of
// through encoding/csv, which allocated a fresh string per field even
// with ReuseRecord (4 strings/row for the benchmark shape, of which the
// numeric ones were immediately parsed and discarded).
//
// When the header is exactly the table's columns in order and the table
// takes the bulk positioned insert (see csvBulkOK), rows are accumulated
// in chunks into a flat []any whose values are arena-boxed (see
// boxInt64At): numeric fields parse straight into int64/float64 slabs,
// text fields copy once into a byte slab with their headers in a string
// slab, so filling a chunk allocates a handful of slabs however many
// rows it holds instead of a boxed scalar per field. Each chunk is
// stored with Tx.BulkInsertOwned, transferring ownership of the arena
// values (they are never reused or mutated afterwards, and the scanner
// buffer they were copied from may be overwritten freely), which stores
// text without a second copy or re-boxing. Per-row Exec cost ~4.7
// allocs/row for the benchmark shape (argument boxes, the string clone
// in coerce, statement machinery); the bulk path is a few hundred
// allocs for 10k rows end to end.
//
// Anything the bulk path cannot prove equivalent (a header that is a
// subset, reordering or duplicates - defaults must apply to missing
// columns - a view or virtual table, triggers, checks, generated
// columns, unique constraints beyond the integer primary key, foreign
// keys under enforcement, policy enforcement or an authorizer, which
// see statement shape) keeps the per-row insert loop below, with the
// same results and errors. On a bulk chunk error the chunk is replayed
// row by row inside the doomed transaction to report the exact failing
// row, as the per-row loop would have.
//
// Quoting, embedded commas/newlines, \r\n handling, blank lines and
// parse errors follow encoding/csv with its default options (error
// columns count bytes, where encoding/csv counts runes).
func (d *DB) ImportCSV(ctx context.Context, r io.Reader, table string) (int, error) {
	sc := newCSVScanner(r)
	rec, err := sc.next()
	if err != nil {
		return 0, err
	}
	header := make([]string, len(rec))
	for i, f := range rec {
		header[i] = string(f)
	}
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		return 0, err
	}
	if d.csvBulkOK(ctx, tx, table, header) {
		return d.importCSVBulk(ctx, tx, sc, table, header)
	}
	alias := false
	if _, err := d.userTable(table); err == nil {
		d.mu.RLock()
		_, isVT := hasVirtualTables(&d.state, table)
		d.mu.RUnlock()
		alias = !isVT
	}
	stmt := d.importStmt(table, header)
	args := make([]any, len(header))
	n := 0
	for {
		rec, err := sc.next()
		if err == io.EOF {
			break
		}
		if err != nil {
			tx.Rollback()
			return 0, err
		}
		for i := range header {
			if i < len(rec) && len(rec[i]) > 0 {
				args[i] = parseScalarBytes(rec[i], alias)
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

// csvBulkOK reports whether ImportCSV may take the bulk path: the
// header is the table's columns in order (so positional values need
// no defaulting or reordering) and the table is one the bulk slab
// insert stores with exactly per-row insert semantics. The table
// gates mirror bulkEligible; they are checked here as well so an
// ineligible table keeps the per-row loop instead of the bulk
// fallback's per-chunk state clone.
func (d *DB) csvBulkOK(ctx context.Context, tx *Tx, table string, header []string) bool {
	if tx.readOnly || d.opts.Authorizer != nil || (d.enforcing() && !isTrusted(ctx)) {
		return false
	}
	t, err := d.userTable(table)
	if err != nil || len(t.Columns) != len(header) || len(t.Checks) != 0 {
		return false
	}
	for i, col := range t.Columns {
		if col.Generated != "" || !strings.EqualFold(col.Name, header[i]) {
			return false
		}
	}
	fkOn := tx.writes.Pragmas.ForeignKeys
	if fkOn && len(t.ForeignKeys) != 0 {
		return false
	}
	ipk := integerPrimaryKeyColumn(t)
	for _, col := range t.Columns {
		if col.Check != "" {
			return false
		}
		if fkOn && col.References != nil {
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
	d.mu.RLock()
	defer d.mu.RUnlock()
	if _, isVT := hasVirtualTables(&d.state, table); isVT {
		return false
	}
	for _, trg := range d.state.Catalog.Triggers {
		if strings.EqualFold(trg.Table, t.Name) {
			return false
		}
	}
	return true
}

const csvBulkChunkRows = 4096

// importCSVBulk is the bulk ImportCSV path; see ImportCSV. tx is
// committed or rolled back by this function.
func (d *DB) importCSVBulk(ctx context.Context, tx *Tx, sc *csvScanner, table string, header []string) (int, error) {
	width := len(header)
	n := 0
	for {
		arena := newValueArena(csvBulkChunkRows * width)
		flat := make([]any, 0, csvBulkChunkRows*width)
		chunkStart := n
		var scanErr error
		for len(flat) < csvBulkChunkRows*width {
			rec, err := sc.next()
			if err == io.EOF {
				break
			}
			if err != nil {
				scanErr = err
				break
			}
			for i := 0; i < width; i++ {
				if i < len(rec) && len(rec[i]) > 0 {
					flat = append(flat, arena.field(rec[i]))
				} else {
					flat = append(flat, nil)
				}
			}
			n++
		}
		if scanErr != nil {
			tx.Rollback()
			return 0, scanErr
		}
		if len(flat) == 0 {
			break
		}
		if _, err := tx.BulkInsertOwned(ctx, table, flat, width); err != nil {
			if ctx.Err() != nil {
				tx.Rollback()
				return 0, err
			}
			// The bulk insert stored none of the chunk. Replay it
			// row by row to surface the exact failing row and error
			// the per-row loop would have reported; the transaction
			// is rolled back either way.
			stmt := d.importStmt(table, header)
			for r := 0; r < len(flat)/width; r++ {
				if _, rerr := tx.Exec(ctx, stmt, flat[r*width:(r+1)*width]...); rerr != nil {
					tx.Rollback()
					return 0, fmt.Errorf("row %d: %w", chunkStart+r+1, rerr)
				}
			}
			tx.Rollback()
			return 0, fmt.Errorf("row %d: %w", chunkStart+1, err)
		}
		if len(flat) < csvBulkChunkRows*width {
			break
		}
	}
	if n == 0 {
		tx.Rollback()
		return 0, nil
	}
	return n, tx.Commit()
}

// valueArena holds a batch's values in slabs: int64 and
// float64 values in typed slabs, text bytes in one byte slab with
// the string headers in a string slab. Interface values handed out
// point into the slabs (see boxInt64At), so a chunk of any size
// costs a few slab allocations instead of a heap box per field.
// Ownership of the whole arena transfers to the stored rows via
// BulkInsertOwned: slabs are never reused for another chunk, and
// retained strings stay valid however the scanner buffer is reused
// afterwards because their bytes were copied into the byte slab.
type valueArena struct {
	ints   []int64
	floats []float64
	strs   []string
	blobs  [][]byte
	buf    []byte
}

func newValueArena(values int) *valueArena {
	// Slab capacities are sized for a typical mix (mostly numeric
	// columns, one text column in four) rather than the worst case:
	// the slabs are retained by the stored rows, so over-capacity
	// is retained waste. A batch that exceeds a slab grows it by
	// append (a few extra allocations, old slab retained by the
	// boxes already handed out).
	return &valueArena{
		ints: make([]int64, 0, values*3/4),
		strs: make([]string, 0, values/4),
		buf:  make([]byte, 0, values*2),
	}
}

// field parses one CSV field with exactly parseScalarBytes'
// classification (integer, then float, then text), returning an
// arena-boxed value instead of a fresh heap box.
func (a *valueArena) field(b []byte) any {
	if isIntSyntaxBytes(b) {
		if i, ok := parseInt64Bytes(b); ok {
			return a.int64(i)
		}
		if f, err := strconv.ParseFloat(unsafeString(b), 64); err == nil {
			return a.float64(f)
		}
		return a.text(b)
	}
	if isFloatSyntaxBytes(b) {
		if f, err := strconv.ParseFloat(unsafeString(b), 64); err == nil {
			return a.float64(f)
		}
		return a.text(b)
	}
	for _, c := range b {
		if c == '_' {
			if i, err := strconv.ParseInt(unsafeString(b), 10, 64); err == nil {
				return a.int64(i)
			}
			if f, err := strconv.ParseFloat(unsafeString(b), 64); err == nil {
				return a.float64(f)
			}
			break
		}
	}
	return a.text(b)
}

func (a *valueArena) int64(v int64) any {
	a.ints = append(a.ints, v)
	return boxInt64At(a.ints, len(a.ints)-1)
}

func (a *valueArena) float64(v float64) any {
	a.floats = append(a.floats, v)
	return boxFloat64At(a.floats, len(a.floats)-1)
}

func (a *valueArena) blob(b []byte) any {
	if a.buf == nil {
		a.buf = make([]byte, 0, 64) // an empty blob must stay non-nil (it is not NULL)
	}
	start := len(a.buf)
	a.buf = append(a.buf, b...)
	a.blobs = append(a.blobs, a.buf[start:start+len(b):start+len(b)])
	return boxBytesAt(a.blobs, len(a.blobs)-1)
}

func (a *valueArena) text(b []byte) any {
	start := len(a.buf)
	a.buf = append(a.buf, b...)
	a.strs = append(a.strs, unsafeString(a.buf[start:]))
	return boxStringAt(a.strs, len(a.strs)-1)
}

// The box*At helpers build an interface (ifaceWords, defined with
// the float arena in sql_stream_select.go) whose data word points at a
// slab element instead of a fresh heap copy of the value: for the
// indirect interface types int64, float64 and string the data word
// is a pointer to the value, and the GC keeps the slab alive (and
// scans the string header in it, keeping the byte slab alive) for
// as long as the interface is reachable. The slab element must
// never be mutated or reused while the interface may be retained;
// every caller transfers ownership of the slab with the values.
// This is the same ownership pattern as the position arena, one
// level down: values are immutable once stored.
func boxInt64At(slab []int64, i int) any {
	var v any = int64(0)
	(*ifaceWords)(unsafe.Pointer(&v)).data = unsafe.Pointer(&slab[i])
	return v
}

func boxFloat64At(slab []float64, i int) any {
	var v any = float64(0)
	(*ifaceWords)(unsafe.Pointer(&v)).data = unsafe.Pointer(&slab[i])
	return v
}

func boxBytesAt(slab [][]byte, i int) any {
	var v any = []byte(nil)
	(*ifaceWords)(unsafe.Pointer(&v)).data = unsafe.Pointer(&slab[i])
	return v
}

func boxStringAt(slab []string, i int) any {
	var v any = ""
	(*ifaceWords)(unsafe.Pointer(&v)).data = unsafe.Pointer(&slab[i])
	return v
}

// csvScanner splits CSV records into fields that alias a reusable
// record buffer, valid only until the next call to next. It mirrors
// encoding/csv's default reader: comma separator, double-quote quoting
// with "" escapes, \r\n normalised to \n (including inside quoted
// fields), blank lines skipped, a trailing \r at EOF dropped, invalid
// UTF-8 passed through byte for byte, and every record must have the
// first record's field count.
type csvScanner struct {
	r       io.Reader
	chunk   []byte
	pos     int
	end     int
	eof     bool
	readErr error
	rec     []byte
	starts  []int
	ends    []int
	fields  [][]byte
	line    int // physical line of the next byte, 1-based
	col     int // bytes consumed on the current line
	nfields int // field count of the first record; -1 until then
}

func newCSVScanner(r io.Reader) *csvScanner {
	return &csvScanner{r: r, chunk: make([]byte, 32<<10), line: 1, nfields: -1}
}

// fill makes at least one byte available, or reports EOF/read error.
func (s *csvScanner) fill() bool {
	for s.pos >= s.end {
		if s.eof {
			return false
		}
		n, err := s.r.Read(s.chunk)
		s.pos, s.end = 0, n
		if err != nil {
			s.eof = true
			if err != io.EOF {
				s.readErr = err
			}
		}
		if n == 0 && err == nil {
			continue // a Reader may return (0, nil); encoding/csv retries too
		}
	}
	return true
}

func (s *csvScanner) peek() (byte, bool) {
	if !s.fill() {
		return 0, false
	}
	return s.chunk[s.pos], true
}

// take consumes one byte; the caller has peeked it.
func (s *csvScanner) take() byte {
	c := s.chunk[s.pos]
	s.pos++
	if c == '\n' {
		s.line++
		s.col = 0
	} else {
		s.col++
	}
	return c
}

// span copies bytes into the record buffer until a stop byte, EOF or
// the chunk boundary, returning the stop byte (0 at EOF/chunk end).
// Newlines inside a quoted field are copied and counted.
func (s *csvScanner) span(stops string) byte {
	for s.fill() {
		start := s.pos
		for s.pos < s.end {
			c := s.chunk[s.pos]
			if strings.IndexByte(stops, c) >= 0 {
				s.copySpan(s.chunk[start:s.pos])
				return c
			}
			s.pos++
		}
		s.copySpan(s.chunk[start:s.pos])
	}
	return 0
}

// copySpan appends seg to the record buffer, counting physical lines
// (only quoted spans can contain newlines).
func (s *csvScanner) copySpan(seg []byte) {
	s.rec = append(s.rec, seg...)
	for _, c := range seg {
		if c == '\n' {
			s.line++
			s.col = 0
		} else {
			s.col++
		}
	}
}

func (s *csvScanner) parseErr(startLine int, err error) error {
	return &csv.ParseError{StartLine: startLine, Line: s.line, Column: s.col + 1, Err: err}
}

// next returns the next record's fields, io.EOF at end of input, or a
// *csv.ParseError / read error matching encoding/csv.
func (s *csvScanner) next() ([][]byte, error) {
	// Skip blank lines (empty, or a lone \r\n / trailing \r at EOF).
	for {
		c, ok := s.peek()
		if !ok {
			if s.readErr != nil {
				return nil, s.readErr
			}
			return nil, io.EOF
		}
		if c == '\n' {
			s.take()
			continue
		}
		if c == '\r' {
			// Look past the \r: blank only if \n or EOF follows.
			s.take()
			c2, ok2 := s.peek()
			if !ok2 {
				if s.readErr != nil {
					return nil, s.readErr
				}
				return nil, io.EOF
			}
			if c2 == '\n' {
				s.take()
				continue
			}
			// A lone \r starts an unquoted field; put it in the record
			// by seeding the buffer and falling into the field loop
			// with the first field already holding it.
			return s.record(true)
		}
		break
	}
	return s.record(false)
}

// record parses one record. seedCR means a leading lone \r (already
// consumed, not part of a blank line) belongs to the first field.
func (s *csvScanner) record(seedCR bool) ([][]byte, error) {
	startLine := s.line
	s.rec = s.rec[:0]
	s.starts = s.starts[:0]
	s.ends = s.ends[:0]
	if seedCR {
		s.rec = append(s.rec, '\r')
	}
	for {
		start := len(s.rec)
		if seedCR && len(s.starts) == 0 {
			start = 0 // the seeded \r belongs to the first field
		}
		s.starts = append(s.starts, start)
		done, err := s.field(startLine, seedCR && len(s.starts) == 1)
		if err != nil {
			return nil, err
		}
		s.ends = append(s.ends, len(s.rec))
		if done {
			break
		}
	}
	if s.nfields < 0 {
		s.nfields = len(s.starts)
	} else if len(s.starts) != s.nfields {
		return nil, &csv.ParseError{StartLine: startLine, Line: startLine, Column: 1, Err: csv.ErrFieldCount}
	}
	s.fields = s.fields[:0]
	for i := range s.starts {
		s.fields = append(s.fields, s.rec[s.starts[i]:s.ends[i]])
	}
	return s.fields, nil
}

// field parses one field into the record buffer, consuming its
// terminator. done reports the record ended (newline or EOF) rather
// than a comma. seeded means the buffer already holds a leading \r, so
// the field is unquoted whatever follows.
func (s *csvScanner) field(startLine int, seeded bool) (bool, error) {
	if !seeded {
		if c, ok := s.peek(); ok && c == '"' {
			return s.quotedField(startLine)
		}
	}
	for {
		switch s.span(",\n\"\r") {
		case 0: // EOF
			if s.readErr != nil {
				return false, s.readErr
			}
			return true, nil
		case ',':
			s.take()
			return false, nil
		case '\n':
			s.take()
			return true, nil
		case '"':
			return false, s.parseErr(startLine, csv.ErrBareQuote)
		case '\r':
			s.take()
			c, ok := s.peek()
			if !ok {
				if s.readErr != nil {
					return false, s.readErr
				}
				return true, nil // trailing \r at EOF is dropped
			}
			if c == '\n' {
				s.take()
				return true, nil
			}
			s.rec = append(s.rec, '\r')
		}
	}
}

func (s *csvScanner) quotedField(startLine int) (bool, error) {
	s.take() // opening quote
	for {
		switch s.span("\"\r") {
		case 0: // EOF inside quotes
			if s.readErr != nil {
				return false, s.readErr
			}
			return false, s.parseErr(startLine, csv.ErrQuote)
		case '"':
			s.take()
			c, ok := s.peek()
			if ok && c == '"' { // "" escape
				s.take()
				s.rec = append(s.rec, '"')
				continue
			}
			// Closing quote: only comma, newline, \r\n, trailing \r
			// at EOF, or EOF may follow.
			switch {
			case !ok:
				if s.readErr != nil {
					return false, s.readErr
				}
				return true, nil
			case c == ',':
				s.take()
				return false, nil
			case c == '\n':
				s.take()
				return true, nil
			case c == '\r':
				s.take()
				c2, ok2 := s.peek()
				if !ok2 {
					if s.readErr != nil {
						return false, s.readErr
					}
					return true, nil
				}
				if c2 == '\n' {
					s.take()
					return true, nil
				}
				return false, s.parseErr(startLine, csv.ErrQuote)
			default:
				return false, s.parseErr(startLine, csv.ErrQuote)
			}
		case '\r':
			s.take()
			if c, ok := s.peek(); ok && c == '\n' {
				s.take() // \r\n inside quotes normalises to \n
				s.rec = append(s.rec, '\n')
			} else {
				s.rec = append(s.rec, '\r')
			}
		}
	}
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

// parseScalarBytes is parseScalar over a CSV field buffer. alias lets
// a text result alias b (the caller guarantees the insert path clones
// string binds before retaining them, and b is not reused until Exec
// returns); otherwise text is copied.
func parseScalarBytes(b []byte, alias bool) any {
	if isIntSyntaxBytes(b) {
		if i, ok := parseInt64Bytes(b); ok {
			return i
		}
		// Overflow: the original fell through to ParseFloat.
		if f, err := strconv.ParseFloat(unsafeString(b), 64); err == nil {
			return f
		}
		return scalarText(b, alias)
	}
	if isFloatSyntaxBytes(b) {
		if f, err := strconv.ParseFloat(unsafeString(b), 64); err == nil {
			return f
		}
		return scalarText(b, alias)
	}
	for _, c := range b {
		if c == '_' {
			if i, err := strconv.ParseInt(unsafeString(b), 10, 64); err == nil {
				return i
			}
			if f, err := strconv.ParseFloat(unsafeString(b), 64); err == nil {
				return f
			}
			break
		}
	}
	return scalarText(b, alias)
}

func scalarText(b []byte, alias bool) any {
	if alias {
		return unsafeString(b)
	}
	return string(b)
}

// unsafeString views b as a string without copying. The result must
// not be retained past b's next mutation unless the retainer clones
// it first (the insert path's coerce does).
func unsafeString(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(unsafe.SliceData(b), len(b))
}

func isIntSyntaxBytes(b []byte) bool {
	if len(b) == 0 {
		return false
	}
	i := 0
	if b[0] == '+' || b[0] == '-' {
		i++
	}
	if i == len(b) {
		return false
	}
	for ; i < len(b); i++ {
		if b[i] < '0' || b[i] > '9' {
			return false
		}
	}
	return true
}

// parseInt64Bytes parses isIntSyntaxBytes input; ok is false on
// overflow (the caller then tries float, as parseScalar did).
func parseInt64Bytes(b []byte) (int64, bool) {
	i := 0
	neg := false
	if b[0] == '+' || b[0] == '-' {
		neg = b[0] == '-'
		i++
	}
	limit := uint64(math.MaxInt64)
	if neg {
		limit++
	}
	var n uint64
	for ; i < len(b); i++ {
		d := uint64(b[i] - '0')
		if n > (limit-d)/10 {
			return 0, false
		}
		n = n*10 + d
	}
	if neg {
		if n == uint64(math.MaxInt64)+1 {
			return math.MinInt64, true
		}
		return -int64(n), true
	}
	return int64(n), true
}

// isFloatSyntaxBytes is isFloatSyntax over bytes; keep the two in step.
func isFloatSyntaxBytes(b []byte) bool {
	rest := b
	if len(rest) > 0 && (rest[0] == '+' || rest[0] == '-') {
		rest = rest[1:]
	}
	if equalFoldASCII(rest, "inf") || equalFoldASCII(rest, "infinity") || equalFoldASCII(rest, "nan") {
		return true
	}
	if len(rest) > 2 && rest[0] == '0' && (rest[1] == 'x' || rest[1] == 'X') {
		body := rest[2:]
		p := -1
		for i, c := range body {
			if c == 'p' || c == 'P' {
				p = i
				break
			}
		}
		if p <= 0 {
			return false
		}
		mant, exp := body[:p], body[p+1:]
		if len(exp) > 0 && (exp[0] == '+' || exp[0] == '-') {
			exp = exp[1:]
		}
		if !isIntSyntaxBytes(exp) {
			return false
		}
		digits, dots := 0, 0
		for _, c := range mant {
			if c == '.' {
				dots++
				continue
			}
			if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F') {
				return false
			}
			digits++
		}
		return digits > 0 && dots <= 1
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
	if len(exp) > 0 && (exp[0] == '+' || exp[0] == '-') {
		exp = exp[1:]
	}
	return len(exp) > 0 && isIntSyntaxBytes(exp)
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
	if strings.EqualFold(rest, "inf") || strings.EqualFold(rest, "infinity") || strings.EqualFold(rest, "nan") {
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
