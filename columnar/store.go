// Package columnar is an append-only column store for analytics.
//
// Rows are buffered, then sealed into row groups of RowGroupSize rows. Inside a
// group each column is stored on its own, encoded for its type: integers as
// offsets from the group minimum in the fewest bits that fit, text as a
// dictionary plus bit-packed ids, floats raw, booleans as bits, with a NULL
// bitmap. Every column chunk keeps a zone map (minimum, maximum, NULL count), so
// a filter can skip whole groups without reading them, and a query decodes
// only the columns it names.
//
// Scans run over typed values extracted in place (no per-row interface
// values, no decoded column slices): filters build a pooled selection
// vector, aggregates accumulate unboxed, and GROUP BY slots into a slice or
// struct-key map per row group, merged at the end, so a scan allocates
// O(groups + output), not O(rows). Query takes
// a SQL subset: SELECT columns and count/sum/avg/min/max, WHERE conjunctions of
// comparisons, BETWEEN, IN and IS [NOT] NULL on a column against constants or
// parameters, GROUP BY columns, ORDER BY, LIMIT/OFFSET.
//
// A table with a directory persists each sealed group as one file (written
// atomically); rows still in the buffer are durable only after Flush or Close.
// There is no UPDATE or DELETE: it is a place to put facts and read them fast,
// next to a row store that handles the changing data (see Import).
package columnar

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"unsafe"
)

// Type is a column type.
type Type int

const (
	Int Type = iota
	Float
	Text
	Bool
)

func (t Type) String() string { return [...]string{"INTEGER", "REAL", "TEXT", "BOOLEAN"}[t] }

// Column describes one column.
type Column struct {
	Name string
	Type Type
}

// Options tune a Table.
type Options struct {
	RowGroupSize int // rows per sealed group (default 16384)
	Dir          string
}

// Table is a column store.
type Table struct {
	cols []Column
	opts Options

	mu     sync.RWMutex
	groups []*rowGroup
	buf    *colBufs // buffered rows, not yet sealed, as typed columns
	nextID int
	// Snapshot of buf as a row group, rebuilt only after an Append, so
	// repeated queries over an unflushed tail do not re-encode it.
	bufGroup *rowGroup
	bufDirty bool

	plansMu sync.RWMutex
	plans   map[string]*plan // compiled plans for arg-free Query SQL
}

// New creates an empty table (reopening Dir's groups if it has any).
func New(cols []Column, opts Options) (*Table, error) {
	if opts.RowGroupSize <= 0 {
		opts.RowGroupSize = 16384
	}
	seen := map[string]bool{}
	for _, c := range cols {
		k := strings.ToLower(c.Name)
		if k == "" || seen[k] {
			return nil, fmt.Errorf("columnar: bad or duplicate column %q", c.Name)
		}
		seen[k] = true
	}
	t := &Table{cols: append([]Column(nil), cols...), opts: opts, nextID: 1}
	t.buf = newColBufs(t.cols)
	if opts.Dir != "" {
		if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
			return nil, err
		}
		files, _ := filepath.Glob(filepath.Join(opts.Dir, "rg-*.col"))
		sort.Strings(files)
		for _, f := range files {
			g, err := readGroup(f)
			if err != nil {
				return nil, fmt.Errorf("columnar: %s: %w", f, err)
			}
			if len(g.Chunks) != len(cols) {
				return nil, fmt.Errorf("columnar: %s has %d columns, the table has %d", f, len(g.Chunks), len(cols))
			}
			t.groups = append(t.groups, g)
			var id int
			fmt.Sscanf(filepath.Base(f), "rg-%d.col", &id)
			if id >= t.nextID {
				t.nextID = id + 1
			}
		}
	}
	return t, nil
}

// Columns returns the schema.
func (t *Table) Columns() []Column { return append([]Column(nil), t.cols...) }

func (t *Table) colIndex(name string) int {
	for i, c := range t.cols {
		if strings.EqualFold(c.Name, name) {
			return i
		}
	}
	return -1
}

func coerce(typ Type, v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	switch typ {
	case Int:
		switch x := v.(type) {
		case int64:
			return x, nil
		case int:
			return int64(x), nil
		case int32:
			return int64(x), nil
		case bool:
			if x {
				return int64(1), nil
			}
			return int64(0), nil
		case float64:
			if x == math.Trunc(x) {
				return int64(x), nil
			}
		}
	case Float:
		switch x := v.(type) {
		case float64:
			return x, nil
		case int64:
			return float64(x), nil
		case int:
			return float64(x), nil
		}
	case Text:
		if s, ok := v.(string); ok {
			return s, nil
		}
	case Bool:
		switch x := v.(type) {
		case bool:
			return x, nil
		case int64:
			return x != 0, nil
		}
	}
	return nil, fmt.Errorf("columnar: %v (%T) does not fit a %s column", v, v, typ)
}

// Coerce converts v for a column of type typ (nil stays NULL).
func Coerce(typ Type, v any) (any, error) { return coerce(typ, v) }

// Group is one sealed row group.
type Group = rowGroup

// EncodeGroup seals rows (already coerced to the column types) into the
// serialised form a SQL table stores in a BLOB.
func EncodeGroup(cols []Column, rows [][]any) ([]byte, error) {
	return encodeGroup(buildGroup(cols, rows))
}

func encodeGroup(g *rowGroup) ([]byte, error) {
	est := 256
	for _, c := range g.Chunks {
		est += c.size() + 128
		for _, s := range c.Dict {
			est += len(s) + 8
		}
	}
	var b bytes.Buffer
	b.Grow(est)
	if err := gob.NewEncoder(&b).Encode(g); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

// GroupBuilder seals rows into a Group without ever materialising them as
// [][]any: values are coerced straight into typed column buffers. It is the
// append path for callers (like the SQL virtual table) that already hold one
// row at a time and can reuse their row slice between Add calls.
type GroupBuilder struct {
	b *colBufs
}

func NewGroupBuilder(cols []Column) *GroupBuilder {
	return &GroupBuilder{b: newColBufs(append([]Column(nil), cols...))}
}

// Grow presizes the buffers for n more rows.
func (gb *GroupBuilder) Grow(n int) { gb.b.grow(n) }

// Add coerces and buffers one row (nil is NULL). A bad value leaves the
// builder unchanged and the error names the column.
func (gb *GroupBuilder) Add(row []any) error { return gb.b.appendRow(row) }

// Len is the number of buffered rows.
func (gb *GroupBuilder) Len() int { return gb.b.n }

// Group seals the buffered rows and resets the builder for reuse.
func (gb *GroupBuilder) Group() *Group { return gb.b.build(true) }

// Encode seals the buffered rows into the serialised form and resets the
// builder for reuse.
func (gb *GroupBuilder) Encode() ([]byte, error) { return encodeGroup(gb.b.build(true)) }

type cacheKey struct {
	p *byte
	n int
}

type cacheEntry struct {
	blob []byte // pinned so its address cannot be reused while the entry lives
	g    *rowGroup
}

var (
	groupCacheMu sync.Mutex
	groupCache   = map[cacheKey]cacheEntry{}
)

// DecodeGroup decodes a serialised group. Decoded groups are cached by the
// identity of the byte slice (a table's BLOB stays the same slice until the row
// is rewritten), so repeated queries do not decode again.
func DecodeGroup(blob []byte) (*Group, error) {
	if len(blob) == 0 {
		return nil, errors.New("columnar: empty group")
	}
	key := cacheKey{unsafe.SliceData(blob), len(blob)}
	groupCacheMu.Lock()
	e, ok := groupCache[key]
	groupCacheMu.Unlock()
	if ok {
		return e.g, nil
	}
	g := new(rowGroup)
	if err := gob.NewDecoder(bytes.NewReader(blob)).Decode(g); err != nil {
		return nil, err
	}
	groupCacheMu.Lock()
	if len(groupCache) >= 1024 {
		// Drop a quarter of the cache rather than one entry at a time, so a
		// table with more groups than the cache does not re-decode a group
		// on every query once it is full.
		drop := len(groupCache) / 4
		for k := range groupCache {
			delete(groupCache, k)
			if drop--; drop <= 0 {
				break
			}
		}
	}
	groupCache[key] = cacheEntry{blob, g}
	groupCacheMu.Unlock()
	return g, nil
}

// NewFromGroups assembles an in-memory table over decoded groups and the rows
// not yet sealed. It does not persist anything.
func NewFromGroups(cols []Column, groups []*Group, tail [][]any) *Table {
	t := &Table{cols: append([]Column(nil), cols...), opts: Options{RowGroupSize: 1 << 30}, groups: groups}
	t.buf = newColBufs(t.cols)
	t.buf.grow(len(tail))
	for _, r := range tail {
		if err := t.buf.appendRow(r); err != nil {
			panic(err) // as buildGroup did on an uncoercible tail row
		}
	}
	t.bufDirty = t.buf.n > 0
	return t
}

// Values returns the rows of a group as Go values (NULL is nil).
func (g *Group) Values() [][]any {
	flat := make([]any, g.N*len(g.Chunks))
	rows := make([][]any, g.N)
	for i := range rows {
		rows[i] = flat[i*len(g.Chunks) : (i+1)*len(g.Chunks) : (i+1)*len(g.Chunks)]
	}
	for ci, c := range g.Chunks {
		for i := 0; i < g.N; i++ {
			rows[i][ci] = c.valueAt(i)
		}
	}
	return rows
}

// Append adds rows. A row must have one value per column; nil is NULL.
// Values are coerced straight into typed column buffers, so appending boxes
// nothing. Rows before a bad row stay appended, as before.
func (t *Table) Append(rows ...[]any) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf.grow(min(len(rows), t.opts.RowGroupSize))
	for _, r := range rows {
		if err := t.buf.appendRow(r); err != nil {
			t.bufDirty = true
			return err
		}
		t.bufDirty = true
		if t.buf.n >= t.opts.RowGroupSize {
			if err := t.sealLocked(); err != nil {
				return err
			}
		}
	}
	return nil
}

// snapshotGroups returns the sealed groups plus a snapshot group for the
// unflushed tail, rebuilding that snapshot only when rows were appended
// since the last query.
func (t *Table) snapshotGroups() []*rowGroup {
	t.mu.RLock()
	if t.buf.n == 0 || (!t.bufDirty && t.bufGroup != nil) {
		groups := make([]*rowGroup, 0, len(t.groups)+1)
		groups = append(groups, t.groups...)
		if t.buf.n > 0 {
			groups = append(groups, t.bufGroup)
		}
		t.mu.RUnlock()
		return groups
	}
	t.mu.RUnlock()
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.buf.n > 0 && (t.bufDirty || t.bufGroup == nil) {
		t.bufGroup = t.buf.build(false)
		t.bufDirty = false
	}
	groups := make([]*rowGroup, 0, len(t.groups)+1)
	groups = append(groups, t.groups...)
	if t.buf.n > 0 {
		groups = append(groups, t.bufGroup)
	}
	return groups
}

func (t *Table) sealLocked() error {
	if t.buf.n == 0 {
		return nil
	}
	g := t.buf.build(true)
	t.bufGroup, t.bufDirty = nil, false
	if t.opts.Dir != "" {
		path := filepath.Join(t.opts.Dir, fmt.Sprintf("rg-%08d.col", t.nextID))
		if err := writeGroup(path, g); err != nil {
			t.buf.restore(g) // sealing consumed the buffer; do not lose rows
			t.bufDirty = true
			return err
		}
	}
	t.nextID++
	t.groups = append(t.groups, g)
	return nil
}

// Flush seals the buffered rows into a group (and writes it when persistent).
func (t *Table) Flush() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.sealLocked()
}

// Close flushes.
func (t *Table) Close() error { return t.Flush() }

// Stats describes what the table holds.
type Stats struct {
	Rows, Groups, Buffered int
	EncodedBytes           int
}

func (t *Table) Stats() Stats {
	t.mu.RLock()
	defer t.mu.RUnlock()
	s := Stats{Groups: len(t.groups), Buffered: t.buf.n}
	for _, g := range t.groups {
		s.Rows += g.N
		for _, c := range g.Chunks {
			s.EncodedBytes += c.size()
		}
	}
	s.Rows += t.buf.n
	return s
}

func writeGroup(path string, g *rowGroup) error {
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if err := gob.NewEncoder(f).Encode(g); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	f.Close()
	return os.Rename(tmp, path)
}

func readGroup(path string) (*rowGroup, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var g rowGroup
	if err := gob.NewDecoder(f).Decode(&g); err != nil {
		return nil, err
	}
	if g.N < 0 {
		return nil, errors.New("corrupt group")
	}
	return &g, nil
}
