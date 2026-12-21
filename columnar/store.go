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
// Scans run one goroutine per row group over typed slices (no per-row
// interface values): filters build a selection vector, aggregates and GROUP BY
// accumulate into per-group hash tables that are merged at the end. Query takes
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
	buf    [][]any // buffered rows, not yet sealed
	nextID int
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
	t := &Table{cols: cols, opts: opts, nextID: 1}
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
func (t *Table) Columns() []Column { return t.cols }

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
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(buildGroup(cols, rows)); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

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
	if len(groupCache) >= 128 {
		for k := range groupCache { // drop an arbitrary entry
			delete(groupCache, k)
			break
		}
	}
	groupCache[key] = cacheEntry{blob, g}
	groupCacheMu.Unlock()
	return g, nil
}

// NewFromGroups assembles an in-memory table over decoded groups and the rows
// not yet sealed. It does not persist anything.
func NewFromGroups(cols []Column, groups []*Group, tail [][]any) *Table {
	return &Table{cols: cols, opts: Options{RowGroupSize: 1 << 30}, groups: groups, buf: tail}
}

// Values returns the rows of a group as Go values (NULL is nil).
func (g *Group) Values() [][]any {
	rows := make([][]any, g.N)
	for i := range rows {
		rows[i] = make([]any, len(g.Chunks))
	}
	for ci, c := range g.Chunks {
		var ints []int64
		var ids []uint64
		switch c.Type {
		case Int:
			ints = c.ints(nil)
		case Text, Bool:
			ids = c.ids(nil)
		}
		for i := 0; i < g.N; i++ {
			rows[i][ci] = c.value(i, ints, ids)
		}
	}
	return rows
}

// Append adds rows. A row must have one value per column; nil is NULL.
func (t *Table) Append(rows ...[]any) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, r := range rows {
		if len(r) != len(t.cols) {
			return fmt.Errorf("columnar: row has %d values for %d columns", len(r), len(t.cols))
		}
		row := make([]any, len(r))
		for i, v := range r {
			cv, err := coerce(t.cols[i].Type, v)
			if err != nil {
				return fmt.Errorf("column %s: %w", t.cols[i].Name, err)
			}
			row[i] = cv
		}
		t.buf = append(t.buf, row)
		if len(t.buf) >= t.opts.RowGroupSize {
			if err := t.sealLocked(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (t *Table) sealLocked() error {
	if len(t.buf) == 0 {
		return nil
	}
	g := buildGroup(t.cols, t.buf)
	if t.opts.Dir != "" {
		path := filepath.Join(t.opts.Dir, fmt.Sprintf("rg-%08d.col", t.nextID))
		if err := writeGroup(path, g); err != nil {
			return err
		}
	}
	t.nextID++
	t.groups = append(t.groups, g)
	t.buf = nil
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
	s := Stats{Groups: len(t.groups), Buffered: len(t.buf)}
	for _, g := range t.groups {
		s.Rows += g.N
		for _, c := range g.Chunks {
			s.EncodedBytes += c.size()
		}
	}
	s.Rows += len(t.buf)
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
