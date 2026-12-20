// Package sqlitefile is a read-only, zero-dependency parser for SQLite 3
// database files. It exists so cQlite can import data from real SQLite
// databases; it never writes to the file it reads.
//
// Supported: UTF-8 databases, table and index B-trees (including WITHOUT
// ROWID tables, whose root is an index B-tree), overflow pages, and all
// record serial types. Freelist pages are naturally skipped because only
// B-tree pages reachable from a root page are visited. UTF-16 databases are
// rejected with a clear error. WAL sidecar files are not read: pass a
// checkpointed database file (or a copy made with VACUUM INTO / .backup).
//
// All parsing is bounds-checked: corrupt or truncated input returns an
// error, never a panic.
package sqlitefile

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
)

// Object is one row of the sqlite_schema table: a table, index, view, or
// trigger.
type Object struct {
	Type     string // "table", "index", "view", or "trigger"
	Name     string
	TblName  string // owning table for indexes/triggers; same as Name for tables/views
	RootPage int    // B-tree root page; 0 for views, triggers, and virtual tables
	SQL      string // CREATE statement; empty for internal objects such as sqlite_autoindex_*
}

// Database is a parsed SQLite 3 database file held in memory.
type Database struct {
	data      []byte
	pageSize  int
	reserved  int // reserved bytes at the end of each page
	pageCount int
	objects   []Object
}

// Open reads and parses the SQLite database file at path.
func Open(path string) (*Database, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(data)
}

const headerMagic = "SQLite format 3\x00"

// Parse parses a SQLite 3 database file image. A zero-length input is a
// valid empty database, matching SQLite semantics.
func Parse(data []byte) (*Database, error) {
	if len(data) == 0 {
		return &Database{pageSize: 4096}, nil
	}
	if len(data) < 100 {
		return nil, fmt.Errorf("sqlitefile: file too short for SQLite header (%d bytes)", len(data))
	}
	if string(data[:16]) != headerMagic {
		return nil, errors.New("sqlitefile: not a SQLite 3 database file (bad header magic)")
	}
	pageSize := int(binary.BigEndian.Uint16(data[16:18]))
	if pageSize == 1 {
		pageSize = 65536
	}
	if pageSize < 512 || pageSize > 65536 || pageSize&(pageSize-1) != 0 {
		return nil, fmt.Errorf("sqlitefile: invalid page size %d", pageSize)
	}
	reserved := int(data[20])
	if reserved >= pageSize {
		return nil, fmt.Errorf("sqlitefile: invalid reserved space %d for page size %d", reserved, pageSize)
	}
	// Payload fractions are fixed by the file format; anything else means
	// the header is corrupt (or not really SQLite).
	if data[21] != 64 || data[22] != 32 || data[23] != 32 {
		return nil, fmt.Errorf("sqlitefile: invalid payload fractions %d/%d/%d", data[21], data[22], data[23])
	}
	encoding := binary.BigEndian.Uint32(data[56:60])
	switch encoding {
	case 1: // UTF-8
	case 2:
		return nil, errors.New("sqlitefile: UTF-16le databases are not supported (convert to UTF-8 first)")
	case 3:
		return nil, errors.New("sqlitefile: UTF-16be databases are not supported (convert to UTF-8 first)")
	default:
		return nil, fmt.Errorf("sqlitefile: invalid text encoding %d", encoding)
	}
	if len(data)%pageSize != 0 {
		return nil, fmt.Errorf("sqlitefile: truncated file: %d bytes is not a multiple of page size %d", len(data), pageSize)
	}
	pageCount := len(data) / pageSize
	if dbPages := binary.BigEndian.Uint32(data[28:32]); dbPages != 0 && int64(dbPages) > int64(pageCount) {
		return nil, fmt.Errorf("sqlitefile: truncated file: header says %d pages, file has %d", dbPages, pageCount)
	}

	d := &Database{data: data, pageSize: pageSize, reserved: reserved, pageCount: pageCount}
	// Walk sqlite_schema (root page 1) eagerly so corrupt schemas fail at
	// Open/Parse time rather than on first use.
	err := d.ScanRoot(1, func(_ int64, values []any) error {
		if len(values) < 5 {
			return fmt.Errorf("sqlitefile: sqlite_schema record has %d columns, want 5", len(values))
		}
		obj := Object{
			Type:     asString(values[0]),
			Name:     asString(values[1]),
			TblName:  asString(values[2]),
			RootPage: int(asInt(values[3])),
			SQL:      asString(values[4]),
		}
		d.objects = append(d.objects, obj)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return d, nil
}

// PageSize returns the database page size in bytes.
func (d *Database) PageSize() int { return d.pageSize }

// PageCount returns the number of pages in the file image.
func (d *Database) PageCount() int { return d.pageCount }

// Tables returns every object in sqlite_schema: tables, indexes, views, and
// triggers, in schema order. Use Object.Type to distinguish them.
func (d *Database) Tables() []Object {
	out := make([]Object, len(d.objects))
	copy(out, d.objects)
	return out
}

// Objects is an alias for Tables.
func (d *Database) Objects() []Object { return d.Tables() }

// Lookup returns the schema object with the given name (case-insensitive),
// if any.
func (d *Database) Lookup(name string) (Object, bool) {
	for _, obj := range d.objects {
		if strings.EqualFold(obj.Name, name) {
			return obj, true
		}
	}
	return Object{}, false
}

// ScanTable calls fn for every row of the named table, in B-tree order.
// For rowid tables, rowid is the row's rowid and values are the column
// values in declaration order (an INTEGER PRIMARY KEY column may be NULL in
// the record, meaning "use the rowid"). For WITHOUT ROWID tables rowid is 0
// and values include the primary-key columns. Returning an error from fn
// stops the scan and returns that error.
func (d *Database) ScanTable(name string, fn func(rowid int64, values []any) error) error {
	obj, ok := d.Lookup(name)
	if !ok {
		return fmt.Errorf("sqlitefile: no such table: %s", name)
	}
	if obj.Type != "table" {
		return fmt.Errorf("sqlitefile: %s is a %s, not a table", name, obj.Type)
	}
	if obj.RootPage == 0 {
		return fmt.Errorf("sqlitefile: table %s has no B-tree (virtual table?)", name)
	}
	return d.ScanRoot(obj.RootPage, fn)
}

// ScanRoot walks the B-tree rooted at rootpage, which may be a table
// B-tree (rowid tables, sqlite_schema) or an index B-tree (indexes and
// WITHOUT ROWID tables). For index B-trees rowid is 0 and values are the
// record columns (for a plain index, the last value is the rowid of the
// indexed row). Rows are visited in B-tree key order.
func (d *Database) ScanRoot(rootpage int, fn func(rowid int64, values []any) error) error {
	if fn == nil {
		return errors.New("sqlitefile: nil scan function")
	}
	if len(d.data) == 0 {
		return errors.New("sqlitefile: empty database has no B-tree pages")
	}
	w := &walker{db: d, fn: fn, visited: make(map[int]bool)}
	return w.walk(rootpage, 0)
}

const maxBTreeDepth = 100

type walker struct {
	db      *Database
	fn      func(rowid int64, values []any) error
	visited map[int]bool // B-tree pages already seen (cycle detection)
}

// page returns the raw bytes of page n (1-based).
func (d *Database) page(n int) ([]byte, error) {
	if n < 1 || n > d.pageCount {
		return nil, fmt.Errorf("sqlitefile: page %d out of range (database has %d pages)", n, d.pageCount)
	}
	start := (n - 1) * d.pageSize
	return d.data[start : start+d.pageSize], nil
}

func (w *walker) walk(pageNo, depth int) error {
	if depth > maxBTreeDepth {
		return fmt.Errorf("sqlitefile: B-tree deeper than %d pages (corrupt?)", maxBTreeDepth)
	}
	if w.visited[pageNo] {
		return fmt.Errorf("sqlitefile: B-tree page %d visited twice (cycle or shared page)", pageNo)
	}
	w.visited[pageNo] = true

	pg, err := w.db.page(pageNo)
	if err != nil {
		return err
	}
	// Page 1 carries the 100-byte database header before its B-tree header.
	hdrOff := 0
	if pageNo == 1 {
		hdrOff = 100
	}
	if len(pg) < hdrOff+8 {
		return fmt.Errorf("sqlitefile: page %d too short for B-tree header", pageNo)
	}
	pageType := pg[hdrOff]
	interior := pageType == 0x02 || pageType == 0x05
	switch pageType {
	case 0x02, 0x05, 0x0A, 0x0D:
	default:
		return fmt.Errorf("sqlitefile: page %d has invalid B-tree page type 0x%02x", pageNo, pageType)
	}
	nCells := int(binary.BigEndian.Uint16(pg[hdrOff+3 : hdrOff+5]))
	hdrSize := 8
	if interior {
		hdrSize = 12
	}
	ptrArrayOff := hdrOff + hdrSize
	if ptrArrayOff+2*nCells > len(pg) {
		return fmt.Errorf("sqlitefile: page %d cell pointer array (%d cells) overruns page", pageNo, nCells)
	}
	cellPtr := func(i int) int {
		return int(binary.BigEndian.Uint16(pg[ptrArrayOff+2*i : ptrArrayOff+2*i+2]))
	}

	for i := 0; i < nCells; i++ {
		off := cellPtr(i)
		if off < ptrArrayOff+2*nCells || off >= len(pg) {
			return fmt.Errorf("sqlitefile: page %d cell %d offset %d out of bounds", pageNo, i, off)
		}
		if err := w.cell(pageType, pg, off, depth); err != nil {
			return err
		}
	}
	if interior {
		right := int(binary.BigEndian.Uint32(pg[hdrOff+8 : hdrOff+12]))
		if err := w.walk(right, depth+1); err != nil {
			return err
		}
	}
	return nil
}

// cell parses one cell. Interior cells recurse into their child page;
// index interior cells also carry a record that belongs in key order
// between the child subtree and the next cell.
func (w *walker) cell(pageType byte, pg []byte, off, depth int) error {
	switch pageType {
	case 0x05: // interior table: child page + rowid key
		if off+4 > len(pg) {
			return errors.New("sqlitefile: truncated interior table cell")
		}
		child := int(binary.BigEndian.Uint32(pg[off : off+4]))
		if _, _, err := readVarint(pg, off+4); err != nil {
			return err
		}
		return w.walk(child, depth+1)
	case 0x02: // interior index: child page + payload record
		if off+4 > len(pg) {
			return errors.New("sqlitefile: truncated interior index cell")
		}
		child := int(binary.BigEndian.Uint32(pg[off : off+4]))
		if err := w.walk(child, depth+1); err != nil {
			return err
		}
		return w.recordCell(pg, off+4, false, 0)
	case 0x0D: // leaf table: payload length + rowid + record
		payloadLen, n, err := readVarint(pg, off)
		if err != nil {
			return err
		}
		rowid, m, err := readVarint(pg, off+n)
		if err != nil {
			return err
		}
		return w.payload(pg, off+n+m, payloadLen, true, int64(rowid))
	case 0x0A: // leaf index: payload length + record
		return w.recordCell(pg, off, false, 0)
	}
	return fmt.Errorf("sqlitefile: invalid page type 0x%02x", pageType)
}

func (w *walker) recordCell(pg []byte, off int, tableLeaf bool, rowid int64) error {
	payloadLen, n, err := readVarint(pg, off)
	if err != nil {
		return err
	}
	return w.payload(pg, off+n, payloadLen, tableLeaf, rowid)
}

// payload reassembles a possibly-overflowing record payload starting at
// pg[off] and decodes it.
func (w *walker) payload(pg []byte, off int, payloadLen uint64, tableLeaf bool, rowid int64) error {
	if payloadLen > uint64(len(w.db.data))+uint64(w.db.pageSize) {
		return fmt.Errorf("sqlitefile: payload length %d exceeds database size", payloadLen)
	}
	local := localPayload(int(payloadLen), w.db.pageSize-w.db.reserved, tableLeaf)
	if off < 0 || off+local > len(pg) {
		return errors.New("sqlitefile: cell payload overruns page")
	}
	buf := make([]byte, 0, payloadLen)
	buf = append(buf, pg[off:off+local]...)
	if int(payloadLen) > local {
		if off+local+4 > len(pg) {
			return errors.New("sqlitefile: truncated overflow page pointer")
		}
		next := int(binary.BigEndian.Uint32(pg[off+local : off+local+4]))
		seen := make(map[int]bool)
		for int64(len(buf)) < int64(payloadLen) {
			if next == 0 {
				return errors.New("sqlitefile: overflow chain ends before payload is complete")
			}
			if seen[next] {
				return fmt.Errorf("sqlitefile: overflow page %d repeats (cycle)", next)
			}
			seen[next] = true
			opg, err := w.db.page(next)
			if err != nil {
				return err
			}
			usable := w.db.pageSize - w.db.reserved
			if usable < 5 {
				return errors.New("sqlitefile: page too small for overflow")
			}
			next = int(binary.BigEndian.Uint32(opg[0:4]))
			take := usable - 4
			if rem := int(payloadLen) - len(buf); take > rem {
				take = rem
			}
			buf = append(buf, opg[4:4+take]...)
		}
	}
	values, err := decodeRecord(buf)
	if err != nil {
		return err
	}
	return w.fn(rowid, values)
}

// localPayload returns how many payload bytes are stored on the B-tree page
// itself, per the file-format specification. usable is pageSize-reserved.
func localPayload(payloadLen, usable int, tableLeaf bool) int {
	var x int
	if tableLeaf {
		x = usable - 35
	} else {
		x = ((usable - 12) * 64 / 255) - 23
	}
	if payloadLen <= x {
		return payloadLen
	}
	m := ((usable - 12) * 32 / 255) - 23
	k := m + (payloadLen-m)%(usable-4)
	if k <= x {
		return k
	}
	return m
}

// decodeRecord decodes one record (header of serial types + values).
// Values are nil, int64, float64, string, or []byte.
func decodeRecord(buf []byte) ([]any, error) {
	headerLen, n, err := readVarint(buf, 0)
	if err != nil {
		return nil, err
	}
	if headerLen < uint64(n) || headerLen > uint64(len(buf)) {
		return nil, fmt.Errorf("sqlitefile: record header length %d out of bounds (payload %d bytes)", headerLen, len(buf))
	}
	var serials []uint64
	pos := n
	for pos < int(headerLen) {
		st, m, err := readVarint(buf, pos)
		if err != nil {
			return nil, err
		}
		serials = append(serials, st)
		pos += m
	}
	if pos != int(headerLen) {
		return nil, errors.New("sqlitefile: record header serial types overrun header")
	}
	values := make([]any, 0, len(serials))
	vpos := int(headerLen)
	for _, st := range serials {
		size, err := serialSize(st)
		if err != nil {
			return nil, err
		}
		if vpos+size > len(buf) {
			return nil, errors.New("sqlitefile: record value overruns payload")
		}
		raw := buf[vpos : vpos+size]
		vpos += size
		switch {
		case st == 0:
			values = append(values, nil)
		case st >= 1 && st <= 6:
			values = append(values, decodeInt(raw))
		case st == 7:
			values = append(values, math.Float64frombits(binary.BigEndian.Uint64(raw)))
		case st == 8:
			values = append(values, int64(0))
		case st == 9:
			values = append(values, int64(1))
		case st >= 12 && st%2 == 0:
			blob := make([]byte, len(raw))
			copy(blob, raw)
			values = append(values, blob)
		default: // odd serial >= 13: text
			values = append(values, string(raw))
		}
	}
	return values, nil
}

func serialSize(st uint64) (int, error) {
	switch st {
	case 0, 8, 9:
		return 0, nil
	case 1:
		return 1, nil
	case 2:
		return 2, nil
	case 3:
		return 3, nil
	case 4:
		return 4, nil
	case 5:
		return 6, nil
	case 6, 7:
		return 8, nil
	case 10, 11:
		return 0, fmt.Errorf("sqlitefile: reserved serial type %d", st)
	default:
		if st%2 == 0 {
			return int((st - 12) / 2), nil
		}
		return int((st - 13) / 2), nil
	}
}

// decodeInt sign-extends a big-endian integer of 1, 2, 3, 4, 6, or 8 bytes.
func decodeInt(raw []byte) int64 {
	var v int64
	for _, b := range raw {
		v = v<<8 | int64(b)
	}
	shift := uint(64 - 8*len(raw))
	return v << shift >> shift
}

// readVarint reads a SQLite varint (1–9 bytes) at buf[off:].
func readVarint(buf []byte, off int) (uint64, int, error) {
	if off < 0 || off >= len(buf) {
		return 0, 0, errors.New("sqlitefile: varint out of bounds")
	}
	var v uint64
	for i := 0; i < 9; i++ {
		if off+i >= len(buf) {
			return 0, 0, errors.New("sqlitefile: truncated varint")
		}
		b := buf[off+i]
		if i == 8 {
			v = v<<8 | uint64(b)
			return v, 9, nil
		}
		v = v<<7 | uint64(b&0x7F)
		if b&0x80 == 0 {
			return v, i + 1, nil
		}
	}
	return v, 9, nil // unreachable
}

func asString(v any) string {
	switch s := v.(type) {
	case string:
		return s
	case []byte:
		return string(s)
	case nil:
		return ""
	default:
		return fmt.Sprint(v)
	}
}

func asInt(v any) int64 {
	if i, ok := v.(int64); ok {
		return i
	}
	return 0
}
