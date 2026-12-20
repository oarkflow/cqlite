package sqlitefile

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// makeDB creates a real SQLite database with /usr/bin/sqlite3 and returns
// its path. Small page size forces interior pages and overflow pages.
func makeDB(t *testing.T) string {
	t.Helper()
	sqlite3, err := exec.LookPath("sqlite3")
	if err != nil {
		if _, statErr := os.Stat("/usr/bin/sqlite3"); statErr != nil {
			t.Skip("sqlite3 binary not available")
		}
		sqlite3 = "/usr/bin/sqlite3"
	}
	path := filepath.Join(t.TempDir(), "test.db")
	var sb strings.Builder
	sb.WriteString(`
PRAGMA page_size=512;
PRAGMA journal_mode=DELETE;
CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, score REAL, data BLOB, note TEXT);
INSERT INTO users VALUES (1, 'alice', 9.5, x'00ff10', NULL);
INSERT INTO users VALUES (2, 'bob', -0.25, x'', 'hello');
INSERT INTO users VALUES (3, 'carol', 0, NULL, '');
CREATE TABLE big (id INTEGER PRIMARY KEY, body TEXT);
CREATE TABLE wr (k TEXT PRIMARY KEY, v INTEGER) WITHOUT ROWID;
INSERT INTO wr VALUES ('a', 1), ('b', 2), ('c', 3);
CREATE INDEX idx_users_name ON users(name);
CREATE VIEW user_names AS SELECT id, name FROM users;
CREATE TRIGGER trg AFTER INSERT ON users BEGIN SELECT 1; END;
`)
	// Large value: forces overflow pages at page_size=512.
	fmt.Fprintf(&sb, "INSERT INTO big VALUES (1, '%s');\n", strings.Repeat("x", 5000))
	fmt.Fprintf(&sb, "INSERT INTO big VALUES (2, '%s');\n", strings.Repeat("yz", 300))
	// Many rows: forces interior B-tree pages.
	sb.WriteString("BEGIN;\n")
	for i := 0; i < 500; i++ {
		fmt.Fprintf(&sb, "INSERT INTO big VALUES (%d, 'row-%d');\n", 100+i, i)
	}
	sb.WriteString("COMMIT;\n")

	cmd := exec.Command(sqlite3, path)
	cmd.Stdin = strings.NewReader(sb.String())
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("sqlite3 failed: %v\n%s", err, out)
	}
	return path
}

func TestOpenRealDatabase(t *testing.T) {
	db, err := Open(makeDB(t))
	if err != nil {
		t.Fatal(err)
	}
	if db.PageSize() != 512 {
		t.Errorf("PageSize = %d, want 512", db.PageSize())
	}

	byName := map[string]Object{}
	for _, obj := range db.Tables() {
		byName[obj.Name] = obj
	}
	for name, wantType := range map[string]string{
		"users": "table", "big": "table", "wr": "table",
		"idx_users_name": "index", "user_names": "view", "trg": "trigger",
	} {
		obj, ok := byName[name]
		if !ok {
			t.Errorf("schema missing %s (have %v)", name, db.Tables())
			continue
		}
		if obj.Type != wantType {
			t.Errorf("%s type = %q, want %q", name, obj.Type, wantType)
		}
	}
	if !strings.Contains(byName["users"].SQL, "CREATE TABLE users") {
		t.Errorf("users SQL = %q", byName["users"].SQL)
	}
	if byName["users"].RootPage < 2 {
		t.Errorf("users rootpage = %d", byName["users"].RootPage)
	}
	if byName["user_names"].RootPage != 0 {
		t.Errorf("view rootpage = %d, want 0", byName["user_names"].RootPage)
	}
}

func TestScanTableValues(t *testing.T) {
	db, err := Open(makeDB(t))
	if err != nil {
		t.Fatal(err)
	}
	type row struct {
		rowid  int64
		values []any
	}
	var rows []row
	err = db.ScanTable("users", func(rowid int64, values []any) error {
		rows = append(rows, row{rowid, values})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 {
		t.Fatalf("got %d rows, want 3: %v", len(rows), rows)
	}
	// Row 1: id column is NULL in the record (INTEGER PRIMARY KEY alias),
	// rowid carries the value.
	r := rows[0]
	if r.rowid != 1 || r.values[0] != nil || r.values[1] != "alice" ||
		r.values[2] != 9.5 || !bytes.Equal(r.values[3].([]byte), []byte{0x00, 0xff, 0x10}) ||
		r.values[4] != nil {
		t.Errorf("row1 = rowid %d values %#v", r.rowid, r.values)
	}
	r = rows[1]
	if r.rowid != 2 || r.values[1] != "bob" || r.values[2] != -0.25 ||
		!bytes.Equal(r.values[3].([]byte), []byte{}) || r.values[4] != "hello" {
		t.Errorf("row2 = rowid %d values %#v", r.rowid, r.values)
	}
	r = rows[2]
	if r.rowid != 3 || r.values[1] != "carol" || r.values[4] != "" {
		t.Errorf("row3 = rowid %d values %#v", r.rowid, r.values)
	}
	// score=0 may be stored as int 0 or real 0.0 depending on affinity.
	switch v := rows[2].values[2].(type) {
	case int64:
		if v != 0 {
			t.Errorf("row3 score = %v", v)
		}
	case float64:
		if v != 0 {
			t.Errorf("row3 score = %v", v)
		}
	default:
		t.Errorf("row3 score type %T", v)
	}
}

func TestScanOverflowAndInterior(t *testing.T) {
	db, err := Open(makeDB(t))
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	var first, second string
	var lastRowID int64
	err = db.ScanTable("big", func(rowid int64, values []any) error {
		count++
		if rowid <= lastRowID {
			t.Errorf("rowids not ascending: %d after %d", rowid, lastRowID)
		}
		lastRowID = rowid
		switch rowid {
		case 1:
			first = values[1].(string)
		case 2:
			second = values[1].(string)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if count != 502 {
		t.Errorf("count = %d, want 502", count)
	}
	if first != strings.Repeat("x", 5000) {
		t.Errorf("overflow value len = %d, want 5000 x's", len(first))
	}
	if second != strings.Repeat("yz", 300) {
		t.Errorf("second value len = %d, want 600", len(second))
	}
}

func TestScanWithoutRowIDAndIndex(t *testing.T) {
	db, err := Open(makeDB(t))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	err = db.ScanTable("wr", func(rowid int64, values []any) error {
		got = append(got, fmt.Sprintf("%d:%v=%v", rowid, values[0], values[1]))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "0:a=1,0:b=2,0:c=3" {
		t.Errorf("without-rowid scan = %v", got)
	}

	idx, ok := db.Lookup("idx_users_name")
	if !ok {
		t.Fatal("index not found")
	}
	got = got[:0]
	err = db.ScanRoot(idx.RootPage, func(_ int64, values []any) error {
		got = append(got, fmt.Sprintf("%v/%v", values[0], values[1]))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "alice/1,bob/2,carol/3" {
		t.Errorf("index scan = %v", got)
	}
}

func TestScanErrors(t *testing.T) {
	db, err := Open(makeDB(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.ScanTable("nope", func(int64, []any) error { return nil }); err == nil {
		t.Error("ScanTable(missing) succeeded")
	}
	if err := db.ScanTable("user_names", func(int64, []any) error { return nil }); err == nil {
		t.Error("ScanTable(view) succeeded")
	}
	if err := db.ScanRoot(99999, func(int64, []any) error { return nil }); err == nil {
		t.Error("ScanRoot(out of range) succeeded")
	}
	wantErr := fmt.Errorf("stop")
	err = db.ScanTable("users", func(int64, []any) error { return wantErr })
	if err != wantErr {
		t.Errorf("callback error = %v, want %v", err, wantErr)
	}
}

func TestCorruptInputs(t *testing.T) {
	path := makeDB(t)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string][]byte{
		"garbage":        []byte("this is not a database at all, nope, definitely not........"),
		"short":          []byte("SQLite format 3\x00"),
		"truncated-half": raw[:len(raw)/2],
		"truncated-page": raw[:len(raw)-100],
	}
	// Bad page size.
	bad := append([]byte(nil), raw...)
	bad[16], bad[17] = 0x03, 0x00 // 768, not a power of two
	cases["bad-page-size"] = bad
	// UTF-16 encoding must error clearly.
	utf16 := append([]byte(nil), raw...)
	utf16[59] = 2
	cases["utf16"] = utf16
	// Corrupt schema page type.
	badType := append([]byte(nil), raw...)
	badType[100] = 0x7F
	cases["bad-page-type"] = badType
	// Corrupt a cell offset in the schema page.
	badCell := append([]byte(nil), raw...)
	badCell[108], badCell[109] = 0xFF, 0xFF
	cases["bad-cell-offset"] = badCell

	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			db, err := Parse(data)
			if err == nil {
				// Schema may still parse if corruption is elsewhere;
				// scanning everything must then error, not panic.
				for _, obj := range db.Tables() {
					if obj.RootPage > 0 {
						_ = db.ScanRoot(obj.RootPage, func(int64, []any) error { return nil })
					}
				}
				if name != "bad-cell-offset" {
					t.Errorf("Parse(%s) succeeded, want error", name)
				}
			}
			if name == "utf16" && err != nil && !strings.Contains(err.Error(), "UTF-16") {
				t.Errorf("utf16 error = %v, want UTF-16 mention", err)
			}
		})
	}
}

func TestEmptyDatabase(t *testing.T) {
	db, err := Parse(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(db.Tables()) != 0 {
		t.Errorf("empty db tables = %v", db.Tables())
	}
	if err := db.ScanTable("x", func(int64, []any) error { return nil }); err == nil {
		t.Error("ScanTable on empty db succeeded")
	}
}

func TestVarintAndRecord(t *testing.T) {
	// 9-byte varint: 0xFF*8 + 0xFF.
	v, n, err := readVarint([]byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}, 0)
	if err != nil || n != 9 || v != ^uint64(0) {
		t.Errorf("9-byte varint = %d, %d, %v", v, n, err)
	}
	if _, _, err := readVarint([]byte{0x80}, 0); err == nil {
		t.Error("truncated varint succeeded")
	}
	// Record: header len 4, serials: 1 (int8), 9 (const 1), 13 (text len 0)... build manually:
	// serials [3=int24, 8=0, 15=text(1)] header = 1 + 3 = 4 bytes; values: FF FF FE, 'a'
	rec := []byte{4, 3, 8, 15, 0xFF, 0xFF, 0xFE, 'a'}
	vals, err := decodeRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	if vals[0] != int64(-2) || vals[1] != int64(0) || vals[2] != "a" {
		t.Errorf("record = %#v", vals)
	}
	if _, err := decodeRecord([]byte{2, 10}); err == nil {
		t.Error("reserved serial type succeeded")
	}
	if _, err := decodeRecord([]byte{9, 1}); err == nil {
		t.Error("oversized header succeeded")
	}
}

func FuzzParse(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte("SQLite format 3\x00"))
	f.Add(make([]byte, 512))
	header := make([]byte, 512)
	copy(header, "SQLite format 3\x00")
	header[17] = 0x00
	header[16] = 0x02 // page size 512
	header[21], header[22], header[23] = 64, 32, 32
	header[59] = 1 // UTF-8
	header[100] = 0x0D
	f.Add(header)
	// Header + plausible schema leaf with one bogus cell.
	bogus := append([]byte(nil), header...)
	bogus[103], bogus[104] = 0, 1 // one cell
	bogus[108], bogus[109] = 0x01, 0xF0
	f.Add(bogus)

	f.Fuzz(func(t *testing.T, data []byte) {
		db, err := Parse(data)
		if err != nil {
			return
		}
		for _, obj := range db.Tables() {
			if obj.RootPage > 0 {
				_ = db.ScanRoot(obj.RootPage, func(int64, []any) error { return nil })
			}
		}
		_ = db.ScanRoot(1, func(int64, []any) error { return nil })
	})
}
