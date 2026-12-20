package pager

import (
	"bytes"
	"path/filepath"
	"testing"
)

func TestRecordWriterRoundTrip(t *testing.T) {
	for _, n := range []int{0, 1, 100} {
		path := filepath.Join(t.TempDir(), "rec.pages")
		p, err := Open(path, 4096)
		if err != nil {
			t.Fatal(err)
		}
		w, err := p.NewRecordWriter()
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < n; i++ {
			size := 10 + i*37
			if i == 50 {
				size = 30000 // spans many pages
			}
			if err := w.Write(Record{Key: int64(i + 1), Values: bytes.Repeat([]byte{byte(i)}, size)}); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		records, err := p.ReadRecords()
		if err != nil {
			t.Fatal(err)
		}
		if len(records) != n {
			t.Fatalf("n=%d got %d records", n, len(records))
		}
		for i, rec := range records {
			size := 10 + i*37
			if i == 50 {
				size = 30000
			}
			if rec.Key != int64(i+1) || len(rec.Values) != size || !bytes.Equal(rec.Values, bytes.Repeat([]byte{byte(i)}, size)) {
				t.Fatalf("record %d mismatch key=%d len=%d", i, rec.Key, len(rec.Values))
			}
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// Binary records whose key's low byte is '{' (rowid 123, 379, ...) must not
// be mistaken for legacy JSON records.
func TestRecordKeysThatLookLikeJSON(t *testing.T) {
	keys := []int64{1, 122, 123, 124, 379, 635, 123 + 256*1000, 5000}
	path := filepath.Join(t.TempDir(), "rec.pages")
	p, err := Open(path, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	w, err := p.NewRecordWriter()
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		if err := w.Write(Record{Key: k, Values: []byte("payload-for-key")}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := p.ReadRecords()
	if err != nil {
		t.Fatalf("ReadRecords: %v", err)
	}
	if len(got) != len(keys) {
		t.Fatalf("got %d records", len(got))
	}
	for i, rec := range got {
		if rec.Key != keys[i] || string(rec.Values) != "payload-for-key" {
			t.Fatalf("record %d = %d %q", i, rec.Key, rec.Values)
		}
	}
	// Legacy JSON records still decode.
	legacy := []byte(`{"Key":7,"Values":"aGk="}`)
	rec, err := decodeRecord(legacy)
	if err != nil || rec.Key != 7 || string(rec.Values) != "hi" {
		t.Fatalf("legacy decode: %+v %v", rec, err)
	}
}
