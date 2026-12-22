package cqlite

import (
	"strings"
	"testing"
)

func TestJSONBRoundTripSizes(t *testing.T) {
	// Sizes straddle every header form: inline (<=11), 1, 2 and 4 size bytes.
	for _, n := range []int{0, 1, 11, 12, 255, 256, 65535, 65536, 70000} {
		doc := newJSONObject()
		doc.set("s", strings.Repeat("x", n))
		doc.set("a", []any{int64(-7), 2.5, true, false, nil, "q\"\n"})
		b := encodeJSONB(doc)
		got, err := decodeJSONB(b)
		if err != nil {
			t.Fatalf("n=%d: %v", n, err)
		}
		if encodeJSON(got) != encodeJSON(doc) {
			t.Fatalf("n=%d: round trip changed the document", n)
		}
	}
}

func TestJSONBRejectsMalformed(t *testing.T) {
	for _, b := range [][]byte{
		nil, {0xff}, {0x1c}, {0x4b, 0x13}, {0x13, '1', 0x00}, {0xcc, 0x05, 0x00},
		{0x17 /* text size 1, no payload */}, {0x1c, 0x13 /* object, odd members */, '1'},
	} {
		if _, err := decodeJSONB(b); err == nil {
			t.Errorf("%x decoded without error", b)
		}
	}
}

func FuzzJSONBDecode(f *testing.F) {
	f.Add([]byte{0x4b, 0x13, '1', 0x17, 'a'})
	f.Fuzz(func(t *testing.T, b []byte) {
		if v, err := decodeJSONB(b); err == nil {
			// Anything that decodes must re-encode and decode to the same value.
			v2, err := decodeJSONB(encodeJSONB(v))
			if err != nil || encodeJSON(v2) != encodeJSON(v) {
				t.Fatalf("%x: unstable round trip", b)
			}
		}
	})
}
