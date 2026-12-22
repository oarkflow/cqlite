package cqlite

import (
	"errors"
	"strconv"
	"strings"
)

// SQLite's JSONB format: each element is a header followed by a payload. The
// low four bits of the first header byte are the element type; the high four
// are the payload size, or 12..15 meaning the size follows in 1, 2, 4 or 8
// bytes. Numbers and text are stored as their text form. cqlite writes the
// canonical forms (INT, FLOAT, TEXT, TEXTJ) and reads every type.
const (
	jbNull = iota
	jbTrue
	jbFalse
	jbInt
	jbInt5
	jbFloat
	jbFloat5
	jbText
	jbTextJ
	jbText5
	jbTextRaw
	jbArray
	jbObject
)

func jsonbHeader(typ byte, size int) []byte {
	switch {
	case size <= 11:
		return []byte{byte(size)<<4 | typ}
	case size <= 0xff:
		return []byte{12<<4 | typ, byte(size)}
	case size <= 0xffff:
		return []byte{13<<4 | typ, byte(size >> 8), byte(size)}
	default:
		return []byte{14<<4 | typ, byte(size >> 24), byte(size >> 16), byte(size >> 8), byte(size)}
	}
}

// encodeJSONB converts a parsed JSON value to SQLite JSONB.
func encodeJSONB(v any) []byte {
	elem := func(typ byte, payload []byte) []byte {
		return append(jsonbHeader(typ, len(payload)), payload...)
	}
	switch x := v.(type) {
	case nil:
		return []byte{jbNull}
	case bool:
		if x {
			return []byte{jbTrue}
		}
		return []byte{jbFalse}
	case int64:
		return elem(jbInt, []byte(strconv.FormatInt(x, 10)))
	case int:
		return elem(jbInt, []byte(strconv.Itoa(x)))
	case float64:
		t := formatJSONNumber(x)
		if t == "null" {
			return []byte{jbNull}
		}
		return elem(jbFloat, []byte(t))
	case string:
		if jsonTextNeedsEscape(x) {
			q := encodeJSON(x)
			return elem(jbTextJ, []byte(q[1:len(q)-1]))
		}
		return elem(jbText, []byte(x))
	case []any:
		var body []byte
		for _, e := range x {
			body = append(body, encodeJSONB(e)...)
		}
		return elem(jbArray, body)
	case *jsonObject:
		var body []byte
		for _, k := range x.keys {
			body = append(body, encodeJSONB(k)...)
			body = append(body, encodeJSONB(x.m[k])...)
		}
		return elem(jbObject, body)
	case map[string]any:
		o := newJSONObject()
		for k, e := range x {
			o.set(k, e)
		}
		return encodeJSONB(o)
	}
	return []byte{jbNull}
}

func jsonTextNeedsEscape(s string) bool {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c < 0x20 || c == '"' || c == '\\' {
			return true
		}
	}
	return false
}

var errBadJSONB = errors.New("malformed JSON")

// decodeJSONB parses one JSONB element and requires it to fill b exactly.
func decodeJSONB(b []byte) (any, error) {
	v, n, err := decodeJSONBAt(b)
	if err != nil {
		return nil, err
	}
	if n != len(b) {
		return nil, errBadJSONB
	}
	return v, nil
}

func decodeJSONBAt(b []byte) (any, int, error) {
	if len(b) == 0 {
		return nil, 0, errBadJSONB
	}
	typ := b[0] & 0x0f
	sz := int(b[0] >> 4)
	hdr := 1
	if sz >= 12 {
		n := 1 << (sz - 12) // 1, 2, 4 or 8 size bytes
		if len(b) < 1+n {
			return nil, 0, errBadJSONB
		}
		sz = 0
		for _, c := range b[1 : 1+n] {
			sz = sz<<8 | int(c)
			if sz < 0 || sz > len(b) {
				return nil, 0, errBadJSONB
			}
		}
		hdr += n
	}
	if sz > len(b)-hdr {
		return nil, 0, errBadJSONB
	}
	payload := b[hdr : hdr+sz]
	total := hdr + sz
	switch typ {
	case jbNull, jbTrue, jbFalse:
		if sz != 0 {
			return nil, 0, errBadJSONB
		}
		switch typ {
		case jbNull:
			return nil, total, nil
		case jbTrue:
			return true, total, nil
		}
		return false, total, nil
	case jbInt, jbInt5, jbFloat, jbFloat5:
		if sz == 0 {
			return nil, 0, errBadJSONB
		}
		v, _, err := parseJSON5(string(payload))
		if err != nil {
			return nil, 0, errBadJSONB
		}
		if f, ok := v.(float64); ok && (typ == jbInt || typ == jbInt5) && f == float64(int64(f)) {
			return int64(f), total, nil
		}
		return v, total, nil
	case jbText, jbTextRaw:
		return string(payload), total, nil
	case jbTextJ, jbText5:
		v, _, err := parseJSON5(`"` + string(payload) + `"`)
		if err != nil {
			return nil, 0, errBadJSONB
		}
		s, ok := v.(string)
		if !ok {
			return nil, 0, errBadJSONB
		}
		return s, total, nil
	case jbArray:
		arr := []any{}
		for off := 0; off < len(payload); {
			v, n, err := decodeJSONBAt(payload[off:])
			if err != nil {
				return nil, 0, err
			}
			arr = append(arr, v)
			off += n
		}
		return arr, total, nil
	case jbObject:
		obj := newJSONObject()
		for off := 0; off < len(payload); {
			k, n, err := decodeJSONBAt(payload[off:])
			if err != nil {
				return nil, 0, err
			}
			ks, ok := k.(string)
			if !ok {
				return nil, 0, errBadJSONB
			}
			off += n
			if off >= len(payload) {
				return nil, 0, errBadJSONB
			}
			v, n, err := decodeJSONBAt(payload[off:])
			if err != nil {
				return nil, 0, err
			}
			obj.set(ks, v)
			off += n
		}
		return obj, total, nil
	}
	return nil, 0, errBadJSONB
}

// jsonDocArg returns the JSON text of a document argument. A BLOB holding
// valid JSONB is rendered as JSON text; anything else is used as text.
func jsonDocArg(v any) string {
	if b, ok := v.([]byte); ok && len(b) > 0 {
		if doc, err := decodeJSONB(b); err == nil {
			return encodeJSON(doc)
		}
	}
	return stringifySQL(v)
}

// callJSONBFunc implements the jsonb_* twins of the JSON functions. They take
// the same arguments and return JSONB where the JSON function returns JSON.
func callJSONBFunc(name string, args []any) (any, bool, error) {
	base, ok := strings.CutPrefix(name, "jsonb")
	if !ok {
		return nil, false, nil
	}
	switch base {
	case "", "_array", "_object", "_insert", "_replace", "_set", "_remove", "_patch":
		v, _, err := callJSONFunc("json"+base, args)
		if err != nil || v == nil {
			return v, true, err
		}
		return jsonTextToJSONB(v), true, nil
	case "_extract":
		if len(args) < 2 {
			return nil, true, errors.New("jsonb_extract expects at least 2 arguments")
		}
		if args[0] == nil {
			return nil, true, nil
		}
		doc, err := parseJSON(jsonDocArg(args[0]))
		if err != nil {
			return nil, true, err
		}
		var results []any
		for _, p := range args[1:] {
			path, err := parseJSONPath(stringifySQL(p))
			if err != nil {
				return nil, true, err
			}
			val, _ := walkJSONPath(doc, path)
			results = append(results, val)
		}
		if len(results) > 1 {
			return encodeJSONB(results), true, nil
		}
		switch results[0].(type) {
		case []any, *jsonObject, map[string]any:
			return encodeJSONB(results[0]), true, nil
		}
		return jsonScalar(results[0]), true, nil
	}
	return nil, false, nil
}

func jsonTextToJSONB(v any) any {
	doc, err := parseJSON(stringifySQL(v))
	if err != nil {
		return v
	}
	return encodeJSONB(doc)
}
