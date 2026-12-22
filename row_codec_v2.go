package cqlite

import (
	"encoding/binary"
	"errors"
	"math"

	"github.com/oarkflow/cqlite/internal/catalog"
)

// Row codec v2: compact varint encoding with stable column IDs.
//
//	"CQR2" | zigzag(rowid) | uvarint(created) | uvarint(deleted) |
//	uvarint(valueCount) | { uvarint(columnID) tag payload }*
//
// Tags: 0 null, 1 integer (zigzag varint), 2 real (8B LE), 3 text, 4 blob
// (uvarint length + bytes). Trailing NULLs are elided. Decoding maps values
// by column ID, so added columns read as NULL, dropped columns are ignored,
// and renames keep their data. v1 and legacy JSON rows remain readable.
const rowCodecV2Magic = "CQR2"

func encodeRowVersionV2(schema *catalog.Table, row rowVersion) ([]byte, error) {
	size, err := encodedRowVersionSize(schema, row)
	if err != nil {
		return nil, err
	}
	return appendRowVersionV2(make([]byte, 0, size), schema, row)
}

// appendRowVersionV2 is encodeRowVersionV2 appending to dst, so encoders
// that already hold an output buffer (the delta WAL) pay no per-row
// allocation and no second copy of the encoded row. On error dst is
// returned unchanged in length (its spare capacity may hold partial data).
func appendRowVersionV2(dst []byte, schema *catalog.Table, row rowVersion) ([]byte, error) {
	schema.EnsureColumnIDs()
	row.ensurePositioned(schema)
	values := row.positionedValues()
	last := len(schema.Columns) - 1
	for last >= 0 && (last >= len(values) || values[last] == nil) {
		last--
	}
	start := len(dst)
	dst = append(dst, rowCodecV2Magic...)
	dst = binary.AppendVarint(dst, row.RowID)
	dst = binary.AppendUvarint(dst, row.Created)
	dst = binary.AppendUvarint(dst, row.Deleted)
	dst = binary.AppendUvarint(dst, uint64(last+1))
	for i := 0; i <= last; i++ {
		dst = binary.AppendUvarint(dst, uint64(schema.Columns[i].ID))
		var err error
		dst, err = appendRowValueV2(dst, values[i])
		if err != nil {
			return dst[:start], err
		}
	}
	return dst, nil
}

// encodedRowVersionSize is the exact length appendRowVersionV2 will
// produce, with the same errors, so length-prefixed encoders can write
// the prefix first instead of encoding to a scratch buffer and copying.
func encodedRowVersionSize(schema *catalog.Table, row rowVersion) (int, error) {
	schema.EnsureColumnIDs()
	row.ensurePositioned(schema)
	values := row.positionedValues()
	last := len(schema.Columns) - 1
	for last >= 0 && (last >= len(values) || values[last] == nil) {
		last--
	}
	size := len(rowCodecV2Magic) + varintSize(row.RowID) +
		uvarintSize(row.Created) + uvarintSize(row.Deleted) +
		uvarintSize(uint64(last+1))
	for i := 0; i <= last; i++ {
		n, err := encodedRowValueSize(values[i])
		if err != nil {
			return 0, err
		}
		size += uvarintSize(uint64(schema.Columns[i].ID)) + n
	}
	return size, nil
}

func uvarintSize(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

func varintSize(v int64) int {
	return uvarintSize(uint64(v<<1) ^ uint64(v>>63))
}

func encodedRowValueSize(value any) (int, error) {
	switch v := value.(type) {
	case nil:
		return 1, nil
	case bool:
		return 2, nil // tag + one-byte zigzag 0/1
	case int:
		return 1 + varintSize(int64(v)), nil
	case int8:
		return 1 + varintSize(int64(v)), nil
	case int16:
		return 1 + varintSize(int64(v)), nil
	case int32:
		return 1 + varintSize(int64(v)), nil
	case int64:
		return 1 + varintSize(v), nil
	case uint:
		if uint64(v) > math.MaxInt64 {
			return 0, errors.New("unsigned integer exceeds INTEGER range")
		}
		return 1 + varintSize(int64(v)), nil
	case uint8:
		return 1 + varintSize(int64(v)), nil
	case uint16:
		return 1 + varintSize(int64(v)), nil
	case uint32:
		return 1 + varintSize(int64(v)), nil
	case uint64:
		if v > math.MaxInt64 {
			return 0, errors.New("unsigned integer exceeds INTEGER range")
		}
		return 1 + varintSize(int64(v)), nil
	case float32, float64:
		return 9, nil
	case string:
		return 1 + uvarintSize(uint64(len(v))) + len(v), nil
	case []byte:
		if v == nil {
			return 1, nil
		}
		return 1 + uvarintSize(uint64(len(v))) + len(v), nil
	default:
		return 0, errors.New("unsupported row value type for codec v2")
	}
}

func appendRowValueV2(dst []byte, value any) ([]byte, error) {
	switch v := value.(type) {
	case nil:
		return append(dst, rowValueNull), nil
	case bool:
		if v {
			return binary.AppendVarint(append(dst, rowValueInteger), 1), nil
		}
		return binary.AppendVarint(append(dst, rowValueInteger), 0), nil
	case int:
		return binary.AppendVarint(append(dst, rowValueInteger), int64(v)), nil
	case int8:
		return binary.AppendVarint(append(dst, rowValueInteger), int64(v)), nil
	case int16:
		return binary.AppendVarint(append(dst, rowValueInteger), int64(v)), nil
	case int32:
		return binary.AppendVarint(append(dst, rowValueInteger), int64(v)), nil
	case int64:
		return binary.AppendVarint(append(dst, rowValueInteger), v), nil
	case uint:
		if uint64(v) > math.MaxInt64 {
			return dst, errors.New("unsigned integer exceeds INTEGER range")
		}
		return binary.AppendVarint(append(dst, rowValueInteger), int64(v)), nil
	case uint8:
		return binary.AppendVarint(append(dst, rowValueInteger), int64(v)), nil
	case uint16:
		return binary.AppendVarint(append(dst, rowValueInteger), int64(v)), nil
	case uint32:
		return binary.AppendVarint(append(dst, rowValueInteger), int64(v)), nil
	case uint64:
		if v > math.MaxInt64 {
			return dst, errors.New("unsigned integer exceeds INTEGER range")
		}
		return binary.AppendVarint(append(dst, rowValueInteger), int64(v)), nil
	case float32:
		dst = append(dst, rowValueReal)
		return binary.LittleEndian.AppendUint64(dst, math.Float64bits(float64(v))), nil
	case float64:
		dst = append(dst, rowValueReal)
		return binary.LittleEndian.AppendUint64(dst, math.Float64bits(v)), nil
	case string:
		dst = append(dst, rowValueText)
		dst = binary.AppendUvarint(dst, uint64(len(v)))
		return append(dst, v...), nil
	case []byte:
		if v == nil {
			return append(dst, rowValueNull), nil
		}
		dst = append(dst, rowValueBlob)
		dst = binary.AppendUvarint(dst, uint64(len(v)))
		return append(dst, v...), nil
	default:
		// The engine normalizes values to storage classes before
		// persistence, so anything else is a bug worth surfacing.
		return dst, errors.New("unsupported row value type for codec v2")
	}
}

func decodeRowVersionV2(schema *catalog.Table, data []byte, includeValues bool) (rowVersion, error) {
	schema.EnsureColumnIDs()
	rest := data[len(rowCodecV2Magic):]
	next := func() (uint64, error) {
		v, n := binary.Uvarint(rest)
		if n <= 0 {
			return 0, errors.New("truncated row codec v2 varint")
		}
		rest = rest[n:]
		return v, nil
	}
	nextZ := func() (int64, error) {
		v, n := binary.Varint(rest)
		if n <= 0 {
			return 0, errors.New("truncated row codec v2 varint")
		}
		rest = rest[n:]
		return v, nil
	}
	row := rowVersion{Pos: make([]any, len(schema.Columns))}
	var err error
	if row.RowID, err = nextZ(); err != nil {
		return rowVersion{}, err
	}
	if row.Created, err = next(); err != nil {
		return rowVersion{}, err
	}
	if row.Deleted, err = next(); err != nil {
		return rowVersion{}, err
	}
	count, err := next()
	if err != nil {
		return rowVersion{}, err
	}
	if count > 100000 {
		return rowVersion{}, errors.New("row codec v2 value count too large")
	}
	for i := uint64(0); i < count; i++ {
		colID, err := next()
		if err != nil {
			return rowVersion{}, err
		}
		if len(rest) < 1 {
			return rowVersion{}, errors.New("truncated row codec v2 value")
		}
		tag := rest[0]
		rest = rest[1:]
		var value any
		switch tag {
		case rowValueNull:
		case rowValueInteger:
			v, err := nextZ()
			if err != nil {
				return rowVersion{}, err
			}
			value = v
		case rowValueReal:
			if len(rest) < 8 {
				return rowVersion{}, errors.New("truncated row codec v2 real")
			}
			value = math.Float64frombits(binary.LittleEndian.Uint64(rest[:8]))
			rest = rest[8:]
		case rowValueText, rowValueBlob:
			n, err := next()
			if err != nil {
				return rowVersion{}, err
			}
			if n > uint64(len(rest)) {
				return rowVersion{}, errors.New("invalid row codec v2 length")
			}
			if tag == rowValueText {
				value = string(rest[:n])
			} else {
				value = cloneSQLiteBlob(rest[:n])
			}
			rest = rest[n:]
		default:
			return rowVersion{}, errors.New("unknown row codec v2 value tag")
		}
		if idx, ok := schema.ColumnByID(uint32(colID)); ok {
			row.Pos[idx] = value
		}
		// Unknown column IDs are dropped-column data: skip silently.
	}
	if len(rest) != 0 {
		return rowVersion{}, errors.New("trailing row codec v2 bytes")
	}
	if includeValues {
		row.ensureValues(schema)
	}
	return row, nil
}
