package cqlite

import (
	"bytes"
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
	schema.EnsureColumnIDs()
	row.ensurePositioned(schema)
	values := row.positionedValues()
	last := len(schema.Columns) - 1
	for last >= 0 && (last >= len(values) || values[last] == nil) {
		last--
	}
	var buf bytes.Buffer
	buf.WriteString(rowCodecV2Magic)
	var tmp [binary.MaxVarintLen64]byte
	putU := func(v uint64) {
		n := binary.PutUvarint(tmp[:], v)
		buf.Write(tmp[:n])
	}
	putZ := func(v int64) {
		n := binary.PutVarint(tmp[:], v)
		buf.Write(tmp[:n])
	}
	putZ(row.RowID)
	putU(row.Created)
	putU(row.Deleted)
	putU(uint64(last + 1))
	for i := 0; i <= last; i++ {
		putU(uint64(schema.Columns[i].ID))
		if err := encodeRowValueV2(&buf, values[i]); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

func encodeRowValueV2(buf *bytes.Buffer, value any) error {
	var tmp [binary.MaxVarintLen64]byte
	putZ := func(v int64) {
		n := binary.PutVarint(tmp[:], v)
		buf.Write(tmp[:n])
	}
	switch v := value.(type) {
	case nil:
		buf.WriteByte(rowValueNull)
	case bool:
		buf.WriteByte(rowValueInteger)
		if v {
			putZ(1)
		} else {
			putZ(0)
		}
	case int:
		buf.WriteByte(rowValueInteger)
		putZ(int64(v))
	case int8:
		buf.WriteByte(rowValueInteger)
		putZ(int64(v))
	case int16:
		buf.WriteByte(rowValueInteger)
		putZ(int64(v))
	case int32:
		buf.WriteByte(rowValueInteger)
		putZ(int64(v))
	case int64:
		buf.WriteByte(rowValueInteger)
		putZ(v)
	case uint:
		if uint64(v) > math.MaxInt64 {
			return errors.New("unsigned integer exceeds INTEGER range")
		}
		buf.WriteByte(rowValueInteger)
		putZ(int64(v))
	case uint8:
		buf.WriteByte(rowValueInteger)
		putZ(int64(v))
	case uint16:
		buf.WriteByte(rowValueInteger)
		putZ(int64(v))
	case uint32:
		buf.WriteByte(rowValueInteger)
		putZ(int64(v))
	case uint64:
		if v > math.MaxInt64 {
			return errors.New("unsigned integer exceeds INTEGER range")
		}
		buf.WriteByte(rowValueInteger)
		putZ(int64(v))
	case float32:
		buf.WriteByte(rowValueReal)
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], math.Float64bits(float64(v)))
		buf.Write(b[:])
	case float64:
		buf.WriteByte(rowValueReal)
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], math.Float64bits(v))
		buf.Write(b[:])
	case string:
		buf.WriteByte(rowValueText)
		n := binary.PutUvarint(tmp[:], uint64(len(v)))
		buf.Write(tmp[:n])
		buf.WriteString(v)
	case []byte:
		if v == nil {
			buf.WriteByte(rowValueNull)
			return nil
		}
		buf.WriteByte(rowValueBlob)
		n := binary.PutUvarint(tmp[:], uint64(len(v)))
		buf.Write(tmp[:n])
		buf.Write(v)
	default:
		// Fall back to the v1 encoder's normalization (json.Number etc.)
		// by re-encoding through a one-value v1 buffer is overkill; the
		// engine normalizes values to storage classes before persistence,
		// so anything else is a bug worth surfacing.
		return errors.New("unsupported row value type for codec v2")
	}
	return nil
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
