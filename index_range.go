package cqlite

import (
	"bytes"
	"math"
	"strings"

	"github.com/oarkflow/cqlite/internal/catalog"
)

// Secondary-index keys are "<class>:<payload>" with the classes n (NULL),
// b, f (REAL), i (INTEGER), s (TEXT) and x (BLOB). Within i, s and x the
// byte order is the value order. It is not across classes (NULL sorts between
// integers and text), and REAL keys are decimal text, so their byte order is
// not numeric order at all. Range scans therefore read whole classes where the
// order cannot be trusted and return a superset the caller filters with the
// real comparison.

type keySegment struct{ lo, hi []byte }

func classSegment(class byte) keySegment {
	return keySegment{[]byte{class, ':'}, []byte{class, ';'}}
}

// valueClassRank orders SQLite's storage classes: numbers < text < blobs.
func valueClassRank(v any) (int, bool) {
	switch x := v.(type) {
	case int, int64, bool:
		return 0, true
	case float64:
		return 0, !math.IsNaN(x)
	case string:
		return 1, true
	case []byte:
		return 2, true
	}
	return 0, false
}

func floorToInt64(v any) int64 {
	switch x := v.(type) {
	case int:
		return int64(x)
	case int64:
		return x
	case bool:
		if x {
			return 1
		}
		return 0
	case float64:
		f := math.Floor(x)
		if f >= 9.2e18 {
			return math.MaxInt64
		}
		if f <= -9.2e18 {
			return math.MinInt64
		}
		return int64(f)
	}
	return 0
}

func ceilToInt64(v any) int64 {
	if f, ok := v.(float64); ok {
		c := math.Ceil(f)
		if c >= 9.2e18 {
			return math.MaxInt64
		}
		if c <= -9.2e18 {
			return math.MinInt64
		}
		return int64(c)
	}
	return floorToInt64(v)
}

// indexRangeSegments returns ascending key intervals that contain every index
// entry whose value may satisfy start/end. ok is false when the bounds cannot
// be turned into key ranges (the caller then scans the table).
func indexRangeSegments(start, end *rangeBound, collation string) ([]keySegment, bool) {
	startRank, endRank := 0, 2
	if start != nil {
		r, ok := valueClassRank(start.value)
		if !ok {
			return nil, false
		}
		startRank = r
	}
	if end != nil {
		r, ok := valueClassRank(end.value)
		if !ok {
			return nil, false
		}
		endRank = r
	}
	var segs []keySegment
	for rank := startRank; rank <= endRank; rank++ {
		switch rank {
		case 0:
			segs = append(segs, classSegment('b'), classSegment('f'))
			seg := classSegment('i')
			if start != nil && startRank == 0 {
				seg.lo = append([]byte("i:"), encodeInt64Key(floorToInt64(start.value))...)
			}
			if end != nil && endRank == 0 {
				seg.hi = append(append([]byte("i:"), encodeInt64Key(ceilToInt64(end.value))...), 0xff)
			}
			if bytes.Compare(seg.lo, seg.hi) < 0 {
				segs = append(segs, seg)
			}
		case 1:
			seg := classSegment('s')
			if collation == "" || collation == "BINARY" {
				if start != nil && startRank == 1 {
					seg.lo = append([]byte("s:"), start.value.(string)...)
				}
				if end != nil && endRank == 1 {
					seg.hi = append(append([]byte("s:"), end.value.(string)...), 0xff)
				}
			}
			if bytes.Compare(seg.lo, seg.hi) < 0 {
				segs = append(segs, seg)
			}
		case 2:
			seg := classSegment('x')
			if start != nil && startRank == 2 {
				seg.lo = append([]byte("x:"), start.value.([]byte)...)
			}
			if end != nil && endRank == 2 {
				seg.hi = append(append([]byte("x:"), end.value.([]byte)...), 0)
			}
			if bytes.Compare(seg.lo, seg.hi) < 0 {
				segs = append(segs, seg)
			}
		}
	}
	return segs, true
}

func (t *tableData) classPresent(indexName string, class byte) bool {
	if t == nil || t.indexes == nil || t.indexes[indexName] == nil {
		return false
	}
	seg := classSegment(class)
	found := false
	t.indexes[indexName].ViewScan(seg.lo, seg.hi, func(_, _ []byte) bool {
		found = true
		return false
	})
	return found
}

// indexOrderTrusted reports whether reading the index in key order, with NULLs
// moved to the front, yields value order. It does not once the index holds
// REAL or BOOL keys.
func (t *tableData) indexOrderTrusted(indexName string) bool {
	return t != nil && t.indexes != nil && t.indexes[indexName] != nil &&
		!t.classPresent(indexName, 'f') && !t.classPresent(indexName, 'b') &&
		!t.indexes[indexName].Ever(numericTextKey)
}

// numericTextKey reports a TEXT key that reads as a number. ORDER BY compares
// such text numerically (compareValues), which key order does not.
func numericTextKey(key []byte) bool {
	if len(key) < 3 || key[0] != 's' || key[1] != ':' {
		return false
	}
	text := bytes.TrimSpace(key[2:])
	if len(text) == 0 || !strings.ContainsRune("+-.0123456789iInN", rune(text[0])) {
		return false
	}
	_, numeric := asFloat(string(text))
	return numeric
}

// orderedIndexPositions lists every row position of the index in SQLite order
// (NULLs first). Only valid when indexOrderTrusted.
func (t *tableData) orderedIndexPositions(indexName string) []int {
	var out []int
	for _, class := range []byte{'n', 'i', 's', 'x'} {
		seg := classSegment(class)
		out = append(out, t.rangeIndexPositions(indexName, seg.lo, seg.hi)...)
	}
	return out
}

func (t *tableData) rangeSegmentPositions(indexName string, segs []keySegment) []int {
	out := []int{}
	for _, seg := range segs {
		out = append(out, t.rangeIndexPositions(indexName, seg.lo, seg.hi)...)
	}
	return out
}

func (t *tableData) eachRangeSegmentPosition(indexName string, segs []keySegment, fn func(int) bool) bool {
	for _, seg := range segs {
		keep := true
		if !t.eachRangeIndexPosition(indexName, seg.lo, seg.hi, func(pos int) bool {
			keep = fn(pos)
			return keep
		}) {
			return false
		}
		if !keep {
			return true
		}
	}
	return true
}

// rowidRangeBoundsSuperset converts bounds on the integer primary key into a
// half-open rowid interval that contains every match; fractional bounds are
// widened and the caller filters. ok is false for non-numeric bounds.
func rowidRangeBoundsSuperset(start, end *rangeBound) (lo, hi *int64, ok bool) {
	conv := func(b *rangeBound, upper bool) (*int64, bool) {
		if b == nil {
			return nil, true
		}
		if r, ok := valueClassRank(b.value); !ok || r != 0 {
			return nil, false
		}
		var v int64
		if upper {
			v = ceilToInt64(b.value)
			if v < math.MaxInt64 {
				v++ // exclusive
			}
		} else {
			v = floorToInt64(b.value)
		}
		return &v, true
	}
	var ok1, ok2 bool
	lo, ok1 = conv(start, false)
	hi, ok2 = conv(end, true)
	return lo, hi, ok1 && ok2
}

func isPrimaryKeyColumn(t *catalog.Table, col string) bool {
	return col == "rowid" || col == "_rowid_" || col == "oid" || integerPrimaryKeyColumn(t) == col
}

// coerceForColumn applies SQLite comparison affinity to a constant compared
// with a column: text becomes a number for a numeric column when it is well
// formed ("n = '7'" matches 7), and a number becomes text for a TEXT column.
func coerceForColumn(t *catalog.Table, col string, v any) any {
	if v == nil || t == nil {
		return v
	}
	c, _, found := t.Column(col)
	if !found {
		return v
	}
	switch c.Type {
	case catalog.Integer, catalog.Real, catalog.Numeric:
		if str, ok := v.(string); ok {
			if n, ok := wellFormedNumber(str); ok {
				return n
			}
		}
	case catalog.Text:
		switch v.(type) {
		case int, int64, float64:
			return sqliteText(v)
		}
	}
	return v
}

// coerced reports whether coerceForColumn changed from into to. Blobs are
// never converted, and comparing two []byte held in interfaces would panic.
func coerced(from, to any) bool {
	if _, blob := from.([]byte); blob {
		return false
	}
	return from != to
}

func coerceBound(t *catalog.Table, col string, b *rangeBound) *rangeBound {
	if b == nil {
		return nil
	}
	nv := coerceForColumn(t, col, b.value)
	if !coerced(b.value, nv) {
		return b
	}
	return &rangeBound{value: nv, inclusive: b.inclusive}
}

// coerceSimplePlan applies coerceForColumn to a plan's constants. Plans are
// cached and shared, so conditions are copied only when one changes.
func coerceSimplePlan(t *catalog.Table, plan simpleSelectPlan, args []any) simpleSelectPlan {
	var conds []simpleSelectCond
	for i, c := range plan.conds {
		v, ok := simpleSelectCondValue(c, args)
		if !ok || v == nil {
			continue
		}
		nv := coerceForColumn(t, c.col, v)
		if !coerced(v, nv) {
			continue
		}
		if conds == nil {
			conds = append([]simpleSelectCond(nil), plan.conds...)
		}
		conds[i].literal, conds[i].hasParam = nv, false
	}
	if conds != nil {
		plan.conds = conds
	}
	return plan
}

func floatKey(f float64) string {
	if f == 0 {
		f = 0 // -0 and 0 are equal
	}
	return runtimeValueKey(f)
}

// equalityKeys lists the index keys a constant can match on column c. A number
// can be stored as an INTEGER or a REAL key, and 7 = 7.0, so both classes are
// probed unless the column's affinity rules one out (an INTEGER column stores
// integral values as integers).
func equalityKeys(c catalog.Column, found bool, val any) []string {
	var iv int64
	var fv float64
	isInt, isFloat := false, false
	switch x := val.(type) {
	case int:
		iv, isInt = int64(x), true
	case int64:
		iv, isInt = x, true
	case float64:
		fv, isFloat = x, true
	default:
		return []string{runtimeValueKey(val)}
	}
	intCol := found && c.Type == catalog.Integer
	if isFloat {
		if math.IsNaN(fv) {
			return nil
		}
		if fv == math.Trunc(fv) && math.Abs(fv) < 9.2e18 {
			iv, isInt = int64(fv), true
		} else {
			return []string{floatKey(fv)}
		}
	} else {
		fv = float64(iv)
	}
	_ = isInt
	keys := []string{runtimeValueKey(iv)}
	if !intCol && int64(fv) == iv {
		keys = append(keys, floatKey(fv))
	}
	return keys
}

// probeKeys is equalityKeys for the index named: a uniqueness index keys its
// column by valueEqualityKey under the column's collation.
func probeKeys(c catalog.Column, found bool, indexName string, val any) []string {
	if strings.HasPrefix(indexName, uniqueColumnPrefix) {
		return []string{valueEqualityKey(c.Collation, val)}
	}
	return equalityKeys(c, found, val)
}

// lookupEqual returns the positions whose indexed value equals val; it never
// returns nil when the index exists.
func (t *tableData) lookupEqual(tbl *catalog.Table, col, indexName string, val any) []int {
	c, _, found := tbl.Column(col)
	out := []int{}
	for _, k := range probeKeys(c, found, indexName, val) {
		out = append(out, t.lookupIndexPositions(indexName, k)...)
	}
	return out
}

func (t *tableData) eachEqual(tbl *catalog.Table, col, indexName string, val any, fn func(int) bool) {
	c, _, found := tbl.Column(col)
	keep := true
	for _, k := range probeKeys(c, found, indexName, val) {
		t.eachIndexPosition(indexName, k, func(pos int) bool {
			keep = fn(pos)
			return keep
		})
		if !keep {
			return
		}
	}
}

// eachEqualLeading is eachEqual for a composite index whose first column is
// col: every tuple starting with val.
func (t *tableData) eachEqualLeading(tbl *catalog.Table, col, indexName string, val any, fn func(int) bool) {
	c, _, found := tbl.Column(col)
	keep := true
	for _, k := range equalityKeys(c, found, val) {
		t.eachIndexPrefix(indexName, compositeKeyPart(nil, k), func(pos int) bool {
			keep = fn(pos)
			return keep
		})
		if !keep {
			return
		}
	}
}

func (t *tableData) lookupEqualLeading(tbl *catalog.Table, col, indexName string, val any) []int {
	out := []int{}
	t.eachEqualLeading(tbl, col, indexName, val, func(pos int) bool {
		out = append(out, pos)
		return true
	})
	return out
}
