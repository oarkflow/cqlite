package cqlite

import (
	"errors"
	"fmt"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
	"math"
	"math/big"
	"strconv"
	"strings"

	"github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
)

// SQLite has no boolean storage class: comparisons and logic produce the
// integers 1 and 0, or NULL when the result is unknown (three-valued logic).

func sqlBool(b bool) any {
	if b {
		return int64(1)
	}
	return int64(0)
}

// triState converts a value to SQLite truth: known=false means NULL/unknown.
func triState(v any) (val bool, known bool) {
	if v == nil {
		return false, false
	}
	switch x := v.(type) {
	case bool:
		return x, true
	case int64:
		return x != 0, true
	case int:
		return x != 0, true
	case float64:
		return x != 0, true
	case string:
		f, ok := sqliteNumericPrefix(x) // '1abc' is true, 'abc' is false
		return ok && f != 0, true
	case []byte:
		f, ok := sqliteNumericPrefix(string(x))
		return ok && f != 0, true
	}
	return false, true
}

func sqlAnd(left, right any) any {
	lv, lk := triState(left)
	rv, rk := triState(right)
	if (lk && !lv) || (rk && !rv) {
		return int64(0)
	}
	if !lk || !rk {
		return nil
	}
	return int64(1)
}

func sqlOr(left, right any) any {
	lv, lk := triState(left)
	rv, rk := triState(right)
	if (lk && lv) || (rk && rv) {
		return int64(1)
	}
	if !lk || !rk {
		return nil
	}
	return int64(0)
}

func sqlNot(v any) any {
	val, known := triState(v)
	if !known {
		return nil
	}
	return sqlBool(!val)
}

// storageClass ranks values for SQLite comparison ordering:
// NULL < INTEGER/REAL < TEXT < BLOB.
func storageClass(v any) int {
	switch v.(type) {
	case nil:
		return 0
	case int, int64, float64, bool:
		return 1
	case string:
		return 2
	case []byte:
		return 3
	}
	return 2
}

// compareSQLite compares two non-NULL values with SQLite storage-class
// ordering and no affinity conversion (affinity is applied by callers that
// know a column is involved). Returns ok=false only for NULL operands.
func compareSQLite(left, right any, collate string) (int, bool) {
	if left == nil || right == nil {
		return 0, false
	}
	lc, rc := storageClass(left), storageClass(right)
	if lc != rc {
		if lc < rc {
			return -1, true
		}
		return 1, true
	}
	switch lc {
	case 1:
		lf, _ := asFloat(left)
		rf, _ := asFloat(right)
		// Exact integer comparison when both are integers.
		if li, lok := exactInt(left); lok {
			if ri, rok := exactInt(right); rok {
				switch {
				case li < ri:
					return -1, true
				case li > ri:
					return 1, true
				}
				return 0, true
			}
		}
		switch {
		case lf < rf:
			return -1, true
		case lf > rf:
			return 1, true
		}
		return 0, true
	case 2:
		ls, rs := sqliteText(left), sqliteText(right)
		switch strings.ToUpper(collate) {
		case decimalCollation:
			if c, ok := compareDecimalText(ls, rs); ok {
				return c, true
			}
		case "NOCASE":
			ls, rs = asciiLower(ls), asciiLower(rs)
		case "RTRIM":
			ls, rs = strings.TrimRight(ls, " "), strings.TrimRight(rs, " ")
		}
		return strings.Compare(ls, rs), true
	default:
		lb, _ := left.([]byte)
		rb, _ := right.([]byte)
		return compareBytes(lb, rb), true
	}
}

func exactInt(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int64:
		return x, true
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	}
	return 0, false
}

func compareBytes(a, b []byte) int {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] != b[i] {
			if a[i] < b[i] {
				return -1
			}
			return 1
		}
	}
	switch {
	case len(a) < len(b):
		return -1
	case len(a) > len(b):
		return 1
	}
	return 0
}

func asciiLower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + 32
		}
	}
	return string(b)
}

// sqliteText renders a value the way SQLite converts it to TEXT.
func sqliteText(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	case bool:
		if x {
			return "1"
		}
		return "0"
	case int:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return sqliteRealText(x)
	default:
		return fmt.Sprint(v)
	}
}

// sqliteRealText formats a REAL like SQLite's %!.15g rendering.
func sqliteRealText(f float64) string {
	if math.IsInf(f, 1) {
		return "Inf"
	}
	if math.IsInf(f, -1) {
		return "-Inf"
	}
	s := strconv.FormatFloat(f, 'g', 15, 64)
	if !strings.ContainsAny(s, ".eE") {
		s += ".0"
	} else if e := strings.IndexByte(s, 'e'); e >= 0 && !strings.Contains(s, ".") {
		s = s[:e] + ".0" + s[e:] // SQLite prints 1.0e+20
	}
	return s
}

// castAffinity returns the SQLite affinity for a CAST target type name.
func castAffinity(typeName string) string {
	t := strings.ToUpper(typeName)
	switch {
	case strings.Contains(t, "INT"):
		return "INTEGER"
	case strings.Contains(t, "CHAR"), strings.Contains(t, "CLOB"), strings.Contains(t, "TEXT"):
		return "TEXT"
	case strings.Contains(t, "BLOB"), t == "":
		return "BLOB"
	case strings.Contains(t, "REAL"), strings.Contains(t, "FLOA"), strings.Contains(t, "DOUB"):
		return "REAL"
	default:
		return "NUMERIC"
	}
}

// castValue implements CAST(expr AS type) with SQLite conversion rules:
// text parses by longest valid prefix, reals truncate toward zero for
// INTEGER, and BLOB affinity converts through the text representation.
func castValue(v any, typeName string) any {
	if v == nil {
		return nil
	}
	switch castAffinity(typeName) {
	case "INTEGER":
		switch x := v.(type) {
		case int64:
			return x
		case int:
			return int64(x)
		case bool:
			if x {
				return int64(1)
			}
			return int64(0)
		case float64:
			return floatToIntClamp(x)
		case string:
			return parseIntPrefix(x)
		case []byte:
			return parseIntPrefix(string(x))
		}
	case "REAL":
		switch x := v.(type) {
		case float64:
			return x
		case int64:
			return float64(x)
		case int:
			return float64(x)
		case bool:
			if x {
				return float64(1)
			}
			return float64(0)
		case string:
			return parseRealPrefix(x)
		case []byte:
			return parseRealPrefix(string(x))
		}
	case "TEXT":
		return sqliteText(v)
	case "BLOB":
		switch x := v.(type) {
		case []byte:
			return x
		default:
			return []byte(sqliteText(v))
		}
	case "NUMERIC":
		switch x := v.(type) {
		case int64, int:
			return v
		case bool:
			if x {
				return int64(1)
			}
			return int64(0)
		case float64:
			if x == math.Trunc(x) && !math.IsInf(x, 0) {
				if i := floatToIntClamp(x); float64(i) == x {
					return i
				}
			}
			return x
		case string:
			return parseNumericPrefix(x)
		case []byte:
			return parseNumericPrefix(string(x))
		}
	}
	return v
}

func floatToIntClamp(f float64) int64 {
	if math.IsNaN(f) {
		return 0
	}
	if f >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	if f <= float64(math.MinInt64) {
		return math.MinInt64
	}
	return int64(f)
}

// parseIntPrefix parses the longest integer prefix, SQLite CAST style.
func parseIntPrefix(s string) int64 {
	s = strings.TrimLeft(s, " \t\n\r")
	neg := false
	if strings.HasPrefix(s, "+") {
		s = s[1:]
	} else if strings.HasPrefix(s, "-") {
		neg = true
		s = s[1:]
	}
	end := 0
	for end < len(s) && s[end] >= '0' && s[end] <= '9' {
		end++
	}
	if end == 0 {
		return 0
	}
	n, err := strconv.ParseInt(s[:end], 10, 64)
	if err != nil {
		if neg {
			return math.MinInt64
		}
		return math.MaxInt64
	}
	if neg {
		return -n
	}
	return n
}

// parseRealPrefix parses the longest real prefix, SQLite CAST style.
func parseRealPrefix(s string) float64 {
	t := strings.TrimLeft(s, " \t\n\r")
	end := 0
	if end < len(t) && (t[end] == '+' || t[end] == '-') {
		end++
	}
	digits := false
	for end < len(t) && t[end] >= '0' && t[end] <= '9' {
		end++
		digits = true
	}
	if end < len(t) && t[end] == '.' {
		end++
		for end < len(t) && t[end] >= '0' && t[end] <= '9' {
			end++
			digits = true
		}
	}
	if !digits {
		return 0
	}
	if end < len(t) && (t[end] == 'e' || t[end] == 'E') {
		j := end + 1
		if j < len(t) && (t[j] == '+' || t[j] == '-') {
			j++
		}
		k := j
		for k < len(t) && t[k] >= '0' && t[k] <= '9' {
			k++
		}
		if k > j {
			end = k
		}
	}
	f, err := strconv.ParseFloat(t[:end], 64)
	if err != nil {
		return 0
	}
	return f
}

func parseNumericPrefix(s string) any {
	f := parseRealPrefix(s)
	if f == math.Trunc(f) && !strings.ContainsAny(strings.TrimSpace(s), ".eE") {
		return parseIntPrefix(s)
	}
	if f == math.Trunc(f) {
		if i := floatToIntClamp(f); float64(i) == f {
			return i
		}
	}
	return f
}

// decimalCollation orders the canonical text that DECIMAL, NUMERIC and MONEY
// columns of STRICT tables store by its numeric value.
const decimalCollation = "DECIMAL"

// storesDecimalText reports such a column. STRICT is visible here as the Text
// storage type: outside STRICT these declarations have NUMERIC affinity.
func storesDecimalText(c catalog.Column) bool {
	switch declBase(c.DeclType) {
	case "DECIMAL", "NUMERIC", "MONEY":
		return c.Type == catalog.Text
	}
	return false
}

func compareDecimalText(a, b string) (int, bool) {
	x, xok := new(big.Rat).SetString(a)
	y, yok := new(big.Rat).SetString(b)
	if !xok || !yok {
		return 0, false
	}
	return x.Cmp(y), true
}

// compareForSort orders values for ORDER BY: NULLs first ascending, last
// descending, unless NULLS FIRST/LAST overrides.
func compareForSort(lv, rv any, desc bool, nullsFirst *bool, _ ...any) int {
	if lv == nil || rv == nil {
		if lv == nil && rv == nil {
			return 0
		}
		nullFirst := !desc
		if nullsFirst != nil {
			nullFirst = *nullsFirst
		}
		if lv == nil {
			if nullFirst {
				return -1
			}
			return 1
		}
		if nullFirst {
			return 1
		}
		return -1
	}
	c, _ := compareSQLite(lv, rv, "BINARY")
	if desc {
		return -c
	}
	return c
}

// jsonValueRender renders a SQL value as a JSON fragment.
func jsonValueRender(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case bool:
		if x {
			return "true"
		}
		return "false"
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	case string:
		// Already-JSON text stays embedded when it parses as object/array.
		t := strings.TrimSpace(x)
		if strings.HasPrefix(t, "{") || strings.HasPrefix(t, "[") {
			return t
		}
		return strconv.Quote(x)
	case []byte:
		return strconv.Quote(string(x))
	default:
		return strconv.Quote(fmt.Sprint(v))
	}
}

// columnAffinityOf returns the affinity of the column an expression names.
func columnAffinityOf(tables []*catalog.Table, expr ast.Expr) string {
	col := exprColumnName(expr)
	if col == "" {
		return ""
	}
	for _, t := range tables {
		if c, _, ok := t.Column(col); ok {
			switch c.Type {
			case catalog.Integer, catalog.Real, catalog.Numeric:
				return "NUMERIC"
			case catalog.Text, catalog.JSON:
				return "TEXT"
			case catalog.Blob:
				return "BLOB"
			default:
				return "NONE"
			}
		}
	}
	return ""
}

// applyComparisonAffinity implements SQLite comparison affinity: when one
// operand is a column with numeric affinity and the other is text, the text
// converts if it is a well-formed number; text affinity converts the other
// operand to text. BLOB/no affinity leaves both alone.
func applyComparisonAffinity(tables []*catalog.Table, leftExpr ast.Expr, left any, rightExpr ast.Expr, right any) (any, any) {
	la := columnAffinityOf(tables, leftExpr)
	ra := columnAffinityOf(tables, rightExpr)
	convert := func(aff string, v any) any {
		switch aff {
		case "NUMERIC":
			if str, ok := v.(string); ok {
				if n, ok := wellFormedNumber(str); ok {
					return n
				}
			}
		case "TEXT":
			switch v.(type) {
			case int, int64, float64:
				return sqliteText(v)
			}
		}
		return v
	}
	if la == "NUMERIC" || la == "TEXT" {
		right = convert(la, right)
	}
	if ra == "NUMERIC" || ra == "TEXT" {
		left = convert(ra, left)
	}
	return left, right
}

// wellFormedNumber parses text that is entirely a number (SQLite affinity
// conversion only applies to well-formed numeric text).
func wellFormedNumber(s string) (any, bool) {
	t := strings.TrimSpace(s)
	if t == "" {
		return nil, false
	}
	if i, err := strconv.ParseInt(t, 10, 64); err == nil {
		return i, true
	}
	if f, err := strconv.ParseFloat(t, 64); err == nil {
		// Reject hex/inf/nan spellings SQLite would not convert.
		lt := strings.ToLower(t)
		if strings.ContainsAny(lt, "x") || strings.Contains(lt, "inf") || strings.Contains(lt, "nan") {
			return nil, false
		}
		return f, true
	}
	return nil, false
}

// ---- row values ------------------------------------------------------------

// rowValue is the runtime value of a (a, b, ...) expression. It exists only
// while an expression is evaluated: comparisons and IN consume it, and a row
// value that reaches a result column is an error.
type rowValue []any

var errRowValueMisused = errors.New("row value misused")

// rowEquals compares two row values element-wise with SQL three-valued logic:
// a pair that is definitely unequal makes the rows unequal; otherwise a NULL
// anywhere makes the answer unknown.
func rowEquals(a, b rowValue, collate string) (equal, known bool, err error) {
	if len(a) != len(b) {
		return false, false, errRowValueMisused
	}
	unknown := false
	for i := range a {
		if a[i] == nil || b[i] == nil {
			unknown = true
			continue
		}
		c, ok := compareSQLite(a[i], b[i], collate)
		if !ok || c != 0 {
			return false, true, nil
		}
	}
	return !unknown, !unknown, nil
}

// rowCompare evaluates a row-value comparison. Ordering is lexicographic and
// stops at the first element that differs; a NULL met before that is unknown.
func rowCompare(left, right any, op lexer.TokenType, collate string) (any, error) {
	a, aok := left.(rowValue)
	b, bok := right.(rowValue)
	if !aok || !bok {
		return nil, errRowValueMisused
	}
	if len(a) != len(b) {
		return nil, errRowValueMisused
	}
	switch op {
	case lexer.EQ, lexer.NEQ:
		eq, known, err := rowEquals(a, b, collate)
		if err != nil {
			return nil, err
		}
		if !known {
			return nil, nil
		}
		return sqlBool(eq == (op == lexer.EQ)), nil
	case lexer.LT, lexer.LTE, lexer.GT, lexer.GTE:
		for i := range a {
			if a[i] == nil || b[i] == nil {
				return nil, nil
			}
			c, ok := compareSQLite(a[i], b[i], collate)
			if !ok {
				return nil, nil
			}
			if c == 0 {
				continue
			}
			switch op {
			case lexer.LT, lexer.LTE:
				return sqlBool(c < 0), nil
			default:
				return sqlBool(c > 0), nil
			}
		}
		return sqlBool(op == lexer.LTE || op == lexer.GTE), nil
	}
	return nil, errRowValueMisused
}

// isBlob reports whether v is a BLOB value.
func isBlob(v any) bool {
	_, ok := v.([]byte)
	return ok
}
