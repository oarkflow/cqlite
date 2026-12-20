package cqlite

import (
	"encoding/json"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
)

// Extended data types beyond SQLite's five storage classes. Any declared
// type name is accepted (SQLite rule) and gets SQLite affinity; the types
// below additionally validate and canonicalize values on write:
//
//	BOOLEAN            0/1 integer (accepts true/false/'true'/'false')
//	UUID               canonical lowercase text, format validated
//	JSON / JSONB       validated JSON text (JSONB canonicalized)
//	VECTOR(n)          JSON array of n numbers, dimension validated
//	ARRAY / type[]     JSON array text
//	DATE/TIME/DATETIME/TIMESTAMP  validated ISO text
//	ENUM('a','b')      member validated (values in DeclType)
//	POINT/GEOMETRY     WKT or JSON coordinate text
//	INET/CIDR          validated IP text
//	DECIMAL(p,s)       exact decimal, stored as canonical text in STRICT
//	                   tables and numeric affinity otherwise
//	SERIAL/BIGSERIAL   auto-incrementing integer
//	INTERVAL, MONEY, XML, BINARY/VARBINARY, BIT: affinity + light checks

func declBase(decl string) string {
	d := strings.ToUpper(strings.TrimSpace(decl))
	if i := strings.Index(d, "("); i >= 0 {
		d = strings.TrimSpace(d[:i])
	}
	return d
}

func declParams(decl string) []string {
	i := strings.Index(decl, "(")
	j := strings.LastIndex(decl, ")")
	if i < 0 || j <= i {
		return nil
	}
	parts := strings.Split(decl[i+1:j], ",")
	for k := range parts {
		parts[k] = strings.TrimSpace(parts[k])
	}
	return parts
}

// strictDeclAllowed reports whether a declared type may appear in a STRICT
// table: SQLite's INT/INTEGER/REAL/TEXT/BLOB/ANY plus the extended types.
func strictDeclAllowed(col catalog.Column) bool {
	if catalog.StrictTypeAllowed(col.Type) {
		return true
	}
	switch declBase(col.DeclType) {
	case "BOOLEAN", "BOOL", "UUID", "JSON", "JSONB", "VECTOR", "ARRAY",
		"DATE", "TIME", "DATETIME", "TIMESTAMP", "ENUM", "POINT",
		"GEOMETRY", "INET", "CIDR", "DECIMAL", "NUMERIC", "INTERVAL",
		"MONEY", "XML", "BINARY", "VARBINARY", "BIT", "SERIAL", "BIGSERIAL":
		return true
	}
	return strings.HasSuffix(declBase(col.DeclType), "[]")
}

// coerceExtended validates/canonicalizes a value for an extended declared
// type. handled=false means ordinary affinity rules apply.
func coerceExtended(col catalog.Column, v any, strict bool) (any, bool, error) {
	base := declBase(col.DeclType)
	switch {
	case base == "BOOLEAN" || base == "BOOL":
		switch x := v.(type) {
		case bool:
			return sqlBool(x), true, nil
		case int64:
			if x == 0 || x == 1 {
				return x, true, nil
			}
			if strict {
				return nil, true, fmt.Errorf("cannot store %d in BOOLEAN column %s", x, col.Name)
			}
			return sqlBool(x != 0), true, nil
		case string:
			switch strings.ToLower(strings.TrimSpace(x)) {
			case "true", "t", "yes", "1":
				return int64(1), true, nil
			case "false", "f", "no", "0":
				return int64(0), true, nil
			}
			return nil, true, fmt.Errorf("invalid BOOLEAN value for column %s: %q", col.Name, x)
		}
		return nil, true, fmt.Errorf("cannot store %T in BOOLEAN column %s", v, col.Name)
	case base == "UUID":
		s, ok := v.(string)
		if !ok {
			if b, isB := v.([]byte); isB && len(b) == 16 {
				return formatUUID(b), true, nil
			}
			return nil, true, fmt.Errorf("cannot store %T in UUID column %s", v, col.Name)
		}
		u, err := parseUUID(s)
		if err != nil {
			return nil, true, fmt.Errorf("invalid UUID for column %s: %q", col.Name, s)
		}
		return u, true, nil
	case base == "JSONB":
		s := sqliteText(v)
		if !validJSONString(s) {
			return nil, true, fmt.Errorf("invalid JSON for column %s", col.Name)
		}
		var doc any
		dec := json.NewDecoder(strings.NewReader(s))
		dec.UseNumber()
		if err := dec.Decode(&doc); err != nil {
			return nil, true, fmt.Errorf("invalid JSON for column %s", col.Name)
		}
		return jsonRender(doc), true, nil
	case base == "VECTOR" || base == "EMBEDDING":
		s := sqliteText(v)
		var elems []float64
		if err := json.Unmarshal([]byte(s), &elems); err != nil {
			return nil, true, fmt.Errorf("invalid VECTOR for column %s: expected JSON array of numbers", col.Name)
		}
		if params := declParams(col.DeclType); len(params) > 0 {
			if dim, err := strconv.Atoi(params[0]); err == nil && dim > 0 && len(elems) != dim {
				return nil, true, fmt.Errorf("VECTOR column %s expects dimension %d, got %d", col.Name, dim, len(elems))
			}
		}
		parts := make([]string, len(elems))
		for i, f := range elems {
			parts[i] = strconv.FormatFloat(f, 'g', -1, 64)
		}
		return "[" + strings.Join(parts, ",") + "]", true, nil
	case base == "ARRAY" || strings.HasSuffix(base, "[]"):
		s := sqliteText(v)
		if !validJSONString(s) {
			return nil, true, fmt.Errorf("invalid ARRAY for column %s: expected JSON array", col.Name)
		}
		var arr []json.RawMessage
		if err := json.Unmarshal([]byte(s), &arr); err != nil {
			return nil, true, fmt.Errorf("invalid ARRAY for column %s: expected JSON array", col.Name)
		}
		return s, true, nil
	case base == "DATE":
		s := sqliteText(v)
		if _, err := time.Parse("2006-01-02", strings.TrimSpace(s)); err != nil {
			return nil, true, fmt.Errorf("invalid DATE for column %s: %q", col.Name, s)
		}
		return strings.TrimSpace(s), true, nil
	case base == "TIME":
		s := strings.TrimSpace(sqliteText(v))
		for _, layout := range []string{"15:04:05", "15:04:05.999999999", "15:04"} {
			if _, err := time.Parse(layout, s); err == nil {
				return s, true, nil
			}
		}
		return nil, true, fmt.Errorf("invalid TIME for column %s: %q", col.Name, s)
	case base == "DATETIME" || base == "TIMESTAMP" || strings.HasPrefix(base, "TIMESTAMP"):
		s := strings.TrimSpace(sqliteText(v))
		for _, layout := range []string{
			"2006-01-02 15:04:05", "2006-01-02 15:04:05.999999999",
			"2006-01-02T15:04:05", time.RFC3339Nano, "2006-01-02",
		} {
			if _, err := time.Parse(layout, s); err == nil {
				return s, true, nil
			}
		}
		return nil, true, fmt.Errorf("invalid %s for column %s: %q", base, col.Name, s)
	case base == "ENUM" || base == "SET":
		s := sqliteText(v)
		members := declParams(col.DeclType)
		if len(members) == 0 {
			return s, true, nil
		}
		if base == "SET" {
			for _, part := range strings.Split(s, ",") {
				if !enumHas(members, strings.TrimSpace(part)) {
					return nil, true, fmt.Errorf("invalid SET value for column %s: %q", col.Name, part)
				}
			}
			return s, true, nil
		}
		if !enumHas(members, s) {
			return nil, true, fmt.Errorf("invalid ENUM value for column %s: %q", col.Name, s)
		}
		return s, true, nil
	case base == "INET" || base == "CIDR" || base == "IP" || base == "IPADDR":
		s := strings.TrimSpace(sqliteText(v))
		if net.ParseIP(s) == nil {
			if _, _, err := net.ParseCIDR(s); err != nil {
				return nil, true, fmt.Errorf("invalid %s for column %s: %q", base, col.Name, s)
			}
		}
		return s, true, nil
	case base == "POINT" || base == "GEOMETRY" || base == "GEOGRAPHY":
		s := strings.TrimSpace(sqliteText(v))
		// GeoJSON objects are validated strictly (coordinate ranges, closed
		// rings) and stored compact; other JSON/WKT keeps the lenient path.
		if cs, isGeoJSON, err := canonicalGeoJSONColumn(s); isGeoJSON {
			if err != nil {
				return nil, true, fmt.Errorf("invalid %s for column %s: %v", base, col.Name, err)
			}
			return cs, true, nil
		}
		if validJSONString(s) {
			return s, true, nil
		}
		upper := strings.ToUpper(s)
		for _, prefix := range []string{"POINT", "LINESTRING", "POLYGON", "MULTIPOINT", "MULTILINESTRING", "MULTIPOLYGON", "GEOMETRYCOLLECTION"} {
			if strings.HasPrefix(upper, prefix) && strings.Contains(s, "(") && strings.HasSuffix(s, ")") {
				return s, true, nil
			}
		}
		return nil, true, fmt.Errorf("invalid %s for column %s: %q", base, col.Name, s)
	case base == "DECIMAL" || base == "NUMERIC" || base == "MONEY":
		if strict {
			s := strings.TrimSpace(sqliteText(v))
			d, err := canonicalDecimal(s, declParams(col.DeclType))
			if err != nil {
				return nil, true, fmt.Errorf("invalid %s for column %s: %q", base, col.Name, s)
			}
			return d, true, nil
		}
		return nil, false, nil
	case base == "SERIAL" || base == "BIGSERIAL" || base == "SMALLSERIAL":
		if i, ok := asInt(v); ok {
			return i, true, nil
		}
		return nil, true, fmt.Errorf("cannot store %T in %s column %s", v, base, col.Name)
	}
	return nil, false, nil
}

func enumHas(members []string, s string) bool {
	for _, m := range members {
		if strings.Trim(m, "'\"") == s {
			return true
		}
	}
	return false
}

func parseUUID(s string) (string, error) {
	t := strings.TrimSpace(strings.Trim(s, "{}"))
	hex := strings.ReplaceAll(t, "-", "")
	if len(hex) != 32 {
		return "", fmt.Errorf("bad length")
	}
	for _, c := range hex {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F') {
			return "", fmt.Errorf("bad hex")
		}
	}
	hex = strings.ToLower(hex)
	return hex[0:8] + "-" + hex[8:12] + "-" + hex[12:16] + "-" + hex[16:20] + "-" + hex[20:32], nil
}

func formatUUID(b []byte) string {
	h := fmt.Sprintf("%x", b)
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

// canonicalDecimal validates and normalizes an exact decimal string,
// applying scale rounding (half away from zero) when declared.
func canonicalDecimal(s string, params []string) (string, error) {
	if s == "" {
		return "", fmt.Errorf("empty")
	}
	neg := false
	if strings.HasPrefix(s, "+") {
		s = s[1:]
	} else if strings.HasPrefix(s, "-") {
		neg = true
		s = s[1:]
	}
	intPart, fracPart := s, ""
	if i := strings.Index(s, "."); i >= 0 {
		intPart, fracPart = s[:i], s[i+1:]
	}
	if intPart == "" && fracPart == "" {
		return "", fmt.Errorf("no digits")
	}
	for _, part := range []string{intPart, fracPart} {
		for _, c := range part {
			if c < '0' || c > '9' {
				return "", fmt.Errorf("bad digit")
			}
		}
	}
	scale := -1
	if len(params) >= 2 {
		if n, err := strconv.Atoi(params[1]); err == nil {
			scale = n
		}
	}
	if scale >= 0 {
		if len(fracPart) > scale {
			roundUp := fracPart[scale] >= '5'
			fracPart = fracPart[:scale]
			if roundUp {
				// Increment the digit string intPart+fracPart.
				digits := []byte(intPart + fracPart)
				carry := true
				for i := len(digits) - 1; i >= 0 && carry; i-- {
					if digits[i] == '9' {
						digits[i] = '0'
					} else {
						digits[i]++
						carry = false
					}
				}
				if carry {
					digits = append([]byte{'1'}, digits...)
				}
				intPart = string(digits[:len(digits)-scale])
				if scale > 0 {
					fracPart = string(digits[len(digits)-scale:])
				}
			}
		}
		for len(fracPart) < scale {
			fracPart += "0"
		}
	}
	intPart = strings.TrimLeft(intPart, "0")
	if intPart == "" {
		intPart = "0"
	}
	out := intPart
	if fracPart != "" {
		out += "." + fracPart
	}
	if neg && out != "0" && strings.Trim(out, "0.") != "" {
		out = "-" + out
	}
	return out, nil
}

// computeGenerated fills GENERATED ALWAYS AS (...) column values from the
// rest of the row. Runs on every write path via validateRow/validateInsertFast.
func computeGenerated(t *catalog.Table, values map[string]any) error {
	for _, col := range t.Columns {
		if col.Generated == "" {
			continue
		}
		expr, err := parseScalarExpr(col.Generated)
		if err != nil {
			return fmt.Errorf("generated column %s: %w", col.Name, err)
		}
		v, err := evalExpr(expr, values, &binder{})
		if err != nil {
			return fmt.Errorf("generated column %s: %w", col.Name, err)
		}
		values[col.Name] = applyAffinity(col, v)
	}
	return nil
}

func parseScalarExpr(sql string) (ast.Expr, error) {
	stmt, release, err := parseViewSelectStatement("SELECT " + sql)
	defer release()
	if err != nil {
		return nil, err
	}
	sel, ok := stmt.(*ast.SelectStmt)
	if !ok || len(sel.Columns) == 0 {
		return nil, fmt.Errorf("not an expression: %s", sql)
	}
	return sel.Columns[0].Expr, nil
}

// exprToSQL renders an AST expression back to SQL text for persistence
// (generated columns, checks). Covers the expression shapes DDL uses.
func exprToSQL(expr ast.Expr) string {
	switch e := expr.(type) {
	case nil:
		return "NULL"
	case *ast.Literal:
		return string(e.Raw)
	case *ast.NullLit:
		return "NULL"
	case *ast.Ident:
		return e.Unquoted
	case *ast.QualifiedIdent:
		var parts []string
		for _, p := range e.Parts {
			parts = append(parts, p.Unquoted)
		}
		return strings.Join(parts, ".")
	case *ast.BinaryExpr:
		return "(" + exprToSQL(e.Left) + " " + binaryOpSQL(e.Op) + " " + exprToSQL(e.Right) + ")"
	case *ast.UnaryExpr:
		return "(" + unaryOpSQL(e.Op) + exprToSQL(e.Expr) + ")"
	case *ast.FuncCall:
		var args []string
		if e.Star {
			args = append(args, "*")
		}
		for _, a := range e.Args {
			args = append(args, exprToSQL(a))
		}
		name := ""
		if e.Name != nil && len(e.Name.Parts) > 0 {
			name = e.Name.Parts[len(e.Name.Parts)-1].Unquoted
		}
		return name + "(" + strings.Join(args, ", ") + ")"
	case *ast.CaseExpr:
		var b strings.Builder
		b.WriteString("CASE")
		if e.Operand != nil {
			b.WriteString(" " + exprToSQL(e.Operand))
		}
		for _, w := range e.Whens {
			b.WriteString(" WHEN " + exprToSQL(w.Cond) + " THEN " + exprToSQL(w.Result))
		}
		if e.Else != nil {
			b.WriteString(" ELSE " + exprToSQL(e.Else))
		}
		b.WriteString(" END")
		return b.String()
	case *ast.CastExpr:
		return "CAST(" + exprToSQL(e.Expr) + " AS " + string(e.Type.Name) + ")"
	case *ast.IsNullExpr:
		if e.Not {
			return "(" + exprToSQL(e.Expr) + " IS NOT NULL)"
		}
		return "(" + exprToSQL(e.Expr) + " IS NULL)"
	case *ast.BetweenExpr:
		not := ""
		if e.Not {
			not = "NOT "
		}
		return "(" + exprToSQL(e.Expr) + " " + not + "BETWEEN " + exprToSQL(e.Lo) + " AND " + exprToSQL(e.Hi) + ")"
	case *ast.InExpr:
		var items []string
		for _, item := range e.List {
			items = append(items, exprToSQL(item))
		}
		not := ""
		if e.Not {
			not = "NOT "
		}
		return "(" + exprToSQL(e.Expr) + " " + not + "IN (" + strings.Join(items, ", ") + "))"
	case *ast.LikeExpr:
		op := "LIKE"
		if e.Glob {
			op = "GLOB"
		}
		if e.Not {
			op = "NOT " + op
		}
		return "(" + exprToSQL(e.Expr) + " " + op + " " + exprToSQL(e.Pattern) + ")"
	case *ast.CollateExpr:
		return "(" + exprToSQL(e.Expr) + " COLLATE " + e.Collation + ")"
	case *ast.IsExpr:
		if e.Not {
			return "(" + exprToSQL(e.Left) + " IS NOT " + exprToSQL(e.Right) + ")"
		}
		return "(" + exprToSQL(e.Left) + " IS " + exprToSQL(e.Right) + ")"
	}
	return "NULL"
}

func binaryOpSQL(op lexer.TokenType) string {
	switch op {
	case lexer.EQ:
		return "="
	case lexer.NEQ:
		return "<>"
	case lexer.LT:
		return "<"
	case lexer.LTE:
		return "<="
	case lexer.GT:
		return ">"
	case lexer.GTE:
		return ">="
	case lexer.PLUS:
		return "+"
	case lexer.MINUS:
		return "-"
	case lexer.STAR:
		return "*"
	case lexer.SLASH:
		return "/"
	case lexer.PERCENT:
		return "%"
	case lexer.DBAR:
		return "||"
	case lexer.AND:
		return "AND"
	case lexer.OR:
		return "OR"
	case lexer.AMPERSAND:
		return "&"
	case lexer.PIPE:
		return "|"
	case lexer.LSHIFT:
		return "<<"
	case lexer.RSHIFT:
		return ">>"
	}
	return "="
}

func unaryOpSQL(op lexer.TokenType) string {
	switch op {
	case lexer.MINUS:
		return "-"
	case lexer.PLUS:
		return "+"
	case lexer.TILDE:
		return "~"
	case lexer.NOT:
		return "NOT "
	}
	return ""
}

var _ = math.NaN
