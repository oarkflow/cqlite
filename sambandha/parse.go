package sambandha

import (
	"database/sql"
	"fmt"
	"reflect"
	"strconv"
	"strings"

	cqlite "github.com/oarkflow/cqlite"
)

type tok struct {
	kind string // ident, string, number, sym, param
	val  string
}

func lex(s string) ([]tok, error) {
	var out []tok
	i := 0
	for i < len(s) {
		c := s[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == '-' && i+1 < len(s) && s[i+1] == '-':
			for i < len(s) && s[i] != '\n' {
				i++
			}
		case c == '\'':
			j := i + 1
			var b strings.Builder
			for {
				if j >= len(s) {
					return nil, fmt.Errorf("unterminated string")
				}
				if s[j] == '\'' {
					if j+1 < len(s) && s[j+1] == '\'' {
						b.WriteByte('\'')
						j += 2
						continue
					}
					break
				}
				b.WriteByte(s[j])
				j++
			}
			out = append(out, tok{"string", b.String()})
			i = j + 1
		case c >= '0' && c <= '9':
			j := i
			for j < len(s) && (s[j] >= '0' && s[j] <= '9' || s[j] == '.') {
				j++
			}
			out = append(out, tok{"number", s[i:j]})
			i = j
		case c == '?':
			out = append(out, tok{"param", "?"})
			i++
		case isIdentStart(c):
			j := i
			for j < len(s) && isIdentChar(s[j]) {
				j++
			}
			out = append(out, tok{"ident", s[i:j]})
			i = j
		default:
			two := ""
			if i+1 < len(s) {
				two = s[i : i+2]
			}
			if two == ">=" || two == "<=" || two == "!=" || two == "<>" || two == "->" || two == "==" {
				out = append(out, tok{"sym", two})
				i += 2
			} else if strings.ContainsRune("{}()[],:;.=<>+-*/", rune(c)) {
				out = append(out, tok{"sym", string(c)})
				i++
			} else {
				return nil, fmt.Errorf("unexpected character %q", c)
			}
		}
	}
	return out, nil
}
func isIdentStart(c byte) bool { return c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' }
func isIdentChar(c byte) bool  { return isIdentStart(c) || c >= '0' && c <= '9' }

type parser struct {
	toks       []tok
	pos        int
	params     []any
	pi         int
	fieldArena []fieldVal
	objArena   []objVal
	objCount   int
}

func (p *parser) peek() tok {
	if p.pos >= len(p.toks) {
		return tok{"eof", ""}
	}
	return p.toks[p.pos]
}
func (p *parser) next() tok { t := p.peek(); p.pos++; return t }
func (p *parser) kw(word string) bool {
	t := p.peek()
	return t.kind == "ident" && strings.EqualFold(t.val, word)
}
func (p *parser) eatKw(word string) bool {
	if p.kw(word) {
		p.pos++
		return true
	}
	return false
}
func (p *parser) sym(s string) bool { t := p.peek(); return t.kind == "sym" && t.val == s }
func (p *parser) eatSym(s string) bool {
	if p.sym(s) {
		p.pos++
		return true
	}
	return false
}
func (p *parser) expectSym(s string) error {
	if !p.eatSym(s) {
		return fmt.Errorf("expected %q, got %q", s, p.peek().val)
	}
	return nil
}
func (p *parser) ident() (string, error) {
	t := p.next()
	if t.kind != "ident" {
		return "", fmt.Errorf("expected identifier, got %q", t.val)
	}
	return t.val, nil
}

// ---- values ----
type objVal struct {
	Kind   string
	Merge  bool
	Ref    bool // Kind(field = literal)
	RefFld string
	RefVal any
	Fields []fieldVal
}
type fieldVal struct {
	Name string
	Val  any // literal, *objVal, []any, pathExpr
}
type pathExpr struct{ Parts []string }

// nextPositional returns the value bound to the next ?. Named arguments do not
// consume positional placeholders.
func (p *parser) nextPositional() (any, error) {
	for p.pi < len(p.params) {
		switch p.params[p.pi].(type) {
		case cqlite.NamedArg, sql.NamedArg:
			p.pi++
			continue
		}
		break
	}
	if p.pi >= len(p.params) {
		return nil, fmt.Errorf("missing parameter %d", p.pi+1)
	}
	v := p.params[p.pi]
	p.pi++
	return normalize(v), nil
}

func (p *parser) parseValue() (any, error) {
	t := p.peek()
	switch {
	case t.kind == "string":
		p.pos++
		return t.val, nil
	case t.kind == "number":
		p.pos++
		if strings.Contains(t.val, ".") {
			return Decimal(t.val), nil
		}
		n, err := strconv.ParseInt(t.val, 10, 64)
		if err != nil {
			return nil, err
		}
		return n, nil
	case t.kind == "param":
		p.pos++
		return p.nextPositional()
	case p.sym(":"):
		p.pos++
		name, err := p.ident()
		if err != nil {
			return nil, fmt.Errorf("named parameter: %w", err)
		}
		for _, arg := range p.params {
			if value, ok := lookupNamed(reflect.ValueOf(arg), name, 0); ok {
				return normalize(value), nil
			}
		}
		return nil, fmt.Errorf("missing named parameter :%s", name)
	case p.sym("-"):
		p.pos++
		v, err := p.parseValue()
		if err != nil {
			return nil, err
		}
		switch x := v.(type) {
		case int64:
			return -x, nil
		case Decimal:
			return Decimal("-" + string(x)), nil
		}
		return nil, fmt.Errorf("cannot negate %v", v)
	case p.sym("["):
		p.pos++
		var arr []any
		if !p.sym("]") {
			for {
				v, err := p.parseValue()
				if err != nil {
					return nil, err
				}
				arr = append(arr, v)
				if !p.eatSym(",") {
					break
				}
			}
		}
		if err := p.expectSym("]"); err != nil {
			return nil, err
		}
		return arr, nil
	case p.sym("{"):
		return p.parseObj("")
	case t.kind == "ident":
		switch {
		case p.kw("true"):
			p.pos++
			return true, nil
		case p.kw("false"):
			p.pos++
			return false, nil
		case p.kw("DATE") || p.kw("DATETIME"):
			p.pos++
			value, err := p.parseValue()
			if err != nil {
				return nil, err
			}
			s, ok := value.(string)
			if !ok {
				return nil, fmt.Errorf("expected date string")
			}
			return s, nil
		case p.kw("MERGE"):
			p.pos++
			name, err := p.ident()
			if err != nil {
				return nil, err
			}
			o, err := p.parseObj(name)
			if err != nil {
				return nil, err
			}
			o.Merge = true
			return o, nil
		default:
			// Kind { ... } | Kind(field = lit) | path
			save := p.pos
			name := p.next().val
			if p.sym("{") {
				return p.parseObj(name)
			}
			if p.sym("(") {
				p.pos++
				fld, err := p.ident()
				if err != nil {
					return nil, err
				}
				if !p.eatSym("=") && !p.eatSym("==") {
					return nil, fmt.Errorf("expected = in reference")
				}
				v, err := p.parseValue()
				if err != nil {
					return nil, err
				}
				if err := p.expectSym(")"); err != nil {
					return nil, err
				}
				return &objVal{Kind: name, Ref: true, RefFld: fld, RefVal: v}, nil
			}
			p.pos = save
			return p.parsePath()
		}
	}
	return nil, fmt.Errorf("unexpected token %q", t.val)
}

func (p *parser) parseObj(kind string) (*objVal, error) {
	if err := p.expectSym("{"); err != nil {
		return nil, err
	}
	if p.objArena == nil {
		p.objArena = make([]objVal, 0, p.objectCount())
	}
	if p.objCount >= cap(p.objArena) {
		return nil, fmt.Errorf("internal object arena capacity exceeded")
	}
	p.objArena = p.objArena[:p.objCount+1]
	o := &p.objArena[p.objCount]
	p.objCount++
	*o = objVal{Kind: kind}
	if p.fieldArena == nil {
		// Reserve exactly the field pairs in this statement. Nested object
		// slices then share one stable backing array without excess capacity.
		p.fieldArena = make([]fieldVal, 0, p.objectFieldCapacity())
	}
	fieldCount := p.objectFieldCount()
	fieldStart := len(p.fieldArena)
	for i := 0; i < fieldCount; i++ {
		p.fieldArena = append(p.fieldArena, fieldVal{})
	}
	fieldPos := fieldStart
	if !p.sym("}") {
		for {
			name, err := p.ident()
			if err != nil {
				return nil, err
			}
			if err := p.expectSym(":"); err != nil {
				return nil, err
			}
			v, err := p.parseValue()
			if err != nil {
				return nil, err
			}
			if fieldPos >= len(p.fieldArena) {
				return nil, fmt.Errorf("internal object field arena capacity exceeded")
			}
			p.fieldArena[fieldPos] = fieldVal{name, v}
			fieldPos++
			if !p.eatSym(",") {
				break
			}
			if p.sym("}") {
				break
			}
		}
	}
	o.Fields = p.fieldArena[fieldStart:fieldPos]
	if err := p.expectSym("}"); err != nil {
		return nil, err
	}
	return o, nil
}

func (p *parser) objectFieldCapacity() int {
	count := 0
	for i := 0; i+1 < len(p.toks); i++ {
		if p.toks[i].kind == "ident" && p.toks[i+1].kind == "sym" && p.toks[i+1].val == ":" {
			count++
		}
	}
	return count
}

func (p *parser) objectCount() int {
	count := 0
	for _, t := range p.toks {
		if t.kind == "sym" && t.val == "{" {
			count++
		}
	}
	return count
}

// objectFieldCount counts only fields directly inside the next object. It
// reserves one contiguous arena span before nested objects claim their spans.
func (p *parser) objectFieldCount() int {
	depth := 0
	count := 0
	for i := p.pos; i < len(p.toks); i++ {
		t := p.toks[i]
		if depth == 0 && t.kind == "ident" && i+1 < len(p.toks) && p.toks[i+1].kind == "sym" && p.toks[i+1].val == ":" {
			count++
		}
		if t.kind != "sym" {
			continue
		}
		switch t.val {
		case "{", "[", "(":
			depth++
		case "}", "]", ")":
			if depth == 0 {
				return count
			}
			depth--
		}
	}
	return count
}

func (p *parser) parsePath() (pathExpr, error) {
	name, err := p.ident()
	if err != nil {
		return pathExpr{}, err
	}
	parts := []string{name}
	for p.sym(".") {
		p.pos++
		seg, err := p.ident()
		if err != nil {
			return pathExpr{}, err
		}
		parts = append(parts, seg)
	}
	return pathExpr{parts}, nil
}

// ---- expressions ----
type expr interface{}
type binExpr struct {
	Op   string
	L, R expr
}
type cmpExpr struct {
	Op   string
	L, R any
} // operands: pathExpr or literal or aggCall
type existsExpr struct {
	Path pathExpr
	Not  bool
}
type aggCall struct {
	Fn   string
	Path *pathExpr
	Star bool
}

func (p *parser) parseExpr() (expr, error) { return p.parseOr() }
func (p *parser) parseOr() (expr, error) {
	l, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.eatKw("OR") {
		r, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		l = binExpr{"OR", l, r}
	}
	return l, nil
}
func (p *parser) parseAnd() (expr, error) {
	l, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for p.eatKw("AND") {
		r, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		l = binExpr{"AND", l, r}
	}
	return l, nil
}
func (p *parser) parseUnary() (expr, error) {
	if p.eatKw("NOT") {
		if p.eatKw("EXISTS") {
			path, err := p.parsePath()
			if err != nil {
				return nil, err
			}
			return existsExpr{path, true}, nil
		}
		e, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return binExpr{"NOT", e, nil}, nil
	}
	if p.eatKw("EXISTS") {
		path, err := p.parsePath()
		if err != nil {
			return nil, err
		}
		return existsExpr{path, false}, nil
	}
	if p.sym("(") {
		save := p.pos
		p.pos++
		e, err := p.parseExpr()
		if err == nil && p.eatSym(")") {
			return e, nil
		}
		p.pos = save
	}
	l, err := p.parseOperand()
	if err != nil {
		return nil, err
	}
	negate := false
	if p.kw("NOT") && p.pos+1 < len(p.toks) && p.toks[p.pos+1].kind == "ident" && strings.EqualFold(p.toks[p.pos+1].val, "IN") {
		p.pos++
		negate = true
	}
	if p.eatKw("IN") {
		var in cmpExpr
		switch {
		case p.sym("(") && p.pos+1 < len(p.toks) && p.toks[p.pos+1].kind == "ident" &&
			(strings.EqualFold(p.toks[p.pos+1].val, "SELECT") || strings.EqualFold(p.toks[p.pos+1].val, "WITH")):
			sq, err := p.bindSubquery()
			if err != nil {
				return nil, err
			}
			in = cmpExpr{"IN", l, sq}
		case p.eatSym("("):
			var vals []any
			for {
				v, err := p.parseValue()
				if err != nil {
					return nil, err
				}
				vals = append(vals, expandListValue(v)...) // a bound slice contributes its elements
				if !p.eatSym(",") {
					break
				}
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			in = cmpExpr{"IN", l, vals}
		default: // IN :ids  or  IN ?  bound to a slice
			v, err := p.parseValue()
			if err != nil {
				return nil, err
			}
			in = cmpExpr{"IN", l, expandListValue(v)}
		}
		if negate {
			return binExpr{"NOT", in, nil}, nil
		}
		return in, nil
	}
	if negate {
		return nil, fmt.Errorf("NOT must be followed by IN here")
	}
	if p.eatKw("BETWEEN") {
		lo, err := p.parseOperand()
		if err != nil {
			return nil, err
		}
		if !p.eatKw("AND") {
			return nil, fmt.Errorf("BETWEEN needs AND")
		}
		hi, err := p.parseOperand()
		if err != nil {
			return nil, err
		}
		return binExpr{"AND", cmpExpr{">=", l, lo}, cmpExpr{"<=", l, hi}}, nil
	}
	if p.eatKw("LIKE") {
		r, err := p.parseOperand()
		if err != nil {
			return nil, err
		}
		return cmpExpr{"LIKE", l, r}, nil
	}
	op := p.peek()
	if op.kind == "sym" && (op.val == "=" || op.val == "==" || op.val == "!=" || op.val == "<>" ||
		op.val == ">" || op.val == "<" || op.val == ">=" || op.val == "<=") {
		p.pos++
		r, err := p.parseOperand()
		if err != nil {
			return nil, err
		}
		o := op.val
		if o == "==" {
			o = "="
		}
		if o == "<>" {
			o = "!="
		}
		return cmpExpr{o, l, r}, nil
	}
	return cmpExpr{"truthy", l, nil}, nil
}

func (p *parser) parseOperand() (any, error) {
	// ( SELECT ... ) as a value: a scalar subquery (one column, at most one row)
	if p.sym("(") && p.pos+1 < len(p.toks) && p.toks[p.pos+1].kind == "ident" &&
		(strings.EqualFold(p.toks[p.pos+1].val, "SELECT") || strings.EqualFold(p.toks[p.pos+1].val, "WITH")) {
		sq, err := p.bindSubquery()
		if err != nil {
			return nil, err
		}
		sq.scalar = true
		return sq, nil
	}
	// aggregate call?
	if p.peek().kind == "ident" {
		fn := strings.ToUpper(p.peek().val)
		if fn == "SUM" || fn == "COUNT" || fn == "AVG" || fn == "MIN" || fn == "MAX" {
			save := p.pos
			p.pos++
			if p.eatSym("(") {
				if p.eatSym("*") {
					if err := p.expectSym(")"); err != nil {
						return nil, err
					}
					return aggCall{fn, nil, true}, nil
				}
				path, err := p.parsePath()
				if err != nil {
					return nil, err
				}
				// arithmetic inside aggregate: qty * price_at_order paths
				if p.sym("*") || p.sym("+") || p.sym("-") || p.sym("/") {
					op := p.next().val
					rhs, err := p.parsePath()
					if err != nil {
						return nil, err
					}
					if err := p.expectSym(")"); err != nil {
						return nil, err
					}
					return aggArith{fn, path, op, rhs}, nil
				}
				if err := p.expectSym(")"); err != nil {
					return nil, err
				}
				return aggCall{fn, &path, false}, nil
			}
			p.pos = save
		}
	}
	return p.parseValue()
}

type aggArith struct {
	Fn string
	L  pathExpr
	Op string
	R  pathExpr
}

func normalize(v any) any {
	switch x := v.(type) {
	case int:
		return int64(x)
	case int32:
		return int64(x)
	case float64:
		if x == float64(int64(x)) {
			return int64(x)
		}
		return Decimal(strconv.FormatFloat(x, 'f', -1, 64))
	case float32:
		return normalize(float64(x))
	}
	return v
}

func splitStatements(s string) []string {
	var out []string
	depth := 0
	inStr := false
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inStr {
			if c == '\'' {
				inStr = false
			}
			continue
		}
		switch c {
		case '\'':
			inStr = true
		case '{', '(', '[':
			depth++
		case '}', ')', ']':
			depth--
		case ';':
			if depth == 0 {
				if stmt := strings.TrimSpace(s[start:i]); stmt != "" {
					out = append(out, stmt)
				}
				start = i + 1
			}
		}
	}
	if stmt := strings.TrimSpace(s[start:]); stmt != "" {
		out = append(out, stmt)
	}
	return out
}
