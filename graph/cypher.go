package graph

import (
	"fmt"
	"strings"
	"unicode"
)

// A small Cypher reader: MATCH patterns, WHERE, RETURN with aggregates,
// ORDER BY, SKIP and LIMIT. compile.go turns the result into SQL.

type tokKind int

const (
	tEOF tokKind = iota
	tIdent
	tInt
	tFloat
	tString
	tParam
	tPunct
)

type token struct {
	kind       tokKind
	text       string
	start, end int
}

func lex(src string) ([]token, error) {
	var out []token
	i := 0
	for i < len(src) {
		c := rune(src[i])
		switch {
		case unicode.IsSpace(c):
			i++
		case c == '/' && i+1 < len(src) && src[i+1] == '/':
			for i < len(src) && src[i] != '\n' {
				i++
			}
		case unicode.IsLetter(c) || c == '_':
			j := i
			for j < len(src) && (unicode.IsLetter(rune(src[j])) || unicode.IsDigit(rune(src[j])) || src[j] == '_') {
				j++
			}
			out = append(out, token{tIdent, src[i:j], i, j})
			i = j
		case c == '`':
			j := strings.IndexByte(src[i+1:], '`')
			if j < 0 {
				return nil, fmt.Errorf("graph: unterminated `identifier`")
			}
			out = append(out, token{tIdent, src[i+1 : i+1+j], i, i + j + 2})
			i += j + 2
		case unicode.IsDigit(c):
			j := i
			for j < len(src) && unicode.IsDigit(rune(src[j])) {
				j++
			}
			kind := tInt
			if j+1 < len(src) && src[j] == '.' && unicode.IsDigit(rune(src[j+1])) {
				kind = tFloat
				j++
				for j < len(src) && unicode.IsDigit(rune(src[j])) {
					j++
				}
			}
			out = append(out, token{kind, src[i:j], i, j})
			i = j
		case c == '\'' || c == '"':
			var sb strings.Builder
			j := i + 1
			for ; j < len(src) && src[j] != byte(c); j++ {
				if src[j] == '\\' && j+1 < len(src) {
					j++
				}
				sb.WriteByte(src[j])
			}
			if j >= len(src) {
				return nil, fmt.Errorf("graph: unterminated string")
			}
			out = append(out, token{tString, sb.String(), i, j + 1})
			i = j + 1
		case c == '$':
			j := i + 1
			for j < len(src) && (unicode.IsLetter(rune(src[j])) || unicode.IsDigit(rune(src[j])) || src[j] == '_') {
				j++
			}
			if j == i+1 {
				return nil, fmt.Errorf("graph: empty parameter name")
			}
			out = append(out, token{tParam, src[i+1 : j], i, j})
			i = j
		default:
			two := ""
			if i+1 < len(src) {
				two = src[i : i+2]
			}
			switch two {
			case "->", "<-", "<>", "!=", "<=", ">=", "..":
				out = append(out, token{tPunct, two, i, i + 2})
				i += 2
				continue
			}
			if strings.ContainsRune("()[]{}:,.-=<>+*/%|", c) {
				out = append(out, token{tPunct, string(c), i, i + 1})
				i++
				continue
			}
			return nil, fmt.Errorf("graph: unexpected %q at %d", string(c), i)
		}
	}
	out = append(out, token{kind: tEOF, start: len(src), end: len(src)})
	return out, nil
}

// ---- AST ----

type expr interface{}

type (
	litExpr   struct{ v any }
	paramExpr struct{ name string }
	identExpr struct{ name string }
	propExpr  struct{ base, key string }
	callExpr  struct {
		name     string
		args     []expr
		distinct bool
		star     bool
	}
	binExpr struct {
		op   string
		l, r expr
	}
	unExpr struct {
		op string
		x  expr
	}
	listExpr struct{ items []expr }
	nullTest struct {
		x   expr
		not bool
	}
)

type kv struct {
	key string
	val expr
}

type nodePat struct {
	v     string
	label string
	props []kv
}

type relPat struct {
	v        string
	types    []string
	dir      int // +1 outgoing, -1 incoming, 0 either
	varLen   bool
	min, max int // max < 0: unbounded
	props    []kv
}

type pattern struct {
	pathVar string
	nodes   []*nodePat
	rels    []*relPat
}

type returnItem struct {
	e     expr
	alias string
	text  string
}

type orderItem struct {
	e    expr
	desc bool
}

type query struct {
	patterns []*pattern
	where    expr
	distinct bool
	items    []returnItem
	order    []orderItem
	skip     expr
	limit    expr
}

type parser struct {
	src  string
	toks []token
	pos  int
}

func parseQuery(src string) (*query, error) {
	toks, err := lex(src)
	if err != nil {
		return nil, err
	}
	p := &parser{src: src, toks: toks}
	q, err := p.query()
	if err != nil {
		return nil, err
	}
	if p.peek().kind != tEOF {
		return nil, p.errf("unexpected %q", p.peek().text)
	}
	return q, nil
}

func (p *parser) peek() token { return p.toks[p.pos] }
func (p *parser) next() token {
	t := p.toks[p.pos]
	if t.kind != tEOF {
		p.pos++
	}
	return t
}
func (p *parser) errf(f string, a ...any) error {
	return fmt.Errorf("graph: "+f+" (at %d)", append(a, p.peek().start)...)
}

func (p *parser) isKw(kw string) bool {
	t := p.peek()
	return t.kind == tIdent && strings.EqualFold(t.text, kw)
}
func (p *parser) kw(kw string) bool {
	if p.isKw(kw) {
		p.pos++
		return true
	}
	return false
}
func (p *parser) isP(s string) bool { t := p.peek(); return t.kind == tPunct && t.text == s }
func (p *parser) punct(s string) bool {
	if p.isP(s) {
		p.pos++
		return true
	}
	return false
}
func (p *parser) need(s string) error {
	if !p.punct(s) {
		return p.errf("expected %q, found %q", s, p.peek().text)
	}
	return nil
}
