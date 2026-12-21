package graph

import (
	"strconv"
	"strings"
)

func (p *parser) query() (*query, error) {
	q := &query{}
	if !p.kw("match") {
		return nil, p.errf("a query starts with MATCH")
	}
	for {
		pt, err := p.pattern()
		if err != nil {
			return nil, err
		}
		q.patterns = append(q.patterns, pt)
		if !p.punct(",") {
			break
		}
	}
	if p.kw("where") {
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		q.where = e
	}
	if !p.kw("return") {
		return nil, p.errf("expected RETURN")
	}
	q.distinct = p.kw("distinct")
	for {
		start := p.peek().start
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		it := returnItem{e: e, text: strings.TrimSpace(p.src[start:p.toks[p.pos-1].end])}
		if p.kw("as") {
			t := p.next()
			if t.kind != tIdent {
				return nil, p.errf("expected an alias")
			}
			it.alias = t.text
		}
		q.items = append(q.items, it)
		if !p.punct(",") {
			break
		}
	}
	if p.kw("order") {
		if !p.kw("by") {
			return nil, p.errf("expected BY")
		}
		for {
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			o := orderItem{e: e}
			if p.kw("desc") || p.kw("descending") {
				o.desc = true
			} else if !p.kw("asc") {
				p.kw("ascending")
			}
			q.order = append(q.order, o)
			if !p.punct(",") {
				break
			}
		}
	}
	if p.kw("skip") {
		e, err := p.atom()
		if err != nil {
			return nil, err
		}
		q.skip = e
	}
	if p.kw("limit") {
		e, err := p.atom()
		if err != nil {
			return nil, err
		}
		q.limit = e
	}
	return q, nil
}

func (p *parser) ident() (string, error) {
	t := p.next()
	if t.kind != tIdent {
		return "", p.errf("expected a name, found %q", t.text)
	}
	return t.text, nil
}

func (p *parser) pattern() (*pattern, error) {
	pt := &pattern{}
	// p = (a)-[...]->(b)
	if p.peek().kind == tIdent && p.toks[p.pos+1].kind == tPunct && p.toks[p.pos+1].text == "=" {
		pt.pathVar = p.next().text
		p.next()
	}
	n, err := p.node()
	if err != nil {
		return nil, err
	}
	pt.nodes = append(pt.nodes, n)
	for p.isP("-") || p.isP("<-") {
		r, err := p.rel()
		if err != nil {
			return nil, err
		}
		n, err := p.node()
		if err != nil {
			return nil, err
		}
		pt.rels = append(pt.rels, r)
		pt.nodes = append(pt.nodes, n)
	}
	return pt, nil
}

func (p *parser) node() (*nodePat, error) {
	if err := p.need("("); err != nil {
		return nil, err
	}
	n := &nodePat{}
	if p.peek().kind == tIdent {
		n.v = p.next().text
	}
	if p.punct(":") {
		l, err := p.ident()
		if err != nil {
			return nil, err
		}
		n.label = l
	}
	if p.isP("{") {
		props, err := p.propMap()
		if err != nil {
			return nil, err
		}
		n.props = props
	}
	return n, p.need(")")
}

func (p *parser) propMap() ([]kv, error) {
	if err := p.need("{"); err != nil {
		return nil, err
	}
	var out []kv
	for !p.isP("}") {
		k, err := p.ident()
		if err != nil {
			return nil, err
		}
		if err := p.need(":"); err != nil {
			return nil, err
		}
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		out = append(out, kv{k, e})
		if !p.punct(",") {
			break
		}
	}
	return out, p.need("}")
}

func (p *parser) rel() (*relPat, error) {
	r := &relPat{min: 1, max: 1}
	left := false
	if p.punct("<-") {
		left = true
	} else if err := p.need("-"); err != nil {
		return nil, err
	}
	if p.punct("[") {
		if p.peek().kind == tIdent {
			r.v = p.next().text
		}
		if p.punct(":") {
			for {
				t, err := p.ident()
				if err != nil {
					return nil, err
				}
				r.types = append(r.types, t)
				if !p.punct("|") {
					break
				}
				p.punct(":")
			}
		}
		if p.punct("*") {
			r.varLen, r.min, r.max = true, 1, -1
			if p.peek().kind == tInt {
				n, _ := strconv.Atoi(p.next().text)
				r.min = n
				r.max = n
				if p.punct("..") {
					r.max = -1
					if p.peek().kind == tInt {
						r.max, _ = strconv.Atoi(p.next().text)
					}
				}
			} else if p.punct("..") {
				if p.peek().kind == tInt {
					r.max, _ = strconv.Atoi(p.next().text)
				}
			}
		}
		if p.isP("{") {
			props, err := p.propMap()
			if err != nil {
				return nil, err
			}
			r.props = props
		}
		if err := p.need("]"); err != nil {
			return nil, err
		}
	}
	switch {
	case left:
		if err := p.need("-"); err != nil {
			return nil, err
		}
		r.dir = -1
	case p.punct("->"):
		r.dir = 1
	case p.punct("-"):
		r.dir = 0
	default:
		return nil, p.errf("a relationship ends with - or ->")
	}
	return r, nil
}

// ---- expressions ----

func (p *parser) expr() (expr, error) { return p.orExpr() }

func (p *parser) orExpr() (expr, error) {
	l, err := p.andExpr()
	for err == nil && p.kw("or") {
		var r expr
		if r, err = p.andExpr(); err == nil {
			l = &binExpr{"OR", l, r}
		}
	}
	return l, err
}

func (p *parser) andExpr() (expr, error) {
	l, err := p.notExpr()
	for err == nil && p.kw("and") {
		var r expr
		if r, err = p.notExpr(); err == nil {
			l = &binExpr{"AND", l, r}
		}
	}
	return l, err
}

func (p *parser) notExpr() (expr, error) {
	if p.kw("not") {
		x, err := p.notExpr()
		return &unExpr{"NOT", x}, err
	}
	return p.cmpExpr()
}

func (p *parser) cmpExpr() (expr, error) {
	l, err := p.addExpr()
	if err != nil {
		return nil, err
	}
	for {
		switch {
		case p.isP("=") || p.isP("<>") || p.isP("!=") || p.isP("<") || p.isP("<=") || p.isP(">") || p.isP(">="):
			op := p.next().text
			if op == "!=" {
				op = "<>"
			}
			r, err := p.addExpr()
			if err != nil {
				return nil, err
			}
			l = &binExpr{op, l, r}
		case p.isKw("is"):
			p.next()
			not := p.kw("not")
			if !p.kw("null") {
				return nil, p.errf("expected NULL")
			}
			l = &nullTest{l, not}
		case p.isKw("in"):
			p.next()
			r, err := p.addExpr()
			if err != nil {
				return nil, err
			}
			l = &binExpr{"IN", l, r}
		case p.isKw("starts"):
			p.next()
			if !p.kw("with") {
				return nil, p.errf("expected WITH")
			}
			r, err := p.addExpr()
			if err != nil {
				return nil, err
			}
			l = &binExpr{"STARTS", l, r}
		case p.isKw("ends"):
			p.next()
			if !p.kw("with") {
				return nil, p.errf("expected WITH")
			}
			r, err := p.addExpr()
			if err != nil {
				return nil, err
			}
			l = &binExpr{"ENDS", l, r}
		case p.isKw("contains"):
			p.next()
			r, err := p.addExpr()
			if err != nil {
				return nil, err
			}
			l = &binExpr{"CONTAINS", l, r}
		default:
			return l, nil
		}
	}
}

func (p *parser) addExpr() (expr, error) {
	l, err := p.mulExpr()
	for err == nil && (p.isP("+") || p.isP("-")) {
		op := p.next().text
		var r expr
		if r, err = p.mulExpr(); err == nil {
			l = &binExpr{op, l, r}
		}
	}
	return l, err
}

func (p *parser) mulExpr() (expr, error) {
	l, err := p.unaryExpr()
	for err == nil && (p.isP("*") || p.isP("/") || p.isP("%")) {
		op := p.next().text
		var r expr
		if r, err = p.unaryExpr(); err == nil {
			l = &binExpr{op, l, r}
		}
	}
	return l, err
}

func (p *parser) unaryExpr() (expr, error) {
	if p.punct("-") {
		x, err := p.unaryExpr()
		return &unExpr{"-", x}, err
	}
	return p.atom()
}

func (p *parser) atom() (expr, error) {
	t := p.peek()
	switch t.kind {
	case tInt:
		p.next()
		n, _ := strconv.ParseInt(t.text, 10, 64)
		return &litExpr{n}, nil
	case tFloat:
		p.next()
		f, _ := strconv.ParseFloat(t.text, 64)
		return &litExpr{f}, nil
	case tString:
		p.next()
		return &litExpr{t.text}, nil
	case tParam:
		p.next()
		return &paramExpr{t.text}, nil
	case tPunct:
		switch t.text {
		case "(":
			p.next()
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			return e, p.need(")")
		case "[":
			p.next()
			var items []expr
			for !p.isP("]") {
				e, err := p.expr()
				if err != nil {
					return nil, err
				}
				items = append(items, e)
				if !p.punct(",") {
					break
				}
			}
			return &listExpr{items}, p.need("]")
		}
	case tIdent:
		p.next()
		switch strings.ToLower(t.text) {
		case "true":
			return &litExpr{true}, nil
		case "false":
			return &litExpr{false}, nil
		case "null":
			return &litExpr{nil}, nil
		}
		if p.isP("(") { // function call
			p.next()
			c := &callExpr{name: strings.ToLower(t.text)}
			if p.punct("*") {
				c.star = true
			} else {
				c.distinct = p.kw("distinct")
				for !p.isP(")") {
					a, err := p.expr()
					if err != nil {
						return nil, err
					}
					c.args = append(c.args, a)
					if !p.punct(",") {
						break
					}
				}
			}
			return c, p.need(")")
		}
		if p.isP(".") {
			p.next()
			k, err := p.ident()
			if err != nil {
				return nil, err
			}
			return &propExpr{t.text, k}, nil
		}
		return &identExpr{t.text}, nil
	}
	return nil, p.errf("unexpected %q", t.text)
}
