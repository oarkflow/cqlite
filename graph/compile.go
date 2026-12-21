package graph

import (
	"fmt"
	"reflect"
	"strings"

	cqlite "github.com/oarkflow/cqlite"
)

type varKind int

const (
	kNode varKind = iota
	kEdge
)

type binding struct {
	kind  varKind
	alias string
}

type compiler struct {
	g         *Graph
	params    map[string]any
	args      []any
	named     map[string]string
	nGen      int
	vars      map[string]binding
	nAlias    int
	eAlias    int
	ctes      []string
	from      strings.Builder
	where     []string
	pathLen   map[string]string
	edgeAls   []string // single-hop edge aliases of the current MATCH
	maxDepth  int
	whereConj []expr            // top-level AND conjuncts of WHERE, for pushing into path starts
	items     map[string]string // return alias -> sql, for ORDER BY
}

func (c *compiler) arg(v any) string {
	c.nGen++
	name := fmt.Sprintf("g%d", c.nGen)
	c.args = append(c.args, cqlite.Named(name, v))
	return ":" + name
}

func (c *compiler) userParam(name string) (string, error) {
	if ph, ok := c.named[name]; ok {
		return ph, nil
	}
	v, ok := c.params[name]
	if !ok {
		return "", fmt.Errorf("graph: no value for parameter $%s", name)
	}
	ph := ":p_" + name
	c.args = append(c.args, cqlite.Named("p_"+name, v))
	c.named[name] = ph
	return ph, nil
}

func isList(v any) bool {
	rv := reflect.ValueOf(v)
	return rv.IsValid() && (rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array) && rv.Type().Elem().Kind() != reflect.Uint8
}

func (c *compiler) newNode(v string) string {
	c.nAlias++
	a := fmt.Sprintf("n%d", c.nAlias)
	if v != "" {
		c.vars[v] = binding{kNode, a}
	}
	return a
}

func (c *compiler) types(alias string, types []string) string {
	if len(types) == 0 {
		return ""
	}
	var ph []string
	for _, t := range types {
		ph = append(ph, c.arg(t))
	}
	return fmt.Sprintf("%s.type IN (%s)", alias, strings.Join(ph, ", "))
}

func (c *compiler) propConds(alias string, props []kv) ([]string, error) {
	var out []string
	for _, p := range props {
		v, err := c.ex(p.val)
		if err != nil {
			return nil, err
		}
		out = append(out, fmt.Sprintf("json_extract(%s.props, '$.%s') = %s", alias, jsonKey(p.key), v))
	}
	return out, nil
}

func jsonKey(k string) string { return strings.ReplaceAll(k, "'", "''") }

func (c *compiler) nodeConds(alias string, n *nodePat) ([]string, error) {
	var out []string
	if n.label != "" {
		out = append(out, fmt.Sprintf("%s.label = %s", alias, c.arg(n.label)))
	}
	pc, err := c.propConds(alias, n.props)
	return append(out, pc...), err
}

// compile turns the query into SQL.
func (c *compiler) compile(q *query) (string, error) {
	c.edgeAls = nil
	c.whereConj = splitAnd(q.where)
	first := true
	for _, pt := range q.patterns {
		cur, err := c.startNode(pt.nodes[0], &first)
		if err != nil {
			return "", err
		}
		var lens []string
		for i, rel := range pt.rels {
			next := pt.nodes[i+1]
			var ln string
			cur, ln, err = c.hop(cur, pt.nodes[i], rel, next)
			if err != nil {
				return "", err
			}
			lens = append(lens, ln)
		}
		if pt.pathVar != "" {
			if len(lens) == 0 {
				lens = []string{"0"}
			}
			c.pathLen[pt.pathVar] = "(" + strings.Join(lens, " + ") + ")"
		}
	}
	// A relationship may be matched once within a MATCH.
	for i := range c.edgeAls {
		for j := i + 1; j < len(c.edgeAls); j++ {
			c.where = append(c.where, fmt.Sprintf("%s.id <> %s.id", c.edgeAls[i], c.edgeAls[j]))
		}
	}
	if q.where != nil {
		w, err := c.ex(q.where)
		if err != nil {
			return "", err
		}
		c.where = append(c.where, w)
	}
	var sel []string
	var groupBy []string
	agg := false
	c.items = map[string]string{}
	for _, it := range q.items {
		s, err := c.ex(it.e)
		if err != nil {
			return "", err
		}
		name := it.alias
		if name == "" {
			name = it.text
		}
		sel = append(sel, fmt.Sprintf("%s AS %s", s, quoteIdent(name)))
		c.items[strings.ToLower(name)] = s
		if hasAgg(it.e) {
			agg = true
		} else {
			groupBy = append(groupBy, s)
		}
	}
	var sb strings.Builder
	if len(c.ctes) > 0 {
		sb.WriteString("WITH RECURSIVE " + strings.Join(c.ctes, ", ") + " ")
	}
	sb.WriteString("SELECT ")
	if q.distinct {
		sb.WriteString("DISTINCT ")
	}
	sb.WriteString(strings.Join(sel, ", "))
	sb.WriteString(" " + c.from.String())
	if len(c.where) > 0 {
		sb.WriteString(" WHERE " + strings.Join(c.where, " AND "))
	}
	if agg && len(groupBy) > 0 {
		sb.WriteString(" GROUP BY " + strings.Join(groupBy, ", "))
	}
	if len(q.order) > 0 {
		var parts []string
		for _, o := range q.order {
			var s string
			if id, ok := o.e.(*identExpr); ok {
				if _, isVar := c.vars[id.name]; !isVar {
					if _, isItem := c.items[strings.ToLower(id.name)]; isItem {
						s = quoteIdent(id.name)
					}
				}
			}
			if s == "" {
				var err error
				if s, err = c.ex(o.e); err != nil {
					return "", err
				}
			}
			if o.desc {
				s += " DESC"
			}
			parts = append(parts, s)
		}
		sb.WriteString(" ORDER BY " + strings.Join(parts, ", "))
	}
	if q.limit != nil || q.skip != nil {
		lim := "-1"
		if q.limit != nil {
			l, err := c.ex(q.limit)
			if err != nil {
				return "", err
			}
			lim = l
		}
		sb.WriteString(" LIMIT " + lim)
		if q.skip != nil {
			s, err := c.ex(q.skip)
			if err != nil {
				return "", err
			}
			sb.WriteString(" OFFSET " + s)
		}
	}
	return sb.String(), nil
}

func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

func (c *compiler) startNode(n *nodePat, first *bool) (string, error) {
	if n.v != "" {
		if b, ok := c.vars[n.v]; ok {
			conds, err := c.nodeConds(b.alias, n)
			c.where = append(c.where, conds...)
			return b.alias, err
		}
	}
	a := c.newNode(n.v)
	conds, err := c.nodeConds(a, n)
	if err != nil {
		return "", err
	}
	if *first {
		fmt.Fprintf(&c.from, "FROM %s AS %s", c.g.nodes, a)
		*first = false
	} else {
		fmt.Fprintf(&c.from, " CROSS JOIN %s AS %s", c.g.nodes, a)
	}
	c.where = append(c.where, conds...)
	return a, nil
}

// hop adds one relationship and its right-hand node; it returns the right
// node's alias and the SQL for the relationship's length.
func (c *compiler) hop(left string, ln *nodePat, rel *relPat, rn *nodePat) (string, string, error) {
	var rightAlias string
	bound := false
	if rn.v != "" {
		if b, ok := c.vars[rn.v]; ok {
			rightAlias, bound = b.alias, true
		}
	}
	if !bound {
		rightAlias = c.newNode(rn.v)
	}
	rconds, err := c.nodeConds(rightAlias, rn)
	if err != nil {
		return "", "", err
	}
	if rel.varLen {
		if rel.v != "" {
			return "", "", fmt.Errorf("graph: a variable-length relationship cannot be named (%s)", rel.v)
		}
		vl, depth, err := c.varLen(ln, rel)
		if err != nil {
			return "", "", err
		}
		fmt.Fprintf(&c.from, " JOIN %s ON %s.s = %s.id AND %s.depth >= %d", vl, vl, left, vl, rel.min)
		link := fmt.Sprintf("%s.d", vl)
		if bound {
			c.where = append(c.where, fmt.Sprintf("%s.id = %s", rightAlias, link))
		} else {
			fmt.Fprintf(&c.from, " JOIN %s AS %s ON %s.id = %s", c.g.nodes, rightAlias, rightAlias, link)
			if len(rconds) > 0 {
				c.from.WriteString(" AND " + strings.Join(rconds, " AND "))
				rconds = nil
			}
		}
		c.where = append(c.where, rconds...)
		return rightAlias, depth, nil
	}
	c.eAlias++
	e := fmt.Sprintf("e%d", c.eAlias)
	if rel.v != "" {
		c.vars[rel.v] = binding{kEdge, e}
	}
	c.edgeAls = append(c.edgeAls, e)
	econds := []string{}
	if t := c.types(e, rel.types); t != "" {
		econds = append(econds, t)
	}
	pc, err := c.propConds(e, rel.props)
	if err != nil {
		return "", "", err
	}
	econds = append(econds, pc...)
	var onEdge, target string
	switch rel.dir {
	case 1:
		onEdge, target = fmt.Sprintf("%s.src = %s.id", e, left), e+".dst"
	case -1:
		onEdge, target = fmt.Sprintf("%s.dst = %s.id", e, left), e+".src"
	default:
		onEdge = fmt.Sprintf("(%s.src = %s.id OR %s.dst = %s.id)", e, left, e, left)
		target = fmt.Sprintf("CASE WHEN %s.src = %s.id THEN %s.dst ELSE %s.src END", e, left, e, e)
	}
	fmt.Fprintf(&c.from, " JOIN %s AS %s ON %s", c.g.edges, e, strings.Join(append([]string{onEdge}, econds...), " AND "))
	if bound {
		c.where = append(c.where, fmt.Sprintf("%s.id = %s", rightAlias, target))
		c.where = append(c.where, rconds...)
	} else {
		on := append([]string{fmt.Sprintf("%s.id = %s", rightAlias, target)}, rconds...)
		fmt.Fprintf(&c.from, " JOIN %s AS %s ON %s", c.g.nodes, rightAlias, strings.Join(on, " AND "))
	}
	return rightAlias, "1", nil
}

// varLen defines the recursive CTE for a variable-length hop and returns its
// name and the SQL for its depth. A path never visits a node twice.
func (c *compiler) varLen(ln *nodePat, rel *relPat) (string, string, error) {
	k := len(c.ctes) + 1
	vl := fmt.Sprintf("vl%d", k)
	max := rel.max
	if max < 0 {
		max = c.maxDepth
	}
	etab, sc, dc := c.g.edges, "src", "dst"
	switch rel.dir {
	case -1:
		sc, dc = "dst", "src"
	case 0:
		ed := fmt.Sprintf("ed%d", k)
		var parts []string
		for _, sel := range []string{"src, dst", "dst, src"} {
			p := fmt.Sprintf("SELECT %s FROM %s e", sel, c.g.edges)
			conds := []string{}
			if t := c.types("e", rel.types); t != "" {
				conds = append(conds, t)
			}
			pc, err := c.propConds("e", rel.props)
			if err != nil {
				return "", "", err
			}
			if cs := append(conds, pc...); len(cs) > 0 {
				p += " WHERE " + strings.Join(cs, " AND ")
			}
			parts = append(parts, p)
		}
		c.ctes = append(c.ctes, fmt.Sprintf("%s(src, dst) AS (%s)", ed, strings.Join(parts, " UNION ALL ")))
		etab = ed
		k++
		vl = fmt.Sprintf("vl%d", k)
	}
	typeCond := func(alias string) (string, error) {
		var cs []string
		if rel.dir != 0 {
			if t := c.types(alias, rel.types); t != "" {
				cs = append(cs, t)
			}
			pc, err := c.propConds(alias, rel.props)
			if err != nil {
				return "", err
			}
			cs = append(cs, pc...)
		}
		return strings.Join(cs, " AND "), nil
	}
	startFilter := ""
	conds, err := c.nodeConds("sn", ln)
	if err != nil {
		return "", "", err
	}
	// WHERE conjuncts that mention only the start node narrow where paths begin
	// (they still run in the main WHERE): id(a) = $id then starts one walk
	// instead of one from every node.
	if ln.v != "" {
		saved, had := c.vars[ln.v]
		c.vars[ln.v] = binding{kNode, "sn"}
		for _, w := range c.whereConj {
			fv := map[string]bool{}
			freeVars(w, fv)
			if len(fv) == 1 && fv[ln.v] && !hasAgg(w) {
				if sql, err := c.ex(w); err == nil {
					conds = append(conds, sql)
				}
			}
		}
		if had {
			c.vars[ln.v] = saved
		} else {
			delete(c.vars, ln.v)
		}
	}
	if len(conds) > 0 {
		startFilter = fmt.Sprintf("SELECT sn.id FROM %s AS sn WHERE %s", c.g.nodes, strings.Join(conds, " AND "))
	}
	seedW := []string{}
	if t, err := typeCond("e"); err != nil {
		return "", "", err
	} else if t != "" {
		seedW = append(seedW, t)
	}
	if startFilter != "" {
		seedW = append(seedW, fmt.Sprintf("e.%s IN (%s)", sc, startFilter))
	}
	seed := fmt.Sprintf("SELECT e.%s, e.%s, 1, ',' || e.%s || ',' || e.%s || ',' FROM %s e", sc, dc, sc, dc, etab)
	if len(seedW) > 0 {
		seed += " WHERE " + strings.Join(seedW, " AND ")
	}
	if rel.min == 0 {
		z := fmt.Sprintf("SELECT id, id, 0, ',' || id || ',' FROM %s AS zn", c.g.nodes)
		if startFilter != "" {
			z += " WHERE zn.id IN (" + startFilter + ")"
		}
		// One anchor term: the engine runs every UNION ALL branch after the
		// first as part of the recursion.
		seed = "SELECT * FROM (" + seed + " UNION ALL " + z + ")"
	}
	recW := []string{fmt.Sprintf("v.depth < %d", max), fmt.Sprintf("instr(v.path, ',' || e.%s || ',') = 0", dc)}
	if t, err := typeCond("e"); err != nil {
		return "", "", err
	} else if t != "" {
		recW = append(recW, t)
	}
	rec := fmt.Sprintf("SELECT v.s, e.%s, v.depth + 1, v.path || e.%s || ',' FROM %s v JOIN %s e ON e.%s = v.d WHERE %s", dc, dc, vl, etab, sc, strings.Join(recW, " AND "))
	c.ctes = append(c.ctes, fmt.Sprintf("%s(s, d, depth, path) AS (%s UNION ALL %s)", vl, seed, rec))
	return vl, vl + ".depth", nil
}

func splitAnd(e expr) []expr {
	if e == nil {
		return nil
	}
	if b, ok := e.(*binExpr); ok && b.op == "AND" {
		return append(splitAnd(b.l), splitAnd(b.r)...)
	}
	return []expr{e}
}

// freeVars collects the variables an expression mentions.
func freeVars(e expr, out map[string]bool) {
	switch x := e.(type) {
	case *identExpr:
		out[x.name] = true
	case *propExpr:
		out[x.base] = true
	case *callExpr:
		for _, a := range x.args {
			freeVars(a, out)
		}
	case *binExpr:
		freeVars(x.l, out)
		freeVars(x.r, out)
	case *unExpr:
		freeVars(x.x, out)
	case *nullTest:
		freeVars(x.x, out)
	case *listExpr:
		for _, a := range x.items {
			freeVars(a, out)
		}
	}
}

// ---- expressions ----

var aggFuncs = map[string]bool{"count": true, "sum": true, "avg": true, "min": true, "max": true, "collect": true}

func hasAgg(e expr) bool {
	switch x := e.(type) {
	case *callExpr:
		if aggFuncs[x.name] {
			return true
		}
		for _, a := range x.args {
			if hasAgg(a) {
				return true
			}
		}
	case *binExpr:
		return hasAgg(x.l) || hasAgg(x.r)
	case *unExpr:
		return hasAgg(x.x)
	case *nullTest:
		return hasAgg(x.x)
	}
	return false
}

func (c *compiler) bound(name string) (binding, error) {
	b, ok := c.vars[name]
	if !ok {
		return b, fmt.Errorf("graph: %s is not defined in MATCH", name)
	}
	return b, nil
}

func (c *compiler) ex(e expr) (string, error) {
	switch x := e.(type) {
	case *litExpr:
		switch v := x.v.(type) {
		case nil:
			return "NULL", nil
		case bool:
			if v {
				return "1", nil
			}
			return "0", nil
		}
		return c.arg(x.v), nil
	case *paramExpr:
		if v, ok := c.params[x.name]; ok && isList(v) {
			return "", fmt.Errorf("graph: list parameter $%s is only valid after IN", x.name)
		}
		return c.userParam(x.name)
	case *identExpr:
		b, err := c.bound(x.name)
		if err != nil {
			return "", err
		}
		if b.kind == kNode {
			return fmt.Sprintf("json_object('id', %[1]s.id, 'label', %[1]s.label, 'properties', json(%[1]s.props))", b.alias), nil
		}
		return fmt.Sprintf("json_object('id', %[1]s.id, 'type', %[1]s.type, 'src', %[1]s.src, 'dst', %[1]s.dst, 'properties', json(%[1]s.props))", b.alias), nil
	case *propExpr:
		b, err := c.bound(x.base)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("json_extract(%s.props, '$.%s')", b.alias, jsonKey(x.key)), nil
	case *listExpr:
		var parts []string
		for _, it := range x.items {
			s, err := c.ex(it)
			if err != nil {
				return "", err
			}
			parts = append(parts, s)
		}
		return "(" + strings.Join(parts, ", ") + ")", nil
	case *unExpr:
		s, err := c.ex(x.x)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s (%s)", x.op, s), nil
	case *nullTest:
		s, err := c.ex(x.x)
		if err != nil {
			return "", err
		}
		if x.not {
			return "(" + s + " IS NOT NULL)", nil
		}
		return "(" + s + " IS NULL)", nil
	case *binExpr:
		return c.binary(x)
	case *callExpr:
		return c.call(x)
	}
	return "", fmt.Errorf("graph: cannot compile %T", e)
}

func (c *compiler) binary(x *binExpr) (string, error) {
	if x.op == "IN" {
		l, err := c.ex(x.l)
		if err != nil {
			return "", err
		}
		if p, ok := x.r.(*paramExpr); ok {
			v, has := c.params[p.name]
			if !has || !isList(v) {
				return "", fmt.Errorf("graph: $%s must be a list for IN", p.name)
			}
			rv := reflect.ValueOf(v)
			if rv.Len() == 0 {
				return "(0)", nil
			}
			var ph []string
			for i := 0; i < rv.Len(); i++ {
				ph = append(ph, c.arg(rv.Index(i).Interface()))
			}
			return fmt.Sprintf("(%s IN (%s))", l, strings.Join(ph, ", ")), nil
		}
		r, err := c.ex(x.r)
		if err != nil {
			return "", err
		}
		if _, ok := x.r.(*listExpr); !ok {
			return "", fmt.Errorf("graph: IN needs a list")
		}
		return fmt.Sprintf("(%s IN %s)", l, r), nil
	}
	l, err := c.ex(x.l)
	if err != nil {
		return "", err
	}
	r, err := c.ex(x.r)
	if err != nil {
		return "", err
	}
	switch x.op {
	case "STARTS":
		return fmt.Sprintf("(substr(%s, 1, length(%s)) = %s)", l, r, r), nil
	case "ENDS":
		return fmt.Sprintf("(length(%[1]s) >= length(%[2]s) AND substr(%[1]s, length(%[1]s) - length(%[2]s) + 1) = %[2]s)", l, r), nil
	case "CONTAINS":
		return fmt.Sprintf("(instr(%s, %s) > 0)", l, r), nil
	}
	return fmt.Sprintf("(%s %s %s)", l, x.op, r), nil
}

func (c *compiler) call(x *callExpr) (string, error) {
	args := make([]string, len(x.args))
	switch x.name {
	case "id", "labels", "label", "type", "length", "exists":
	default:
		for i, a := range x.args {
			s, err := c.ex(a)
			if err != nil {
				return "", err
			}
			args[i] = s
		}
	}
	one := func() (string, error) {
		if len(args) != 1 {
			return "", fmt.Errorf("graph: %s() takes one argument", x.name)
		}
		return args[0], nil
	}
	switch x.name {
	case "id", "labels", "label", "type":
		id, ok := firstArg(x).(*identExpr)
		if !ok {
			return "", fmt.Errorf("graph: %s() takes a variable", x.name)
		}
		b, err := c.bound(id.name)
		if err != nil {
			return "", err
		}
		switch {
		case x.name == "id":
			return b.alias + ".id", nil
		case x.name == "type" && b.kind == kEdge:
			return b.alias + ".type", nil
		case (x.name == "label" || x.name == "labels") && b.kind == kNode:
			return b.alias + ".label", nil
		}
		return "", fmt.Errorf("graph: %s() does not apply to %s", x.name, id.name)
	case "length":
		id, ok := firstArg(x).(*identExpr)
		if ok {
			if l, found := c.pathLen[id.name]; found {
				return l, nil
			}
		}
		a, err := c.ex(firstArg(x))
		if err != nil {
			return "", err
		}
		return "length(" + a + ")", nil
	case "exists":
		a, err := c.ex(firstArg(x))
		if err != nil {
			return "", err
		}
		return "(" + a + " IS NOT NULL)", nil
	case "count":
		if x.star {
			return "count(*)", nil
		}
		a, err := one()
		if err != nil {
			return "", err
		}
		if x.distinct {
			return "count(DISTINCT " + a + ")", nil
		}
		return "count(" + a + ")", nil
	case "sum", "avg", "min", "max":
		a, err := one()
		if err != nil {
			return "", err
		}
		if x.distinct {
			return fmt.Sprintf("%s(DISTINCT %s)", x.name, a), nil
		}
		return fmt.Sprintf("%s(%s)", x.name, a), nil
	case "collect":
		a, err := one()
		if err != nil {
			return "", err
		}
		return "json_group_array(" + a + ")", nil
	case "coalesce", "abs", "round", "size", "tolower", "toupper", "tostring", "tointeger", "tofloat":
		m := map[string]string{"size": "length", "tolower": "lower", "toupper": "upper"}
		switch x.name {
		case "tostring", "tointeger", "tofloat":
			a, err := one()
			if err != nil {
				return "", err
			}
			t := map[string]string{"tostring": "TEXT", "tointeger": "INTEGER", "tofloat": "REAL"}[x.name]
			return fmt.Sprintf("CAST(%s AS %s)", a, t), nil
		}
		name := x.name
		if n, ok := m[name]; ok {
			name = n
		}
		return fmt.Sprintf("%s(%s)", name, strings.Join(args, ", ")), nil
	}
	return "", fmt.Errorf("graph: unknown function %s()", x.name)
}

func firstArg(x *callExpr) expr {
	if len(x.args) > 0 {
		return x.args[0]
	}
	return &litExpr{nil}
}
