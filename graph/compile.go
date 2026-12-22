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
	slots     []argSlot
	reqs      []paramReq
	reqSeen   map[string]int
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
	// Node-join elision: a right-hand node that is only ever identified
	// (id(), count(), or not referenced at all) and carries label/property
	// conditions does not need its table joined per row; an IN subquery
	// evaluates those conditions once per node instead of once per joined
	// row, and idExpr maps its alias to the edge endpoint expression. A
	// bare node keeps the join: a primary-key probe is cheaper than
	// materialising every node id, and preserves existence exactly.
	idExpr   map[string]string
	uses     map[string]*varUse
	patCount map[string]int
	// derived maps a node variable to WHERE conjuncts on its properties
	// that are pushed into a derived table (SELECT id FROM nodes WHERE
	// ...), so a property filter is evaluated once per node, not once per
	// joined row. Only for scan-shaped queries (no id() equality making
	// the traversal selective) where the variable is otherwise only
	// identified.
	derived map[string][]expr
	// pendingStart defers the first pattern's start node so the first hop
	// can scan edges first and join the start node by key, instead of
	// probing edges once per start node.
	pending *pendingStart
}

type pendingStart struct {
	alias string
	conds []string
}

type varUse struct{ whole, prop, label bool }

func (c *compiler) idOf(alias string) string {
	if e, ok := c.idExpr[alias]; ok {
		return e
	}
	return alias + ".id"
}

// analyze records how each variable is referenced outside the patterns, and
// how many node patterns mention it.
func (c *compiler) analyze(q *query) {
	c.uses = map[string]*varUse{}
	c.patCount = map[string]int{}
	c.idExpr = map[string]string{}
	pathVars := map[string]bool{}
	for _, pt := range q.patterns {
		if pt.pathVar != "" {
			pathVars[pt.pathVar] = true
		}
		for _, n := range pt.nodes {
			if n.v != "" {
				c.patCount[n.v]++
			}
		}
	}
	mark := func(name string, f func(*varUse)) {
		u := c.uses[name]
		if u == nil {
			u = &varUse{}
			c.uses[name] = u
		}
		f(u)
	}
	var walk func(e expr)
	walk = func(e expr) {
		switch x := e.(type) {
		case *propExpr:
			mark(x.base, func(u *varUse) { u.prop = true })
		case *identExpr:
			mark(x.name, func(u *varUse) { u.whole = true })
		case *callExpr:
			if id, ok := firstArg(x).(*identExpr); ok {
				switch x.name {
				case "id", "count":
					return // identity only
				case "label", "labels", "type":
					mark(id.name, func(u *varUse) { u.label = true })
					return
				case "length":
					if pathVars[id.name] {
						return
					}
					mark(id.name, func(u *varUse) { u.whole = true })
					return
				}
			}
			for _, a := range x.args {
				walk(a)
			}
		case *binExpr:
			walk(x.l)
			walk(x.r)
		case *unExpr:
			walk(x.x)
		case *nullTest:
			walk(x.x)
		case *listExpr:
			for _, a := range x.items {
				walk(a)
			}
		}
	}
	for _, pt := range q.patterns {
		for _, n := range pt.nodes {
			for _, p := range n.props {
				walk(p.val)
			}
		}
		for _, r := range pt.rels {
			for _, p := range r.props {
				walk(p.val)
			}
		}
	}
	if q.where != nil {
		walk(q.where)
	}
	for _, it := range q.items {
		walk(it.e)
	}
	for _, o := range q.order {
		walk(o.e)
	}
	c.analyzeDerived(q)
}

// analyzeDerived finds node variables whose property WHERE conjuncts can be
// pushed into a derived table.
func (c *compiler) analyzeDerived(q *query) {
	c.derived = map[string][]expr{}
	// A selective traversal (id() equality anywhere) probes few rows;
	// materialising a filtered node set would cost more than it saves.
	for _, w := range c.whereConj {
		if _, _, ok := idEquality(w); ok {
			return
		}
	}
	// Right-hand node variables (single occurrence, not a pattern start).
	right := map[string]bool{}
	for _, pt := range q.patterns {
		for i, n := range pt.nodes {
			if i > 0 && n.v != "" && c.patCount[n.v] == 1 {
				right[n.v] = true
			}
		}
	}
	byVar := map[string][]expr{}
	for _, w := range c.whereConj {
		fv := map[string]bool{}
		freeVars(w, fv)
		if len(fv) != 1 || hasAgg(w) {
			continue
		}
		for v := range fv {
			if right[v] && mentionsProp(w, v) {
				byVar[v] = append(byVar[v], w)
			}
		}
	}
	for v, conjs := range byVar {
		// The variable must not be used as a whole node, label, or
		// property anywhere outside these conjuncts.
		u := c.uses[v]
		if u != nil && (u.whole || u.label) {
			continue
		}
		// Property uses outside the candidate conjuncts: count prop
		// mentions in items/order/pattern props and other conjuncts.
		propOutside := false
		var scan func(e expr)
		scan = func(e expr) {
			if e == nil || propOutside {
				return
			}
			if p, ok := e.(*propExpr); ok && p.base == v {
				propOutside = true
				return
			}
			switch x := e.(type) {
			case *callExpr:
				for _, a := range x.args {
					scan(a)
				}
			case *binExpr:
				scan(x.l)
				scan(x.r)
			case *unExpr:
				scan(x.x)
			case *nullTest:
				scan(x.x)
			case *listExpr:
				for _, a := range x.items {
					scan(a)
				}
			}
		}
		for _, it := range q.items {
			scan(it.e)
		}
		for _, o := range q.order {
			scan(o.e)
		}
		for _, pt := range q.patterns {
			for _, n := range pt.nodes {
				for _, p := range n.props {
					scan(p.val)
				}
			}
			for _, r := range pt.rels {
				for _, p := range r.props {
					scan(p.val)
				}
			}
		}
		cand := map[expr]bool{}
		for _, w := range conjs {
			cand[w] = true
		}
		for _, w := range c.whereConj {
			if !cand[w] {
				scan(w)
			}
		}
		if !propOutside {
			c.derived[v] = conjs
		}
	}
}

func mentionsProp(e expr, v string) bool {
	switch x := e.(type) {
	case *propExpr:
		return x.base == v
	case *callExpr:
		for _, a := range x.args {
			if mentionsProp(a, v) {
				return true
			}
		}
	case *binExpr:
		return mentionsProp(x.l, v) || mentionsProp(x.r, v)
	case *unExpr:
		return mentionsProp(x.x, v)
	case *nullTest:
		return mentionsProp(x.x, v)
	case *listExpr:
		for _, a := range x.items {
			if mentionsProp(a, v) {
				return true
			}
		}
	}
	return false
}

// idEquality reports whether e is id(v) = expr or expr = id(v) with expr
// referencing no variables, returning v and expr.
func idEquality(e expr) (string, expr, bool) {
	b, ok := e.(*binExpr)
	if !ok || b.op != "=" {
		return "", nil, false
	}
	for _, sides := range [][2]expr{{b.l, b.r}, {b.r, b.l}} {
		call, ok := sides[0].(*callExpr)
		if !ok || call.name != "id" || len(call.args) != 1 {
			continue
		}
		id, ok := call.args[0].(*identExpr)
		if !ok {
			continue
		}
		fv := map[string]bool{}
		freeVars(sides[1], fv)
		if len(fv) == 0 {
			return id.name, sides[1], true
		}
	}
	return "", nil, false
}

// elidable reports whether the right-hand node rn needs no table join.
func (c *compiler) elidable(rn *nodePat) bool {
	if rn.v == "" {
		return true
	}
	if c.patCount[rn.v] > 1 {
		return false
	}
	u := c.uses[rn.v]
	return u == nil || (!u.whole && !u.prop && !u.label)
}

// inNode renders the label/prop filter replacing a node join: the endpoint
// must be the id of a node satisfying conds, evaluated once per node.
func (c *compiler) inNode(alias, endpoint string, conds []string) string {
	return fmt.Sprintf("%s IN (SELECT id FROM %s AS %s WHERE %s)", endpoint, c.g.nodes, alias, strings.Join(conds, " AND "))
}

// derivedJoin renders a derived-table join for a node variable with pushed
// property conjuncts, or "" when the variable has none. conds are the
// pattern label/property conditions for the node.
func (c *compiler) derivedJoin(rn *nodePat, alias, endpoint string, conds []string) (string, error) {
	conjs := c.derived[rn.v]
	if len(conjs) == 0 {
		return "", nil
	}
	all := append([]string{}, conds...)
	for _, w := range conjs {
		sql, err := c.ex(w)
		if err != nil {
			return "", err
		}
		all = append(all, sql)
	}
	c.idExpr[alias] = endpoint
	return fmt.Sprintf(" JOIN (SELECT id FROM %s AS %s WHERE %s) %s ON %s.id = %s",
		c.g.nodes, alias, strings.Join(all, " AND "), alias, alias, endpoint), nil
}

func (c *compiler) arg(v any) string {
	c.nGen++
	name := fmt.Sprintf("g%d", c.nGen)
	c.args = append(c.args, cqlite.Named(name, v))
	c.slots = append(c.slots, argSlot{name: name, fixed: v, listIdx: -1})
	return ":" + name
}

// argParam is arg for one element of a list parameter.
func (c *compiler) argParam(param string, idx int, v any) string {
	c.nGen++
	name := fmt.Sprintf("g%d", c.nGen)
	c.args = append(c.args, cqlite.Named(name, v))
	c.slots = append(c.slots, argSlot{name: name, param: param, listIdx: idx})
	return ":" + name
}

func (c *compiler) requireParam(name string, list bool, listLen int) {
	if i, ok := c.reqSeen[name]; ok {
		if list {
			c.reqs[i].list = true
			c.reqs[i].listLen = listLen
		}
		return
	}
	c.reqSeen[name] = len(c.reqs)
	c.reqs = append(c.reqs, paramReq{name: name, list: list, listLen: listLen})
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
	c.slots = append(c.slots, argSlot{name: "p_" + name, param: name, listIdx: -1})
	c.requireParam(name, false, 0)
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
	c.analyze(q)
	first := true
	for _, pt := range q.patterns {
		cur, err := c.startNode(pt, &first)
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
		if len(c.derived) == 0 {
			w, err := c.ex(q.where)
			if err != nil {
				return "", err
			}
			c.where = append(c.where, w)
		} else {
			// Conjuncts pushed into derived tables are already applied.
			pushed := map[expr]bool{}
			for _, conjs := range c.derived {
				for _, w := range conjs {
					pushed[w] = true
				}
			}
			for _, w := range c.whereConj {
				if pushed[w] {
					continue
				}
				sql, err := c.ex(w)
				if err != nil {
					return "", err
				}
				c.where = append(c.where, sql)
			}
		}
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

func (c *compiler) startNode(pt *pattern, first *bool) (string, error) {
	n := pt.nodes[0]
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
	// Scan-shaped first hop with a derived right node: defer the start
	// node so hop can scan edges first (see pendingStart).
	if *first && len(pt.rels) > 0 && !pt.rels[0].varLen && len(c.derived[pt.nodes[1].v]) > 0 {
		c.pending = &pendingStart{alias: a, conds: conds}
		*first = false
		return a, nil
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
		fmt.Fprintf(&c.from, " JOIN %s ON %s.s = %s AND %s.depth >= %d", vl, vl, c.idOf(left), vl, rel.min)
		link := fmt.Sprintf("%s.d", vl)
		if bound {
			c.where = append(c.where, fmt.Sprintf("%s = %s", c.idOf(rightAlias), link))
			c.where = append(c.where, rconds...)
		} else if dj, err := c.derivedJoin(rn, rightAlias, link, rconds); err != nil {
			return "", "", err
		} else if dj != "" {
			c.from.WriteString(dj)
		} else if c.elidable(rn) && len(rconds) > 0 {
			c.idExpr[rightAlias] = link
			c.where = append(c.where, c.inNode(rightAlias, link, rconds))
		} else {
			fmt.Fprintf(&c.from, " JOIN %s AS %s ON %s.id = %s", c.g.nodes, rightAlias, rightAlias, link)
			if len(rconds) > 0 {
				c.from.WriteString(" AND " + strings.Join(rconds, " AND "))
			}
		}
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
	lid := c.idOf(left)
	var onEdge, target string
	switch rel.dir {
	case 1:
		onEdge, target = fmt.Sprintf("%s.src = %s", e, lid), e+".dst"
	case -1:
		onEdge, target = fmt.Sprintf("%s.dst = %s", e, lid), e+".src"
	default:
		onEdge = fmt.Sprintf("(%s.src = %s OR %s.dst = %s)", e, lid, e, lid)
		target = fmt.Sprintf("CASE WHEN %s.src = %s THEN %s.dst ELSE %s.src END", e, lid, e, e)
	}
	if c.pending != nil {
		// Edges first: scan edges once, join the start node by key.
		p := c.pending
		c.pending = nil
		fmt.Fprintf(&c.from, "FROM %s AS %s JOIN %s AS %s ON %s", c.g.edges, e, c.g.nodes, p.alias, onEdge)
		if len(p.conds) > 0 {
			c.from.WriteString(" AND " + strings.Join(p.conds, " AND "))
		}
		c.where = append(c.where, econds...)
	} else {
		fmt.Fprintf(&c.from, " JOIN %s AS %s ON %s", c.g.edges, e, strings.Join(append([]string{onEdge}, econds...), " AND "))
	}
	if bound {
		c.where = append(c.where, fmt.Sprintf("%s = %s", c.idOf(rightAlias), target))
		c.where = append(c.where, rconds...)
	} else if dj, err := c.derivedJoin(rn, rightAlias, target, rconds); err != nil {
		return "", "", err
	} else if dj != "" {
		c.from.WriteString(dj)
	} else if c.elidable(rn) && len(rconds) > 0 {
		c.idExpr[rightAlias] = target
		c.where = append(c.where, c.inNode(rightAlias, target, rconds))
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
	seedEq := ""
	conds, err := c.nodeConds("sn", ln)
	if err != nil {
		return "", "", err
	}
	// WHERE conjuncts that mention only the start node narrow where paths begin
	// (they still run in the main WHERE): id(a) = $id then starts one walk
	// instead of one from every node. An id() equality goes straight onto
	// the seed edge scan (an index probe), not through an IN subquery over
	// the nodes table, which the engine re-evaluates per scanned edge.
	if ln.v != "" {
		saved, had := c.vars[ln.v]
		c.vars[ln.v] = binding{kNode, "sn"}
		for _, w := range c.whereConj {
			if v, rhs, ok := idEquality(w); ok && v == ln.v && seedEq == "" {
				if sql, err := c.ex(rhs); err == nil {
					seedEq = sql
					continue
				}
			}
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
	if seedEq != "" {
		seedW = append(seedW, fmt.Sprintf("e.%s = %s", sc, seedEq))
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
		var zw []string
		if seedEq != "" {
			zw = append(zw, "zn.id = "+seedEq)
		}
		if startFilter != "" {
			zw = append(zw, "zn.id IN ("+startFilter+")")
		}
		if len(zw) > 0 {
			z += " WHERE " + strings.Join(zw, " AND ")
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
			c.requireParam(p.name, true, rv.Len())
			if rv.Len() == 0 {
				return "(0)", nil
			}
			ph := make([]string, 0, rv.Len())
			for i := 0; i < rv.Len(); i++ {
				ph = append(ph, c.argParam(p.name, i, rv.Index(i).Interface()))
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
			return c.idOf(b.alias), nil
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
		if id, ok := firstArg(x).(*identExpr); ok {
			// Counting a whole node/relationship counts identities: the
			// JSON object form embeds the id, so DISTINCT over it is
			// DISTINCT over id, and it is never NULL (id/label/type/props
			// are NOT NULL). Building JSON per row to count it is waste.
			if b, err := c.bound(id.name); err == nil {
				if x.distinct {
					return "count(DISTINCT " + c.idOf(b.alias) + ")", nil
				}
				return "count(" + c.idOf(b.alias) + ")", nil
			}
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
