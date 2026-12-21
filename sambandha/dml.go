package sambandha

import (
	"context"
	"fmt"
	"math/big"
	"sort"
	"strconv"
	"strings"
)

// ---------- INSERT ----------
func (d *DB) insertLocked(p *parser) (*Result, bool, error) {
	p.pos++ // INSERT
	if !p.eatKw("INTO") {
		return nil, false, fmt.Errorf("INSERT needs INTO")
	}
	kindName, err := p.ident()
	if err != nil {
		return nil, false, err
	}

	// INSERT INTO Customer(email='..').orders { ... }
	if p.sym("(") {
		p.pos++
		fld, err := p.ident()
		if err != nil {
			return nil, false, err
		}
		if !p.eatSym("=") && !p.eatSym("==") {
			return nil, false, fmt.Errorf("expected =")
		}
		v, err := p.parseValue()
		if err != nil {
			return nil, false, err
		}
		if err := p.expectSym(")"); err != nil {
			return nil, false, err
		}
		if err := p.expectSym("."); err != nil {
			return nil, false, err
		}
		linkName, err := p.ident()
		if err != nil {
			return nil, false, err
		}
		parents := d.findByField(kindName, fld, v)
		if len(parents) == 0 {
			return nil, false, fmt.Errorf("no %s with %s = %v", kindName, fld, v)
		}
		if len(parents) > 1 {
			return nil, false, fmt.Errorf("ambiguous %s reference", kindName)
		}
		parent := parents[0]
		pk, err := d.kind(kindName)
		if err != nil {
			return nil, false, err
		}
		lf := pk.field(linkName)
		var childKind, revRole string
		if lf != nil && lf.Link {
			childKind = lf.Type
		} else {
			// reverse relation: orders -> Order, filling the role the path names
			childKind, revRole, err = d.reverseKind(kindName, linkName)
			if err != nil {
				return nil, false, err
			}
		}
		o, err := p.parseObj(childKind)
		if err != nil {
			return nil, false, err
		}
		// reverse path: the child is linked to the parent through the named role
		if revRole != "" {
			child, err := d.createNodeAllowMissingRole(childKind, o, revRole)
			if err != nil {
				return nil, false, err
			}
			child.Links[revRole] = []int64{parent.ID}
			d.idx = nil
			d.markDirty(child.ID)
			if err := d.checkInvariants(child); err != nil {
				return nil, false, err
			}
			return &Result{Affected: 1, Rows: []map[string]any{{"id": child.ID}}}, true, nil
		}
		// forward path into a relation that points back at the parent
		ck, _ := d.kind(childKind)
		if ck != nil && ck.Relation {
			for _, f := range ck.Fields {
				if f.Link && strings.EqualFold(f.Type, kindName) {
					// link by id via synthetic ref on natural key if present,
					// else direct link after creation
					child, err := d.createNodeAllowMissingRole(childKind, o, f.Name)
					if err != nil {
						return nil, false, err
					}
					child.Links[f.Name] = []int64{parent.ID}
					d.idx = nil
					d.markDirty(child.ID)
					if err := d.checkInvariants(child); err != nil {
						return nil, false, err
					}
					return &Result{Affected: 1, Rows: []map[string]any{{"id": child.ID}}}, true, nil
				}
			}
		}
		child, err := d.createNode(childKind, o)
		if err != nil {
			return nil, false, err
		}
		if lf != nil {
			d.touchNode(parent)
			parent.Links[lf.Name] = append(parent.Links[lf.Name], child.ID)
			d.idx = nil
		}
		return &Result{Affected: 1, Rows: []map[string]any{{"id": child.ID}}}, true, nil
	}

	// INSERT INTO Kind SELECT ...
	if p.kw("SELECT") {
		rows, err := d.selectLocked(p, d.st)
		if err != nil {
			return nil, false, err
		}
		n := 0
		for _, r := range rows {
			o := &objVal{Kind: kindName}
			for k, v := range r {
				if k == "id" {
					continue
				}
				// last path segment as field name
				parts := strings.Split(k, ".")
				o.Fields = append(o.Fields, fieldVal{parts[len(parts)-1], v})
			}
			if _, err := d.createNode(kindName, o); err != nil {
				return nil, false, err
			}
			n++
		}
		return &Result{Affected: n}, true, nil
	}

	var objs []*objVal
	for {
		o, err := p.parseObj(kindName)
		if err != nil {
			return nil, false, err
		}
		objs = append(objs, o)
		if !p.eatSym(",") {
			break
		}
	}
	// KEY 'idempotency'
	idemKey := ""
	if p.eatKw("KEY") {
		value, err := p.parseValue()
		if err != nil {
			return nil, false, err
		}
		var ok bool
		idemKey, ok = value.(string)
		if !ok {
			return nil, false, fmt.Errorf("KEY needs a string")
		}
		if prev, ok := d.st.Idem[idemKey]; ok {
			res := &Result{Affected: 0, Plan: "idempotent replay: " + prev}
			if p.eatKw("RETURNING") {
				// answer from the rows the first call created
				rows, err := d.returningRows(p, d.idemNodes(prev))
				if err != nil {
					return nil, false, err
				}
				res.Rows = rows
				res.Columns = d.takeColumns()
			}
			return res, false, nil
		}
	}
	var created []*Node
	for _, o := range objs {
		n, err := d.createNode(kindName, o)
		if err != nil {
			return nil, false, err
		}
		created = append(created, n)
	}
	if idemKey != "" {
		d.st.Idem[idemKey] = fmt.Sprintf("%s ids=%v", kindName, nodeIDs(created))
		d.schemaDirty = true
	}
	res := &Result{Affected: len(created)}
	if p.eatKw("RETURNING") {
		rows, err := d.returningRows(p, created)
		if err != nil {
			return nil, false, err
		}
		res.Rows = rows
		res.Columns = d.takeColumns()
	} else {
		for _, n := range created {
			res.Rows = append(res.Rows, map[string]any{"id": n.ID, "kind": n.Kind})
		}
	}
	return res, true, nil
}

// idemNodes resolves the "Kind ids=[1 2]" note stored with an idempotency
// key back to the nodes the first call created.
func (d *DB) idemNodes(note string) []*Node {
	i := strings.Index(note, "ids=[")
	if i < 0 {
		return nil
	}
	rest := note[i+len("ids=["):]
	if j := strings.Index(rest, "]"); j >= 0 {
		rest = rest[:j]
	}
	var out []*Node
	for _, f := range strings.Fields(rest) {
		if id, err := strconv.ParseInt(f, 10, 64); err == nil {
			if n := d.st.Nodes[id]; n != nil && !n.Deleted {
				out = append(out, n)
			}
		}
	}
	return out
}

func nodeIDs(ns []*Node) []int64 {
	var ids []int64
	for _, n := range ns {
		ids = append(ids, n.ID)
	}
	return ids
}

func (d *DB) createNodeAllowMissingRole(kindName string, o *objVal, role string) (*Node, error) {
	// temporarily mark role optional
	k, err := d.kind(kindName)
	if err != nil {
		return nil, err
	}
	f := k.field(role)
	was := f.Optional
	f.Optional = true
	n, err := d.createNode(kindName, o)
	f.Optional = was
	return n, err
}

// reverseKind resolves a path segment such as "orders" or "transfers_as_to"
// to the child kind and the role through which it points at the parent.
func (d *DB) reverseKind(parentKind, seg string) (kind, role string, err error) {
	var matches []string
	var kinds, roles []string
	for name, k := range d.st.Kinds {
		for _, f := range k.Fields {
			if f.Link && strings.EqualFold(f.Type, parentKind) && reverseNameMatches(seg, name, f.Name) {
				matches = append(matches, name+"."+f.Name)
				kinds = append(kinds, name)
				roles = append(roles, f.Name)
			}
		}
	}
	if len(matches) == 0 {
		return "", "", fmt.Errorf("%s has no link/relation %q", parentKind, seg)
	}
	if len(matches) > 1 {
		sort.Strings(matches)
		return "", "", fmt.Errorf("ambiguous path %q: %v (name the role, e.g. <kind>s_as_<role>)", seg, matches)
	}
	return kinds[0], roles[0], nil
}

func (d *DB) returningRows(p *parser, nodes []*Node) ([]map[string]any, error) {
	var items []selectItem
	for {
		it, err := parseSelectItem(p)
		if err != nil {
			return nil, err
		}
		items = append(items, it)
		if !p.eatSym(",") {
			break
		}
	}
	resolveItemKeys(items)
	d.lastColumns = columnNames(items)
	var rows []map[string]any
	for _, n := range nodes {
		rows = append(rows, d.expandRow(n, items)...)
	}
	return rows, nil
}

// ---------- UPDATE ----------
func (d *DB) updateLocked(p *parser) (*Result, bool, error) {
	p.pos++ // UPDATE
	kindName, err := p.ident()
	if err != nil {
		return nil, false, err
	}
	k, err := d.kind(kindName)
	if err != nil {
		return nil, false, err
	}
	type assignment struct {
		path    pathExpr
		val     any
		remove  bool
		arith   string    // * + - / with literal
		operand *pathExpr // left side of the arithmetic: SET total = price * 2
	}
	var assigns []assignment
	if p.eatKw("SET") {
		for {
			path, err := p.parsePath()
			if err != nil {
				return nil, false, err
			}
			if err := p.expectSym("="); err != nil {
				return nil, false, err
			}
			// arithmetic: dose_mg = dose_mg * 0.5
			save := p.pos
			if v, err := p.parseValue(); err == nil {
				if pe, isPath := v.(pathExpr); isPath && (p.sym("*") || p.sym("+") || p.sym("-") || p.sym("/")) {
					op := p.next().val
					lit, err := p.parseValue()
					if err != nil {
						return nil, false, err
					}
					assigns = append(assigns, assignment{path: path, val: lit, arith: op, operand: &pe})
				} else {
					assigns = append(assigns, assignment{path: path, val: v})
				}
			} else {
				p.pos = save
				return nil, false, err
			}
			if !p.eatSym(",") {
				break
			}
		}
	}
	if p.eatKw("REMOVE") {
		path, err := p.parsePath()
		if err != nil {
			return nil, false, err
		}
		assigns = append(assigns, assignment{path: path, remove: true})
	}
	var where expr
	if p.eatKw("WHERE") {
		where, err = p.parseExpr()
		if err != nil {
			return nil, false, err
		}
	}
	var targets []*Node
	for _, n := range d.liveNodes(k.Name) {
		if where == nil || d.evalExprOn(n, where) {
			targets = append(targets, n)
		}
	}
	if err := d.takeSubErr(); err != nil {
		return nil, false, err
	}
	for _, n := range targets {
		for _, a := range assigns {
			if err := d.applyAssign(k, n, a.path, a.val, a.remove, a.arith, a.operand); err != nil {
				return nil, false, err
			}
		}
		if err := d.checkInvariants(n); err != nil {
			return nil, false, err
		}
	}
	// an update may not create what an insert would refuse
	if err := d.checkKindUniqueness(k, targets); err != nil {
		return nil, false, err
	}
	res := &Result{Affected: len(targets)}
	if p.eatKw("RETURNING") {
		rows, err := d.returningRows(p, targets)
		if err != nil {
			return nil, false, err
		}
		res.Rows = rows
		res.Columns = d.takeColumns()
	}
	return res, true, nil
}

func (d *DB) applyAssign(k *Kind, n *Node, path pathExpr, val any, remove bool, arithOp string, operand *pathExpr) error {
	d.idx = nil // field/link change invalidates indexes
	d.touchNode(n)
	if len(path.Parts) == 2 {
		// shared copy-on-edit: addresses.city = 'Brooklyn'
		lf := k.field(path.Parts[0])
		if lf != nil && lf.Link && lf.Lifecycle == "SHARED" {
			ids := n.Links[lf.Name]
			var newIDs []int64
			for _, id := range ids {
				old := d.st.Nodes[id]
				cv, err := d.childFieldValue(old, path.Parts[1], val)
				if err != nil {
					return err
				}
				clone := &Node{ID: d.st.NextID, Kind: old.Kind, Gen: 1,
					Fields: map[string]any{}, Links: map[string][]int64{}}
				d.st.NextID++
				for fk, fv := range old.Fields {
					clone.Fields[fk] = fv
				}
				for lk, lv := range old.Links {
					clone.Links[lk] = append([]int64{}, lv...)
				}
				clone.Fields[path.Parts[1]] = cv
				d.st.Nodes[clone.ID] = clone
				d.markDirty(clone.ID)
				newIDs = append(newIDs, clone.ID)
			}
			n.Links[lf.Name] = newIDs
			return nil
		}
		// owned/linked field edit in place
		if lf != nil && lf.Link {
			for _, id := range n.Links[lf.Name] {
				child := d.st.Nodes[id]
				if child == nil {
					continue
				}
				cv, err := d.childFieldValue(child, path.Parts[1], val)
				if err != nil {
					return err
				}
				d.touchNode(child)
				if child.Fields == nil {
					child.Fields = map[string]any{}
				}
				child.Fields[path.Parts[1]] = cv
			}
			return nil
		}
	}
	if len(path.Parts) != 1 {
		return fmt.Errorf("unsupported UPDATE path %s", strings.Join(path.Parts, "."))
	}
	f := k.field(path.Parts[0])
	if f == nil {
		return fmt.Errorf("%s has no field/role %q", k.Name, path.Parts[0])
	}
	if remove {
		delete(n.Links, f.Name)
		delete(n.Fields, f.Name)
		return nil
	}
	if f.Link {
		ids, err := d.resolveLink(f, val)
		if err != nil {
			return err
		}
		if n.Links == nil {
			n.Links = make(map[string][]int64, 1)
		}
		n.Links[f.Name] = ids
		return nil
	}
	if arithOp != "" {
		// exact arithmetic on the operand the statement names (default: the
		// field being assigned), never through float64
		var cur any = n.Fields[f.Name]
		if operand != nil {
			vals := d.evalPath(n, operand.Parts)
			if len(vals) == 0 {
				return fmt.Errorf("%s has no value for %s", k.Name, strings.Join(operand.Parts, "."))
			}
			cur = vals[0]
		}
		r, ok := arithRat(cur, arithOp, val)
		if !ok {
			return fmt.Errorf("cannot compute %v %s %v (division by zero or a non-numeric operand)", cur, arithOp, val)
		}
		var out any = Decimal(ratPlainDecimal(r))
		if strings.EqualFold(f.Type, "int") || strings.EqualFold(f.Type, "integer") {
			if !r.IsInt() || !r.Num().IsInt64() {
				return fmt.Errorf("%s.%s is an int; %s is not a whole number in range", k.Name, f.Name, ratPlainDecimal(r))
			}
			out = r.Num().Int64()
		}
		v, err := validateValue(k, f, out)
		if err != nil {
			return err
		}
		if n.Fields == nil {
			n.Fields = make(map[string]any, 1)
		}
		n.Fields[f.Name] = v
		return nil
	}
	v, err := validateValue(k, f, val)
	if err != nil {
		return err
	}
	if n.Fields == nil {
		n.Fields = make(map[string]any, 1)
	}
	n.Fields[f.Name] = v
	return nil
}

// childFieldValue validates val against the declared type of field name on
// the child's kind, so a nested edit (wallet.balance = 25) stores the same
// canonical Go type as a direct write, and an invalid one is refused.
func (d *DB) childFieldValue(child *Node, name string, val any) (any, error) {
	ck, err := d.kind(child.Kind)
	if err != nil {
		return nil, err
	}
	cf := ck.field(name)
	if cf == nil || cf.Link {
		return nil, fmt.Errorf("%s has no field %q", child.Kind, name)
	}
	return validateValue(ck, cf, val)
}

// ---------- DELETE / PURGE ----------
func (d *DB) deleteLocked(p *parser, purge bool) (*Result, bool, error) {
	p.pos++ // DELETE or PURGE
	cascade := p.eatKw("CASCADE")
	p.eatKw("FROM")
	kindName, err := p.ident()
	if err != nil {
		return nil, false, err
	}
	k, err := d.kind(kindName)
	if err != nil {
		return nil, false, err
	}
	var where expr
	if p.eatKw("WHERE") {
		where, err = p.parseExpr()
		if err != nil {
			return nil, false, err
		}
	}
	var targets []*Node
	for _, n := range d.liveNodes(k.Name) {
		if where == nil || d.evalExprOn(n, where) {
			targets = append(targets, n)
		}
	}
	if err := d.takeSubErr(); err != nil {
		return nil, false, err
	}
	if d.opts.Strict && cascade {
		return nil, false, fmt.Errorf("strict mode: DELETE CASCADE disabled")
	}
	affected := 0
	var returning []*Node
	var victims []int64
	if purge {
		d.purgeSink = &victims
		defer func() { d.purgeSink = nil }()
	}
	for _, n := range targets {
		cnt, err := d.deleteNode(n, cascade, map[int64]bool{})
		if err != nil {
			return nil, false, err
		}
		affected += cnt
		returning = append(returning, n)
	}
	if purge {
		d.purgeVictims(victims)
	}
	res := &Result{Affected: affected}
	if p.eatKw("RETURNING") {
		// returning evaluated on pre-delete snapshot values still in nodes
		rows, err := d.returningRows(p, returning)
		if err != nil {
			return nil, false, err
		}
		res.Rows = rows
		res.Columns = d.takeColumns()
	}
	return res, true, nil
}

// deleteNode applies contract lifecycle. Returns nodes deleted.
func (d *DB) deleteNode(n *Node, cascade bool, seen map[int64]bool) (int, error) {
	d.touchNode(n)
	if n.Deleted || seen[n.ID] {
		return 0, nil
	}
	seen[n.ID] = true
	k := d.st.Kinds[n.Kind]

	// who references me?
	type ref struct {
		from *Node
		f    *Field
	}
	var restrictRefs []ref
	var ownedByRefs []ref
	var cascadeRefs []ref
	for _, other := range d.st.Nodes {
		if other.Deleted || other.ID == n.ID {
			continue
		}
		ok := d.st.Kinds[other.Kind]
		if ok == nil {
			continue
		}
		for _, f := range ok.Fields {
			if !f.Link {
				continue
			}
			for _, id := range other.Links[f.Name] {
				if id != n.ID {
					continue
				}
				switch {
				case f.Lifecycle == "OWNED-BY":
					ownedByRefs = append(ownedByRefs, ref{other, f})
				case f.Cascade || cascade:
					cascadeRefs = append(cascadeRefs, ref{other, f})
				case f.Restrict || f.Lifecycle == "REFERENCED":
					restrictRefs = append(restrictRefs, ref{other, f})
				case f.Lifecycle == "SHARED" || f.Lifecycle == "OWNED":
					// unlink only
				default:
					restrictRefs = append(restrictRefs, ref{other, f})
				}
			}
		}
	}
	if len(restrictRefs) > 0 && !cascade {
		counts := map[string]int{}
		for _, r := range restrictRefs {
			counts[r.from.Kind+" as "+r.f.Name]++
		}
		var parts []string
		for kk, c := range counts {
			parts = append(parts, fmt.Sprintf("%d %s", c, kk))
		}
		return 0, fmt.Errorf("cannot delete %s#%d: referenced by %s. Delete those first, or DELETE CASCADE",
			n.Kind, n.ID, strings.Join(parts, ", "))
	}
	affected := 0
	for _, r := range ownedByRefs {
		c, err := d.deleteNode(r.from, cascade, seen)
		if err != nil {
			return 0, err
		}
		affected += c
	}
	for _, r := range cascadeRefs {
		c, err := d.deleteNode(r.from, cascade, seen)
		if err != nil {
			return 0, err
		}
		affected += c
	}
	if cascade {
		for _, r := range restrictRefs {
			c, err := d.deleteNode(r.from, cascade, seen)
			if err != nil {
				return 0, err
			}
			affected += c
		}
	}
	// my owned children die; shared dereferenced (deleted at refcount 0)
	if k != nil {
		for _, f := range k.Fields {
			if !f.Link {
				continue
			}
			for _, id := range n.Links[f.Name] {
				child := d.st.Nodes[id]
				if child == nil || child.Deleted {
					continue
				}
				switch f.Lifecycle {
				case "OWNED":
					c, err := d.deleteNode(child, cascade, seen)
					if err != nil {
						return 0, err
					}
					affected += c
				case "SHARED":
					if d.refCount(child.ID, n.ID) == 0 {
						c, err := d.deleteNode(child, cascade, seen)
						if err != nil {
							return 0, err
						}
						affected += c
					}
				}
			}
		}
	}
	if d.purgeSink != nil {
		*d.purgeSink = append(*d.purgeSink, n.ID)
	}
	n.Deleted = true
	n.Gen++
	d.idx = nil
	d.markDirty(n.ID)
	return affected + 1, nil
}

func (d *DB) refCount(targetID, excludeID int64) int {
	cnt := 0
	for _, other := range d.st.Nodes {
		if other.Deleted || other.ID == excludeID {
			continue
		}
		for _, ids := range other.Links {
			for _, id := range ids {
				if id == targetID {
					cnt++
				}
			}
		}
	}
	return cnt
}

// purgedStatement replaces the statement text of every record that touched
// a purged node (and of the PURGE itself), because statements carry literal
// values ("INSERT ... email: 'p@x.com'").
const purgedStatement = "[statement redacted by PURGE]"

// purgeVictims erases everything a PURGE deleted from live state: the
// targets, the nodes its cascade and OWNED lifecycle removed, and owned
// nodes that were soft-deleted earlier. Live state changes now (it is rolled
// back with the statement); history erasure waits for the commit.
func (d *DB) purgeVictims(victims []int64) {
	set := make(map[int64]bool, len(victims))
	ids := make([]int64, 0, len(victims))
	add := func(id int64) {
		if !set[id] {
			set[id] = true
			ids = append(ids, id)
		}
	}
	for _, id := range victims {
		add(id)
	}
	// Close over ownership: soft-deleted nodes OWNED-BY a victim, and
	// soft-deleted nodes a victim OWNS, would otherwise keep their data.
	for grew := true; grew; {
		before := len(ids)
		for _, o := range d.st.Nodes {
			if !o.Deleted || set[o.ID] {
				continue
			}
			if ok := d.st.Kinds[o.Kind]; ok != nil {
				for _, f := range ok.Fields {
					if f.Link && f.Lifecycle == "OWNED-BY" {
						for _, id := range o.Links[f.Name] {
							if set[id] {
								add(o.ID)
							}
						}
					}
				}
			}
		}
		for _, id := range append([]int64(nil), ids...) {
			v := d.st.Nodes[id]
			if v == nil {
				continue
			}
			if k := d.st.Kinds[v.Kind]; k != nil {
				for _, f := range k.Fields {
					if f.Link && f.Lifecycle == "OWNED" {
						for _, tid := range v.Links[f.Name] {
							if t := d.st.Nodes[tid]; t != nil && t.Deleted {
								add(tid)
							}
						}
					}
				}
			}
		}
		grew = len(ids) > before
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		if n := d.st.Nodes[id]; n != nil {
			d.touchNode(n) // journal it so a failed statement can put it back
		}
		d.pendingPurge = append(d.pendingPurge, id)
		d.markDirty(id)
		delete(d.st.Nodes, id)
	}
	// nothing may keep pointing at an erased node
	for _, o := range d.st.Nodes {
		for role, targets := range o.Links {
			kept := targets[:0:0]
			for _, id := range targets {
				if !set[id] {
					kept = append(kept, id)
				}
			}
			if len(kept) != len(targets) {
				d.touchNode(o)
				if len(kept) == 0 {
					delete(o.Links, role)
				} else {
					o.Links[role] = kept
				}
			}
		}
	}
	d.idx = nil
}

// erasePurged removes the given node IDs from every history record, redacts
// the statement text of the records that carried them, and rewrites the log.
// It runs only after the PURGE's own transaction has been committed, so a
// dry run, a rolled-back transaction or a failed statement never destroys
// history. Records whose content changed are re-chained, so the log stays
// verifiable after an erasure.
func (d *DB) erasePurged(ids []int64) error {
	for i := range d.history {
		touched := false
		for _, id := range ids {
			if d.history[i].State != nil {
				if _, ok := d.history[i].State.Nodes[id]; ok {
					touched = true
				}
				delete(d.history[i].State.Nodes, id)
			}
			if d.history[i].Delta != nil {
				if _, ok := d.history[i].Delta.Nodes[id]; ok {
					touched = true
				}
				delete(d.history[i].Delta.Nodes, id)
			}
		}
		if touched {
			d.history[i].Stmt = purgedStatement
		}
	}
	if n := len(d.history); n > 0 { // the PURGE statement itself
		d.history[n-1].Stmt = purgedStatement
	}
	d.rechainHistory()
	if d.path != "" {
		return d.rewriteLogLocked()
	}
	return nil
}

// rechainHistory recomputes Prev/CRC/Hash for every delta record in order.
func (d *DB) rechainHistory() {
	prev := ""
	for i := range d.history {
		rec := &d.history[i]
		if rec.Delta != nil {
			chainRecord(rec, prev)
		} else {
			rec.Prev = prev // legacy snapshot: payload formula unknown, keep its hash
		}
		prev = rec.Hash
	}
}

func (d *DB) rewriteLogLocked() error {
	var buf strings.Builder
	for _, rec := range d.history {
		out := rec
		if d.opts.Passphrase != "" && rec.Delta != nil {
			sealed, err := d.seal(recordPayload(rec.Stmt, rec.Delta))
			if err != nil {
				return err
			}
			out.Sealed = sealed
			out.State = nil
			out.Delta = nil
			out.Stmt = ""
		}
		buf.WriteString(mustJSON(out) + "\n")
	}
	return writeFileAtomic(d.path, []byte(buf.String()))
}

// ---------- ADOPT / RELEASE ----------
func (d *DB) adoptLocked(p *parser) (*Result, bool, error) {
	p.pos++ // ADOPT
	if !p.eatKw("TABLE") {
		return nil, false, fmt.Errorf("ADOPT needs TABLE")
	}
	table, err := p.ident()
	if err != nil {
		return nil, false, err
	}
	if !p.eatKw("AS") {
		return nil, false, fmt.Errorf("ADOPT needs AS")
	}
	relation := false
	if p.eatKw("RELATION") {
		relation = true
	} else if p.eatKw("THING") || p.eatKw("ENTITY") {
	} else {
		return nil, false, fmt.Errorf("ADOPT AS thing|relation")
	}
	kindName, err := p.ident()
	if err != nil {
		return nil, false, err
	}
	if d.source == nil {
		return nil, false, fmt.Errorf("ADOPT needs an attached cQlite source (AttachSource)")
	}
	// mapping { col -> role: Type ANNOTATIONS, col: NATURAL KEY, ... }
	type mapping struct {
		col, name, typ string
		ann            []string
	}
	var maps []mapping
	if p.eatSym("{") {
		for !p.sym("}") {
			col, err := p.ident()
			if err != nil {
				return nil, false, err
			}
			m := mapping{col: col, name: col}
			if p.eatSym("->") {
				role, err := p.ident()
				if err != nil {
					return nil, false, err
				}
				m.name = role
				if p.eatSym(":") {
					typ, err := p.ident()
					if err != nil {
						return nil, false, err
					}
					m.typ = typ
				}
			} else if p.eatSym(":") {
				// col: NATURAL KEY
				for p.peek().kind == "ident" {
					m.ann = append(m.ann, strings.ToUpper(p.next().val))
				}
			}
			for p.peek().kind == "ident" {
				m.ann = append(m.ann, strings.ToUpper(p.next().val))
			}
			maps = append(maps, m)
			p.eatSym(",")
		}
		if err := p.expectSym("}"); err != nil {
			return nil, false, err
		}
	}
	// declared column types from source schema (works on empty tables)
	colTypes := map[string]string{}
	if prows, perr := d.source.Query(context.Background(), "PRAGMA table_info("+table+")"); perr == nil {
		for {
			r, ok := prows.Next()
			if !ok {
				break
			}
			if len(r) >= 3 {
				colTypes[fmt.Sprint(r[1])] = strings.ToUpper(fmt.Sprint(r[2]))
			}
		}
	}
	rows, err := d.source.Query(context.Background(), "SELECT * FROM "+table)
	if err != nil {
		return nil, false, fmt.Errorf("adopt %s: %w", table, err)
	}
	// build kind from columns + mapping
	k := &Kind{Name: kindName, Relation: relation}
	byCol := map[string]mapping{}
	for _, m := range maps {
		byCol[m.col] = m
	}
	for _, col := range rows.Columns {
		if col == "id" {
			continue
		}
		m, has := byCol[col]
		f := &Field{Name: col, Type: "text", Optional: true}
		switch ct := colTypes[col]; {
		case strings.Contains(ct, "DECIMAL") || strings.Contains(ct, "NUMERIC") || strings.Contains(ct, "REAL"):
			f.Type = "decimal"
		case strings.Contains(ct, "INT"):
			f.Type = "int"
		case strings.Contains(ct, "BOOL"):
			f.Type = "bool"
		case strings.Contains(ct, "DATE"):
			f.Type = "date"
		}
		if has {
			f.Name = m.name
			if m.typ != "" {
				f.Type = m.typ
				f.Link = true
				f.Lifecycle = "REFERENCED"
			}
			for _, a := range m.ann {
				switch a {
				case "NATURAL", "KEY":
					f.NaturalKey = true
				case "RESTRICT":
					f.Restrict = true
				case "CASCADE":
					f.Cascade = true
				case "SHARED":
					f.Lifecycle = "SHARED"
				case "OWNED":
					f.Lifecycle = "OWNED"
				}
			}
		}
		k.Fields = append(k.Fields, f)
	}
	d.schemaDirty = true
	d.st.Kinds[kindName] = k
	d.st.Adopted[table] = kindName
	if d.st.AdoptMaps == nil {
		d.st.AdoptMaps = map[string]map[string]string{}
	}
	colMap := map[string]string{}
	for _, col := range rows.Columns {
		if m, has := byCol[col]; has {
			colMap[col] = m.name
		} else {
			colMap[col] = col
		}
	}
	d.st.AdoptMaps[table] = colMap
	// import rows; FK columns resolve by source id -> node with same
	// adopted id mapping kept in Fields["__src_id"] during import
	srcID := map[string]map[any]int64{} // kind -> source id -> node id
	// first pass needs target kinds already adopted; resolve lazily by
	// scanning nodes' __src_id
	findSrc := func(kind string, id any) (int64, bool) {
		for _, n := range d.st.Nodes {
			if n.Kind == kind && equalVal(n.Fields["__src_id"], normalize(id)) {
				return n.ID, true
			}
		}
		return 0, false
	}
	_ = srcID
	imported := 0
	orphans, orphanSample := 0, []string(nil)
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		n := &Node{ID: d.st.NextID, Kind: kindName, Gen: 1,
			Fields: map[string]any{}, Links: map[string][]int64{}}
		d.st.NextID++
		for i, col := range rows.Columns {
			v := normalize(row[i])
			if col == "id" {
				n.Fields["__src_id"] = v
				continue
			}
			m, has := byCol[col]
			name := col
			if has {
				name = m.name
			}
			f := k.field(name)
			if f != nil && f.Link {
				if targetID, ok := findSrc(f.Type, v); ok {
					n.Links[f.Name] = []int64{targetID}
				} else if v != nil {
					if _, declared := d.st.Kinds[f.Type]; !declared {
						return nil, false, fmt.Errorf("adopt %s: %s points at %s, which is not adopted yet: ADOPT %s first", table, col, f.Type, f.Type)
					}
					orphans++
					if len(orphanSample) < 5 {
						orphanSample = append(orphanSample, fmt.Sprintf("%s.id=%v (%s=%v)", table, n.Fields["__src_id"], col, v))
					}
				}
			} else if v != nil {
				n.Fields[name] = v
				if f != nil && scalarTypes[strings.ToLower(f.Type)] == false && f.Type == "text" {
					// infer type from value for later validation
					switch v.(type) {
					case int64:
						f.Type = "int"
					case Decimal:
						f.Type = "decimal"
					case bool:
						f.Type = "bool"
					}
				}
			}
		}
		d.st.Nodes[n.ID] = n
		d.markDirty(n.ID)
		imported++
	}
	if orphans > 0 {
		more := ""
		if orphans > len(orphanSample) {
			more = fmt.Sprintf(" and %d more", orphans-len(orphanSample))
		}
		return nil, false, fmt.Errorf("adopt %s: %d row(s) point at a row that does not exist, so the table cannot be put under contract yet: %s%s. Fix or remove them in the table, then ADOPT again",
			table, orphans, strings.Join(orphanSample, ", "), more)
	}
	d.idx = nil
	return &Result{Affected: imported, Plan: fmt.Sprintf("adopted table %s as %s (%d rows)", table, kindName, imported)}, true, nil
}

func (d *DB) releaseLocked(p *parser) (*Result, bool, error) {
	p.pos++ // RELEASE
	p.eatKw("THING")
	p.eatKw("ENTITY")
	p.eatKw("RELATION")
	name, err := p.ident()
	if err != nil {
		return nil, false, err
	}
	kind := name
	for kn := range d.st.Kinds {
		if strings.EqualFold(kn, name) {
			kind = kn
		}
	}
	adopted := false
	for _, k := range d.st.Adopted {
		if k == kind {
			adopted = true
		}
	}
	if adopted {
		// the table must not be released while rows of other adopted tables still point at it
		for _, n := range d.st.Nodes {
			if n.Deleted || n.Kind == kind {
				continue
			}
			for role, ids := range n.Links {
				for _, id := range ids {
					if t := d.st.Nodes[id]; t != nil && t.Kind == kind && !t.Deleted {
						return nil, false, fmt.Errorf("cannot release %s: %s rows still point at it through %s (release those tables first)", kind, n.Kind, role)
					}
				}
			}
		}
	}
	d.schemaDirty = true
	delete(d.st.Kinds, kind)
	for t, k := range d.st.Adopted {
		if k == kind {
			delete(d.st.Adopted, t)
			delete(d.st.AdoptMaps, t)
		}
	}
	released := 0
	if adopted {
		// Sambandha's copy of the table's rows goes with the adoption (the table itself is
		// untouched), so a later ADOPT starts clean instead of piling up duplicates.
		for id, n := range d.st.Nodes {
			if n.Kind == kind {
				d.touchNode(n)
				d.markDirty(id)
				delete(d.st.Nodes, id)
				released++
			}
		}
		d.idx = nil
	}
	return &Result{Affected: 1, Plan: fmt.Sprintf("released %s (%d mirrored rows dropped)", kind, released)}, true, nil
}

// ratPlainDecimal renders an exact rational as canonical plain decimal text.
// Terminating decimals are exact; a repeating one is rounded to 18 places.
func ratPlainDecimal(r *big.Rat) string {
	if r.IsInt() {
		return r.Num().String()
	}
	den := new(big.Int).Set(r.Denom())
	two, five := big.NewInt(2), big.NewInt(5)
	twos, fives := 0, 0
	m := new(big.Int)
	for {
		q, rem := new(big.Int).QuoRem(den, two, m)
		if rem.Sign() != 0 {
			break
		}
		den, twos = q, twos+1
	}
	for {
		q, rem := new(big.Int).QuoRem(den, five, m)
		if rem.Sign() != 0 {
			break
		}
		den, fives = q, fives+1
	}
	places := 18
	if den.Cmp(big.NewInt(1)) == 0 { // only 2s and 5s: finite expansion
		places = twos
		if fives > places {
			places = fives
		}
	}
	out := r.FloatString(places)
	if strings.Contains(out, ".") {
		out = strings.TrimRight(strings.TrimRight(out, "0"), ".")
	}
	return out
}

// checkKindUniqueness verifies the natural key and unique() contracts after
// an UPDATE: no updated row may equal another row (updated or not).
func (d *DB) checkKindUniqueness(k *Kind, targets []*Node) error {
	nk := k.naturalKeyFields()
	if len(nk) == 0 && len(k.Unique) == 0 {
		return nil
	}
	isTarget := make(map[int64]bool, len(targets))
	for _, n := range targets {
		isTarget[n.ID] = true
	}
	natSeen := map[string]int64{}
	uniSeen := map[uint64]int64{}
	uniCollisions := map[uint64][]int64{}
	for _, n := range d.liveNodes(k.Name) {
		if len(nk) > 0 {
			key := keyOf(n, nk)
			if o, dup := natSeen[key]; dup && (isTarget[n.ID] || isTarget[o]) {
				return fmt.Errorf("%s with natural key %s already exists", k.Name, key)
			}
			natSeen[key] = n.ID
		}
		if len(k.Unique) > 0 {
			hash := uniqueHash(k, n)
			if o, dup := uniSeen[hash]; dup {
				other := d.st.Nodes[o]
				if other != nil && uniqueValuesEqual(k, n, other) && (isTarget[n.ID] || isTarget[o]) {
					return fmt.Errorf("%s violates unique (%s): already exists", k.Name, strings.Join(k.Unique, ", "))
				}
				for _, collisionID := range uniCollisions[hash] {
					if other := d.st.Nodes[collisionID]; other != nil && uniqueValuesEqual(k, n, other) && (isTarget[n.ID] || isTarget[collisionID]) {
						return fmt.Errorf("%s violates unique (%s): already exists", k.Name, strings.Join(k.Unique, ", "))
					}
				}
				if other == nil || !uniqueValuesEqual(k, n, other) {
					uniCollisions[hash] = append(uniCollisions[hash], n.ID)
				}
			} else {
				uniSeen[hash] = n.ID
			}
		}
	}
	return nil
}
