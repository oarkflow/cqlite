package sambandha

import (
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"
)

// Result of a statement.
type Result struct {
	Rows     []map[string]any `json:"rows,omitempty"`
	Columns  []string         `json:"columns,omitempty"` // result keys in select-list order
	Affected int              `json:"affected"`
	Plan     string           `json:"plan,omitempty"`
}

// Exec runs one or more statements. A single statement is atomic:
// on error the state is restored exactly.
// Bind ? with positional values, or :name with string-keyed maps, structs,
// slices of binding sources, cqlite.Named, or sql.Named. Structs support
// db/sql/json tags. Named placeholders can reuse the same value.
func (d *DB) Exec(stmt string, params ...any) (*Result, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	// Adoption may have changed (also on rollback), but rebuilding the guard
	// set allocates a map per Exec; skip it when nothing is adopted and the
	// set is already empty.
	defer func() {
		if len(d.st.Adopted) > 0 || len(d.guardSet) > 0 {
			d.refreshGuard()
		}
	}()
	if d.closed {
		return nil, fmt.Errorf("sambandha: closed")
	}
	var last *Result
	pi := 0 // positional placeholders continue across the statements of one Exec
	if !strings.Contains(stmt, ";") {
		// single statement (the common case): no split slice
		if s := strings.TrimSpace(stmt); s != "" {
			r, err := d.execOneAt(s, params, &pi)
			if err != nil {
				return nil, err
			}
			last = r
		}
	} else {
		for _, s := range splitStatements(stmt) {
			r, err := d.execOneAt(s, params, &pi)
			if err != nil {
				return nil, err
			}
			last = r
		}
	}
	if last == nil {
		last = &Result{}
	}
	return last, nil
}

// Query runs a SELECT and returns rows.
func (d *DB) Query(stmt string, params ...any) ([]map[string]any, error) {
	r, err := d.Exec(stmt, params...)
	if err != nil {
		return nil, err
	}
	return r.Rows, nil
}

func (d *DB) execOneLocked(stmt string, params []any) (*Result, error) {
	pi := 0
	return d.execOneAt(stmt, params, &pi)
}

// execOneAt runs the statements of one source string. *pi is the index of the
// next positional parameter: it is read on entry and written back on exit, so
// the next statement of a multi-statement Exec continues where this one ended.
func (d *DB) execOneAt(stmt string, params []any, pi *int) (*Result, error) {
	var toks []tok
	var err error
	if cached, ok := d.lexCache[stmt]; ok {
		toks = cached
	} else {
		toks, err = lex(stmt)
		if err == nil {
			if d.lexCache == nil || len(d.lexCache) > 256 {
				d.lexCache = map[string][]tok{}
			}
			d.lexCache[stmt] = toks
		}
	}
	if err != nil {
		return nil, err
	}
	if len(toks) == 0 {
		return &Result{}, nil
	}
	p := &parser{toks: toks, params: params, pi: *pi}
	defer func() { *pi = p.pi }()
	kw := ""
	if toks[0].kind == "ident" {
		kw = strings.ToUpper(toks[0].val)
	}

	switch kw {
	case "BEGIN":
		if d.inTx {
			return nil, fmt.Errorf("already in transaction")
		}
		d.inTx = true
		d.txSnap = d.st.clone()
		return &Result{Plan: "begin"}, nil
	case "COMMIT":
		if !d.inTx {
			return nil, fmt.Errorf("no transaction")
		}
		snap := d.txSnap
		d.inTx = false
		d.txSnap = nil
		if err := d.commitLocked("COMMIT"); err != nil {
			if !isPostCommit(err) {
				// nothing reached the log: the transaction did not happen
				d.st = snap
				d.resetWriteSet()
			}
			return nil, err
		}
		return &Result{Plan: "commit"}, nil
	case "ROLLBACK":
		if !d.inTx {
			return nil, fmt.Errorf("no transaction")
		}
		d.st = d.txSnap
		d.inTx = false
		d.txSnap = nil
		d.resetWriteSet()
		return &Result{Plan: "rollback"}, nil
	}

	// one or more statements without semicolons (e.g. declarations);
	// each is atomic: snapshot, restore on error
	var last *Result
	for p.pos < len(p.toks) {
		if p.eatSym(";") {
			continue
		}
		readOnly := p.kw("SELECT") || p.kw("WITH") || p.kw("VERIFY") || p.kw("EXPLAIN")
		var snap *state
		snapNextID := d.st.NextID
		if !readOnly && !d.inTx {
			snap = d.st.metaClone()
			d.undo = map[int64]*Node{}
		}
		res, mutating, err := d.dispatchLocked(p, stmt)
		if err != nil {
			if snap != nil {
				d.restoreStatement(snap, snapNextID)
			} else if d.inTx {
				// statement failure aborts the explicit transaction
				d.st = d.txSnap
				d.inTx = false
				d.txSnap = nil
				d.resetWriteSet()
			}
			d.undo = nil
			return nil, err
		}
		if mutating && !d.inTx {
			if err := d.commitLocked(stmt); err != nil {
				// The log write failed, so the statement must not stay visible or
				// stay in the dirty set (the next commit would make it durable).
				// A failure after the record is durable (PURGE erasure) is not rolled back.
				if snap != nil && !isPostCommit(err) {
					d.restoreStatement(snap, snapNextID)
				}
				d.undo = nil
				return nil, err
			}
		}
		d.undo = nil
		last = res
	}
	if last == nil {
		last = &Result{}
	}
	return last, nil
}

// restoreStatement undoes a statement that ran without an explicit
// transaction: new nodes are dropped, journaled nodes are put back, and the
// schema-level maps return to their snapshot.
func (d *DB) restoreStatement(snap *state, snapNextID int64) {
	for id := range d.st.Nodes {
		if id >= snapNextID {
			delete(d.st.Nodes, id)
		}
	}
	for id, orig := range d.undo {
		d.st.Nodes[id] = orig
	}
	d.st.Kinds, d.st.Idem = snap.Kinds, snap.Idem
	d.st.Adopted, d.st.AdoptMaps = snap.Adopted, snap.AdoptMaps
	d.st.Invariants, d.st.NextID = snap.Invariants, snap.NextID
	d.resetWriteSet()
}

// resetWriteSet drops everything a failed or rolled-back write accumulated:
// the dirty set, deferred PURGE erasures, and the (now stale) index.
func (d *DB) resetWriteSet() {
	d.dirtyNodes = map[int64]bool{}
	d.pendingPurge = nil
	d.schemaDirty = false
	d.idx = nil
}

func (d *DB) dispatchLocked(p *parser, stmt string) (*Result, bool, error) {
	kw := strings.ToUpper(p.peek().val)
	switch kw {
	case "THING", "ENTITY":
		p.pos++
		return d.declareLocked(p, false)
	case "RELATION":
		p.pos++
		return d.declareLocked(p, true)
	case "INVARIANT":
		p.pos++
		return d.invariantLocked(p)
	case "INSERT":
		return d.insertLocked(p)
	case "UPDATE":
		return d.updateLocked(p)
	case "DELETE", "PURGE":
		return d.deleteLocked(p, kw == "PURGE")
	case "SELECT":
		rows, cols, err := d.runCompound(p)
		return &Result{Rows: rows, Columns: cols}, false, err
	case "WITH":
		return d.withLocked(p)
	case "EXPLAIN":
		p.pos++
		return d.explainLocked(p, stmt)
	case "ADOPT":
		return d.adoptLocked(p)
	case "RELEASE":
		return d.releaseLocked(p)
	case "VERIFY":
		// verify against current state without lock recursion
		return &Result{Plan: "verify ok"}, false, d.verifyStateLocked()
	}
	return nil, false, fmt.Errorf("sambandha: unknown statement %q (thing/relation/insert/update/delete/select/explain/adopt)", p.peek().val)
}

func (d *DB) verifyStateLocked() error {
	for _, n := range d.st.Nodes {
		if n.Deleted {
			continue
		}
		for role, ids := range n.Links {
			for _, id := range ids {
				t, ok := d.st.Nodes[id]
				if !ok || t.Deleted {
					return fmt.Errorf("%s#%d role %s links to missing/deleted #%d", n.Kind, n.ID, role, id)
				}
			}
		}
	}
	return nil
}

func (d *DB) explainLocked(p *parser, stmt string) (*Result, bool, error) {
	p.pos = len(p.toks) // inner statement is the rest; do not re-execute it
	inner := stmt[strings.Index(strings.ToUpper(stmt), "EXPLAIN")+len("EXPLAIN"):]
	inner = strings.TrimSpace(inner)
	// dry-run on a clone: nothing it does may leak out, including the
	// dirty set and deferred PURGE erasures (which would touch the log).
	saved := d.st
	savedDirty := d.dirtyNodes
	savedPurge := d.pendingPurge
	savedUndo := d.undo
	restore := func() {
		d.st = saved
		d.dirtyNodes = savedDirty
		d.pendingPurge = savedPurge
		d.undo = savedUndo
		d.idx = nil
	}
	d.st = saved.clone()
	d.dirtyNodes = map[int64]bool{}
	d.pendingPurge = nil
	d.undo = nil
	toks, err := lex(inner)
	if err != nil {
		restore()
		return nil, false, err
	}
	ip := &parser{toks: toks, params: p.params, pi: p.pi}
	res, _, err := d.dispatchLocked(ip, inner)
	p.pi = ip.pi // later statements continue after the placeholders EXPLAIN consumed
	changed := diffCount(saved, d.st)
	restore()
	if err != nil {
		return nil, false, err
	}
	plan := fmt.Sprintf("plan for: %s\naffected: %d\nnodes created/changed/deleted: %d",
		inner, res.Affected, changed)
	if len(res.Rows) > 0 {
		plan += fmt.Sprintf("\nrows: %d", len(res.Rows))
	}
	return &Result{Plan: plan, Affected: res.Affected, Rows: res.Rows, Columns: res.Columns}, false, nil
}

func diffCount(a, b *state) int {
	n := 0
	for id, bn := range b.Nodes {
		an, ok := a.Nodes[id]
		if !ok || an.Deleted != bn.Deleted || fmt.Sprint(an.Fields) != fmt.Sprint(bn.Fields) ||
			fmt.Sprint(an.Links) != fmt.Sprint(bn.Links) {
			n++
		}
	}
	return n
}

// ---------- declarations ----------
var scalarTypes = map[string]bool{"text": true, "int": true, "integer": true, "decimal": true,
	"bool": true, "boolean": true, "date": true, "datetime": true, "time": true,
	"uuid": true, "json": true, "bytes": true, "float": true, "vector": true, "geo": true}

func (d *DB) declareLocked(p *parser, relation bool) (*Result, bool, error) {
	name, err := p.ident()
	if err != nil {
		return nil, false, err
	}
	k := &Kind{Name: name, Relation: relation}
	if err := p.expectSym("{"); err != nil {
		return nil, false, err
	}
	for !p.sym("}") {
		if p.eatKw("unique") {
			if err := p.expectSym("("); err != nil {
				return nil, false, err
			}
			for {
				f, err := p.ident()
				if err != nil {
					return nil, false, err
				}
				k.Unique = append(k.Unique, f)
				if !p.eatSym(",") {
					break
				}
			}
			if err := p.expectSym(")"); err != nil {
				return nil, false, err
			}
		} else if p.eatKw("NATURAL") {
			if !p.eatKw("KEY") {
				return nil, false, fmt.Errorf("expected KEY")
			}
			if err := p.expectSym("("); err != nil {
				return nil, false, err
			}
			for {
				f, err := p.ident()
				if err != nil {
					return nil, false, err
				}
				k.NatKey = append(k.NatKey, f)
				if !p.eatSym(",") {
					break
				}
			}
			if err := p.expectSym(")"); err != nil {
				return nil, false, err
			}
		} else {
			f, err := parseField(p)
			if err != nil {
				return nil, false, err
			}
			if len(f.NatKeyComp) > 0 {
				k.NatKey = f.NatKeyComp
			}
			k.Fields = append(k.Fields, f)
		}
		p.eatSym(",")
		p.eatSym(";")
	}
	if err := p.expectSym("}"); err != nil {
		return nil, false, err
	}
	// resolve link flags (kind may be declared later; re-resolve on use)
	for _, f := range k.Fields {
		if !scalarTypes[strings.ToLower(f.Type)] && f.Type != "enum" {
			f.Link = true
		}
	}
	d.st.Kinds[name] = k
	d.schemaDirty = true
	return &Result{Affected: 1, Plan: "declared " + name}, true, nil
}

func parseField(p *parser) (*Field, error) {
	name, err := p.ident()
	if err != nil {
		return nil, err
	}
	if err := p.expectSym(":"); err != nil {
		return nil, err
	}
	typ, err := p.ident()
	if err != nil {
		return nil, err
	}
	f := &Field{Name: name, Type: typ}
	if strings.EqualFold(typ, "enum") {
		f.Type = "enum"
		if err := p.expectSym("("); err != nil {
			return nil, err
		}
		for {
			t := p.next()
			if t.kind != "string" {
				return nil, fmt.Errorf("enum values must be strings")
			}
			f.Enum = append(f.Enum, t.val)
			if !p.eatSym(",") {
				break
			}
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
	}
	if p.eatSym("[") {
		if err := p.expectSym("]"); err != nil {
			return nil, err
		}
		f.Array = true
	}
	// annotations until , or }
	for {
		t := p.peek()
		if t.kind == "sym" && (t.val == "," || t.val == "}" || t.val == ";") {
			break
		}
		if t.kind == "sym" && (t.val == ">" || t.val == ">=" || t.val == "<" || t.val == "<=" || t.val == "=") {
			p.pos++
			f.CheckOp = t.val
			v, err := p.parseValue()
			if err != nil {
				return nil, err
			}
			f.CheckVal = toFloat(v)
			continue
		}
		if t.kind != "ident" {
			return nil, fmt.Errorf("unexpected %q in field %s", t.val, name)
		}
		w := strings.ToUpper(t.val)
		p.pos++
		switch w {
		case "NATURAL":
			if !p.eatKw("KEY") {
				return nil, fmt.Errorf("expected KEY after NATURAL")
			}
			f.NaturalKey = true
			if p.eatSym("(") {
				for {
					nm, err := p.ident()
					if err != nil {
						return nil, err
					}
					f.NatKeyComp = append(f.NatKeyComp, nm)
					if !p.eatSym(",") {
						break
					}
				}
				if err := p.expectSym(")"); err != nil {
					return nil, err
				}
			}
		case "OWNED":
			if p.eatSym("-") {
				p.eatKw("BY")
				f.Lifecycle = "OWNED-BY"
			} else {
				f.Lifecycle = "OWNED"
			}
		case "SHARED":
			f.Lifecycle = "SHARED"
		case "REFERENCED":
			f.Lifecycle = "REFERENCED"
		case "RESTRICT":
			f.Restrict = true
		case "CASCADE":
			f.Cascade = true
		case "REQUIRED":
			f.Required = true
		case "AUTO":
			f.Auto = true
			f.Required = true
		case "OPTIONAL":
			f.Optional = true
		case "DEFAULT":
			v, err := p.parseValue()
			if err != nil {
				return nil, err
			}
			f.Default = v
		default:
			return nil, fmt.Errorf("unknown annotation %q on field %s", t.val, name)
		}
	}
	if f.Link || !scalarTypes[strings.ToLower(f.Type)] && f.Type != "enum" {
		f.Link = true
	}
	return f, nil
}

func (d *DB) invariantLocked(p *parser) (*Result, bool, error) {
	if err := p.expectSym(":"); err != nil {
		return nil, false, err
	}
	lhs, err := p.parsePath()
	if err != nil {
		return nil, false, err
	}
	if !p.eatSym("=") && !p.eatSym("==") {
		return nil, false, fmt.Errorf("invariant needs =")
	}
	rhs, err := p.parsePath()
	if err != nil {
		return nil, false, err
	}
	if len(lhs.Parts) < 2 || len(rhs.Parts) < 2 {
		return nil, false, fmt.Errorf("invariant paths must start with a kind, e.g. Approval.hospital = Approval.approves.hospital")
	}
	d.schemaDirty = true
	d.st.Invariants = append(d.st.Invariants, Invariant{
		Kind: lhs.Parts[0],
		LHS:  strings.Join(lhs.Parts[1:], "."),
		RHS:  strings.Join(rhs.Parts[1:], "."),
	})
	return &Result{Affected: 1, Plan: "invariant declared"}, true, nil
}

// ---------- node creation ----------
func (d *DB) kind(name string) (*Kind, error) {
	k, ok := d.st.Kinds[name]
	if !ok {
		// case-insensitive
		for n, kk := range d.st.Kinds {
			if strings.EqualFold(n, name) {
				return kk, nil
			}
		}
		return nil, fmt.Errorf("unknown thing/relation %q (declare it first)", name)
	}
	return k, nil
}

// liveNodes returns the live nodes of a kind from the index's per-kind cache.
// The slice is shared and read-only: callers range over it and build their own
// slices (its capacity is clipped so an append can never write into it).
func (d *DB) liveNodes(kind string) []*Node {
	idx := d.indexLocked()
	if ns, ok := idx.nodes[kind]; ok {
		return ns[:len(ns):len(ns)]
	}
	var out []*Node
	for name, ns := range idx.nodes {
		if strings.EqualFold(name, kind) {
			out = append(out, ns...)
		}
	}
	return out
}

func (d *DB) findByField(kind, field string, val any) []*Node {
	k, err := d.kind(kind)
	if err != nil {
		return nil
	}
	idx := d.indexLocked()
	var out []*Node
	for _, id := range idx.field[k.Name+"."+field+"\x00"+sprintVal(normalize(val))] {
		if n := d.st.Nodes[id]; n != nil && !n.Deleted {
			out = append(out, n)
		}
	}
	return out
}

// findMatchingByField tests natural-key candidates in place so MERGE and
// uniqueness checks do not allocate a temporary result slice for every row.
func (d *DB) findMatchingByField(kind, field string, val any, fields []string, object []fieldVal, values map[string]any, skipID int64) *Node {
	k, err := d.kind(kind)
	if err != nil {
		return nil
	}
	idx := d.indexLocked()
	key := k.Name + "." + field + "\x00" + sprintVal(normalize(val))
	for _, id := range idx.field[key] {
		n := d.st.Nodes[id]
		if n == nil || n.Deleted || n.ID == skipID {
			continue
		}
		match := true
		for _, name := range fields {
			want, present := values[name]
			if object != nil {
				want, present = objectFieldValue(object, name)
			}
			if !present || sprintVal(n.Fields[name]) != sprintVal(want) {
				match = false
				break
			}
		}
		if match {
			return n
		}
	}
	return nil
}

// createNode validates and inserts one thing/relation from an object.
func (d *DB) createNode(kindName string, o *objVal) (*Node, error) {
	k, err := d.kind(kindName)
	if err != nil {
		return nil, err
	}
	if o.Merge {
		if d.opts.Strict {
			return nil, fmt.Errorf("strict mode: MERGE auto-creation disabled")
		}
		if nk := k.naturalKeyFields(); len(nk) > 0 {
			first, hasFirst := objectFieldValue(o.Fields, nk[0])
			if hasFirst && objectHasFields(o.Fields, nk) {
				if n := d.findMatchingByField(k.Name, nk[0], first, nk, o.Fields, nil, 0); n != nil {
					return n, nil
				}
			}
		}
	}
	fieldCap, linkCap := 0, 0
	for _, fv := range o.Fields {
		if f := k.field(fv.Name); f != nil && f.Link {
			linkCap++
		} else {
			fieldCap++
		}
	}
	for _, f := range k.Fields {
		if f.Default != nil && !f.Link {
			fieldCap++
		}
		if f.Link {
			linkCap++
		}
	}
	n := &Node{ID: d.st.NextID, Kind: k.Name, Gen: 1, pending: true}
	if fieldCap > 0 {
		n.Fields = make(map[string]any, fieldCap)
	}
	if linkCap > 0 {
		n.Links = make(map[string][]int64, linkCap)
	}
	d.st.NextID++
	d.st.Nodes[n.ID] = n // visible for nested/self references; atomicity via snapshot

	var seenMask uint64
	var seenWords []uint64
	if len(k.Fields) > 64 {
		seenWords = make([]uint64, (len(k.Fields)+63)/64)
	}
	for _, fv := range o.Fields {
		f := k.field(fv.Name)
		if f == nil {
			return nil, fmt.Errorf("%s has no field/role %q (valid: %s)", k.Name, fv.Name, fieldNames(k))
		}
		for i, schemaField := range k.Fields {
			if schemaField == f {
				if i < 64 {
					seenMask |= uint64(1) << uint(i)
				} else {
					seenWords[i/64] |= uint64(1) << uint(i%64)
				}
				break
			}
		}
		if f.Link {
			ids, err := d.resolveLink(f, fv.Val)
			if err != nil {
				return nil, err
			}
			if n.Links == nil {
				n.Links = make(map[string][]int64, 1)
			}
			n.Links[f.Name] = ids
		} else {
			v, err := validateValue(k, f, fv.Val)
			if err != nil {
				return nil, err
			}
			if n.Fields == nil {
				n.Fields = make(map[string]any, 1)
			}
			n.Fields[f.Name] = v
		}
	}
	for i, f := range k.Fields {
		isSeen := seenMask&(uint64(1)<<uint(i)) != 0
		if i >= 64 {
			isSeen = seenWords[i/64]&(uint64(1)<<uint(i%64)) != 0
		}
		if isSeen {
			continue
		}
		if f.Default != nil && !f.Link {
			v, err := validateValue(k, f, f.Default)
			if err != nil {
				return nil, err
			}
			n.Fields[f.Name] = v
			continue
		}
		if f.Auto && f.Link {
			if d.opts.Strict {
				return nil, fmt.Errorf("strict mode: REQUIRED AUTO provisioning disabled for %s.%s", k.Name, f.Name)
			}
			child, err := d.createNode(f.Type, &objVal{Kind: f.Type})
			if err != nil {
				return nil, err
			}
			n.Links[f.Name] = []int64{child.ID}
			continue
		}
		if f.Required && !f.Optional {
			return nil, fmt.Errorf("%s.%s is REQUIRED", k.Name, f.Name)
		}
		if k.Relation && f.Link && !f.Optional && f.Lifecycle != "" {
			return nil, fmt.Errorf("%s.%s role is required (declare OPTIONAL to allow absence)", k.Name, f.Name)
		}
	}
	// natural key uniqueness
	if nk := k.naturalKeyFields(); len(nk) > 0 {
		if other := d.findMatchingByField(k.Name, nk[0], n.Fields[nk[0]], nk, nil, n.Fields, n.ID); other != nil {
			return nil, fmt.Errorf("%s with natural key %s already exists (use MERGE to reuse)", k.Name, keyOf(n, nk))
		}
	}
	// unique over roles/fields via index key
	if len(k.Unique) > 0 {
		idx := d.indexLocked()
		if otherID, exists := idx.uniqueConflict(k, n, d.st.Nodes); exists && otherID != n.ID {
			return nil, fmt.Errorf("%s violates unique (%s): already exists", k.Name, strings.Join(k.Unique, ", "))
		}
	}
	if err := d.checkInvariants(n); err != nil {
		return nil, err
	}
	n.pending = false
	d.addNodeToIndex(n)
	d.markDirty(n.ID)
	return n, nil
}

func objectFieldValue(fields []fieldVal, name string) (any, bool) {
	var value any
	found := false
	for _, field := range fields {
		if strings.EqualFold(field.Name, name) {
			value, found = field.Val, true
		}
	}
	return value, found
}

func objectHasFields(fields []fieldVal, names []string) bool {
	for _, name := range names {
		if _, ok := objectFieldValue(fields, name); !ok {
			return false
		}
	}
	return true
}

func fieldNames(k *Kind) string {
	var names []string
	for _, f := range k.Fields {
		names = append(names, f.Name)
	}
	return strings.Join(names, ", ")
}

func (d *DB) resolveLink(f *Field, v any) ([]int64, error) {
	switch x := v.(type) {
	case boundReference:
		return []int64{x.id}, nil
	case []any:
		if !f.Array {
			return nil, fmt.Errorf("%s is a single relationship, not an array", f.Name)
		}
		var ids []int64
		element := *f
		element.Array = false
		for _, e := range x {
			sub, err := d.resolveLink(&element, e)
			if err != nil {
				return nil, err
			}
			ids = append(ids, sub...)
		}
		return ids, nil
	case *objVal:
		kindName := x.Kind
		if kindName == "" {
			kindName = f.Type
		}
		if x.Ref {
			matches := d.findByField(kindName, x.RefFld, x.RefVal)
			if len(matches) == 0 {
				return nil, fmt.Errorf("no %s with %s = %v (REFERENCED target must exist)", kindName, x.RefFld, x.RefVal)
			}
			if len(matches) > 1 {
				return nil, fmt.Errorf("%d %s match %s = %v; reference is ambiguous", len(matches), kindName, x.RefFld, x.RefVal)
			}
			return []int64{matches[0].ID}, nil
		}
		// SHARED nested create dedups by natural key
		if f.Lifecycle == "SHARED" && !x.Merge {
			x2 := *x
			x2.Merge = true
			x = &x2
		}
		child, err := d.createNode(kindName, x)
		if err != nil {
			return nil, err
		}
		return []int64{child.ID}, nil
	case pathExpr:
		return nil, fmt.Errorf("cannot link by bare path %s; use %s(field = value) or MERGE", strings.Join(x.Parts, "."), f.Type)
	}
	converted, err := d.bindLinkObject(f, v, 0)
	if err != nil {
		return nil, err
	}
	return d.resolveLink(f, converted)
}

func typeIs(t string, names ...string) bool {
	for _, n := range names {
		if strings.EqualFold(t, n) {
			return true
		}
	}
	return false
}

// validDecimal reports whether s is a decimal big.Rat.SetString accepts.
// Plain decimals (the overwhelmingly common shape) are checked by scanning,
// without allocating a Rat; anything else falls back to the exact check, so
// accepted syntax is unchanged (fractions, exponents, ...).
func validDecimal(s string) bool {
	i := 0
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		i++
	}
	digits := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
		digits++
	}
	if i < len(s) && s[i] == '.' {
		i++
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
			digits++
		}
	}
	if digits > 0 && i == len(s) {
		return true
	}
	_, ok := new(big.Rat).SetString(s)
	return ok
}

func validateValue(k *Kind, f *Field, v any) (any, error) {
	v = normalize(v)
	switch {
	case typeIs(f.Type, "text", "uuid", "geo", "json"):
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("%s.%s expects text, got %T", k.Name, f.Name, v)
		}
		return s, nil
	case typeIs(f.Type, "int", "integer"):
		n, ok := v.(int64)
		if !ok {
			return nil, fmt.Errorf("%s.%s expects int, got %v", k.Name, f.Name, v)
		}
		if err := checkNum(k, f, float64(n)); err != nil {
			return nil, err
		}
		return n, nil
	case typeIs(f.Type, "decimal", "float"):
		var dec Decimal
		switch x := v.(type) {
		case Decimal:
			dec = x
		case int64:
			dec = Decimal(strconv.FormatInt(x, 10))
		case string:
			dec = Decimal(x)
		default:
			return nil, fmt.Errorf("%s.%s expects decimal, got %v", k.Name, f.Name, v)
		}
		if !validDecimal(string(dec)) {
			return nil, fmt.Errorf("%s.%s invalid decimal %q", k.Name, f.Name, dec)
		}
		if err := checkNum(k, f, toFloat(dec)); err != nil {
			return nil, err
		}
		return dec, nil
	case typeIs(f.Type, "bool", "boolean"):
		b, ok := v.(bool)
		if !ok {
			return nil, fmt.Errorf("%s.%s expects bool", k.Name, f.Name)
		}
		return b, nil
	case typeIs(f.Type, "date"):
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("%s.%s expects date", k.Name, f.Name)
		}
		if _, err := time.Parse("2006-01-02", s); err != nil {
			return nil, fmt.Errorf("%s.%s invalid date %q", k.Name, f.Name, s)
		}
		return s, nil
	case typeIs(f.Type, "datetime", "time"):
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("%s.%s expects datetime text", k.Name, f.Name)
		}
		return s, nil
	case typeIs(f.Type, "enum"):
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("%s.%s expects enum text", k.Name, f.Name)
		}
		for _, e := range f.Enum {
			if e == s {
				return s, nil
			}
		}
		return nil, fmt.Errorf("%s.%s must be one of %s, got %q", k.Name, f.Name, strings.Join(f.Enum, "/"), s)
	}
	return v, nil
}

func checkNum(k *Kind, f *Field, x float64) error {
	if f.CheckOp == "" {
		return nil
	}
	ok := false
	switch f.CheckOp {
	case ">":
		ok = x > f.CheckVal
	case ">=":
		ok = x >= f.CheckVal
	case "<":
		ok = x < f.CheckVal
	case "<=":
		ok = x <= f.CheckVal
	case "=":
		ok = x == f.CheckVal
	}
	if !ok {
		return fmt.Errorf("%s.%s must be %s %v, got %v", k.Name, f.Name, f.CheckOp, f.CheckVal, x)
	}
	return nil
}

func toFloat(v any) float64 {
	switch x := v.(type) {
	case int64:
		return float64(x)
	case Decimal:
		f, _ := strconv.ParseFloat(string(x), 64)
		return f
	case float64:
		return x
	case string:
		f, _ := strconv.ParseFloat(x, 64)
		return f
	}
	return 0
}

func equalVal(a, b any) bool {
	a, b = normalize(a), normalize(b)
	if fmt.Sprint(a) == fmt.Sprint(b) {
		return true
	}
	// decimal vs int
	if _, ok := a.(Decimal); ok || func() bool { _, ok := b.(Decimal); return ok }() {
		return toFloat(a) == toFloat(b)
	}
	return false
}

func (d *DB) checkInvariants(n *Node) error {
	for _, inv := range d.st.Invariants {
		if !strings.EqualFold(inv.Kind, n.Kind) {
			continue
		}
		lhs := d.evalPath(n, strings.Split(inv.LHS, "."))
		rhs := d.evalPath(n, strings.Split(inv.RHS, "."))
		if len(lhs) == 0 || len(rhs) == 0 {
			continue
		}
		if !equalVal(lhs[0], rhs[0]) && fmt.Sprint(lhs[0]) != fmt.Sprint(rhs[0]) {
			return fmt.Errorf("invariant violated: %s.%s (%v) must equal %s.%s (%v)",
				inv.Kind, inv.LHS, lhs[0], inv.Kind, inv.RHS, rhs[0])
		}
	}
	return nil
}
