package sambandha

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	cqlite "github.com/oarkflow/cqlite"
)

// ExecSQL executes plain SQL against adopted tables by translating it
// through the contract planner, then mirroring it to the source
// cQlite database. Supported: INSERT INTO t (cols) VALUES (...),
// UPDATE t SET col = lit [, ...] WHERE col = lit,
// DELETE FROM t WHERE col = lit, SELECT (passthrough to source).
// Writes that would violate contracts (restrict, checks, unique)
// are refused before anything is written anywhere.
func (d *DB) ExecSQL(sql string, args ...any) (*Result, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.unbound = nil
	defer func() { d.unbound = nil }()
	if d.source == nil {
		return nil, fmt.Errorf("ExecSQL needs an attached cQlite source (AttachSource)")
	}
	if d.inTx {
		return nil, fmt.Errorf("ExecSQL cannot run inside BEGIN..COMMIT: it commits its own transaction")
	}
	toks, err := lex(sql)
	if err != nil {
		return nil, err
	}
	p := &parser{toks: toks, params: args}
	kw := strings.ToUpper(p.peek().val)
	// The source database does not understand maps, structs or slices: give it
	// exactly the values this statement uses, positional ones in order and each
	// :name once as a named argument.
	srcArgs, err := sourceArgs(toks, args)
	if err != nil {
		return nil, err
	}
	snap := d.st.clone()
	var res *Result
	switch kw {
	case "INSERT":
		res, err = d.sqlInsertLocked(p)
	case "UPDATE":
		res, err = d.sqlUpdateLocked(p)
	case "DELETE":
		res, err = d.sqlDeleteLocked(p)
	case "SELECT":
		rows, qerr := d.source.Query(context.Background(), sql, srcArgs...)
		if qerr != nil {
			return nil, qerr
		}
		res = &Result{}
		for {
			row, ok := rows.Next()
			if !ok {
				break
			}
			m := map[string]any{}
			for i, c := range rows.Columns {
				m[c] = normalize(row[i])
			}
			res.Rows = append(res.Rows, m)
		}
		return res, nil
	default:
		return nil, fmt.Errorf("ExecSQL supports INSERT/UPDATE/DELETE/SELECT on adopted tables, got %s", kw)
	}
	if err == nil {
		// The mini-parser must have understood the whole statement. Anything
		// left over (OR 1=1, a second statement, RETURNING...) would run on
		// the source without being contract-checked.
		err = p.expectEnd()
	}
	if err != nil {
		d.restoreAfterFailedSQL(snap)
		return nil, err
	}
	// Log first, then mirror. If the log cannot be written nothing has touched
	// the source, so there is nothing to undo. If the mirror write fails after
	// the log commit, a compensating record restores the contract state and the
	// log keeps both records: drift is never silent.
	dirty := make([]int64, 0, len(d.dirtyNodes))
	for id := range d.dirtyNodes {
		dirty = append(dirty, id)
	}
	if err := d.commitLocked("SQL: " + sql); err != nil {
		d.restoreAfterFailedSQL(snap)
		return nil, err
	}
	// The mirror is tagged with a one-shot nonce that lets this one write
	// through the adopted-table guard.
	sres, merr := d.source.Exec(context.Background(), d.beginMirror(sql), srcArgs...)
	d.endMirror()
	if merr != nil {
		snap.NextID = d.st.NextID // ids handed out by the committed record are never reused
		d.st = snap
		d.resetWriteSet()
		for _, id := range dirty {
			d.markDirty(id)
		}
		if cerr := d.commitLocked("SQL ROLLBACK (source mirror failed): " + sql); cerr != nil {
			return nil, fmt.Errorf("source mirror failed (%v) and the compensating log record failed: %w", merr, cerr)
		}
		return nil, fmt.Errorf("source mirror failed, contract state rolled back: %w", merr)
	}
	if d.unbound != nil && len(d.unbound.nodes) > 0 {
		if err := d.bindSourceIDs(d.unbound, sres.LastInsertID); err != nil {
			return nil, err
		}
	}
	return res, nil
}

// bindSourceIDs reads back the ids the source assigned to rows inserted without
// one and records them on the contract state's nodes, so a following statement
// (an invoice for the customer just added) can refer to them. A table with no
// id column has nothing to bind and is left as it is.
func (d *DB) bindSourceIDs(u *unboundInserts, lastRowID int64) error {
	first := lastRowID - int64(len(u.nodes)) + 1
	rows, err := d.source.Query(context.Background(),
		`SELECT id FROM "`+strings.ReplaceAll(u.table, `"`, `""`)+`" WHERE rowid BETWEEN ? AND ? ORDER BY rowid`, first, lastRowID)
	if err != nil {
		return nil // no id column (or no rowid): nothing to bind
	}
	var ids []any
	for {
		r, ok := rows.Next()
		if !ok {
			break
		}
		ids = append(ids, normalize(r[0]))
	}
	if len(ids) != len(u.nodes) {
		return nil
	}
	for i, nodeID := range u.nodes {
		if n := d.st.Nodes[nodeID]; n != nil {
			n.Fields["__src_id"] = ids[i]
			d.markDirty(nodeID)
		}
	}
	d.idx = nil
	if err := d.commitLocked("SQL: record the ids the source assigned"); err != nil {
		return fmt.Errorf("the row was written but its id could not be recorded (%w); RELEASE and ADOPT the table to resynchronise", err)
	}
	return nil
}

// restoreAfterFailedSQL puts the contract state back after a refused or
// failed ExecSQL and drops what the attempt marked dirty.
func (d *DB) restoreAfterFailedSQL(snap *state) {
	d.st = snap
	d.resetWriteSet()
}

// expectEnd requires every token to have been consumed (a trailing ';' is fine).
func (p *parser) expectEnd() error {
	for p.eatSym(";") {
	}
	if p.pos < len(p.toks) {
		return fmt.Errorf("ExecSQL: unsupported SQL near %q (only the plain INSERT/UPDATE/DELETE forms are contract-checked; the rest is not executed)", p.toks[p.pos].val)
	}
	return nil
}

// adoptedKind resolves a table name (case-insensitive, optionally quoted or
// schema-qualified by the lexer) to its kind and column map.
func (d *DB) adoptedKind(table string) (string, map[string]string, error) {
	if i := strings.LastIndex(table, "."); i >= 0 {
		table = table[i+1:]
	}
	for name, kind := range d.st.Adopted {
		if strings.EqualFold(name, table) {
			return kind, d.st.AdoptMaps[name], nil
		}
	}
	return "", nil, fmt.Errorf("table %q is not adopted; plain SQL writes to it are not governed (ADOPT it first)", table)
}

func (d *DB) sqlInsertLocked(p *parser) (*Result, error) {
	p.pos++ // INSERT
	p.eatKw("INTO")
	table, err := p.ident()
	if err != nil {
		return nil, err
	}
	kindName, colMap, err := d.adoptedKind(table)
	if err != nil {
		return nil, err
	}
	k, err := d.kind(kindName)
	if err != nil {
		return nil, err
	}
	var cols []string
	if p.eatSym("(") {
		for {
			c, err := p.ident()
			if err != nil {
				return nil, err
			}
			cols = append(cols, c)
			if !p.eatSym(",") {
				break
			}
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
	}
	if !p.eatKw("VALUES") {
		return nil, fmt.Errorf("INSERT needs VALUES")
	}
	n := 0
	for {
		if err := p.expectSym("("); err != nil {
			return nil, err
		}
		var vals []any
		for {
			v, err := p.parseValue()
			if err != nil {
				return nil, err
			}
			vals = append(vals, v)
			if !p.eatSym(",") {
				break
			}
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		if len(cols) == 0 {
			return nil, fmt.Errorf("INSERT INTO adopted table needs explicit column list")
		}
		if len(vals) != len(cols) {
			return nil, fmt.Errorf("INSERT has %d columns but %d values", len(cols), len(vals))
		}
		o := &objVal{Kind: kindName}
		var srcID any
		for i, col := range cols {
			if col == "id" {
				srcID = vals[i]
				continue
			}
			name := colMap[col]
			if name == "" {
				name = col
			}
			f := k.field(name)
			if f != nil && f.Link {
				// FK value -> reference by source id
				target := d.nodeBySrcID(f.Type, vals[i])
				if target == nil {
					return nil, fmt.Errorf("FK %s=%v references missing %s (contract RESTRICT)", col, vals[i], f.Type)
				}
				o.Fields = append(o.Fields, fieldVal{name, &objVal{Kind: f.Type, Ref: true, RefFld: "__src_id", RefVal: vals[i]}})
				_ = target
			} else {
				o.Fields = append(o.Fields, fieldVal{name, vals[i]})
			}
		}
		node, err := d.createNode(kindName, o)
		if err != nil {
			return nil, err
		}
		if srcID != nil {
			node.Fields["__src_id"] = normalize(srcID)
		} else {
			if d.unbound == nil {
				d.unbound = &unboundInserts{table: d.adoptedTableName(table)}
			}
			d.unbound.nodes = append(d.unbound.nodes, node.ID)
		}
		n++
		if !p.eatSym(",") {
			break
		}
	}
	return &Result{Affected: n}, nil
}

func (d *DB) nodeBySrcID(kind string, id any) *Node {
	for _, n := range d.st.Nodes {
		if n.Kind == kind && !n.Deleted && equalVal(n.Fields["__src_id"], normalize(id)) {
			return n
		}
	}
	return nil
}

func (d *DB) sqlWhereNode(p *parser, kindName string, colMap map[string]string) ([]*Node, error) {
	// WHERE col = lit [AND col = lit]
	var nodes []*Node
	first := true
	for {
		col, err := p.ident()
		if err != nil {
			return nil, err
		}
		if !p.eatSym("=") && !p.eatSym("==") {
			return nil, fmt.Errorf("ExecSQL WHERE supports col = literal")
		}
		v, err := p.parseValue()
		if err != nil {
			return nil, err
		}
		var matches []*Node
		if col == "id" {
			if n := d.nodeBySrcID(kindName, v); n != nil {
				matches = []*Node{n}
			}
		} else {
			name := colMap[col]
			if name == "" {
				name = col
			}
			// An unknown column must be an error, not "no rows": the same
			// WHERE would be evaluated by the source and could match there.
			if k, kerr := d.kind(kindName); kerr != nil {
				return nil, kerr
			} else if k.field(name) == nil {
				return nil, fmt.Errorf("%s has no column %q in WHERE", kindName, col)
			}
			matches = d.findByField(kindName, name, v)
		}
		if first {
			nodes = matches
			first = false
		} else {
			keep := map[int64]bool{}
			for _, m := range matches {
				keep[m.ID] = true
			}
			var filtered []*Node
			for _, n := range nodes {
				if keep[n.ID] {
					filtered = append(filtered, n)
				}
			}
			nodes = filtered
		}
		if !p.eatKw("AND") {
			break
		}
	}
	return nodes, nil
}

func (d *DB) sqlUpdateLocked(p *parser) (*Result, error) {
	p.pos++
	table, err := p.ident()
	if err != nil {
		return nil, err
	}
	kindName, colMap, err := d.adoptedKind(table)
	if err != nil {
		return nil, err
	}
	k, err := d.kind(kindName)
	if err != nil {
		return nil, err
	}
	if !p.eatKw("SET") {
		return nil, fmt.Errorf("UPDATE needs SET")
	}
	type set struct {
		name string
		val  any
	}
	var sets []set
	for {
		col, err := p.ident()
		if err != nil {
			return nil, err
		}
		if err := p.expectSym("="); err != nil {
			return nil, err
		}
		v, err := p.parseValue()
		if err != nil {
			return nil, err
		}
		name := colMap[col]
		if name == "" {
			name = col
		}
		sets = append(sets, set{name, v})
		if !p.eatSym(",") {
			break
		}
	}
	var targets []*Node
	if p.eatKw("WHERE") {
		targets, err = d.sqlWhereNode(p, kindName, colMap)
		if err != nil {
			return nil, err
		}
	} else {
		targets = d.liveNodes(kindName)
	}
	for _, n := range targets {
		d.touchNode(n)
		d.idx = nil
		for _, s := range sets {
			f := k.field(s.name)
			if f == nil {
				return nil, fmt.Errorf("%s has no field %q", kindName, s.name)
			}
			if f.Link {
				target := d.nodeBySrcID(f.Type, s.val)
				if target == nil {
					return nil, fmt.Errorf("FK value %v references missing %s", s.val, f.Type)
				}
				n.Links[f.Name] = []int64{target.ID}
			} else {
				v, err := validateValue(k, f, s.val)
				if err != nil {
					return nil, err
				}
				n.Fields[f.Name] = v
			}
		}
		if err := d.checkInvariants(n); err != nil {
			return nil, err
		}
	}
	if err := d.checkKindUniqueness(k, targets); err != nil {
		return nil, err
	}
	return &Result{Affected: len(targets)}, nil
}

func (d *DB) sqlDeleteLocked(p *parser) (*Result, error) {
	p.pos++
	p.eatKw("FROM")
	table, err := p.ident()
	if err != nil {
		return nil, err
	}
	kindName, colMap, err := d.adoptedKind(table)
	if err != nil {
		return nil, err
	}
	var targets []*Node
	if p.eatKw("WHERE") {
		targets, err = d.sqlWhereNode(p, kindName, colMap)
		if err != nil {
			return nil, err
		}
	} else {
		targets = d.liveNodes(kindName)
	}
	affected := 0
	for _, n := range targets {
		c, err := d.deleteNode(n, false, map[int64]bool{})
		if err != nil {
			return nil, err
		}
		affected += c
	}
	return &Result{Affected: affected}, nil
}

// sourceArgs resolves the parameters of an ExecSQL statement into plain values
// for the source database: one value per ? in order, then each distinct :name
// as a cqlite.Named. args may hold any binding source (struct, map, slice of
// either, Named values, scalars).
func sourceArgs(toks []tok, args []any) ([]any, error) {
	var out []any
	p := &parser{params: args}
	seen := map[string]bool{}
	for i, t := range toks {
		switch {
		case t.kind == "param":
			v, err := p.nextPositional()
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		case t.kind == "sym" && t.val == ":" && i+1 < len(toks) && toks[i+1].kind == "ident":
			name := toks[i+1].val
			if seen[name] {
				continue
			}
			seen[name] = true
			found := false
			for _, a := range args {
				if v, ok := lookupNamed(reflect.ValueOf(a), name, 0); ok {
					out = append(out, cqlite.Named(name, normalize(v)))
					found = true
					break
				}
			}
			if !found {
				return nil, fmt.Errorf("missing named parameter :%s", name)
			}
		}
	}
	return out, nil
}

// adoptedTableName returns the adopted table's name as it was adopted.
func (d *DB) adoptedTableName(table string) string {
	if i := strings.LastIndex(table, "."); i >= 0 {
		table = table[i+1:]
	}
	for name := range d.st.Adopted {
		if strings.EqualFold(name, table) {
			return name
		}
	}
	return table
}
