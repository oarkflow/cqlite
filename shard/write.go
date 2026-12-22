package shard

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/cluster"
	"github.com/oarkflow/cqlite/internal/sqlparser"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
)

// op is one statement bound for one shard.
type op struct {
	shard int
	stmt  cluster.Stmt
}

// ---- lexical helpers ----

func lexAll(sql string) []lexer.Token {
	lx := lexer.NewString(sql)
	out := make([]lexer.Token, 0, len(sql)/6+8)
	for {
		t := lx.Next()
		switch t.Type {
		case lexer.EOF:
			return out
		case lexer.COMMENT, lexer.WHITESPACE:
			continue
		}
		out = append(out, t)
	}
}

func tokLow(t lexer.Token) string { return strings.ToLower(string(t.Raw)) }

// tokIs reports whether t's raw text equals word (lowercase ASCII) ignoring
// case, without allocating the lowered string tokLow would build.
func tokIs(t lexer.Token, word string) bool {
	if len(t.Raw) != len(word) {
		return false
	}
	for i, c := range t.Raw {
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != word[i] {
			return false
		}
	}
	return true
}

func unquoteLiteral(t lexer.Token) (any, bool) {
	raw := string(t.Raw)
	switch t.Type {
	case lexer.INT:
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return n, true
		}
		if f, err := strconv.ParseFloat(raw, 64); err == nil {
			return f, true
		}
	case lexer.FLOAT:
		if f, err := strconv.ParseFloat(raw, 64); err == nil {
			return f, true
		}
	case lexer.STRING:
		if len(raw) >= 2 && raw[0] == '\'' {
			return strings.ReplaceAll(raw[1:len(raw)-1], "''", "'"), true
		}
	}
	return nil, false
}

// ---- AST helpers ----

func splitAnd(e ast.Expr) []ast.Expr {
	if e == nil {
		return nil
	}
	if b, ok := e.(*ast.BinaryExpr); ok && b.Op == lexer.AND {
		return append(splitAnd(b.Left), splitAnd(b.Right)...)
	}
	return []ast.Expr{e}
}

// constOf evaluates a literal or positional parameter.
func constOf(e ast.Expr, args []any) (any, bool) {
	switch x := e.(type) {
	case *ast.Literal:
		return unquoteLiteral(lexer.Token{Raw: x.Raw, Type: x.Kind})
	case *ast.Param:
		if x.Index > 0 && int(x.Index) <= len(args) {
			return args[x.Index-1], true
		}
	case *ast.UnaryExpr:
		if x.Op == lexer.MINUS {
			if v, ok := constOf(x.Expr, args); ok {
				switch n := v.(type) {
				case int64:
					return -n, true
				case float64:
					return -n, true
				}
			}
		}
	}
	return nil, false
}

// colRef returns the qualifier and name of a column reference.
func colRef(e ast.Expr) (qual, name string, ok bool) {
	switch x := e.(type) {
	case *ast.Ident:
		return "", strings.ToLower(x.Unquoted), true
	case *ast.QualifiedIdent:
		n := len(x.Parts)
		if n == 2 {
			return strings.ToLower(x.Parts[0].Unquoted), strings.ToLower(x.Parts[1].Unquoted), true
		}
		if n >= 3 {
			return strings.ToLower(x.Parts[n-2].Unquoted), strings.ToLower(x.Parts[n-1].Unquoted), true
		}
		if n == 1 {
			return "", strings.ToLower(x.Parts[0].Unquoted), true
		}
	}
	return "", "", false
}

func isNilConst(e ast.Expr) bool { _, ok := e.(*ast.NullLit); return ok }

// pinned returns the key values conjuncts restrict the column key of alias to
// (key = v, v = key, key IN (...)), when every unqualified name is unambiguous.
func pinned(conj []ast.Expr, alias string, spec *TableSpec, names []string, args []any) ([]any, bool) {
	matches := func(e ast.Expr) bool {
		q, n, ok := colRef(e)
		if !ok || n != strings.ToLower(spec.Key) {
			return false
		}
		if q == "" {
			return len(names) == 1 // unqualified: only safe with one source table
		}
		return q == alias
	}
	for _, c := range conj {
		switch x := c.(type) {
		case *ast.BinaryExpr:
			if x.Op != lexer.EQ {
				continue
			}
			if matches(x.Left) {
				if v, ok := constOf(x.Right, args); ok && v != nil {
					return []any{v}, true
				}
			} else if matches(x.Right) {
				if v, ok := constOf(x.Left, args); ok && v != nil {
					return []any{v}, true
				}
			}
		case *ast.InExpr:
			if x.Not || x.Subq != nil || !matches(x.Expr) {
				continue
			}
			var vals []any
			okAll := true
			for _, it := range x.List {
				v, ok := constOf(it, args)
				if !ok || v == nil {
					okAll = false
					break
				}
				vals = append(vals, v)
			}
			if okAll {
				return vals, true
			}
		}
	}
	return nil, false
}

func hasNestedSelect(sql string) bool {
	n := 0
	for _, t := range lexAll(sql) {
		if tokIs(t, "select") {
			n++
		}
	}
	return n > 0
}

// ---- planning writes ----

func (r *Router) planWrite(ctx context.Context, sql string, args []any) ([]op, error) {
	kw := firstKeyword(sql)
	if kw == "insert" || kw == "replace" {
		return r.planInsert(ctx, sql, args)
	}
	owned, err := sqlparser.ParseStatementsOwned(sql)
	if err != nil {
		return nil, err
	}
	defer runtime.KeepAlive(owned)
	stmts := owned.Stmts()
	if len(stmts) != 1 {
		return nil, errors.New("shard: one statement at a time")
	}
	if strings.Contains(strings.ToLower(sql), "returning") {
		return nil, errors.New("shard: RETURNING is not supported through the router")
	}
	var table *ast.SimpleTable
	var where ast.Expr
	var set []ast.Assignment
	switch s := stmts[0].(type) {
	case *ast.UpdateStmt:
		if len(s.Tables) != 1 || len(s.From) > 0 || s.With != nil {
			return nil, errors.New("shard: UPDATE must name one table (no FROM or WITH)")
		}
		table, _ = s.Tables[0].(*ast.SimpleTable)
		where, set = s.Where, s.Set
	case *ast.DeleteStmt:
		if len(s.From) != 1 || len(s.Using) > 0 || s.With != nil {
			return nil, errors.New("shard: DELETE must name one table (no USING or WITH)")
		}
		table, _ = s.From[0].(*ast.SimpleTable)
		where = s.Where
	default:
		return nil, fmt.Errorf("shard: unsupported statement %T", stmts[0])
	}
	if table == nil {
		return nil, errors.New("shard: the target must be a table")
	}
	name := strings.ToLower(table.Name.Parts[len(table.Name.Parts)-1].Unquoted)
	spec := r.st.Tables[name]
	if spec == nil {
		return nil, fmt.Errorf("shard: table %s is not registered; create it with CreateTable", name)
	}
	if hasNestedSelect(sql) {
		for _, t := range cluster.TablesOf(sql) {
			if o := r.st.Tables[t]; o != nil && !o.Reference {
				return nil, errors.New("shard: a subquery over a sharded table inside UPDATE/DELETE would only see one shard; select the keys first")
			}
		}
	}
	targets := r.allShards()
	if !spec.Reference {
		for _, a := range set {
			if strings.EqualFold(a.Column.Unquoted, spec.Key) {
				return nil, fmt.Errorf("shard: cannot update the shard key %s; delete and insert the row", spec.Key)
			}
		}
		alias := name
		if table.Alias != nil {
			alias = strings.ToLower(table.Alias.Unquoted)
		}
		if vals, ok := pinned(splitAnd(where), alias, spec, []string{name}, args); ok {
			set := map[int]bool{}
			targets = targets[:0]
			for _, v := range vals {
				s, err := r.shardFor(spec, v)
				if err != nil {
					return nil, err
				}
				if !set[s] {
					set[s] = true
					targets = append(targets, s)
				}
			}
		}
	}
	var ops []op
	for _, s := range targets {
		ops = append(ops, op{shard: s, stmt: cluster.Stmt{SQL: sql, Args: args}})
	}
	return ops, nil
}

// insertShape is a parsed INSERT ... VALUES.
type insertShape struct {
	prefix string // up to and including VALUES
	rows   []insertRow
	tail   string // ON CONFLICT ... after the last row
	tailAt int    // positional parameters before the tail
	cols   []string
}

type insertRow struct {
	text       string
	first, end int // positional parameter ordinals [first, end) used by this row
	keyExpr    []lexer.Token
	keyOrd     int // ordinal of the key's ? when the key is a parameter
}

func (r *Router) planInsert(ctx context.Context, sql string, args []any) ([]op, error) {
	toks := lexAll(sql)
	into := -1
	for i, t := range toks {
		if tokIs(t, "into") {
			into = i
			break
		}
	}
	if into < 0 || into+1 >= len(toks) {
		return nil, errors.New("shard: cannot read the INSERT target")
	}
	j := into + 1
	name := tokLow(toks[j])
	name = strings.Trim(name, "\"`[]")
	for j+2 < len(toks) && string(toks[j+1].Raw) == "." {
		j += 2
		name = strings.Trim(tokLow(toks[j]), "\"`[]")
	}
	spec := r.st.Tables[name]
	if spec == nil {
		return nil, fmt.Errorf("shard: table %s is not registered; create it with CreateTable", name)
	}
	for _, t := range toks {
		if t.Type == lexer.NAMEDPARAM {
			return nil, errors.New("shard: use positional ? parameters")
		}
	}
	j++
	cols := spec.Columns
	if j < len(toks) && string(toks[j].Raw) == "(" {
		cols = nil
		for j++; j < len(toks) && string(toks[j].Raw) != ")"; j++ {
			if string(toks[j].Raw) != "," {
				cols = append(cols, strings.Trim(tokLow(toks[j]), "\"`[]"))
			}
		}
		j++
	}
	if spec.Reference {
		if j < len(toks) && (tokIs(toks[j], "select") || tokIs(toks[j], "with")) {
			return r.planInsertSelect(ctx, sql, args, toks, j, spec, cols)
		}
		var ops []op
		for _, s := range r.allShards() {
			ops = append(ops, op{shard: s, stmt: cluster.Stmt{SQL: sql, Args: args}})
		}
		return ops, nil
	}
	if j < len(toks) && (tokIs(toks[j], "select") || tokIs(toks[j], "with")) {
		return r.planInsertSelect(ctx, sql, args, toks, j, spec, cols)
	}
	if j >= len(toks) || !tokIs(toks[j], "values") {
		return nil, errors.New("shard: INSERT needs VALUES or SELECT")
	}
	keyPos := -1
	for i, c := range cols {
		if strings.EqualFold(c, spec.Key) {
			keyPos = i
		}
	}
	if keyPos < 0 {
		return nil, fmt.Errorf("shard: the shard key %s must be among the inserted columns", spec.Key)
	}
	valuesTok := toks[j]
	if j+1 < len(toks) && string(toks[j+1].Raw) == "?" && (j+2 >= len(toks) || string(toks[j+2].Raw) != ",") {
		return r.planInsertPayload(sql, args, toks, j, spec, cols, keyPos)
	}
	shape := insertShape{prefix: sql[:int(valuesTok.Pos)+len(valuesTok.Raw)], cols: cols}
	ord := 0
	for _, t := range toks[:j] {
		if string(t.Raw) == "?" {
			return nil, errors.New("shard: parameters before VALUES are not supported")
		}
	}
	k := j + 1
	for {
		if k >= len(toks) || string(toks[k].Raw) != "(" {
			return nil, errors.New("shard: cannot read the VALUES list")
		}
		open := toks[k]
		row := insertRow{first: ord}
		depth, elemIdx, curOrd := 0, 0, ord
		var cur []lexer.Token
		var closeTok lexer.Token
		finish := func() {
			if elemIdx == keyPos {
				row.keyExpr, row.keyOrd = cur, curOrd
			}
			elemIdx++
			cur = nil
		}
		for k++; ; k++ {
			if k >= len(toks) {
				return nil, errors.New("shard: unbalanced VALUES row")
			}
			t := toks[k]
			raw := string(t.Raw)
			if raw == ")" && depth == 0 {
				finish()
				closeTok = t
				break
			}
			switch raw {
			case "(":
				depth++
			case ")":
				depth--
			case ",":
				if depth == 0 {
					finish()
					curOrd = ord
					continue
				}
			case "?":
				ord++
			}
			cur = append(cur, t)
		}
		if row.keyExpr == nil {
			return nil, errors.New("shard: the row has fewer values than columns")
		}
		row.end = ord
		row.text = sql[open.Pos : int(closeTok.Pos)+1]
		shape.rows = append(shape.rows, row)
		k++
		if k < len(toks) && string(toks[k].Raw) == "," {
			k++
			continue
		}
		break
	}
	shape.tailAt = ord
	if k < len(toks) {
		shape.tail = sql[toks[k].Pos:]
	}
	// Route each row.
	byShard := map[int][]int{}
	var order []int
	for i, row := range shape.rows {
		kv, err := keyOf(row, args)
		if err != nil {
			return nil, err
		}
		s, err := r.shardFor(spec, kv)
		if err != nil {
			return nil, err
		}
		if _, ok := byShard[s]; !ok {
			order = append(order, s)
		}
		byShard[s] = append(byShard[s], i)
	}
	if len(order) == 1 {
		return []op{{shard: order[0], stmt: cluster.Stmt{SQL: sql, Args: args}}}, nil
	}
	// The tail's parameters follow the rows'.
	var tailArgs []any
	if shape.tail != "" && shape.tailAt < len(args) {
		tailArgs = args[shape.tailAt:]
	}
	var ops []op
	for _, s := range order {
		var texts []string
		var a []any
		for _, i := range byShard[s] {
			row := shape.rows[i]
			texts = append(texts, row.text)
			if row.end > len(args) {
				return nil, errors.New("shard: too few arguments")
			}
			a = append(a, args[row.first:row.end]...)
		}
		q := shape.prefix + " " + strings.Join(texts, ", ")
		if shape.tail != "" {
			q += " " + shape.tail
			a = append(a, tailArgs...)
		}
		ops = append(ops, op{shard: s, stmt: cluster.Stmt{SQL: q, Args: a}})
	}
	return ops, nil
}

func keyOf(row insertRow, args []any) (any, error) {
	e := row.keyExpr
	switch {
	case len(e) == 1 && string(e[0].Raw) == "?":
		if row.keyOrd >= len(args) {
			return nil, errors.New("shard: too few arguments")
		}
		if args[row.keyOrd] == nil {
			return nil, errors.New("shard: the shard key cannot be NULL")
		}
		return args[row.keyOrd], nil
	case len(e) == 1 && strings.EqualFold(string(e[0].Raw), "null"):
		return nil, errors.New("shard: the shard key cannot be NULL")
	case len(e) == 1:
		if v, ok := unquoteLiteral(e[0]); ok {
			return v, nil
		}
	case len(e) == 2 && string(e[0].Raw) == "-":
		if v, ok := unquoteLiteral(e[1]); ok {
			switch n := v.(type) {
			case int64:
				return -n, nil
			case float64:
				return -n, nil
			}
		}
	}
	return nil, errors.New("shard: the shard key of an INSERT must be a literal or a ? parameter")
}

// planInsertSelect runs the SELECT through the router and inserts its rows.
func (r *Router) planInsertSelect(ctx context.Context, sql string, args []any, toks []lexer.Token, at int, spec *TableSpec, cols []string) ([]op, error) {
	if strings.Contains(strings.ToLower(sql[toks[at].Pos:]), " conflict ") {
		return nil, errors.New("shard: INSERT ... SELECT with ON CONFLICT is not supported through the router")
	}
	ord := 0
	for _, t := range toks[:at] {
		if string(t.Raw) == "?" {
			return nil, errors.New("shard: parameters before the SELECT are not supported")
		}
	}
	_ = ord
	rows, err := r.queryLocked(ctx, sql[toks[at].Pos:], args)
	if err != nil {
		return nil, err
	}
	prefix := sql[:toks[at].Pos]
	keyPos := -1
	for i, c := range cols {
		if strings.EqualFold(c, spec.Key) {
			keyPos = i
		}
	}
	if !spec.Reference && keyPos < 0 {
		return nil, fmt.Errorf("shard: the shard key %s must be among the inserted columns", spec.Key)
	}
	byShard := map[int][][]any{}
	var order []int
	for row, ok := rows.Next(); ok; row, ok = rows.Next() {
		row = append([]any(nil), row...)
		if len(row) != len(cols) {
			return nil, fmt.Errorf("shard: SELECT returns %d columns for %d target columns", len(row), len(cols))
		}
		targets := []int{}
		if spec.Reference {
			targets = r.allShards()
		} else {
			if row[keyPos] == nil {
				return nil, errors.New("shard: the shard key cannot be NULL")
			}
			s, err := r.shardFor(spec, row[keyPos])
			if err != nil {
				return nil, err
			}
			targets = []int{s}
		}
		for _, s := range targets {
			if _, ok := byShard[s]; !ok {
				order = append(order, s)
			}
			byShard[s] = append(byShard[s], row)
		}
	}
	var ops []op
	ph := "(" + strings.TrimSuffix(strings.Repeat("?, ", len(cols)), ", ") + ")"
	for _, s := range order {
		rs := byShard[s]
		for len(rs) > 0 {
			n := min(len(rs), 200)
			var parts []string
			var a []any
			for _, row := range rs[:n] {
				parts = append(parts, ph)
				a = append(a, row...)
			}
			ops = append(ops, op{shard: s, stmt: cluster.Stmt{SQL: prefix + "VALUES " + strings.Join(parts, ", "), Args: a}})
			rs = rs[n:]
		}
	}
	return ops, nil
}

// ---- running writes ----

// ErrInDoubt is returned when a multi-shard transaction was decided "commit"
// but a shard could not be told. The decision is durable and Recover (also run
// by Open) finishes it.
var ErrInDoubt = errors.New("shard: transaction committed but not yet applied on every shard; Recover will finish it")

func (r *Router) run(ctx context.Context, ops []op) (out []cqlite.Result, runErr error) {
	if len(ops) == 0 {
		return nil, nil
	}
	gate, err := r.acquireCoord(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		if releaseErr := r.releaseCoord(context.Background(), gate); releaseErr != nil && runErr == nil {
			runErr = fmt.Errorf("releasing shared write coordinator: %w", releaseErr)
		}
	}()
	per := map[int][]cluster.Stmt{}
	at := map[int][]int{} // shard → op indexes, to put results back in op order
	var order []int
	for i, o := range ops {
		if _, ok := per[o.shard]; !ok {
			order = append(order, o.shard)
		}
		per[o.shard] = append(per[o.shard], o.stmt)
		at[o.shard] = append(at[o.shard], i)
	}
	var lastErr error
	for attempt := 0; attempt < 60; attempt++ {
		perRes := map[int][]cqlite.Result{}
		var err error
		if len(order) == 1 {
			perRes[order[0]], err = r.shards[order[0]].Batch(ctx, per[order[0]])
		} else {
			perRes, err = r.twoPhase(ctx, order, per)
		}
		if err == nil {
			ordered := make([]cqlite.Result, len(ops))
			for s, rs := range perRes {
				for j, res := range rs {
					if j < len(at[s]) {
						ordered[at[s][j]] = res
					}
				}
			}
			return ordered, nil
		}
		lastErr = err
		if !errors.Is(err, cluster.ErrLocked) {
			return nil, err
		}
		// Another transaction holds a table: back off with jitter and retry.
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(2+rand.Intn(8)) * time.Millisecond * time.Duration(1+attempt/6)):
		}
	}
	return nil, lastErr
}

func (r *Router) twoPhase(ctx context.Context, order []int, per map[int][]cluster.Stmt) (map[int][]cqlite.Result, error) {
	txid := newTxID()
	// Record the intent so a recovering router can tell a live transaction from a dead one.
	if _, err := r.meta.Exec(ctx, `INSERT INTO _shard_txlog(txid, state) VALUES (?, ?)`, txid, "preparing:"+strconv.FormatInt(time.Now().Unix(), 10)); err != nil {
		return nil, err
	}
	var wg sync.WaitGroup
	errs := make([]error, len(order))
	results := make([][]cqlite.Result, len(order))
	for i, s := range order {
		wg.Add(1)
		go func(i, s int) {
			defer wg.Done()
			results[i], errs[i] = r.shards[s].Prepare(ctx, txid, per[s])
		}(i, s)
	}
	wg.Wait()
	if err := firstNonNil(errs); err != nil {
		r.abortAll(ctx, txid, order)
		return nil, err
	}
	// The decision: commit iff this CAS wins against a recovering router.
	res, err := r.meta.Exec(ctx, `UPDATE _shard_txlog SET state = 'commit' WHERE txid = ? AND state LIKE 'preparing:%'`, txid)
	if err != nil || res.RowsAffected != 1 {
		r.abortAll(ctx, txid, order)
		if err == nil {
			err = errors.New("shard: transaction was aborted by recovery before it could commit")
		}
		return nil, err
	}
	for i, s := range order {
		wg.Add(1)
		go func(i, s int) {
			defer wg.Done()
			errs[i] = r.shards[s].Commit(ctx, txid)
		}(i, s)
	}
	wg.Wait()
	if err := firstNonNil(errs); err != nil {
		return nil, fmt.Errorf("%w (%v)", ErrInDoubt, err)
	}
	r.meta.Exec(ctx, `DELETE FROM _shard_txlog WHERE txid = ?`, txid)
	out := map[int][]cqlite.Result{}
	for i, s := range order {
		out[s] = results[i]
	}
	return out, nil
}

func firstNonNil(errs []error) error {
	for _, e := range errs {
		if e != nil {
			return e
		}
	}
	return nil
}

func (r *Router) abortAll(ctx context.Context, txid string, order []int) {
	r.meta.Exec(ctx, `UPDATE _shard_txlog SET state = 'abort' WHERE txid = ? AND state LIKE 'preparing:%'`, txid)
	for _, s := range order {
		r.shards[s].Abort(ctx, txid)
	}
	r.meta.Exec(ctx, `DELETE FROM _shard_txlog WHERE txid = ? AND state = 'abort'`, txid)
}

// ---- transactions ----

// Tx collects writes and applies them atomically on Commit: on one shard as a
// single transaction, across shards with two-phase commit. Reads inside a Tx are
// not supported; read first, then write.
type Tx struct {
	r       *Router
	ops     []op
	version int64
}

// Atomic runs fn and applies the writes it records all together, or not at all
// if fn returns an error.
func (r *Router) Atomic(ctx context.Context, fn func(tx *Tx) error) error {
	tx := &Tx{r: r, version: -1}
	if err := fn(tx); err != nil {
		return err
	}
	return tx.commit(ctx)
}

// Exec records a write.
func (tx *Tx) Exec(ctx context.Context, sql string, args ...any) error {
	switch kw := firstKeyword(sql); kw {
	case "insert", "replace", "update", "delete":
	default:
		return fmt.Errorf("shard: a transaction takes INSERT, UPDATE and DELETE, not %q", kw)
	}
	sql, args, err := normalizeParams(sql, args)
	if err != nil {
		return err
	}
	tx.r.mu.RLock()
	defer tx.r.mu.RUnlock()
	if tx.version >= 0 && tx.version != tx.r.st.Version {
		return errors.New("shard: the cluster layout changed during the transaction; retry")
	}
	tx.version = tx.r.st.Version
	ops, err := tx.r.planWrite(ctx, sql, args)
	if err != nil {
		return err
	}
	tx.ops = append(tx.ops, ops...)
	return nil
}

func (tx *Tx) commit(ctx context.Context) error {
	tx.r.mu.RLock()
	defer tx.r.mu.RUnlock()
	if tx.version >= 0 && tx.version != tx.r.st.Version {
		return errors.New("shard: the cluster layout changed during the transaction; retry")
	}
	_, err := tx.r.run(ctx, tx.ops)
	return err
}

// ---- recovery ----

// RecoverAfter is how old an undecided transaction must be before recovery
// aborts it (a live coordinator decides within moments).
var RecoverAfter = 30 * time.Second

// Recover finishes transactions a crashed router left behind: those with a
// logged commit decision are committed on every shard; undecided ones older than
// RecoverAfter are aborted. It also completes an interrupted rebalance.
func (r *Router) Recover(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.recoverLocked(ctx)
}

func (r *Router) recoverLocked(ctx context.Context) error {
	for i, b := range r.shards {
		ids, err := b.Prepared(ctx)
		if err != nil {
			return fmt.Errorf("shard %d: %w", i, err)
		}
		for _, id := range ids {
			rows, err := r.meta.Query(ctx, `SELECT state FROM _shard_txlog WHERE txid = ?`, id)
			if err != nil {
				return err
			}
			st := ""
			if row, ok := rows.Next(); ok {
				st = fmt.Sprint(row[0])
			}
			switch {
			case st == "commit":
				if err := b.Commit(ctx, id); err != nil {
					return err
				}
			case strings.HasPrefix(st, "gate:"):
				// The shared operation gate may be held by another live router.
				// recoverCoord applies the age check before releasing it.
				continue
			case strings.HasPrefix(st, "preparing:"):
				ts, _ := strconv.ParseInt(strings.TrimPrefix(st, "preparing:"), 10, 64)
				if time.Since(time.Unix(ts, 0)) < RecoverAfter {
					continue // probably still running
				}
				res, err := r.meta.Exec(ctx, `UPDATE _shard_txlog SET state = 'abort' WHERE txid = ? AND state = ?`, id, st)
				if err != nil {
					return err
				}
				if res.RowsAffected == 1 {
					if err := b.Abort(ctx, id); err != nil {
						return err
					}
				}
			default: // 'abort' or no record: presumed abort
				if err := b.Abort(ctx, id); err != nil {
					return err
				}
			}
		}
	}
	// Forget finished decisions that no shard still holds.
	held := map[string]bool{}
	for _, b := range r.shards {
		ids, _ := b.Prepared(ctx)
		for _, id := range ids {
			held[id] = true
		}
	}
	rows, err := r.meta.Query(ctx, `SELECT txid FROM _shard_txlog WHERE state = 'commit' OR state = 'abort'`)
	if err == nil {
		var done []string
		for row, ok := rows.Next(); ok; row, ok = rows.Next() {
			if id := fmt.Sprint(row[0]); !held[id] {
				done = append(done, id)
			}
		}
		for _, id := range done {
			r.meta.Exec(ctx, `DELETE FROM _shard_txlog WHERE txid = ?`, id)
		}
	}
	if err := r.recoverCoord(ctx); err != nil {
		return err
	}
	return r.finishMove(ctx)
}

// planInsertPayload handles `INSERT ... VALUES :rows`, where one parameter holds
// a row (map or struct) or a slice of rows. The rows are expanded here, routed by
// key and sent to each shard as ordinary positional values.
func (r *Router) planInsertPayload(sql string, args []any, toks []lexer.Token, at int, spec *TableSpec, cols []string, keyPos int) ([]op, error) {
	if len(args) == 0 {
		return nil, errors.New("shard: no argument for the VALUES payload")
	}
	rows, err := cqlite.ExpandInsertRows(args[0], cols)
	if err != nil {
		return nil, err
	}
	prefix := sql[:int(toks[at].Pos)+len(toks[at].Raw)]
	tail := ""
	var tailArgs []any
	if at+2 < len(toks) {
		tail = " " + sql[toks[at+2].Pos:]
		tailArgs = args[1:]
	}
	byShard := map[int][][]any{}
	var order []int
	for _, row := range rows {
		if row[keyPos] == nil {
			return nil, errors.New("shard: the shard key cannot be NULL")
		}
		s, err := r.shardFor(spec, row[keyPos])
		if err != nil {
			return nil, err
		}
		if _, ok := byShard[s]; !ok {
			order = append(order, s)
		}
		byShard[s] = append(byShard[s], row)
	}
	ph := "(" + strings.TrimSuffix(strings.Repeat("?, ", len(cols)), ", ") + ")"
	var ops []op
	for _, s := range order {
		rs := byShard[s]
		var parts []string
		var a []any
		for _, row := range rs {
			parts = append(parts, ph)
			a = append(a, row...)
		}
		ops = append(ops, op{shard: s, stmt: cluster.Stmt{SQL: prefix + " " + strings.Join(parts, ", ") + tail, Args: append(a, tailArgs...)}})
	}
	return ops, nil
}
