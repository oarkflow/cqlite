package cqlite

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oarkflow/cqlite/internal/catalog"
	sqlparser "github.com/oarkflow/cqlite/internal/sqlparser"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
)

// Live queries.
//
// A live query is an ordinary SELECT that stays open: it delivers the current
// result as a snapshot and then a stream of added / updated / removed events
// whenever a committed change alters the result.
//
//	lq, _ := db.Live(ctx, `SELECT id, total FROM orders WHERE status = ?`, LiveOptions{}, "pending")
//	defer lq.Close()
//	for ev := range lq.Events() {
//		switch ev.Type { case LiveSnapshot: ...; case LiveAdded: ...; }
//	}
//
// How it works. Commits already produce change events (CDC). A live query
// listens to them, ignores commits that touch no table the query mentions, and
// otherwise re-runs the query against the committed state and diffs the result
// with the previous one. That makes joins, aggregates, ORDER BY / LIMIT and
// subqueries work with no special cases; the cost is one query execution per
// relevant commit batch (events of a burst of commits are coalesced), so it
// suits result sets of up to thousands of rows, not million-row scans.
//
// Rows are matched across evaluations by key: LiveOptions.Key if given, else a
// column named "id", else a single-row aggregate result, else the whole row (an
// update then shows as removed + added). A row that stops matching the filter
// is reported as removed with Reason "filter_mismatch"; the row still exists.

// Live event types.
const (
	LiveSnapshot = "snapshot"
	LiveAdded    = "added"
	LiveUpdated  = "updated"
	LiveRemoved  = "removed"
)

// LiveOptions configures DB.Live.
type LiveOptions struct {
	// Key names the column(s) identifying a row across evaluations.
	Key []string
	// Buffer is the capacity of the event channel (default 256). A consumer that
	// falls behind blocks the live query's own goroutine only; writers are never
	// slowed, and the commits it misses are merged into the next evaluation.
	Buffer int
	// Debounce delays an evaluation after a relevant commit so a burst of
	// commits is evaluated once (default 0: evaluate as soon as the burst's
	// events have been read).
	Debounce time.Duration
	// TypedSnapshot delivers the snapshot as positional Values aligned
	// with Columns instead of a map per row (LiveEvent.Rows stays nil).
	// Building 10k row maps plus a formatted string key per row cost
	// ~20k allocs for a 10k-row snapshot; the typed form is two slice
	// allocations. Added/updated/removed events still carry Row maps.
	//
	// The map form's remaining cost is an irreducible floor of the
	// public shape, not of the live machinery: internal state, diffing
	// and the typed snapshot are all positional (a 10k-row typed
	// snapshot is ~90 allocs end to end), but every distinct
	// map[string]any the caller receives is two heap objects in Go
	// (the hmap header and its first bucket), so a 10k-row map
	// snapshot cannot go below ~20k allocs (2/row) without changing
	// LiveEvent.Rows to a different type. Callers who care about
	// allocations should set TypedSnapshot.
	TypedSnapshot bool
}

// LiveChange is one column's old and new value in an updated row.
type LiveChange struct {
	Old any `json:"old"`
	New any `json:"new"`
}

// LiveEvent is one message of a live query.
type LiveEvent struct {
	Type   string `json:"type"`
	Cursor uint64 `json:"cursor"`
	TxID   uint64 `json:"tx_id,omitempty"`
	// Columns names the result columns (snapshot).
	Columns []string `json:"columns,omitempty"`
	// Rows is the full result (snapshot only, unless TypedSnapshot).
	Rows []map[string]any `json:"rows,omitempty"`
	// Values is the full result as positional rows aligned with
	// Columns (snapshot only, with LiveOptions.TypedSnapshot). The
	// rows are copies owned by the event; mutating them does not
	// affect the live query.
	Values [][]any `json:"values,omitempty"`
	// Key identifies the row (added, updated, removed).
	Key string `json:"key,omitempty"`
	// Row is the new row (added, updated) or the last known row (removed).
	Row map[string]any `json:"row,omitempty"`
	// Changes lists the columns that differ (updated).
	Changes map[string]LiveChange `json:"changes,omitempty"`
	// Reason explains a removal: "filter_mismatch" (the row no longer matches,
	// or was deleted).
	Reason string `json:"reason,omitempty"`
	// Err is set on a final event when the live query stopped on an error.
	Err string `json:"error,omitempty"`
}

// LiveQuery is a running live query.
type LiveQuery struct {
	db     *DB
	query  string
	args   []any
	opts   LiveOptions
	tables map[string]bool
	sub    *Subscription
	out    chan LiveEvent
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once
	cursor atomic.Uint64
	errMu  sync.Mutex
	err    error
	plan   *livePlan // non-nil: single-table query maintained row by row
}

// Incremental reports whether the live query is maintained row by row from
// change events (a single-table filter/projection) instead of by re-running
// the query. Incremental maintenance costs time proportional to the changes,
// not to the size of the result.
func (l *LiveQuery) Incremental() bool { return l.plan != nil }

// Events returns the channel of events: a snapshot first, then changes. It is
// closed when the live query is closed or fails (see Err).
func (l *LiveQuery) Events() <-chan LiveEvent { return l.out }

// Cursor returns the cursor of the last event produced.
func (l *LiveQuery) Cursor() uint64 { return l.cursor.Load() }

// Err returns the error that stopped the live query, if any.
func (l *LiveQuery) Err() error {
	l.errMu.Lock()
	defer l.errMu.Unlock()
	return l.err
}

// Close stops the live query and closes its event channel. It is safe to call
// more than once.
func (l *LiveQuery) Close() {
	l.once.Do(func() {
		l.cancel()
		l.sub.Close()
		<-l.done
	})
}

// Live starts a live query. The first event on Events is the snapshot of the
// current result; later events describe changes. ctx bounds the query's life:
// cancelling it closes the live query.
func (d *DB) Live(ctx context.Context, query string, opts LiveOptions, args ...any) (*LiveQuery, error) {
	if err := d.checkOpen(); err != nil {
		return nil, err
	}
	if k := statementKind(query); k != "read" {
		return nil, errors.New("live query must be a SELECT")
	}
	if opts.Buffer <= 0 {
		opts.Buffer = 256
	}
	ctx, cancel := context.WithCancel(ctx)
	l := &LiveQuery{
		db: d, query: query, args: args, opts: opts,
		tables: d.liveDependencies(query),
		out:    make(chan LiveEvent, opts.Buffer),
		cancel: cancel, done: make(chan struct{}),
	}
	// Subscribe to commits before reading the snapshot so nothing that commits
	// in between is missed.
	l.sub = d.SubscribeHandle(1024)
	cur, err := l.evaluate(ctx)
	if err != nil {
		l.sub.Close()
		cancel()
		return nil, err
	}
	state := newLiveState(opts.Key, cur, isSingleRowAggregate(query))
	l.plan = d.simpleLivePlan(query, args, cur.cols, state)
	snap := LiveEvent{Type: LiveSnapshot, Columns: cur.cols}
	if opts.TypedSnapshot {
		snap.Values = state.valuesInOrder()
	} else {
		snap.Rows = state.rowsInOrder()
	}
	l.emit(ctx, snap)
	go l.run(ctx, state)
	return l, nil
}

// liveDependencies returns the tables a query may read: every identifier of the
// statement that names a table or view. It is a superset (a column that shares
// a table's name counts), which only costs an occasional extra evaluation.
func (d *DB) liveDependencies(query string) map[string]bool {
	deps := map[string]bool{}
	d.mu.RLock()
	defer d.mu.RUnlock()
	lx := lexer.NewString(query)
	for {
		tok := lx.Next()
		if tok.Type == lexer.EOF {
			break
		}
		raw := query[int(tok.Pos) : int(tok.Pos)+len(tok.Raw)]
		n := catalog.Normalize(strings.Trim(raw, "\"`[]'"))
		if _, ok := d.state.Catalog.Tables[n]; ok {
			deps[n] = true
		} else if _, ok := d.state.Catalog.Views[n]; ok {
			deps[n] = true
		}
	}
	return deps
}

func (l *LiveQuery) run(ctx context.Context, state *liveState) {
	defer close(l.done)
	defer close(l.out)
	if l.plan != nil {
		l.runIncremental(ctx, state)
		return
	}
	var lastDropped uint64
	for {
		var txid uint64
		relevant := false
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-l.sub.C:
			if !ok {
				return
			}
			if l.tables[catalog.Normalize(ev.Table)] {
				relevant, txid = true, ev.TxID
			}
		}
		if l.opts.Debounce > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(l.opts.Debounce):
			}
		}
		// Coalesce the rest of the burst.
	drain:
		for {
			select {
			case ev, ok := <-l.sub.C:
				if !ok {
					return
				}
				if l.tables[catalog.Normalize(ev.Table)] {
					relevant, txid = true, ev.TxID
				}
			default:
				break drain
			}
		}
		if d := l.sub.Dropped(); d != lastDropped { // events were lost: assume relevant
			lastDropped, relevant = d, true
		}
		if !relevant {
			continue
		}
		cur, err := l.evaluate(ctx)
		if err != nil {
			if ctx.Err() == nil {
				l.errMu.Lock()
				l.err = err
				l.errMu.Unlock()
				l.emit(ctx, LiveEvent{Type: "error", Err: err.Error()})
			}
			return
		}
		for _, ev := range state.diff(cur) {
			ev.TxID = txid
			if !l.emit(ctx, ev) {
				return
			}
		}
	}
}

// emit stamps the event with the next cursor and sends it, blocking while the
// consumer is behind. It reports false when the live query was cancelled.
func (l *LiveQuery) emit(ctx context.Context, ev LiveEvent) bool {
	ev.Cursor = l.cursor.Add(1)
	select {
	case l.out <- ev:
		return true
	case <-ctx.Done():
		return false
	}
}

// liveResult is one evaluation of the query: positional rows, either
// as views into a flat result (width > 0) or as row slices. Keeping
// the flat form avoids a [][]any of row views per evaluation.
type liveResult struct {
	rows  [][]any
	flat  []any
	width int
	cols  []string
}

func (r liveResult) n() int {
	if r.width > 0 {
		return len(r.flat) / r.width
	}
	return len(r.rows)
}

func (r liveResult) row(i int) []any {
	if r.width > 0 {
		return r.flat[i*r.width : (i+1)*r.width]
	}
	return r.rows[i]
}

func (l *LiveQuery) evaluate(ctx context.Context) (liveResult, error) {
	rows, err := l.db.Query(ctx, l.query, l.args...)
	if err != nil {
		return liveResult{}, err
	}
	if rows.Width > 0 {
		return liveResult{flat: rows.Flat, width: rows.Width, cols: rows.Columns}, nil
	}
	return liveResult{rows: rows.Values, cols: rows.Columns}, nil
}

// liveState is the previous result of a live query, indexed by row key.
//
// Rows are positional ([]any aligned with cols) and keys are typed
// values, not a map and a formatted string per row: the map form cost
// two allocations per row (map + key string) on every snapshot and
// every re-evaluation, for state that is only ever compared and
// occasionally reported. Maps are materialised only for the snapshot
// event (unless TypedSnapshot) and for rows an event actually carries.
type liveState struct {
	keyCols []string
	cols    []string
	order   []any // typed keys, first-seen order
	rows    map[any][]any
	// fullRow is set when no usable key exists: rows are matched on their whole
	// content, so a changed row is reported as removed + added.
	fullRow bool
	single  bool
	// aggregate is true for SELECT count(*) ... with no GROUP BY: exactly one row.
	aggregate bool
	// orderClean: order holds exactly the keys of rows, each once, so
	// rowsInOrder/liveOrder need no dedup pass. Cleared when incremental
	// maintenance removes a row (a later re-add would duplicate the key).
	orderClean bool
}

func newLiveState(keyCols []string, res liveResult, aggregate bool) *liveState {
	s := &liveState{cols: res.cols, aggregate: aggregate}
	s.chooseKey(keyCols, res.cols)
	s.rows, s.order = s.indexInitial(res)
	return s
}

func (s *liveState) chooseKey(keyCols []string, cols []string) {
	has := func(name string) bool {
		for _, c := range cols {
			if strings.EqualFold(c, name) {
				return true
			}
		}
		return false
	}
	switch {
	case len(keyCols) > 0:
		s.keyCols = keyCols
	case has("id"):
		s.keyCols = []string{"id"}
	case s.aggregate && len(cols) > 0:
		s.single = true // an aggregate: the one row is the same row as it changes
	default:
		s.fullRow = true
	}
}

// keyIndexes resolves the key columns to result-column positions once.
func (s *liveState) keyIndexes(cols []string) []int {
	idx := make([]int, len(s.keyCols))
	for i, kc := range s.keyCols {
		idx[i] = -1
		for j, c := range cols {
			if strings.EqualFold(c, kc) {
				idx[i] = j
			}
		}
	}
	return idx
}

// formatKeyValue renders a key value as fmt.Sprint did, without reflection
// for the common scalar types.
func formatKeyValue(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	case bool:
		return strconv.FormatBool(x)
	case nil:
		return "<nil>"
	}
	return fmt.Sprint(v)
}

// liveKey canonicalises a single-column key value to a typed map key
// with exactly the equivalence the old formatted-string key had:
// int64(1), "1" and (via the string form) 1.0-style collisions behave
// as they did when every key was formatKeyValue(v), but the common
// integer and string keys allocate nothing. Float, blob and exotic
// keys keep the formatted string form.
func liveKey(v any) any {
	switch x := v.(type) {
	case nil:
		return "<nil>"
	case bool:
		if x {
			return "true"
		}
		return "false"
	case int64:
		return v // already boxed: returning x would allocate a copy
	case int:
		return int64(x)
	case int8:
		return int64(x)
	case int16:
		return int64(x)
	case int32:
		return int64(x)
	case uint8:
		return int64(x)
	case uint16:
		return int64(x)
	case uint32:
		return int64(x)
	case string:
		// A canonical decimal string collided with the integer key.
		if n, err := strconv.ParseInt(x, 10, 64); err == nil && strconv.FormatInt(n, 10) == x {
			return n
		}
		return v // already boxed, as above
	}
	// Floats and exotic values key by their formatted form, except
	// that a canonical integer form (1.0 -> "1") collided with the
	// integer key.
	str := formatKeyValue(v)
	if n, err := strconv.ParseInt(str, 10, 64); err == nil && strconv.FormatInt(n, 10) == str {
		return n
	}
	return str
}

// liveKeyString renders a typed key as the LiveEvent.Key string the
// formatted-key implementation produced.
func liveKeyString(k any) string {
	switch x := k.(type) {
	case string:
		return x
	case int64:
		return strconv.FormatInt(x, 10)
	}
	return formatKeyValue(k)
}

func (s *liveState) keyOfIdx(idx []int, row []any) any {
	switch {
	case s.single:
		return ""
	case s.fullRow:
		return fmt.Sprint(row...)
	case len(idx) == 1:
		if idx[0] >= 0 && idx[0] < len(row) {
			return liveKey(row[idx[0]])
		}
		return "" // key column absent: the old formatted key was empty
	}
	var b strings.Builder
	for i, j := range idx {
		if i > 0 {
			b.WriteByte(0x1f)
		}
		if j >= 0 && j < len(row) {
			b.WriteString(formatKeyValue(row[j]))
		}
	}
	return b.String()
}

// cloneRowBytes copies a row only when it holds a []byte value, which
// the caller may mutate; other rows are shared with the result they
// came from (their values are immutable scalars/strings).
func cloneRowBytes(row []any) []any {
	for _, v := range row {
		if _, ok := v.([]byte); ok {
			out := make([]any, len(row))
			for i, v := range row {
				out[i] = cloneChangeValue(v)
			}
			return out
		}
	}
	return row
}

func (s *liveState) index(res liveResult) (map[any][]any, []any) {
	out, order, _ := s.indexMode(res)
	s.orderClean = true
	return out, order
}

// indexInitial is index for the first snapshot: duplicate key values mean
// the chosen columns are not a key, so fall back to whole-row matching.
func (s *liveState) indexInitial(res liveResult) (map[any][]any, []any) {
	out, order, dup := s.indexMode(res)
	if dup && len(s.keyCols) > 0 {
		// Duplicate keys: not a key. Match on the whole row instead.
		s.keyCols, s.fullRow = nil, true
		out, order, _ = s.indexMode(res)
	}
	s.orderClean = true
	return out, order
}

func (s *liveState) indexMode(res liveResult) (map[any][]any, []any, bool) {
	out := make(map[any][]any, res.n())
	order := make([]any, 0, res.n())
	idx := s.keyIndexes(res.cols)
	dup := false
	for i := 0; i < res.n(); i++ {
		r := res.row(i)
		k := s.keyOfIdx(idx, r)
		if _, exists := out[k]; exists {
			dup = true
		} else {
			order = append(order, k)
		}
		out[k] = cloneRowBytes(r)
	}
	return out, order, dup
}

// liveOrder returns the keys of the current rows in first-seen order, dropping
// keys that have since been removed (incremental maintenance removes lazily).
func (s *liveState) liveOrder() []any {
	if s.orderClean {
		return s.order
	}
	seen := make(map[any]bool, len(s.rows))
	out := s.order[:0]
	for _, k := range s.order {
		if _, ok := s.rows[k]; ok && !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	s.order = out
	s.orderClean = true
	return out
}

// liveRowMap materialises one positional row as the public map shape,
// with the same keys the map-based state held (columns past the row's
// width are absent, not nil).
func liveRowMap(cols []string, row []any) map[string]any {
	m := make(map[string]any, len(cols))
	for i, c := range cols {
		if i < len(row) {
			m[c] = row[i]
		}
	}
	return m
}

// rowsInOrder builds the public map snapshot from the typed internal
// state. This is the only place a map per row is built, and it is the
// API floor documented on LiveOptions.TypedSnapshot: one
// map[string]any per row is two allocations (hmap + bucket) that no
// amount of internal typing can remove while Rows keeps its type.
func (s *liveState) rowsInOrder() []map[string]any {
	order := s.liveOrder()
	out := make([]map[string]any, len(order))
	for i, k := range order {
		out[i] = liveRowMap(s.cols, s.rows[k])
	}
	return out
}

// valuesInOrder is the typed snapshot: positional row copies carved
// from one slab, so the event owns its rows outright.
func (s *liveState) valuesInOrder() [][]any {
	order := s.liveOrder()
	width := len(s.cols)
	slab := make([]any, len(order)*width)
	out := make([][]any, len(order))
	for i, k := range order {
		row := slab[i*width : (i+1)*width]
		copy(row, s.rows[k])
		out[i] = row
	}
	return out
}

// diff compares the new result with the stored one, updates the stored one and
// returns the events: removals first, then updates, then additions.
func (s *liveState) diff(res liveResult) []LiveEvent {
	cols := res.cols
	next, order := s.index(res)
	var removed, updated, added []LiveEvent
	for _, k := range s.liveOrder() {
		old := s.rows[k]
		cur, ok := next[k]
		if !ok {
			removed = append(removed, LiveEvent{Type: LiveRemoved, Key: liveKeyString(k), Row: liveRowMap(s.cols, old), Reason: "filter_mismatch"})
			continue
		}
		if changes := rowChanges(s.cols, old, cols, cur); len(changes) > 0 {
			updated = append(updated, LiveEvent{Type: LiveUpdated, Key: liveKeyString(k), Row: liveRowMap(cols, cur), Changes: changes})
		}
	}
	for _, k := range order {
		if _, ok := s.rows[k]; !ok {
			added = append(added, LiveEvent{Type: LiveAdded, Key: liveKeyString(k), Row: liveRowMap(cols, next[k])})
		}
	}
	s.rows, s.order, s.cols = next, order, cols
	out := append(removed, updated...)
	return append(out, added...)
}

// rowChanges lists the columns of cur whose value differs from old.
// Columns only in old are not reported, matching the map-based diff
// (which iterated the new row's keys).
func rowChanges(oldCols []string, old []any, cols []string, cur []any) map[string]LiveChange {
	var changes map[string]LiveChange
	sameCols := len(oldCols) == len(cols)
	if sameCols {
		for i := range cols {
			if oldCols[i] != cols[i] {
				sameCols = false
				break
			}
		}
	}
	var oldIdx map[string]int
	if !sameCols {
		oldIdx = make(map[string]int, len(oldCols))
		for i, c := range oldCols {
			oldIdx[c] = i
		}
	}
	for i, c := range cols {
		if i >= len(cur) {
			break
		}
		var ov, cv any
		if sameCols {
			if i < len(old) {
				ov = old[i]
			}
		} else if j, ok := oldIdx[c]; ok && j < len(old) {
			ov = old[j]
		}
		cv = cur[i]
		if !changeValueEqual(ov, cv) {
			if changes == nil {
				changes = map[string]LiveChange{}
			}
			changes[c] = LiveChange{Old: ov, New: cv}
		}
	}
	return changes
}

// isSingleRowAggregate reports whether query is an aggregate select without
// GROUP BY, which always yields exactly one row.
func isSingleRowAggregate(query string) bool {
	agg, _ := withQueryStatement(query, func(stmt ast.Statement) (bool, error) {
		st, ok := stmt.(*ast.SelectStmt)
		if !ok || len(st.GroupBy) > 0 || st.SetOp != nil {
			return false, nil
		}
		for _, c := range st.Columns {
			if fc, ok := c.Expr.(*ast.FuncCall); ok && isAggregateCall(fc) {
				return true, nil
			}
		}
		return false, nil
	})
	return agg
}

// ---------------------------------------------------------------------------
// Incremental maintenance of single-table live queries
// ---------------------------------------------------------------------------

type liveOutCol struct {
	name string
	src  string   // table column for * expansion
	expr ast.Expr // otherwise the select expression
}

// livePlan describes a live query that can be maintained from change events:
// SELECT <columns/expressions> FROM <table> [WHERE <predicate>] [ORDER BY ...],
// with no joins, aggregates, DISTINCT, LIMIT or subqueries.
type livePlan struct {
	table string // lower-case
	alias string
	where ast.Expr
	args  []any
	cols  []liveOutCol
	owned interface{} // keeps the parsed AST alive
	// norm is the evaluation row map, reused across project calls.
	// applyChange runs on the live query's single goroutine, and
	// expression evaluation only reads the map.
	norm map[string]any
	// keyIdx resolves the state's key columns into cols positions.
	keyIdx []int
}

func (d *DB) simpleLivePlan(query string, args []any, cols []string, state *liveState) *livePlan {
	if state.single || state.fullRow || len(state.keyCols) == 0 {
		return nil
	}
	owned, err := sqlparser.ParseStatementsOwned(query + ";")
	if err != nil || len(owned.Stmts()) != 1 {
		return nil
	}
	st, ok := owned.Stmts()[0].(*ast.SelectStmt)
	if !ok || st.With != nil || st.SetOp != nil || st.Distinct || len(st.DistinctOn) > 0 || len(st.GroupBy) > 0 ||
		st.Having != nil || st.Limit != nil || len(st.Windows) > 0 || len(st.From) != 1 {
		return nil
	}
	simple, ok := st.From[0].(*ast.SimpleTable)
	if !ok {
		return nil
	}
	t, err := d.userTable(qname(simple.Name))
	if err != nil {
		return nil // a view, virtual table or CTE: re-run the query instead
	}
	unsafe := false
	check := func(e ast.Expr) {
		switch x := e.(type) {
		case *ast.SubqueryExpr, *ast.ExistsExpr, *ast.SelectStmt:
			unsafe = true
		case *ast.InExpr:
			if x.Subq != nil {
				unsafe = true
			}
		case *ast.FuncCall:
			if x.Over != nil || isAggregateCall(x) {
				unsafe = true
			}
		}
	}
	p := &livePlan{table: catalog.Normalize(t.Name), where: st.Where, args: args, owned: owned}
	if simple.Alias != nil {
		p.alias = catalog.Normalize(simple.Alias.Unquoted)
	}
	walkExprNodes(st.Where, check)
	for _, c := range st.Columns {
		if c.Star {
			for _, tc := range t.Columns {
				p.cols = append(p.cols, liveOutCol{name: tc.Name, src: tc.Name})
			}
			continue
		}
		walkExprNodes(c.Expr, check)
		p.cols = append(p.cols, liveOutCol{expr: c.Expr})
	}
	if unsafe || len(p.cols) != len(cols) {
		return nil
	}
	for i := range p.cols {
		p.cols[i].name = cols[i] // the names the first evaluation reported
	}
	for _, k := range state.keyCols {
		found := false
		for _, c := range p.cols {
			if strings.EqualFold(c.name, k) {
				found = true
			}
		}
		if !found {
			return nil
		}
	}
	return p
}

// project evaluates the query on one table row: whether it passes the filter,
// and the output row, positional in p.cols order (which is the snapshot's
// column order).
func (p *livePlan) project(row map[string]any) ([]any, bool, error) {
	if p.norm == nil {
		p.norm = make(map[string]any, len(row)*3)
	} else {
		clear(p.norm)
	}
	norm := p.norm
	for k, v := range row {
		n := catalog.Normalize(k)
		norm[n] = v
		norm[p.table+"."+n] = v
		if p.alias != "" {
			norm[p.alias+"."+n] = v
		}
	}
	if p.where != nil {
		v, err := evalExpr(p.where, norm, &binder{args: p.args})
		if err != nil {
			return nil, false, err
		}
		if !truthy(v) {
			return nil, false, nil
		}
	}
	out := make([]any, len(p.cols))
	for i, c := range p.cols {
		if c.expr == nil {
			out[i] = cloneChangeValue(row[c.src])
			continue
		}
		v, err := evalExpr(c.expr, norm, &binder{args: p.args})
		if err != nil {
			return nil, false, err
		}
		out[i] = v
	}
	return out, true, nil
}

// keyOfProjected is the typed state key of a projected row. The plan's
// columns are the state's columns in order, so key positions resolve
// once against them. A key column missing from the projection (the
// plan check normally prevents this) keys as the old map form did:
// the empty string for a single key.
func (p *livePlan) keyOfProjected(state *liveState, row []any) any {
	if p.keyIdx == nil {
		p.keyIdx = make([]int, len(state.keyCols))
		for i, kc := range state.keyCols {
			p.keyIdx[i] = -1
			for j, c := range p.cols {
				if strings.EqualFold(c.name, kc) {
					p.keyIdx[i] = j
				}
			}
		}
	}
	if len(p.keyIdx) == 1 && p.keyIdx[0] < 0 {
		return ""
	}
	return state.keyOfIdx(p.keyIdx, row)
}

// applyChange folds one committed row change into the state and returns the
// events it causes. It is state-based, so a change already reflected in the
// snapshot (it committed between subscribing and reading) produces nothing.
func (l *LiveQuery) applyChange(state *liveState, ev ChangeEvent) ([]LiveEvent, error) {
	p := l.plan
	var out []LiveEvent
	var afterKey any
	var after []any
	matches := false
	if ev.After != nil {
		var err error
		after, matches, err = p.project(ev.After)
		if err != nil {
			return nil, err
		}
		if matches {
			afterKey = p.keyOfProjected(state, after)
		}
	}
	// The old version leaves the result when its key changed or the row was deleted.
	if ev.Before != nil {
		if before, was, err := p.project(ev.Before); err != nil {
			return nil, err
		} else if was {
			bk := p.keyOfProjected(state, before)
			if old, present := state.rows[bk]; present && (!matches || bk != afterKey) {
				out = append(out, LiveEvent{Type: LiveRemoved, Key: liveKeyString(bk), Row: liveRowMap(state.cols, old), Reason: "filter_mismatch"})
				delete(state.rows, bk)
				state.orderClean = false
			}
		}
	}
	if ev.After != nil && !matches {
		// A row that no longer matches (its key is unknown from the projection
		// when it was filtered out): find it by the unprojected key columns.
		if k, found := p.rawKey(state, ev.After); found {
			if old, present := state.rows[k]; present {
				out = append(out, LiveEvent{Type: LiveRemoved, Key: liveKeyString(k), Row: liveRowMap(state.cols, old), Reason: "filter_mismatch"})
				delete(state.rows, k)
				state.orderClean = false
			}
		}
	}
	if matches {
		old, present := state.rows[afterKey]
		switch {
		case !present:
			state.rows[afterKey] = after
			state.order = append(state.order, afterKey)
			out = append(out, LiveEvent{Type: LiveAdded, Key: liveKeyString(afterKey), Row: liveRowMap(state.cols, after)})
		default:
			if changes := rowChanges(state.cols, old, state.cols, after); len(changes) > 0 {
				state.rows[afterKey] = after
				out = append(out, LiveEvent{Type: LiveUpdated, Key: liveKeyString(afterKey), Row: liveRowMap(state.cols, after), Changes: changes})
			}
		}
	}
	return out, nil
}

// rawKey computes the typed row key from a table row whose projection
// was filtered out, using the key columns' source columns. found is
// false when a key column cannot be resolved; unlike the old string
// form, a legitimately empty-string key is found and removed.
func (p *livePlan) rawKey(state *liveState, row map[string]any) (any, bool) {
	parts := make([]any, len(state.keyCols))
	for i, kc := range state.keyCols {
		found := false
		for _, c := range p.cols {
			if strings.EqualFold(c.name, kc) && c.expr == nil {
				parts[i] = row[c.src]
				found = true
			}
		}
		if !found {
			// the key column is an expression: evaluate it
			for _, c := range p.cols {
				if strings.EqualFold(c.name, kc) && c.expr != nil {
					norm := map[string]any{}
					for k, v := range row {
						norm[catalog.Normalize(k)] = v
					}
					if v, err := evalExpr(c.expr, norm, &binder{args: p.args}); err == nil {
						parts[i] = v
						found = true
					}
				}
			}
		}
		if !found {
			return nil, false
		}
	}
	if len(parts) == 1 {
		return liveKey(parts[0]), true
	}
	var b strings.Builder
	for i, part := range parts {
		if i > 0 {
			b.WriteByte(0x1f)
		}
		b.WriteString(formatKeyValue(part))
	}
	return b.String(), true
}

func (l *LiveQuery) runIncremental(ctx context.Context, state *liveState) {
	var lastDropped uint64
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-l.sub.C:
			if !ok {
				return
			}
			var events []LiveEvent
			if catalog.Normalize(ev.Table) == l.plan.table {
				var err error
				if events, err = l.applyChange(state, ev); err != nil {
					l.fail(ctx, err)
					return
				}
			}
			if d := l.sub.Dropped(); d != lastDropped {
				// Events were lost: re-run the query once and diff.
				lastDropped = d
				cur, err := l.evaluate(ctx)
				if err != nil {
					l.fail(ctx, err)
					return
				}
				events = append(events, state.diff(cur)...)
			}
			for _, e := range events {
				e.TxID = ev.TxID
				if !l.emit(ctx, e) {
					return
				}
			}
		}
	}
}

func (l *LiveQuery) fail(ctx context.Context, err error) {
	if ctx.Err() != nil {
		return
	}
	l.errMu.Lock()
	l.err = err
	l.errMu.Unlock()
	l.emit(ctx, LiveEvent{Type: "error", Err: err.Error()})
}
