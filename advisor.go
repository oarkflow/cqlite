package cqlite

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
)

// Index advisor.
//
// EnableQueryStats records the shape of the statements the database runs
// (their text, how often, how long). RecommendIndexes looks at the WHERE
// clauses of the frequent ones and suggests the composite indexes that would
// serve their equality and range predicates, skipping columns an existing index
// already covers. Recommendations are advice with a ready-to-run statement;
// nothing is created until ApplyIndexRecommendation is called.

type stmtStat struct {
	count int64
	total time.Duration
}

type queryStats struct {
	mu    sync.Mutex
	stmts map[string]*stmtStat
	max   int
}

var statsRegistry sync.Map // *DB -> *queryStats

// EnableQueryStats starts recording statement shapes (at most maxStatements
// distinct ones are kept; 0 means 10,000).
func (d *DB) EnableQueryStats(maxStatements int) {
	if maxStatements <= 0 {
		maxStatements = 10000
	}
	statsRegistry.Store(d, &queryStats{stmts: map[string]*stmtStat{}, max: maxStatements})
	d.flags.Or(flagStats)
}

// DisableQueryStats stops recording and discards what was recorded.
func (d *DB) DisableQueryStats() {
	statsRegistry.Delete(d)
	d.flags.And(^flagStats)
}

const (
	flagStats      uint32 = 1 << iota // statement statistics are being recorded
	flagEnforceSet                    // SetEnforcePolicies was called
	flagEnforceOn                     // ... and turned enforcement on
)

func (d *DB) recordStats(query string, start time.Time) {
	if d.flags.Load()&flagStats == 0 {
		return
	}
	v, ok := statsRegistry.Load(d)
	if !ok {
		return
	}
	q := v.(*queryStats)
	q.mu.Lock()
	defer q.mu.Unlock()
	s := q.stmts[query]
	if s == nil {
		if len(q.stmts) >= q.max {
			return
		}
		s = &stmtStat{}
		q.stmts[query] = s
	}
	s.count++
	s.total += time.Since(start)
}

// IndexRecommendation is one suggested index.
type IndexRecommendation struct {
	Table    string
	Columns  []string
	Reason   string
	Queries  int64         // how many recorded executions would benefit
	TotalDur time.Duration // time those executions took
	SQL      string
}

type predCols struct{ eq, rng []string }

type demand struct {
	table string
	cols  []string
	n     int64
	dur   time.Duration
}

// workload groups the recorded statements by the (table, columns) their WHERE
// clauses filter on, whether or not an index already serves them.
func (d *DB) workload(minCount int64) ([]*demand, error) {
	v, ok := statsRegistry.Load(d)
	if !ok {
		return nil, fmt.Errorf("call EnableQueryStats first")
	}
	q := v.(*queryStats)
	q.mu.Lock()
	type rec struct {
		sql string
		st  stmtStat
	}
	var all []rec
	for k, s := range q.stmts {
		if s.count >= minCount {
			all = append(all, rec{k, *s})
		}
	}
	q.mu.Unlock()
	groups := map[string]*demand{}
	var out []*demand
	for _, r := range all {
		table, pc := wherePredicates(r.sql)
		if table == "" || len(pc.eq)+len(pc.rng) == 0 {
			continue
		}
		// The engine's own tables (_cq_events, _cq_workflows, ...) are polled
		// constantly, so their queries always look hot, but they are not the
		// application's to index and the engine manages them itself. This is the
		// shared workload, so neither the recommendations nor the automatic
		// indexer ever touch them.
		if strings.HasPrefix(strings.ToLower(table), "_cq_") {
			continue
		}
		cols := append([]string(nil), pc.eq...)
		if len(pc.rng) > 0 {
			cols = append(cols, pc.rng[0]) // equality columns first, then one range column
		}
		t, err := d.userTable(table)
		if err != nil {
			continue
		}
		key := strings.ToLower(table) + "|" + strings.Join(cols, ",")
		g := groups[key]
		if g == nil {
			g = &demand{table: t.Name, cols: cols}
			groups[key] = g
			out = append(out, g)
		}
		g.n += r.st.count
		g.dur += r.st.total
	}
	return out, nil
}

// RecommendIndexes suggests indexes for the recorded workload, most valuable
// first. minCount ignores statements run fewer times than that.
func (d *DB) RecommendIndexes(ctx context.Context, minCount int64) ([]IndexRecommendation, error) {
	work, err := d.workload(minCount)
	if err != nil {
		return nil, err
	}
	var out []IndexRecommendation
	for _, g := range work {
		t, err := d.userTable(g.table)
		if err != nil || coveredByIndex(t, g.cols) {
			continue
		}
		name := "idx_" + strings.ToLower(g.table) + "_" + strings.ToLower(strings.Join(g.cols, "_"))
		qc := make([]string, len(g.cols))
		for i, c := range g.cols {
			qc[i] = quoteIdent(c)
		}
		out = append(out, IndexRecommendation{
			Table: g.table, Columns: g.cols, Queries: g.n, TotalDur: g.dur,
			Reason: fmt.Sprintf("%d recorded executions filter %s on %s with no index covering it", g.n, g.table, strings.Join(g.cols, ", ")),
			SQL:    fmt.Sprintf("CREATE INDEX %s ON %s(%s)", quoteIdent(name), quoteIdent(g.table), strings.Join(qc, ", ")),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Queries != out[j].Queries { // the most frequently used shape first
			return out[i].Queries > out[j].Queries
		}
		if out[i].TotalDur != out[j].TotalDur {
			return out[i].TotalDur > out[j].TotalDur
		}
		return out[i].SQL < out[j].SQL
	})
	return out, nil
}

// ApplyIndexRecommendation creates the suggested index.
func (d *DB) ApplyIndexRecommendation(ctx context.Context, r IndexRecommendation) error {
	_, err := d.Exec(ctx, r.SQL)
	return err
}

// coveredByIndex reports whether the table's primary key or an index already
// leads with cols (in any order for the equality part).
func coveredByIndex(t *catalog.Table, cols []string) bool {
	want := map[string]bool{}
	for _, c := range cols {
		want[strings.ToLower(c)] = true
	}
	leads := func(idx []string) bool {
		if len(idx) < len(cols) {
			return false
		}
		for _, c := range idx[:len(cols)] {
			if !want[strings.ToLower(c)] {
				return false
			}
		}
		return true
	}
	if pk := pkColumns(t); len(pk) > 0 && leads(pk) {
		return true
	}
	for _, idx := range t.Indexes {
		if idx.Expression == "" && leads(idx.Columns) {
			return true
		}
	}
	return false
}

// wherePredicates extracts the table and the equality / range columns of the
// WHERE clause of a single-table SELECT, UPDATE or DELETE.
func wherePredicates(sql string) (string, predCols) {
	var table string
	var where ast.Expr
	_, err := withQueryStatement(sql, func(stmt ast.Statement) (struct{}, error) {
		switch st := stmt.(type) {
		case *ast.SelectStmt:
			if len(st.From) == 1 && st.SetOp == nil {
				if s, ok := st.From[0].(*ast.SimpleTable); ok {
					table, where = qname(s.Name), st.Where
				}
			}
		case *ast.UpdateStmt:
			if len(st.Tables) == 1 && len(st.From) == 0 {
				if s, ok := st.Tables[0].(*ast.SimpleTable); ok {
					table, where = qname(s.Name), st.Where
				}
			}
		case *ast.DeleteStmt:
			if len(st.From) == 1 {
				if s, ok := st.From[0].(*ast.SimpleTable); ok {
					table, where = qname(s.Name), st.Where
				}
			}
		}
		return struct{}{}, nil
	})
	var pc predCols
	if err != nil || table == "" || where == nil {
		return "", pc
	}
	seen := map[string]bool{}
	var walk func(e ast.Expr)
	walk = func(e ast.Expr) {
		switch x := e.(type) {
		case *ast.BinaryExpr:
			switch x.Op {
			case lexer.AND:
				walk(x.Left)
				walk(x.Right)
			case lexer.EQ, lexer.LT, lexer.GT, lexer.LTE, lexer.GTE:
				col, ok := columnOperand(x.Left, x.Right)
				if !ok || seen[col] {
					return
				}
				seen[col] = true
				if x.Op == lexer.EQ {
					pc.eq = append(pc.eq, col)
				} else {
					pc.rng = append(pc.rng, col)
				}
			}
		case *ast.BetweenExpr:
			if id, ok := x.Expr.(*ast.Ident); ok && !seen[id.Unquoted] {
				seen[id.Unquoted] = true
				pc.rng = append(pc.rng, id.Unquoted)
			}
		}
	}
	walk(where)
	return table, pc
}

// columnOperand returns the column of "col op value" / "value op col".
func columnOperand(l, r ast.Expr) (string, bool) {
	isValue := func(e ast.Expr) bool {
		switch e.(type) {
		case *ast.Literal, *ast.Param, *ast.NullLit:
			return true
		}
		return false
	}
	if id, ok := l.(*ast.Ident); ok && isValue(r) {
		return id.Unquoted, true
	}
	if id, ok := r.(*ast.Ident); ok && isValue(l) {
		return id.Unquoted, true
	}
	return "", false
}

// ---------------------------------------------------------------------------
// Query result cache
// ---------------------------------------------------------------------------

type cacheEntry struct {
	cols    []string
	rows    [][]any
	expires time.Time
	deps    map[string]bool
}

type resultCache struct {
	mu      sync.Mutex
	entries map[string]*cacheEntry
	gen     uint64 // bumped by every committed change to any table
	stop    chan struct{}
	sub     *Subscription
}

var cacheRegistry sync.Map // *DB -> *resultCache

// EnableQueryCache turns on QueryCached for the database. Cached results are
// dropped when a table they read changes.
func (d *DB) EnableQueryCache() {
	if _, ok := cacheRegistry.Load(d); ok {
		return
	}
	c := &resultCache{entries: map[string]*cacheEntry{}, stop: make(chan struct{}), sub: d.SubscribeHandle(4096)}
	cacheRegistry.Store(d, c)
	go func() {
		tick := time.NewTicker(200 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-c.stop:
				return
			case <-tick.C:
				if d.closed.Load() {
					d.DisableQueryCache()
					return
				}
			case ev, ok := <-c.sub.C:
				if !ok {
					return
				}
				c.mu.Lock()
				c.gen++
				tbl := catalog.Normalize(ev.Table)
				for k, e := range c.entries {
					if e.deps[tbl] {
						delete(c.entries, k)
					}
				}
				c.mu.Unlock()
			}
		}
	}()
}

// DisableQueryCache turns the cache off and empties it.
func (d *DB) DisableQueryCache() {
	if v, ok := cacheRegistry.LoadAndDelete(d); ok {
		c := v.(*resultCache)
		close(c.stop)
		c.sub.Close()
	}
}

var nondeterministic = []string{"random(", "randomblob(", "now(", "uuid(", "gen_random_uuid(", "current_", "date(", "datetime(", "time(", "strftime(", "julianday(", "unixepoch(", "last_insert_rowid(", "changes("}

// QueryCached runs a SELECT, serving it from the cache when an identical
// statement ran within ttl and none of the tables it reads has changed since.
// hit reports whether the cache answered. Statements that use time or random
// functions are never cached. Authorization is the caller's job: the cache is
// keyed by statement text and arguments only, so do not share it between
// sessions with different policies (use Session for those).
func (d *DB) QueryCached(ctx context.Context, ttl time.Duration, sql string, args ...any) (rows *Rows, hit bool, err error) {
	v, ok := cacheRegistry.Load(d)
	if !ok {
		rows, err = d.Query(ctx, sql, args...)
		return rows, false, err
	}
	c := v.(*resultCache)
	low := strings.ToLower(sql)
	cacheable := statementKind(sql) == "read"
	for _, f := range nondeterministic {
		if strings.Contains(low, f) {
			cacheable = false
		}
	}
	if !cacheable {
		rows, err = d.Query(ctx, sql, args...)
		return rows, false, err
	}
	key := sql + "\x00" + fmt.Sprint(args...)
	c.mu.Lock()
	if e := c.entries[key]; e != nil {
		if nowTime().Before(e.expires) {
			out := &Rows{Columns: e.cols, Values: cloneRows(e.rows)}
			c.mu.Unlock()
			return out, true, nil
		}
		delete(c.entries, key)
	}
	gen := c.gen
	c.mu.Unlock()

	rows, err = d.Query(ctx, sql, args...)
	if err != nil {
		return nil, false, err
	}
	data := expandRows(rows)
	c.mu.Lock()
	if c.gen == gen { // nothing committed while we were reading
		c.entries[key] = &cacheEntry{cols: rows.Columns, rows: cloneRows(data), expires: nowTime().Add(ttl), deps: d.liveDependencies(sql)}
	}
	c.mu.Unlock()
	return rows, false, nil
}

func cloneRows(in [][]any) [][]any {
	out := make([][]any, len(in))
	for i, r := range in {
		out[i] = append([]any(nil), r...)
	}
	return out
}

// ---------------------------------------------------------------------------
// Automatic indexing
// ---------------------------------------------------------------------------

// AutoIndexOptions bounds what automatic indexing may do.
type AutoIndexOptions struct {
	// Interval between passes (default 1 minute).
	Interval time.Duration
	// MinCount ignores statements run fewer times than this in a window (default 20).
	MinCount int64
	// MaxIndexes caps how many automatic indexes may exist at once (default 8).
	MaxIndexes int
	// MaxPerPass caps new indexes per pass (default 2).
	MaxPerPass int
	// Retire drops an automatic index that no recorded statement has wanted for
	// this many consecutive busy passes (default 3; 0 keeps the default, -1 never).
	Retire int
}

func (o *AutoIndexOptions) defaults() {
	if o.Interval <= 0 {
		o.Interval = time.Minute
	}
	if o.MinCount <= 0 {
		o.MinCount = 20
	}
	if o.MaxIndexes <= 0 {
		o.MaxIndexes = 8
	}
	if o.MaxPerPass <= 0 {
		o.MaxPerPass = 2
	}
	if o.Retire == 0 {
		o.Retire = 3
	}
}

// AutoIndexReport says what one pass did.
type AutoIndexReport struct {
	Created []string // CREATE INDEX statements run
	Dropped []string // automatic indexes retired
}

const autoIndexPrefix = "cq_auto_"

var autoIdleness sync.Map // *DB -> map[string]int (consecutive unused passes by index name)

// AutoIndexOnce looks at the statements recorded since the last pass (see
// EnableQueryStats), creates the most valuable missing indexes within the
// limits in opts, retires automatic indexes nothing has wanted for a while,
// and starts a fresh recording window. Only indexes it created itself
// (named cq_auto_*) are ever dropped.
func (d *DB) AutoIndexOnce(ctx context.Context, opts AutoIndexOptions) (AutoIndexReport, error) {
	opts.defaults()
	var rep AutoIndexReport
	if _, ok := statsRegistry.Load(d); !ok {
		return rep, fmt.Errorf("call EnableQueryStats first")
	}
	recs, err := d.RecommendIndexes(ctx, opts.MinCount)
	if err != nil {
		return rep, err
	}
	existing := d.autoIndexes()
	// An automatic index is wanted while some recorded statement it serves
	// still runs, whether or not it was created in this window.
	wanted := map[string]bool{}
	work, err := d.workload(opts.MinCount)
	if err != nil {
		return rep, err
	}
	for _, g := range work {
		for _, name := range existing {
			if d.indexServes(name, g.table, g.cols) {
				wanted[name] = true
			}
		}
	}
	for _, r := range recs {
		name := autoIndexName(r)
		wanted[name] = true
		if len(existing)+len(rep.Created) >= opts.MaxIndexes || len(rep.Created) >= opts.MaxPerPass {
			continue
		}
		qc := make([]string, len(r.Columns))
		for i, c := range r.Columns {
			qc[i] = quoteIdent(c)
		}
		ddl := fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s ON %s(%s)", quoteIdent(name), quoteIdent(r.Table), strings.Join(qc, ", "))
		if _, err := d.Exec(ctx, ddl); err != nil {
			return rep, err
		}
		rep.Created = append(rep.Created, ddl)
	}
	// Retire automatic indexes that stayed unwanted through busy windows.
	if opts.Retire > 0 {
		busy := d.statsTotal() >= opts.MinCount
		v, _ := autoIdleness.LoadOrStore(d, &sync.Map{})
		idle := v.(*sync.Map)
		for _, name := range existing {
			if wanted[name] || !busy {
				idle.Delete(name)
				continue
			}
			n := 1
			if p, ok := idle.Load(name); ok {
				n = p.(int) + 1
			}
			if n >= opts.Retire {
				if _, err := d.Exec(ctx, "DROP INDEX IF EXISTS "+quoteIdent(name)); err != nil {
					return rep, err
				}
				idle.Delete(name)
				rep.Dropped = append(rep.Dropped, name)
			} else {
				idle.Store(name, n)
			}
		}
	}
	d.EnableQueryStats(0) // new window
	return rep, nil
}

// EnableAutoIndexing runs AutoIndexOnce every opts.Interval until ctx is
// cancelled. onPass, when non-nil, receives each pass's report.
func (d *DB) EnableAutoIndexing(ctx context.Context, opts AutoIndexOptions, onPass func(AutoIndexReport, error)) {
	opts.defaults()
	if _, ok := statsRegistry.Load(d); !ok {
		d.EnableQueryStats(0)
	}
	go func() {
		t := time.NewTicker(opts.Interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				rep, err := d.AutoIndexOnce(ctx, opts)
				if onPass != nil {
					onPass(rep, err)
				}
			}
		}
	}()
}

func autoIndexName(r IndexRecommendation) string {
	return autoIndexPrefix + strings.ToLower(r.Table) + "_" + strings.ToLower(strings.Join(r.Columns, "_"))
}

// autoIndexes lists the automatic indexes that exist.
func (d *DB) autoIndexes() []string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	var out []string
	for _, t := range d.state.Catalog.Tables {
		for _, idx := range t.Indexes {
			if strings.HasPrefix(idx.Name, autoIndexPrefix) {
				out = append(out, idx.Name)
			}
		}
	}
	sort.Strings(out)
	return out
}

func (d *DB) statsTotal() int64 {
	v, ok := statsRegistry.Load(d)
	if !ok {
		return 0
	}
	q := v.(*queryStats)
	q.mu.Lock()
	defer q.mu.Unlock()
	var n int64
	for _, s := range q.stmts {
		n += s.count
	}
	return n
}

// indexServes reports whether the named index leads with the given columns.
func (d *DB) indexServes(index, table string, cols []string) bool {
	t, err := d.userTable(table)
	if err != nil {
		return false
	}
	want := map[string]bool{}
	for _, c := range cols {
		want[strings.ToLower(c)] = true
	}
	for _, idx := range t.Indexes {
		if idx.Name != index || len(idx.Columns) < len(cols) {
			continue
		}
		ok := true
		for _, c := range idx.Columns[:len(cols)] {
			if !want[strings.ToLower(c)] {
				ok = false
			}
		}
		if ok {
			return true
		}
	}
	return false
}
