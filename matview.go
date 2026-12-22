package cqlite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// Materialized views.
//
// Two kinds, both stored as ordinary tables you can query, index and join:
//
//   - CreateMaterializedView(query): any SELECT. Refreshing recomputes the
//     query and applies only the difference (inserts, updates and deletes of
//     the changed rows), so readers see small, targeted writes rather than a
//     rebuilt table; RunMaterializedViews keeps them fresh as data changes
//     (using live queries). The recomputation reads the query's tables.
//   - CreateAggregateView: a GROUP BY with count and sum over one table,
//     maintained truly incrementally from the change log: a change touches
//     one group row and never rescans the source. Requires EnableChangeLog on
//     the source table. (min/max are not offered: they cannot be maintained
//     from deltas when the extreme row is deleted.)

const matviewDDL = `CREATE TABLE IF NOT EXISTS _cq_matviews (name TEXT PRIMARY KEY, query TEXT NOT NULL, keycols TEXT)`

// MatViewOptions configures CreateMaterializedView.
type MatViewOptions struct {
	// Key lists the result columns that identify a row (e.g. the GROUP BY
	// columns). Without it rows are matched on all their values, so a changed
	// row is replaced rather than updated.
	Key []string
}

// CreateMaterializedView creates table name holding the result of query.
func (d *DB) CreateMaterializedView(ctx context.Context, name, query string, opts MatViewOptions) error {
	if !identRe.MatchString(name) {
		return fmt.Errorf("invalid view name %q", name)
	}
	if statementKind(query) != "read" {
		return errors.New("a materialized view needs a SELECT query")
	}
	if err := d.ensureSys(ctx, "matviews", matviewDDL); err != nil {
		return err
	}
	if d.tableExists(name) {
		return fmt.Errorf("table %s already exists", name)
	}
	if _, err := d.Exec(ctx, fmt.Sprintf("CREATE TABLE %s AS %s", quoteIdent(name), query)); err != nil {
		return err
	}
	if len(opts.Key) > 0 {
		cols := make([]string, len(opts.Key))
		for i, c := range opts.Key {
			cols[i] = quoteIdent(c)
		}
		if _, err := d.Exec(ctx, fmt.Sprintf("CREATE UNIQUE INDEX %s ON %s(%s)", quoteIdent("_cq_mv_"+name), quoteIdent(name), strings.Join(cols, ", "))); err != nil {
			d.Exec(ctx, "DROP TABLE "+quoteIdent(name))
			return err
		}
	}
	_, err := d.Exec(ctx, `INSERT INTO _cq_matviews(name, query, keycols) VALUES (?, ?, ?)`, name, query, joinList(opts.Key))
	return err
}

// DropMaterializedView removes the view and its table.
func (d *DB) DropMaterializedView(ctx context.Context, name string) error {
	if err := d.ensureSys(ctx, "matviews", matviewDDL); err != nil {
		return err
	}
	if _, err := d.Exec(ctx, "DROP TABLE IF EXISTS "+quoteIdent(name)); err != nil {
		return err
	}
	_, err := d.Exec(ctx, `DELETE FROM _cq_matviews WHERE name = ?`, name)
	return err
}

type mvDef struct {
	name, query string
	key         []string
}

func (d *DB) matviewDef(ctx context.Context, name string) (mvDef, error) {
	if err := d.ensureSys(ctx, "matviews", matviewDDL); err != nil {
		return mvDef{}, err
	}
	rows, err := d.Query(ctx, `SELECT query, keycols FROM _cq_matviews WHERE name = ?`, name)
	if err != nil {
		return mvDef{}, err
	}
	r, ok := rows.Next()
	if !ok {
		return mvDef{}, fmt.Errorf("no materialized view %q", name)
	}
	def := mvDef{name: name, query: fmt.Sprint(r[0])}
	if r[1] != nil {
		for _, c := range strings.Split(fmt.Sprint(r[1]), ",") {
			def.key = append(def.key, strings.TrimSpace(c))
		}
	}
	return def, nil
}

// RefreshMaterializedView recomputes the view and applies only what changed.
// It returns the number of rows inserted, updated and deleted.
func (d *DB) RefreshMaterializedView(ctx context.Context, name string) (changed int, err error) {
	def, err := d.matviewDef(ctx, name)
	if err != nil {
		return 0, err
	}
	fresh, err := d.queryMaps(ctx, def.query)
	if err != nil {
		return 0, err
	}
	cur, err := d.queryMaps(ctx, "SELECT * FROM "+quoteIdent(name))
	if err != nil {
		return 0, err
	}
	keyOf := func(r map[string]any) string {
		if len(def.key) == 0 {
			return pkRowKey(sortedCols(r), r)
		}
		return pkRowKey(def.key, r)
	}
	have := map[string]map[string]any{}
	for _, r := range cur {
		have[keyOf(r)] = r
	}
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		return 0, err
	}
	seen := map[string]bool{}
	for _, r := range fresh {
		k := keyOf(r)
		seen[k] = true
		old, ok := have[k]
		switch {
		case !ok:
			err = mvInsert(ctx, tx, name, r)
			changed++
		case !sameRow(old, r):
			err = mvUpdate(ctx, tx, name, def.key, r)
			changed++
		}
		if err != nil {
			tx.Rollback()
			return 0, err
		}
	}
	for k, r := range have {
		if !seen[k] {
			if err := mvDelete(ctx, tx, name, def.key, r); err != nil {
				tx.Rollback()
				return 0, err
			}
			changed++
		}
	}
	return changed, tx.Commit()
}

func sortedCols(r map[string]any) []string {
	cols := make([]string, 0, len(r))
	for c := range r {
		cols = append(cols, c)
	}
	// stable order for whole-row keys
	for i := 1; i < len(cols); i++ {
		for j := i; j > 0 && cols[j] < cols[j-1]; j-- {
			cols[j], cols[j-1] = cols[j-1], cols[j]
		}
	}
	return cols
}

func mvInsert(ctx context.Context, x execer, table string, r map[string]any) error {
	cols := sortedCols(r)
	q := make([]string, len(cols))
	ph := make([]string, len(cols))
	args := make([]any, len(cols))
	for i, c := range cols {
		q[i], ph[i], args[i] = quoteIdent(c), "?", r[c]
	}
	_, err := x.Exec(ctx, fmt.Sprintf("INSERT INTO %s(%s) VALUES (%s)", quoteIdent(table), strings.Join(q, ", "), strings.Join(ph, ", ")), args...)
	return err
}

func mvMatch(key []string, r map[string]any) (string, []any) {
	cols := key
	if len(cols) == 0 {
		cols = sortedCols(r)
	}
	where := make([]string, len(cols))
	args := make([]any, len(cols))
	for i, c := range cols {
		if len(key) == 0 {
			where[i] = quoteIdent(c) + " IS ?"
		} else {
			where[i] = quoteIdent(c) + " = ?"
		}
		args[i] = r[c]
	}
	return strings.Join(where, " AND "), args
}

func mvUpdate(ctx context.Context, x execer, table string, key []string, r map[string]any) error {
	var sets []string
	var args []any
	isKey := map[string]bool{}
	for _, c := range key {
		isKey[c] = true
	}
	for _, c := range sortedCols(r) {
		if !isKey[c] {
			sets = append(sets, quoteIdent(c)+" = ?")
			args = append(args, r[c])
		}
	}
	where, wargs := mvMatch(key, r)
	_, err := x.Exec(ctx, fmt.Sprintf("UPDATE %s SET %s WHERE %s", quoteIdent(table), strings.Join(sets, ", "), where), append(args, wargs...)...)
	return err
}

func mvDelete(ctx context.Context, x execer, table string, key []string, r map[string]any) error {
	where, args := mvMatch(key, r)
	_, err := x.Exec(ctx, fmt.Sprintf("DELETE FROM %s WHERE %s", quoteIdent(table), where), args...)
	return err
}

// RunMaterializedViews keeps every materialized view fresh until ctx is
// cancelled: it refreshes each once, then applies the changes live queries
// report. Views created later are not picked up; restart the runner.
func (d *DB) RunMaterializedViews(ctx context.Context) error {
	if err := d.ensureSys(ctx, "matviews", matviewDDL); err != nil {
		return err
	}
	rows, err := d.queryMaps(ctx, `SELECT name FROM _cq_matviews ORDER BY name`)
	if err != nil {
		return err
	}
	var wg sync.WaitGroup
	errCh := make(chan error, len(rows))
	for _, r := range rows {
		name := fmt.Sprint(r["name"])
		def, err := d.matviewDef(ctx, name)
		if err != nil {
			return err
		}
		lq, err := d.Live(ctx, def.query, LiveOptions{Key: def.key})
		if err != nil {
			return err
		}
		if _, err := d.RefreshMaterializedView(ctx, name); err != nil {
			lq.Close()
			return err
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer lq.Close()
			for ev := range lq.Events() {
				if ev.Type == LiveSnapshot {
					continue
				}
				// Re-derive the difference: it is always correct, even when a
				// burst of changes was merged into one event.
				if _, err := d.RefreshMaterializedView(ctx, name); err != nil && ctx.Err() == nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}

// ---------------------------------------------------------------------------
// Incrementally maintained aggregate views
// ---------------------------------------------------------------------------

// AggSpec is one aggregate column of an AggregateView.
type AggSpec struct {
	Func   string // "count" or "sum"
	Column string // source column; empty or "*" with count counts rows
	As     string // output column name
}

// AggregateView describes SELECT <group>, <aggs> FROM Source [WHERE ...] GROUP BY <group>.
type AggregateView struct {
	Name       string
	Source     string
	GroupBy    []string
	Where      string // optional boolean expression over the source row
	Aggregates []AggSpec
}

const aggDDL = `CREATE TABLE IF NOT EXISTS _cq_aggviews (name TEXT PRIMARY KEY, def TEXT NOT NULL)`

func (v AggregateView) validate() error {
	if !identRe.MatchString(v.Name) || !identRe.MatchString(v.Source) {
		return errors.New("aggregate view needs a valid name and source")
	}
	if len(v.Aggregates) == 0 {
		return errors.New("aggregate view needs at least one aggregate")
	}
	for _, a := range v.Aggregates {
		f := strings.ToLower(a.Func)
		if f != "count" && f != "sum" {
			return fmt.Errorf("aggregate %q is not incrementally maintainable (use count or sum)", a.Func)
		}
		if f == "sum" && (a.Column == "" || a.Column == "*") {
			return errors.New("sum needs a column")
		}
		if !identRe.MatchString(a.As) {
			return fmt.Errorf("invalid aggregate name %q", a.As)
		}
	}
	return nil
}

// CreateAggregateView creates and populates the view table
// (<group columns>, <aggregates>, _n) and starts tracking the source's change
// log from now. EnableChangeLog must have been called for the source.
func (d *DB) CreateAggregateView(ctx context.Context, v AggregateView) error {
	if err := v.validate(); err != nil {
		return err
	}
	if !d.tableExists("_cq_log") {
		return errors.New("call EnableChangeLog on the source table first")
	}
	if err := d.ensureSys(ctx, "aggviews", aggDDL); err != nil {
		return err
	}
	var cols, sel []string
	for _, g := range v.GroupBy {
		cols = append(cols, quoteIdent(g))
		sel = append(sel, quoteIdent(g))
	}
	for _, a := range v.Aggregates {
		cols = append(cols, quoteIdent(a.As), quoteIdent("_nn_"+a.As))
		arg := "*"
		if a.Column != "" && a.Column != "*" {
			arg = quoteIdent(a.Column)
		}
		if strings.ToLower(a.Func) == "count" {
			sel = append(sel, "count("+arg+")", "count("+arg+")")
		} else {
			sel = append(sel, "sum("+arg+")", "count("+arg+")")
		}
	}
	cols = append(cols, "_n")
	sel = append(sel, "count(*)")
	where := ""
	if strings.TrimSpace(v.Where) != "" {
		where = " WHERE " + v.Where
	}
	group := ""
	if len(v.GroupBy) > 0 {
		gq := make([]string, len(v.GroupBy))
		for i, g := range v.GroupBy {
			gq[i] = quoteIdent(g)
		}
		group = " GROUP BY " + strings.Join(gq, ", ")
	}
	ddl := fmt.Sprintf("CREATE TABLE %s AS SELECT %s FROM %s%s%s", quoteIdent(v.Name), strings.Join(sel, ", "), quoteIdent(v.Source), where, group)
	// Name the columns by creating the table from a view-like alias list.
	aliased := make([]string, len(sel))
	for i := range sel {
		aliased[i] = sel[i] + " AS " + cols[i]
	}
	ddl = fmt.Sprintf("CREATE TABLE %s AS SELECT %s FROM %s%s%s", quoteIdent(v.Name), strings.Join(aliased, ", "), quoteIdent(v.Source), where, group)
	if err := d.execAll(ctx, ddl); err != nil {
		return err
	}
	if len(v.GroupBy) > 0 {
		gq := make([]string, len(v.GroupBy))
		for i, g := range v.GroupBy {
			gq[i] = quoteIdent(g)
		}
		if _, err := d.Exec(ctx, fmt.Sprintf("CREATE UNIQUE INDEX %s ON %s(%s)", quoteIdent("_cq_av_"+v.Name), quoteIdent(v.Name), strings.Join(gq, ", "))); err != nil {
			return err
		}
	}
	text, _ := jsonText(v)
	if _, err := d.Exec(ctx, `INSERT INTO _cq_aggviews(name, def) VALUES (?, ?)`, v.Name, text); err != nil {
		return err
	}
	// Start from the current end of the log: the table is already up to date.
	pos, _, err := d.queryOne(ctx, `SELECT COALESCE(MAX(seq), 0) FROM _cq_log`)
	if err != nil {
		return err
	}
	return d.SetLogCursor(ctx, "av:"+v.Name, toInt64(pos))
}

// ApplyAggregateViews folds the changes logged since the last call into every
// aggregate view and returns how many log entries it processed.
func (d *DB) ApplyAggregateViews(ctx context.Context) (int, error) {
	if err := d.ensureSys(ctx, "aggviews", aggDDL); err != nil {
		return 0, err
	}
	rows, err := d.Query(ctx, `SELECT def FROM _cq_aggviews ORDER BY name`)
	if err != nil {
		return 0, err
	}
	var defs []string
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		if s, ok := r[0].(string); ok {
			defs = append(defs, s)
		}
	}
	total := 0
	for _, def := range defs {
		var v AggregateView
		if err := jsonUnmarshal(def, &v); err != nil {
			return total, err
		}
		n, err := d.applyAggView(ctx, v)
		if err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

func (d *DB) applyAggView(ctx context.Context, v AggregateView) (int, error) {
	cur := "av:" + v.Name
	pos, err := d.LogCursor(ctx, cur)
	if err != nil {
		return 0, err
	}
	processed := 0
	plan := newFoldPlan(v)
	for {
		entries, err := d.ReadLog(ctx, pos, 500, v.Source)
		if err != nil {
			return processed, err
		}
		if len(entries) == 0 {
			return processed, nil
		}
		tx, err := d.Begin(ctx, TxOptions{})
		if err != nil {
			return processed, err
		}
		for _, e := range entries {
			for _, side := range [2]struct {
				row   map[string]any
				delta int64
			}{{e.Before, -1}, {e.After, +1}} {
				if side.row == nil {
					continue
				}
				if strings.TrimSpace(v.Where) != "" {
					ok, err := evalRowPredicate(v.Where, side.row)
					if err != nil {
						tx.Rollback()
						return processed, err
					}
					if !ok {
						continue
					}
				}
				if err := plan.fold(ctx, tx, side.row, side.delta); err != nil {
					tx.Rollback()
					return processed, err
				}
			}
		}
		pos = entries[len(entries)-1].Cursor
		if _, err := tx.Exec(ctx, `INSERT INTO _cq_cursors(name, position) VALUES (?, ?) ON CONFLICT(name) DO UPDATE SET position = excluded.position`, cur, pos); err != nil {
			tx.Rollback()
			return processed, err
		}
		if err := tx.Commit(); err != nil {
			return processed, err
		}
		processed += len(entries)
	}
}

// foldPlan is the prebuilt SQL for folding one change-log side into an
// aggregate view. The common case is a single arithmetic UPDATE: the old
// form SELECTed the group row into maps and built a fresh UPDATE string
// per side (two statements plus map/string allocations per change).
// Semantics match the sequential fold exactly:
//   - _n moves by delta; a grouped row whose _n would reach <= 0 is
//     deleted (the UPDATE's guard refuses it, then DELETE removes it);
//   - a missing group row is inserted with the folded-from-empty values;
//   - count = _nn after its delta; sum is NULL while _nn <= 0, otherwise
//     COALESCE(sum,0) + delta*x when the source value is present, which
//     keeps integer sums exact and float sums in the same order.
type foldPlan struct {
	v         AggregateView
	updateSQL string
	deleteSQL string
	insertSQL string
	whereCols []string // quoted group columns
}

func newFoldPlan(v AggregateView) *foldPlan {
	p := &foldPlan{v: v}
	var sets []string
	sets = append(sets, `"_n" = "_n" + ?`)
	for _, a := range v.Aggregates {
		nn := quoteIdent("_nn_" + a.As)
		if strings.EqualFold(a.Func, "count") {
			sets = append(sets, quoteIdent(a.As)+" = "+nn+" + ?")
		} else {
			sets = append(sets, quoteIdent(a.As)+" = CASE WHEN "+nn+" + ? <= 0 THEN NULL WHEN ? THEN COALESCE("+quoteIdent(a.As)+", 0) + ? ELSE "+quoteIdent(a.As)+" END")
		}
		sets = append(sets, nn+" = "+nn+" + ?")
	}
	where := ""
	if len(v.GroupBy) > 0 {
		conds := make([]string, len(v.GroupBy))
		for i, g := range v.GroupBy {
			conds[i] = quoteIdent(g) + " IS ?"
		}
		where = " WHERE " + strings.Join(conds, " AND ") + ` AND "_n" + ? > 0`
		p.deleteSQL = "DELETE FROM " + quoteIdent(v.Name) + " WHERE " + strings.Join(conds, " AND ")
	}
	p.updateSQL = "UPDATE " + quoteIdent(v.Name) + " SET " + strings.Join(sets, ", ") + where
	var cols, ph []string
	for _, g := range v.GroupBy {
		cols = append(cols, quoteIdent(g))
		ph = append(ph, "?")
	}
	for _, a := range v.Aggregates {
		cols = append(cols, quoteIdent(a.As), quoteIdent("_nn_"+a.As))
		ph = append(ph, "?", "?")
	}
	cols = append(cols, `"_n"`)
	ph = append(ph, "?")
	p.insertSQL = "INSERT INTO " + quoteIdent(v.Name) + "(" + strings.Join(cols, ", ") + ") VALUES (" + strings.Join(ph, ", ") + ")"
	return p
}

func (p *foldPlan) fold(ctx context.Context, tx *Tx, row map[string]any, delta int64) error {
	v := p.v
	args := make([]any, 0, 2+4*len(v.Aggregates)+len(v.GroupBy)+1)
	args = append(args, delta) // _n
	for _, a := range v.Aggregates {
		col := a.Column
		present := col == "" || col == "*" || row[col] != nil
		var dp int64
		if present {
			dp = delta
		}
		if strings.EqualFold(a.Func, "count") {
			args = append(args, dp)
		} else {
			var dx any
			if present {
				dx = addNumbers(nil, row[col], delta)
			}
			args = append(args, dp, boolInt(present), dx)
		}
		args = append(args, dp) // _nn
	}
	for _, g := range v.GroupBy {
		args = append(args, row[g])
	}
	if len(v.GroupBy) > 0 {
		args = append(args, delta) // _n guard
	}
	res, err := tx.Exec(ctx, p.updateSQL, args...)
	if err != nil {
		return err
	}
	if res.RowsAffected > 0 {
		return nil
	}
	if len(v.GroupBy) > 0 {
		// Either the group row is missing (insert below) or its _n would
		// reach <= 0 (delete it, as the sequential fold did).
		wargs := make([]any, len(v.GroupBy))
		for i, g := range v.GroupBy {
			wargs[i] = row[g]
		}
		res, err := tx.Exec(ctx, p.deleteSQL, wargs...)
		if err != nil {
			return err
		}
		if res.RowsAffected > 0 {
			return nil
		}
	}
	// Insert the folded-from-empty row.
	iargs := make([]any, 0, len(v.GroupBy)+2*len(v.Aggregates)+1)
	for _, g := range v.GroupBy {
		iargs = append(iargs, row[g])
	}
	for _, a := range v.Aggregates {
		col := a.Column
		present := col == "" || col == "*" || row[col] != nil
		var nn int64
		if present {
			nn = delta
		}
		var val any
		if strings.EqualFold(a.Func, "count") {
			val = nn
		} else if nn > 0 && present {
			val = addNumbers(nil, row[col], delta)
		}
		iargs = append(iargs, val, nn)
	}
	iargs = append(iargs, delta)
	_, err = tx.Exec(ctx, p.insertSQL, iargs...)
	return err
}

func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// addNumbers returns cur + sign*x, keeping integers exact.
func addNumbers(cur, x any, sign int64) any {
	ci, cIsInt := cur.(int64)
	xi, xIsInt := x.(int64)
	if cur == nil {
		cIsInt, ci = true, 0
	}
	if cIsInt && xIsInt {
		return ci + sign*xi
	}
	return toFloat(cur) + float64(sign)*toFloat(x)
}

func toFloat(v any) float64 {
	switch x := v.(type) {
	case int64:
		return float64(x)
	case float64:
		return x
	case int:
		return float64(x)
	}
	return 0
}

// RunAggregateViews applies pending changes every poll interval (default 25ms)
// until ctx is cancelled.
func (d *DB) RunAggregateViews(ctx context.Context, poll time.Duration) error {
	if poll <= 0 {
		poll = 25 * time.Millisecond
	}
	for {
		if _, err := d.ApplyAggregateViews(ctx); err != nil && ctx.Err() == nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(poll):
		}
	}
}

func jsonUnmarshal(s string, v any) error { return json.Unmarshal([]byte(s), v) }
