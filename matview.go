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
	rows, err := d.queryMaps(ctx, `SELECT query, keycols FROM _cq_matviews WHERE name = ?`, name)
	if err != nil {
		return mvDef{}, err
	}
	if len(rows) == 0 {
		return mvDef{}, fmt.Errorf("no materialized view %q", name)
	}
	def := mvDef{name: name, query: fmt.Sprint(rows[0]["query"])}
	if rows[0]["keycols"] != nil {
		for _, c := range strings.Split(fmt.Sprint(rows[0]["keycols"]), ",") {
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
	defs, err := d.queryMaps(ctx, `SELECT def FROM _cq_aggviews ORDER BY name`)
	if err != nil {
		return 0, err
	}
	total := 0
	for _, r := range defs {
		var v AggregateView
		if err := jsonUnmarshal(fmt.Sprint(r["def"]), &v); err != nil {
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
			for _, side := range []struct {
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
				if err := foldAggRow(ctx, tx, v, side.row, side.delta); err != nil {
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

func foldAggRow(ctx context.Context, tx *Tx, v AggregateView, row map[string]any, delta int64) error {
	where := make([]string, len(v.GroupBy))
	wargs := make([]any, len(v.GroupBy))
	for i, g := range v.GroupBy {
		where[i] = quoteIdent(g) + " IS ?"
		wargs[i] = row[g]
	}
	q := "SELECT * FROM " + quoteIdent(v.Name)
	if len(where) > 0 {
		q += " WHERE " + strings.Join(where, " AND ")
	}
	rs, err := tx.Query(ctx, q, wargs...)
	if err != nil {
		return err
	}
	ms := rowsToMaps(rs)
	var existing map[string]any
	if len(ms) > 0 {
		existing = ms[0]
	}
	n := delta
	if existing != nil {
		n += toInt64(existing["_n"])
	}
	if existing != nil && n <= 0 && len(v.GroupBy) > 0 {
		_, err := tx.Exec(ctx, "DELETE FROM "+quoteIdent(v.Name)+" WHERE "+strings.Join(where, " AND "), wargs...)
		return err
	}
	next := map[string]any{"_n": n}
	for _, g := range v.GroupBy {
		next[g] = row[g]
	}
	for _, a := range v.Aggregates {
		var val any
		var nn int64
		if existing != nil {
			val, nn = existing[a.As], toInt64(existing["_nn_"+a.As])
		}
		col := a.Column
		present := col == "" || col == "*" || row[col] != nil
		if present {
			nn += delta
		}
		switch strings.ToLower(a.Func) {
		case "count":
			val = nn
		case "sum":
			if nn <= 0 {
				val = nil
			} else if present {
				val = addNumbers(val, row[col], delta)
			}
		}
		next[a.As], next["_nn_"+a.As] = val, nn
	}
	if existing == nil {
		return mvInsert(ctx, tx, v.Name, next)
	}
	if len(v.GroupBy) == 0 { // the single total row
		var sets []string
		var args []any
		for _, c := range sortedCols(next) {
			sets = append(sets, quoteIdent(c)+" = ?")
			args = append(args, next[c])
		}
		_, err := tx.Exec(ctx, fmt.Sprintf("UPDATE %s SET %s", quoteIdent(v.Name), strings.Join(sets, ", ")), args...)
		return err
	}
	return mvUpdate(ctx, tx, v.Name, v.GroupBy, next)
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
