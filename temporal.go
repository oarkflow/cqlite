package cqlite

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Temporal tables.
//
// EnableHistory keeps every version of every row of a table in
// _cq_hist_<table>, maintained by triggers inside the writing transaction, so
// the history is exactly as durable and consistent as the data. Each version
// has a validity interval [valid_from, valid_to) in microseconds since the
// epoch (valid_to is NULL for the current version).
//
//	db.EnableHistory(ctx, "products")
//	rows, _ := db.QueryAsOf(ctx, ts, "SELECT * FROM products WHERE id = ?", id)
//
// HistoryOptions configures EnableHistory.
type HistoryOptions struct {
	// Retention, when positive, is applied by PurgeHistory: closed versions
	// older than this are deleted.
	Retention time.Duration
}

func histName(table string) string { return "_cq_hist_" + strings.ToLower(table) }

// EnableHistory starts recording row versions of table (idempotent; call it
// again after adding columns to refresh the triggers).
func (d *DB) EnableHistory(ctx context.Context, table string, opts ...HistoryOptions) error {
	t, err := d.userTable(table)
	if err != nil {
		return err
	}
	pk := pkColumns(t)
	hist := quoteIdent(histName(t.Name))
	var colDefs, cols, newVals []string
	for _, c := range t.Columns {
		typ := c.DeclType
		if typ == "" {
			typ = string(c.Type)
		}
		colDefs = append(colDefs, quoteIdent(c.Name)+" "+typ)
		cols = append(cols, quoteIdent(c.Name))
		newVals = append(newVals, "NEW."+quoteIdent(c.Name))
	}
	exists := d.tableExists(histName(t.Name))
	if !exists {
		ddl := fmt.Sprintf(`CREATE TABLE %s (_h_id INTEGER PRIMARY KEY AUTOINCREMENT, _valid_from INTEGER NOT NULL, _valid_to INTEGER, _op TEXT, %s)`, hist, strings.Join(colDefs, ", "))
		if err := d.execAll(ctx, ddl); err != nil {
			return err
		}
		// Closing and looking up a row's versions goes by key; with the index the
		// engine finds them directly instead of scanning the whole history.
		if len(pk) > 0 {
			if _, err := d.Exec(ctx, fmt.Sprintf(`CREATE INDEX %s ON %s(%s)`, quoteIdent("_cq_hist_k_"+t.Name), hist, quoteIdent(pk[0]))); err != nil {
				return err
			}
		}
	} else {
		// New columns since the last call: add them.
		ht, _ := d.userTable(histName(t.Name))
		have := map[string]bool{}
		for _, c := range ht.Columns {
			have[strings.ToLower(c.Name)] = true
		}
		for i, c := range t.Columns {
			if !have[strings.ToLower(c.Name)] {
				if _, err := d.Exec(ctx, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s`, hist, colDefs[i])); err != nil {
					return err
				}
			}
		}
	}
	// With a primary key a version is found by key. Without one, rows are
	// identified by their whole content (a multiset): closing a version closes
	// exactly one open copy of the old row.
	var closeOld string
	if len(pk) > 0 {
		matchOld := make([]string, len(pk))
		for i, c := range pk {
			matchOld[i] = quoteIdent(c) + " = OLD." + quoteIdent(c)
		}
		closeOld = fmt.Sprintf(`UPDATE %s SET _valid_to = cq_now_us() WHERE _valid_to IS NULL AND %s`, hist, strings.Join(matchOld, " AND "))
	} else {
		match := make([]string, len(t.Columns))
		for i, c := range t.Columns {
			match[i] = quoteIdent(c.Name) + " IS OLD." + quoteIdent(c.Name)
		}
		closeOld = fmt.Sprintf(`UPDATE %s SET _valid_to = cq_now_us() WHERE _h_id = (SELECT min(_h_id) FROM %s WHERE _valid_to IS NULL AND %s)`, hist, hist, strings.Join(match, " AND "))
	}
	insertNew := func(op string) string {
		return fmt.Sprintf(`INSERT INTO %s(_valid_from, _valid_to, _op, %s) VALUES (cq_now_us(), NULL, '%s', %s)`, hist, strings.Join(cols, ", "), op, strings.Join(newVals, ", "))
	}
	trig := func(suffix, event, body string) []string {
		n := quoteIdent("_cq_hist_" + t.Name + "_" + suffix)
		return []string{"DROP TRIGGER IF EXISTS " + n, fmt.Sprintf("CREATE TRIGGER %s AFTER %s ON %s BEGIN %s; END", n, event, quoteIdent(t.Name), body)}
	}
	var stmts []string
	// A replacing insert (INSERT OR REPLACE) must close the version it replaces.
	if len(pk) > 0 {
		stmts = append(stmts, trig("i", "INSERT", closeOld2(hist, pk)+"; "+insertNew("insert"))...)
	} else {
		stmts = append(stmts, trig("i", "INSERT", insertNew("insert"))...)
	}
	stmts = append(stmts, trig("u", "UPDATE", closeOld+"; "+insertNew("update"))...)
	stmts = append(stmts, trig("d", "DELETE", closeOld)...)
	if err := d.execAll(ctx, stmts...); err != nil {
		return err
	}
	if !exists {
		// Seed the history with the rows that exist now.
		_, err = d.Exec(ctx, fmt.Sprintf(`INSERT INTO %s(_valid_from, _valid_to, _op, %s) SELECT cq_now_us(), NULL, 'insert', %s FROM %s`,
			hist, strings.Join(cols, ", "), strings.Join(cols, ", "), quoteIdent(t.Name)))
		return err
	}
	return nil
}

// DisableHistory stops recording (the recorded history is kept).
func (d *DB) DisableHistory(ctx context.Context, table string) error {
	for _, s := range []string{"i", "u", "d"} {
		if _, err := d.Exec(ctx, "DROP TRIGGER IF EXISTS "+quoteIdent("_cq_hist_"+table+"_"+s)); err != nil {
			return err
		}
	}
	return nil
}

// historyTableFor returns the history table for a (lower-case) table
// name, by direct catalog lookup instead of building a map of every
// history table per QueryAsOf call.
func (d *DB) historyTableFor(name string) (string, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	t, ok := d.state.Catalog.Tables["_cq_hist_"+name]
	if !ok {
		return "", false
	}
	return t.Name, true
}

// QueryAsOf runs a SELECT with every history-enabled table it mentions showing
// its state at ts.
func (d *DB) QueryAsOf(ctx context.Context, ts time.Time, sql string, args ...any) (*Rows, error) {
	if k := statementKind(sql); k != "read" {
		return nil, errors.New("QueryAsOf only runs SELECT statements")
	}
	toks := scanSQL(sql)
	// Fast path: one history table mentioned once as the FROM table of a
	// plain SELECT. Point the query at the history table directly and put
	// the validity interval in its WHERE clause, so a key lookup uses the
	// history index instead of materialising a shadow CTE of every version
	// live at ts. Anything else keeps the CTE rewrite below.
	if text, ok := d.inlineAsOf(sql, toks, ts); ok {
		return d.Query(ctx, text, args...)
	}
	var ctes []string
	seen := map[string]bool{}
	for _, tk := range toks {
		if histName, ok := d.historyTableFor(tk.name); ok && !seen[tk.name] {
			seen[tk.name] = true
			t, err := d.userTable(tk.name)
			if err != nil {
				continue // history of a dropped table
			}
			cols := make([]string, len(t.Columns))
			for i, c := range t.Columns {
				cols[i] = quoteIdent(c.Name)
			}
			us := ts.UnixMicro()
			ctes = append(ctes, fmt.Sprintf(`%s AS (SELECT %s FROM %s WHERE _valid_from <= %d AND (_valid_to IS NULL OR _valid_to > %d))`,
				quoteIdent(t.Name), strings.Join(cols, ", "), quoteIdent(histName), us, us))
		}
	}
	return d.Query(ctx, addCTEs(sql, toks, ctes), args...)
}

// inlineAsOf is the QueryAsOf fast path described above. It refuses shapes
// where reading the history table directly could differ from the CTE:
// joins, subqueries, set operations, a * projection (the history table has
// bookkeeping columns), references to those bookkeeping columns or to
// rowid, and columns the history table kept after the table dropped them.
func (d *DB) inlineAsOf(sql string, toks []secTok, ts time.Time) (string, bool) {
	if len(toks) == 0 || toks[0].up != "SELECT" {
		return "", false
	}
	fromIdx, tblIdx, mentions := -1, -1, 0
	var tbl string
	for i, t := range toks {
		switch t.up {
		case "JOIN", "UNION", "INTERSECT", "EXCEPT":
			return "", false
		case "SELECT":
			if i != 0 {
				return "", false
			}
		case "FROM":
			if fromIdx >= 0 {
				return "", false
			}
			fromIdx = i
		}
		if _, ok := d.historyTableFor(t.name); ok {
			mentions++
			tbl, tblIdx = t.name, i
		}
		switch t.name {
		case "_valid_from", "_valid_to", "_h_id", "_op", "rowid", "oid", "_rowid_":
			return "", false
		}
	}
	if mentions != 1 || fromIdx < 0 || tblIdx != fromIdx+1 {
		return "", false
	}
	// No * projection item.
	for i := 1; i < fromIdx; i++ {
		if toks[i].depth == 0 && sql[toks[i].pos:toks[i].end] == "*" &&
			(i == 1 || sql[toks[i-1].pos:toks[i-1].end] == "," || sql[toks[i-1].pos:toks[i-1].end] == ".") {
			return "", false
		}
	}
	// Columns present in the history table but no longer in the table must
	// stay invisible, as they are through the CTE.
	histName, _ := d.historyTableFor(tbl)
	_, liveCols, ok := d.tableColumnNames(tbl)
	if !ok {
		return "", false
	}
	_, histCols, ok := d.tableColumnNames(histName)
	if !ok {
		return "", false
	}
	// Column lists are short: linear scans instead of two maps per query.
	for _, hc := range histCols {
		live := false
		for _, lc := range liveCols {
			if strings.EqualFold(hc, lc) {
				live = true
				break
			}
		}
		if live {
			continue
		}
		for _, tk := range toks {
			if strings.EqualFold(tk.name, hc) {
				return "", false
			}
		}
	}
	// Optional alias, then a clause keyword or the end.
	j := tblIdx + 1
	if j < len(toks) && toks[j].up == "AS" {
		j += 2
	} else if j < len(toks) && !clauseKeywords[toks[j].up] {
		if !isIdentStart(sql[toks[j].pos]) {
			return "", false
		}
		j++
	}
	if j > len(toks) || (j < len(toks) && !clauseKeywords[toks[j].up]) {
		return "", false
	}
	clauseEnd := len(sql)
	whereIdx := -1
	for i := j; i < len(toks); i++ {
		tk := toks[i]
		if tk.depth != 0 {
			continue
		}
		if tk.up == "WHERE" && whereIdx < 0 {
			whereIdx = i
			continue
		}
		if clauseKeywords[tk.up] && tk.up != "WHERE" {
			clauseEnd = tk.pos
			break
		}
		if sql[tk.pos:tk.end] == "," && whereIdx < 0 {
			return "", false
		}
	}
	us := ts.UnixMicro()
	pred := fmt.Sprintf("_valid_from <= %d AND (_valid_to IS NULL OR _valid_to > %d)", us, us)
	edits := []sqlEdit{{toks[tblIdx].pos, toks[tblIdx].end, quoteIdent(histName)}}
	if whereIdx >= 0 {
		edits = append(edits,
			sqlEdit{toks[whereIdx].end, toks[whereIdx].end, " (" + pred + ") AND ("},
			sqlEdit{clauseEnd, clauseEnd, ") "})
	} else {
		edits = append(edits, sqlEdit{clauseEnd, clauseEnd, " WHERE (" + pred + ") "})
	}
	return applyEdits(sql, edits), true
}

// RowVersion is one recorded state of a row.
type RowVersion struct {
	Op        string // insert or update
	ValidFrom time.Time
	ValidTo   time.Time // zero while this is the current version
	Row       map[string]any
}

// History lists the versions of the row with the given primary key (or, for a
// table without one, the row with these column values in table order), oldest first.
func (d *DB) History(ctx context.Context, table string, key ...any) ([]RowVersion, error) {
	t, err := d.userTable(table)
	if err != nil {
		return nil, err
	}
	pk := pkColumns(t)
	if len(pk) == 0 { // identify the row by all its columns
		for _, c := range t.Columns {
			pk = append(pk, c.Name)
		}
	}
	if len(key) != len(pk) {
		return nil, fmt.Errorf("%s needs %d key values", table, len(pk))
	}
	var q strings.Builder
	q.WriteString("SELECT _op, _valid_from, _valid_to")
	for _, c := range t.Columns {
		q.WriteString(", ")
		q.WriteString(quoteIdent(c.Name))
	}
	q.WriteString(" FROM ")
	q.WriteString(quoteIdent(histName(t.Name)))
	q.WriteString(" WHERE ")
	for i, c := range pk {
		if i > 0 {
			q.WriteString(" AND ")
		}
		q.WriteString(quoteIdent(c))
		// "= ?" lets the history key index answer; "IS ?" is only needed to
		// match a NULL key value.
		if key[i] == nil {
			q.WriteString(" IS ?")
		} else {
			q.WriteString(" = ?")
		}
	}
	q.WriteString(" ORDER BY _h_id")
	rows, err := d.Query(ctx, q.String(), key...)
	if err != nil {
		return nil, err
	}
	var out []RowVersion
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		v := RowVersion{Op: strVal(r[0]), ValidFrom: time.UnixMicro(toInt64(r[1])), Row: make(map[string]any, len(t.Columns))}
		if r[2] != nil {
			v.ValidTo = time.UnixMicro(toInt64(r[2]))
		}
		for i, c := range t.Columns {
			v.Row[c.Name] = r[3+i]
		}
		out = append(out, v)
	}
	return out, nil
}

// RestoreAsOf makes the current row with the given key look like it did at ts
// (re-creating it if it was deleted since). The change is a normal write, so
// the intervening history is preserved. It fails if the row did not exist at ts.
func (d *DB) RestoreAsOf(ctx context.Context, table string, ts time.Time, key ...any) error {
	vs, err := d.History(ctx, table, key...)
	if err != nil {
		return err
	}
	var at *RowVersion
	for i := range vs {
		v := &vs[i]
		if !v.ValidFrom.After(ts) && (v.ValidTo.IsZero() || v.ValidTo.After(ts)) {
			at = v
		}
	}
	if at == nil {
		return fmt.Errorf("%s row %v did not exist at %s", table, key, ts.Format(time.RFC3339Nano))
	}
	t, _ := d.userTable(table)
	pk := pkColumns(t)
	if len(pk) == 0 {
		return fmt.Errorf("%w: RestoreAsOf needs a primary key to know which row to restore", errNoPK)
	}
	isPK := map[string]bool{}
	for _, c := range pk {
		isPK[strings.ToLower(c)] = true
	}
	var cols, ph, sets []string
	var args []any
	for _, c := range t.Columns {
		cols = append(cols, quoteIdent(c.Name))
		ph = append(ph, "?")
		args = append(args, at.Row[c.Name])
		if !isPK[strings.ToLower(c.Name)] {
			sets = append(sets, quoteIdent(c.Name)+" = excluded."+quoteIdent(c.Name))
		}
	}
	pkq := make([]string, len(pk))
	for i, c := range pk {
		pkq[i] = quoteIdent(c)
	}
	q := fmt.Sprintf(`INSERT INTO %s(%s) VALUES (%s) ON CONFLICT(%s) DO `, quoteIdent(t.Name), strings.Join(cols, ", "), strings.Join(ph, ", "), strings.Join(pkq, ", "))
	if len(sets) == 0 {
		q += "NOTHING"
	} else {
		q += "UPDATE SET " + strings.Join(sets, ", ")
	}
	_, err = d.Exec(ctx, q, args...)
	return err
}

// PurgeHistory deletes closed versions that ended more than olderThan ago.
func (d *DB) PurgeHistory(ctx context.Context, table string, olderThan time.Duration) (int64, error) {
	res, err := d.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE _valid_to IS NOT NULL AND _valid_to < ?`, quoteIdent(histName(table))), nowMicros()-olderThan.Microseconds())
	return res.RowsAffected, err
}

// closeOld2 closes the open version matching NEW's primary key (used by the
// insert trigger so a replacing insert does not leave two open versions).
func closeOld2(hist string, pk []string) string {
	m := make([]string, len(pk))
	for i, c := range pk {
		m[i] = quoteIdent(c) + " = NEW." + quoteIdent(c)
	}
	return fmt.Sprintf(`UPDATE %s SET _valid_to = cq_now_us() WHERE _valid_to IS NULL AND %s`, hist, strings.Join(m, " AND "))
}
