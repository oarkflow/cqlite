package cqlite

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/oarkflow/cqlite/columnar"
	catalog "github.com/oarkflow/cqlite/internal/catalog"
	isql "github.com/oarkflow/cqlite/internal/sql"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
)

// The columnar virtual table: a column store as a SQL table.
//
//	CREATE VIRTUAL TABLE readings USING columnar(ts INTEGER, device INTEGER,
//	                                             region TEXT, temp REAL, rowgroup=16384);
//
// Rows are appended with ordinary INSERT (VALUES, parameters, :rows payloads,
// INSERT ... SELECT). They wait in a row-oriented tail table until a row group's
// worth has arrived, then are sealed into one BLOB row of a groups table holding
// the encoded columns and their zone maps. Both are ordinary tables, so the WAL,
// transactions, checkpoints, replication and backups cover them. SELECTs over
// a single columnar table run in the column engine (filters, count/sum/avg/min/
// max, GROUP BY, ORDER BY, LIMIT) whenever the statement fits its subset, and
// any other statement (joins, subqueries, expressions, functions) reads the table
// through the generic executor, so every query works. There is no UPDATE or DELETE.
type columnarModule struct{}

func init() { registerVTabModule(columnarModule{}) }

func (columnarModule) Name() string { return "columnar" }

var colTypes = map[string]columnar.Type{
	"INTEGER": columnar.Int, "INT": columnar.Int, "BIGINT": columnar.Int, "SMALLINT": columnar.Int,
	"REAL": columnar.Float, "FLOAT": columnar.Float, "DOUBLE": columnar.Float,
	"TEXT": columnar.Text, "VARCHAR": columnar.Text, "STRING": columnar.Text,
	"BOOLEAN": columnar.Bool, "BOOL": columnar.Bool,
}

func (columnarModule) Declare(s *persistedState, vt *VirtualTable, args string) error {
	var names, types []string
	rowgroup := 16384
	for _, part := range splitFTS5Args(args) {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if k, v, ok := strings.Cut(part, "="); ok && !strings.ContainsAny(strings.TrimSpace(k), " \t") {
			if !strings.EqualFold(strings.TrimSpace(k), "rowgroup") {
				return fmt.Errorf("columnar: unknown option %q", k)
			}
			n, err := strconv.Atoi(strings.TrimSpace(v))
			if err != nil || n < 16 {
				return errors.New("columnar: rowgroup must be a number of at least 16")
			}
			rowgroup = n
			continue
		}
		f := strings.Fields(part)
		if len(f) != 2 {
			return fmt.Errorf("columnar: a column is `name TYPE`, got %q", part)
		}
		t, ok := colTypes[strings.ToUpper(f[1])]
		if !ok {
			return fmt.Errorf("columnar: unsupported column type %s (use INTEGER, REAL, TEXT or BOOLEAN)", f[1])
		}
		names = append(names, strings.Trim(f[0], "\"'`[]"))
		types = append(types, t.String())
	}
	if len(names) == 0 {
		return errors.New("columnar: no columns")
	}
	vt.Columns = names
	vt.ModuleKV["types"] = strings.Join(types, ",")
	vt.ModuleKV["rowgroup"] = strconv.Itoa(rowgroup)
	groups, tail := vt.Name+"_groups", vt.Name+"_tail"
	vt.Shadows = []string{groups, tail}
	if err := execShadowSQL(s, fmt.Sprintf("CREATE TABLE %s (gid INTEGER PRIMARY KEY, first_id INTEGER NOT NULL, n_rows INTEGER NOT NULL, data BLOB NOT NULL)", groups)); err != nil {
		return err
	}
	defs := []string{"id INTEGER PRIMARY KEY"}
	for i, t := range types {
		sqlType := t
		if t == "BOOLEAN" {
			sqlType = "INTEGER"
		}
		defs = append(defs, fmt.Sprintf("c%d %s", i, sqlType))
	}
	return execShadowSQL(s, fmt.Sprintf("CREATE TABLE %s (%s)", tail, strings.Join(defs, ", ")))
}

func (columnarModule) Open(s *persistedState, vt *VirtualTable) (vtabInstance, error) {
	ci := &columnarInstance{s: s, vt: vt}
	typeNames := strings.Split(vt.ModuleKV["types"], ",")
	if len(typeNames) != len(vt.Columns) {
		return nil, errors.New("columnar: damaged table definition")
	}
	for i, name := range vt.Columns {
		ci.cols = append(ci.cols, columnar.Column{Name: name, Type: colTypes[typeNames[i]]})
		ci.keys = append(ci.keys, "c"+strconv.Itoa(i))
	}
	ci.rowgroup, _ = strconv.Atoi(vt.ModuleKV["rowgroup"])
	if ci.rowgroup < 16 {
		ci.rowgroup = 16384
	}
	ci.gtbl = s.Catalog.Tables[catalog.Normalize(vt.Name+"_groups")]
	ci.gdata = s.Tables[catalog.Normalize(vt.Name+"_groups")]
	ci.ttbl = s.Catalog.Tables[catalog.Normalize(vt.Name+"_tail")]
	ci.tdata = s.Tables[catalog.Normalize(vt.Name+"_tail")]
	if ci.gtbl == nil || ci.gdata == nil || ci.ttbl == nil || ci.tdata == nil {
		return nil, errors.New("columnar: missing shadow tables")
	}
	// Positional indexes let reads skip ensureValues, which would build a
	// map per row (and write through a possibly shared row version).
	for _, k := range ci.keys {
		_, idx, ok := ci.ttbl.Column(k)
		if !ok {
			idx = -1
		}
		ci.keyIdx = append(ci.keyIdx, idx)
	}
	for i, k := range []string{"gid", "first_id", "n_rows", "data"} {
		_, idx, ok := ci.gtbl.Column(k)
		if !ok {
			idx = -1
		}
		ci.grpIdx[i] = idx
	}
	return ci, nil
}

type columnarInstance struct {
	s            *persistedState
	vt           *VirtualTable
	cols         []columnar.Column
	keys         []string // shadow tail column names c0, c1, ... precomputed
	keyIdx       []int    // positional index of each tail column, or -1
	grpIdx       [4]int   // positional indexes of gid, first_id, n_rows, data
	rowgroup     int
	gtbl, ttbl   *catalog.Table
	gdata, tdata *tableData

	groupRows map[int64][][]any // decoded rows of sealed groups, for the generic path
	tailRows  map[int64][]any

	sealedKnown bool
	sealed      int64 // cached sealedThrough; invalidated by seal
}

type groupInfo struct {
	gid, first, n int64
	data          []byte
}

// liveVRows returns pointers to the live rows in storage order, without
// copying each rowVersion. Callers must not write through them.
func liveVRows(d *tableData) []*rowVersion { return liveVRowsHint(d, 16) }

// liveVRowsHint is liveVRows with an expected live count for presizing.
// The store also holds deleted rows (a sealed tail leaves every row
// behind), so its length is not the live count and must not size the slice.
func liveVRowsHint(d *tableData, hint int) []*rowVersion {
	out := make([]*rowVersion, 0, max(min(hint, 1<<20), 0))
	for i := 0; i < d.Rows.Len(); i++ {
		if r := d.Rows.Ref(i); r.Deleted == 0 {
			out = append(out, r)
		}
	}
	for i := range d.Pending {
		if d.Pending[i].Deleted == 0 {
			out = append(out, &d.Pending[i])
		}
	}
	return out
}

// cell reads one shadow-table cell without mutating the row: positional
// values first, then the value map.
func cell(r *rowVersion, idx int, key string) any {
	if idx >= 0 && idx < len(r.Pos) {
		return r.Pos[idx]
	}
	return r.Values[key]
}

func (c *columnarInstance) groups() []groupInfo {
	out := make([]groupInfo, 0, 64)
	for _, r := range liveVRows(c.gdata) {
		g := groupInfo{}
		g.gid, _ = asInt(cell(r, c.grpIdx[0], "gid"))
		g.first, _ = asInt(cell(r, c.grpIdx[1], "first_id"))
		g.n, _ = asInt(cell(r, c.grpIdx[2], "n_rows"))
		g.data, _ = cell(r, c.grpIdx[3], "data").([]byte)
		out = append(out, g)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].first < out[j].first })
	return out
}

func (c *columnarInstance) sealedThrough() int64 {
	if c.sealedKnown {
		return c.sealed
	}
	var m int64
	for _, g := range c.groups() {
		if e := g.first + g.n - 1; e > m {
			m = e
		}
	}
	c.sealed, c.sealedKnown = m, true
	return m
}

// sqlValue converts a stored value to what SQL sees (booleans are 0 and 1).
func sqlValue(v any) any {
	if b, ok := v.(bool); ok {
		if b {
			return int64(1)
		}
		return int64(0)
	}
	return v
}

// coerceCell applies the column's affinity the way an INSERT into a normal table would.
func coerceCell(typ columnar.Type, v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	if str, ok := v.(string); ok && typ != columnar.Text {
		if n, ok := wellFormedNumber(str); ok {
			v = n
		}
	}
	switch x := v.(type) {
	case int:
		v = int64(x)
	case float64:
		if typ == columnar.Int && x == float64(int64(x)) {
			v = int64(x)
		}
	case int64:
		if typ == columnar.Text {
			v = strconv.FormatInt(x, 10)
		}
	}
	if f, ok := v.(float64); ok && typ == columnar.Text {
		v = strconv.FormatFloat(f, 'g', -1, 64)
	}
	return columnar.Coerce(typ, v)
}

// tailValues fills out (len == len(cols), reused by the caller) with r's
// column values in columnar form.
func (c *columnarInstance) tailValues(r *rowVersion, out []any) []any {
	for i, col := range c.cols {
		v := cell(r, c.keyIdx[i], c.keys[i])
		if col.Type == columnar.Bool && v != nil {
			n, _ := asInt(v)
			out[i] = n != 0
		} else {
			out[i] = v
		}
	}
	return out
}

func (c *columnarInstance) Insert(_ int64, values []any) (int64, error) {
	row := make(map[string]any, len(c.cols)+1)
	for i, col := range c.cols {
		var v any
		if i < len(values) {
			v = values[i]
		}
		cv, err := coerceCell(col.Type, v)
		if err != nil {
			return 0, fmt.Errorf("column %s: %w", col.Name, err)
		}
		if b, ok := cv.(bool); ok {
			cv = sqlValue(b)
		}
		row[c.keys[i]] = cv
	}
	id := c.ttbl.NextRowID
	if id < 1 {
		id = 1
	}
	row["id"] = id
	c.tdata.stageRow(c.ttbl, newRowVersion(c.ttbl, id, row, c.s.NextTx))
	c.ttbl.NextRowID = id + 1
	c.tailRows = nil
	if int(id-c.sealedThrough()) >= c.rowgroup {
		if err := c.seal(); err != nil {
			return 0, err
		}
	}
	return id, nil
}

// seal moves the tail into a new encoded group.
func (c *columnarInstance) seal() error {
	live := liveVRowsHint(c.tdata, c.rowgroup)
	if len(live) == 0 {
		return nil
	}
	sort.Slice(live, func(i, j int) bool { return live[i].RowID < live[j].RowID })
	gb := columnar.NewGroupBuilder(c.cols)
	gb.Grow(len(live))
	row := make([]any, len(c.cols))
	for _, r := range live {
		if err := gb.Add(c.tailValues(r, row)); err != nil {
			return err
		}
	}
	blob, err := gb.Encode()
	if err != nil {
		return err
	}
	gid := c.gtbl.NextRowID
	if gid < 1 {
		gid = 1
	}
	c.gtbl.NextRowID = gid + 1
	c.gdata.stageRow(c.gtbl, newRowVersion(c.gtbl, gid, map[string]any{
		"gid": gid, "first_id": live[0].RowID, "n_rows": int64(len(live)), "data": blob,
	}, c.s.NextTx))
	for i := range c.tdata.Rows.Len() {
		if c.tdata.Rows.Ref(i).Deleted == 0 {
			c.tdata.copyRow(i)
			c.tdata.Rows.Mut(i).Deleted = c.s.NextTx
		}
	}
	for i := range c.tdata.Pending {
		if c.tdata.Pending[i].Deleted == 0 {
			c.tdata.Pending[i].Deleted = c.s.NextTx
		}
	}
	c.tailRows, c.groupRows = nil, nil
	c.sealedKnown = false
	return nil
}

func (c *columnarInstance) Update(int64, []any) error {
	return errors.New("columnar tables are append-only: UPDATE is not supported")
}

func (c *columnarInstance) Delete(int64) error {
	return errors.New("columnar tables are append-only: DELETE is not supported")
}

func (c *columnarInstance) Query(string, []int) ([]int64, []float64, error) {
	return nil, nil, errors.New("columnar tables have no MATCH")
}

func (c *columnarInstance) ColumnNames() []string { return c.vt.Columns }
func (c *columnarInstance) Tokenizer() Tokenizer  { return nil }

func (c *columnarInstance) RowIDs() []int64 {
	n := c.ttbl.NextRowID - 1
	if n < 0 {
		n = 0
	}
	ids := make([]int64, n)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	return ids
}

func (c *columnarInstance) decoded(g groupInfo) (*columnar.Group, error) {
	return columnar.DecodeGroup(g.data)
}

func (c *columnarInstance) Row(rowid int64) ([]any, bool) {
	if c.groupRows == nil {
		c.groupRows = map[int64][][]any{}
	}
	for _, g := range c.groups() {
		if rowid >= g.first && rowid < g.first+g.n {
			rows, ok := c.groupRows[g.gid]
			if !ok {
				dg, err := c.decoded(g)
				if err != nil {
					return nil, false
				}
				rows = dg.Values()
				c.groupRows[g.gid] = rows
			}
			out := append([]any(nil), rows[rowid-g.first]...)
			for i := range out {
				out[i] = sqlValue(out[i])
			}
			return out, true
		}
	}
	if c.tailRows == nil {
		live := liveVRows(c.tdata)
		c.tailRows = make(map[int64][]any, len(live))
		// One flat arena for every tail row instead of a slice per row.
		flat := make([]any, len(live)*len(c.cols))
		for j, r := range live {
			vals := flat[j*len(c.cols) : (j+1)*len(c.cols) : (j+1)*len(c.cols)]
			c.tailValues(r, vals)
			for i := range vals {
				vals[i] = sqlValue(vals[i])
			}
			c.tailRows[r.RowID] = vals
		}
	}
	v, ok := c.tailRows[rowid]
	return v, ok
}

// table assembles the engine's view: decoded groups plus the tail, the tail
// sealed straight from typed buffers (one reused row slice, no [][]any).
func (c *columnarInstance) table() (*columnar.Table, error) {
	gs := c.groups()
	groups := make([]*columnar.Group, 0, len(gs)+1)
	for _, g := range gs {
		dg, err := c.decoded(g)
		if err != nil {
			return nil, err
		}
		groups = append(groups, dg)
	}
	var sealed int64
	for _, g := range gs {
		if e := g.first + g.n - 1; e > sealed {
			sealed = e
		}
	}
	live := liveVRowsHint(c.tdata, int(c.ttbl.NextRowID-1-sealed))
	if len(live) > 0 {
		sort.Slice(live, func(i, j int) bool { return live[i].RowID < live[j].RowID })
		gb := columnar.NewGroupBuilder(c.cols)
		gb.Grow(len(live))
		row := make([]any, len(c.cols))
		for _, r := range live {
			if err := gb.Add(c.tailValues(r, row)); err != nil {
				return nil, err
			}
		}
		groups = append(groups, gb.Group())
	}
	return columnar.NewFromGroups(c.cols, groups, nil), nil
}

// columnarPushdowns counts SELECTs answered by the column engine (tests check it).
var columnarPushdowns atomic.Int64

// columnarSelect runs a SELECT in the column engine. handled is false when the
// statement is outside what it supports; the caller then uses the generic path.
func columnarSelect(s *persistedState, st *ast.SelectStmt, vt *VirtualTable, simple *ast.SimpleTable, args []any) (*Rows, bool, error) {
	inst, err := openVTab(s, vt)
	if err != nil {
		return nil, false, nil
	}
	ci, ok := inst.(*columnarInstance)
	if !ok {
		return nil, false, nil
	}
	t, err := ci.table()
	if err != nil {
		return nil, false, err
	}
	ev := func(e ast.Expr) (any, bool) {
		switch e.(type) {
		case *ast.Literal, *ast.Param, *ast.UnaryExpr:
			v, err := evalExpr(e, nil, &binder{args: args})
			if err != nil {
				return nil, false
			}
			switch x := v.(type) {
			case int:
				return int64(x), true
			}
			return v, true
		}
		return nil, false
	}
	res, err := t.QueryStmt(st, ev)
	if err != nil {
		return nil, false, nil
	}
	table := vtabTableSchema(vt, qname(simple.Name))
	names, _, err := selectList([]*catalog.Table{table}, st.Columns)
	if err != nil || len(names) != len(res.Columns) {
		names = res.Columns
	}
	for _, row := range res.Rows {
		for i := range row {
			row[i] = sqlValue(row[i])
		}
	}
	columnarPushdowns.Add(1)
	return isql.NewRows(names, res.Rows), true, nil
}
