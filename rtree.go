package cqlite

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	catalog "github.com/oarkflow/cqlite/internal/catalog"
)

func init() {
	registerVTabModule(rtreeModule{})
	registerVTabModule(rtreeModule{name: "rtree_i32"})
	registerVTabModule(rtreeModule{name: "rtree_geopoly"})
}

// rtreeModule implements SQLite's rtree virtual table: id plus min/max
// coordinate pairs, with optional auxiliary columns (name +type). Rows live
// in a shadow table; range predicates are evaluated by the generic executor
// over the materialized rows (correct, not index-accelerated).
type rtreeModule struct{ name string }

func (m rtreeModule) Name() string {
	if m.name == "" {
		return "rtree"
	}
	return m.name
}

func (m rtreeModule) Declare(s *persistedState, vt *VirtualTable, args string) error {
	var cols []string
	for _, part := range splitFTS5Args(args) {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		fields := strings.Fields(part)
		name := strings.Trim(fields[0], `"'[]`+"`")
		cols = append(cols, name)
	}
	if len(cols) < 3 || (len(cols)-1)%2 != 0 {
		// id + coordinate pairs; auxiliary columns may break parity, so
		// only require at least id + one pair.
		if len(cols) < 3 {
			return errors.New("rtree table requires id and at least one coordinate pair")
		}
	}
	vt.Columns = cols
	dataTbl := vt.Name + "_data"
	vt.Shadows = []string{dataTbl}
	var defs []string
	for i := range cols {
		if i == 0 {
			defs = append(defs, "c0 INTEGER PRIMARY KEY")
		} else {
			defs = append(defs, fmt.Sprintf("c%d REAL", i))
		}
	}
	return execShadowSQL(s, fmt.Sprintf("CREATE TABLE %s (%s)", dataTbl, strings.Join(defs, ", ")))
}

func (m rtreeModule) Open(s *persistedState, vt *VirtualTable) (vtabInstance, error) {
	return &rtreeInstance{s: s, vt: vt}, nil
}

type rtreeInstance struct {
	s  *persistedState
	vt *VirtualTable
}

func (r *rtreeInstance) dataTable() string { return r.vt.Name + "_data" }
func (r *rtreeInstance) ColumnNames() []string {
	return r.vt.Columns
}
func (r *rtreeInstance) Tokenizer() Tokenizer { return nil }

func (r *rtreeInstance) shadow() (*catalog.Table, *tableData) {
	tbl := r.s.Catalog.Tables[catalog.Normalize(r.dataTable())]
	data := r.s.Tables[catalog.Normalize(r.dataTable())]
	return tbl, data
}

func (r *rtreeInstance) Insert(rowid int64, values []any) (int64, error) {
	tbl, data := r.shadow()
	if tbl == nil || data == nil {
		return 0, fmt.Errorf("missing shadow table %s", r.dataTable())
	}
	// values[0] is the id column when supplied.
	id := rowid
	if len(values) > 0 && values[0] != nil {
		if v, ok := asInt(values[0]); ok {
			id = v
		}
	}
	if id == 0 {
		id = tbl.NextRowID
	}
	_ = r.Delete(id)
	row := make(map[string]any, len(tbl.Columns))
	for i, col := range tbl.Columns {
		if i < len(values) {
			row[col.Name] = values[i]
		}
	}
	row[tbl.Columns[0].Name] = id
	if id >= tbl.NextRowID {
		tbl.NextRowID = id + 1
	}
	data.stageRow(tbl, newRowVersion(tbl, id, row, r.s.NextTx))
	return id, nil
}

func (r *rtreeInstance) Update(rowid int64, values []any) error {
	_, err := r.Insert(rowid, values)
	return err
}

func (r *rtreeInstance) Delete(rowid int64) error {
	_, data := r.shadow()
	if data == nil {
		return nil
	}
	for i := range data.Rows.Len() {
		if data.Rows.Ref(i).RowID == rowid && data.Rows.Ref(i).Deleted == 0 {
			data.copyRow(i)
			data.Rows.Mut(i).Deleted = r.s.NextTx
		}
	}
	for i := range data.Pending {
		if data.Pending[i].RowID == rowid && data.Pending[i].Deleted == 0 {
			data.Pending[i].Deleted = r.s.NextTx
		}
	}
	return nil
}

func (r *rtreeInstance) Query(q string, cols []int) ([]int64, []float64, error) {
	ids := r.RowIDs()
	return ids, make([]float64, len(ids)), nil
}

func (r *rtreeInstance) Row(rowid int64) ([]any, bool) {
	tbl, data := r.shadow()
	if tbl == nil || data == nil {
		return nil, false
	}
	found := func(row *rowVersion) ([]any, bool) {
		if row.RowID != rowid || row.Deleted != 0 {
			return nil, false
		}
		private := *row // filling in Values must not write to a shared row
		private.ensureValues(tbl)
		row = &private
		out := make([]any, len(r.vt.Columns))
		for i := range out {
			if i < len(tbl.Columns) {
				out[i] = row.Values[tbl.Columns[i].Name]
			}
		}
		out[0] = rowid
		return out, true
	}
	for _, row := range data.Rows.All() {
		if out, ok := found(&row); ok {
			return out, true
		}
	}
	for i := range data.Pending {
		if out, ok := found(&data.Pending[i]); ok {
			return out, true
		}
	}
	return nil, false
}

func (r *rtreeInstance) RowIDs() []int64 {
	_, data := r.shadow()
	if data == nil {
		return nil
	}
	seen := map[int64]bool{}
	var ids []int64
	add := func(row *rowVersion) {
		if row.Deleted == 0 && !seen[row.RowID] {
			seen[row.RowID] = true
			ids = append(ids, row.RowID)
		}
	}
	for _, row := range data.Rows.All() {
		add(&row)
	}
	for i := range data.Pending {
		add(&data.Pending[i])
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}
