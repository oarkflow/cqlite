package cqlite

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/geo"
	isql "github.com/oarkflow/cqlite/internal/sql"
	"github.com/oarkflow/cqlite/internal/sqlparser"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
)

const primaryKeyNamePlaceholder = "__primary_key__"

// validJSONString is json.Valid without copying the string to []byte.
// The byte slice aliases the string and is only read.
func validJSONString(s string) bool {
	if len(s) == 0 {
		return false
	}
	return json.Valid(unsafe.Slice(unsafe.StringData(s), len(s)))
}

var simpleDMLCache sync.Map
var simpleSelectCache sync.Map
var statementValidCache sync.Map // query -> error (nil when valid)

// validateStatementCached memoizes full-statement parse validation so the
// fast paths do not re-parse identical SQL on every execution.
func validateStatementCached(query string) error {
	if cached, ok := statementValidCache.Load(query); ok {
		if cached == nil {
			return nil
		}
		return cached.(error)
	}
	_, err := sqlparser.ParseStatement(query)
	if err == nil {
		statementValidCache.Store(query, nil)
	} else {
		statementValidCache.Store(query, err)
	}
	return err
}

var queryParserPool = sync.Pool{New: func() any { return sqlparser.NewString("") }}

// parseMu protects legacy callers that use the shared convenience parser.
// New execution paths lease parser arenas from queryParserPool.
var parseMu sync.Mutex

type simpleDMLPlan struct {
	kind   byte
	table  string
	col    string
	where  string
	inc    int64
	params int
}

type simpleSelectPlan struct {
	table  string
	cols   []string
	conds  []simpleSelectCond
	order  simpleSelectOrder
	limit  int
	offset int
}

type simpleSelectCond struct {
	col      string
	op       string
	param    int
	literal  any
	hasParam bool
}

type simpleSelectOrder struct {
	col  string
	desc bool
}

func parseStatementCached(query string) (ast.Statement, error) {
	query = normalizeInsertOrReplace(query)
	return sqlparser.ParseStatement(query)
}

// withQueryStatement gives this execution exclusive use of a parser arena and
// keeps the AST valid until run returns. Separate readers can parse and execute
// concurrently without sharing the convenience parser's global arena.
func withQueryStatement[T any](query string, run func(ast.Statement) (T, error)) (T, error) {
	p := queryParserPool.Get().(*sqlparser.Parser)
	p.ResetString(normalizeInsertOrReplace(query))
	defer queryParserPool.Put(p)
	stmt, err := p.Single()
	if err != nil {
		var zero T
		return zero, err
	}
	if names := p.FuncNames(); len(names) > 0 && checksFunctionNames(stmt) {
		if err := checkFunctionNames(names); err != nil {
			var zero T
			return zero, err
		}
	}
	return run(stmt)
}

// checksFunctionNames limits up-front function resolution to statements that
// evaluate expressions. Schema objects (views, triggers, indexes) may name a
// function that is registered later, so CREATE statements are not checked.
func checksFunctionNames(stmt ast.Statement) bool {
	switch stmt.(type) {
	case *ast.SelectStmt, *ast.InsertStmt, *ast.UpdateStmt, *ast.DeleteStmt:
		return true
	}
	return false
}

func execute(ctx context.Context, s *persistedState, query string, args ...any) (Result, error) {
	s.resetSubqueryCache()
	defer s.resetSubqueryCache()
	if res, ok, err := execPragma(s, query); ok || err != nil {
		return res, err
	}
	if res, ok, err := execMaintenance(s, query); ok || err != nil {
		return res, err
	}
	parseQuery, strictTable := stripSQLiteStrict(query)
	type execution struct {
		result Result
		err    error
	}
	parsed, parseErr := withQueryStatement(parseQuery, func(stmt ast.Statement) (execution, error) {
		select {
		case <-ctx.Done():
			return execution{err: ctx.Err()}, nil
		default:
		}
		var res Result
		var err error
		switch st := stmt.(type) {
		case *ast.CreateTableStmt:
			res, err = execCreateTable(s, st, strictTable, query)
		case *ast.CreateViewStmt:
			res, err = execCreateView(s, st, query)
		case *ast.DropTableStmt:
			res, err = execDropTable(s, st, query)
		case *ast.CreateIndexStmt:
			res, err = execCreateIndex(s, st, query)
		case *ast.DropIndexStmt:
			res, err = execDropIndex(s, st)
		case *ast.AlterTableStmt:
			res, err = execAlterTable(s, st)
		case *ast.CreateVirtualTableStmt:
			res, err = execCreateVirtualTableStmt(s, st, query)
		case *ast.CreateTriggerStmt:
			res, err = execCreateTrigger(s, st, query)
		case *ast.DropTriggerStmt:
			res, err = execDropTrigger(s, st)
		case *ast.InsertStmt:
			res, err = execInsert(s, st, args)
		case *ast.UpdateStmt:
			res, err = execUpdate(s, st, args)
		case *ast.DeleteStmt:
			res, err = execDelete(s, st, args)
		case *ast.ExplainStmt, *ast.TransactionStmt:
		case nil:
			// An empty statement (only whitespace, comments or semicolons) is a no-op.
		case *ast.SelectStmt:
			// Exec of a SELECT runs it and discards the rows, as sqlite3_exec does.
			_, err = execSelect(s, st, args)
		default:
			err = fmt.Errorf("statement is not executable in v1: %T", stmt)
		}
		return execution{res, err}, nil
	})
	if parseErr != nil {
		if res, ok, manualErr := execManualCreateIndex(s, query); ok {
			return res, manualErr
		}
		if res, ok, manualErr := execManualDropView(s, query); ok {
			return res, manualErr
		}
		return Result{}, parseErr
	}
	return parsed.result, parsed.err
}

func fastDirectDML(s *persistedState, stmt ast.Statement, args []any) (Result, bool, error) {
	if hasNamedArgs(args) {
		return Result{}, false, nil
	}
	// A trigger can run through a foreign-key action on a different table, so
	// keep every DML statement on the trigger-aware executor when any trigger
	// is present in the schema.
	if s != nil && len(s.Catalog.Triggers) > 0 {
		return Result{}, false, nil
	}
	// Trigger-armed tables must go through the row-by-row path so BEFORE and
	// AFTER triggers fire for every change. Virtual tables are handled by
	// their module, never by the text-driven fast paths.
	if dmlStatementTouchesTriggers(s, stmt) {
		return Result{}, false, nil
	}
	if dmlStatementTouchesVirtualTable(s, stmt) {
		return Result{}, false, nil
	}
	if ins, ok := stmt.(*ast.InsertStmt); ok {
		return fastInsertDML(s, ins, args)
	}
	s.materializePending()
	upd, ok := stmt.(*ast.UpdateStmt)
	if !ok || len(upd.Set) != 1 || len(upd.From) > 0 || upd.With != nil || len(upd.Returning) > 0 {
		return Result{}, false, nil
	}
	name, err := tableNameFromRefs(upd.Tables)
	if err != nil {
		return Result{}, false, nil
	}
	t, ok := s.Catalog.Table(name)
	if !ok {
		return Result{}, true, fmt.Errorf("table does not exist: %s", name)
	}
	pk := integerPrimaryKeyColumn(t)
	if pk == "" {
		return Result{}, false, nil
	}
	where, ok := upd.Where.(*ast.BinaryExpr)
	if !ok || where.Op != lexer.EQ || exprColumnName(where.Left) != pk || !isConstantExpr(where.Right) {
		return Result{}, false, nil
	}
	asn := upd.Set[0]
	setParams := countParams(asn.Value)
	idv, err := evalExpr(where.Right, nil, &binder{args: args, pos: setParams})
	if err != nil {
		return Result{}, true, err
	}
	id, ok := asInt(idv)
	if !ok {
		return Result{RowsAffected: 0}, true, nil
	}
	data := s.Tables[t.Name]
	if data.runtimeDeferred() {
		return Result{}, false, nil
	}
	pos, ok := data.lookupRowID(id)
	if !ok || data.Rows.Ref(pos).Deleted != 0 {
		return Result{RowsAffected: 0}, true, nil
	}
	col, _, ok := t.Column(asn.Column.Unquoted)
	if !ok {
		return Result{}, true, fmt.Errorf("unknown column: %s", asn.Column.Unquoted)
	}
	if !canFastUpdateColumn(s, t, col.Name) {
		return Result{}, false, nil
	}
	if countParams(asn.Value) > 0 {
		return Result{}, false, nil
	}
	rowValues := data.Rows.Ref(pos).Values
	if rowValues == nil {
		rowValues = positionedToValues(t, data.Rows.Ref(pos).positionedValues())
	}
	nextValue, ok, err := fastUpdateValue(asn.Value, rowValues)
	if err != nil || !ok {
		return Result{}, ok, err
	}
	cv, err := coerce(col, nextValue, t.Strict)
	if err != nil {
		return Result{}, true, err
	}
	data.copyRow(pos)
	row := data.Rows.Mut(pos)
	row.ensureValues(t)
	row.Values[col.Name] = cv
	row.syncPositioned(t)
	return Result{RowsAffected: 1}, true, nil
}

type rowChangeRecorder func(table string, data *tableData, pos int, columnIndex int, columnName string, oldValue any)

func fastSimpleDML(s *persistedState, query string, args []any) (Result, bool, error) {
	return fastSimpleDMLWithRecorder(s, query, args, nil)
}

func fastSimpleDMLWithRecorder(s *persistedState, query string, args []any, record rowChangeRecorder) (Result, bool, error) {
	plan, planOK := simplePlan(query)
	return fastSimpleDMLWithPlan(s, query, args, record, plan, planOK)
}

func fastSimpleDMLWithPlan(s *persistedState, query string, args []any, record rowChangeRecorder, plan simpleDMLPlan, planOK bool) (Result, bool, error) {
	// Virtual tables are routed to their module rather than the fast paths.
	if s != nil && planOK {
		if _, isVT := hasVirtualTables(s, plan.table); isVT {
			return Result{}, false, nil
		}
	}
	// Triggers can also fire indirectly through foreign-key actions on a
	// different table, so DML uses the general executor whenever triggers exist.
	if s != nil && len(s.Catalog.Triggers) > 0 {
		return Result{}, false, nil
	}
	if hasNamedArgs(args) {
		return Result{}, false, nil
	}
	if !planOK || plan.params != len(args) {
		return Result{}, false, nil
	}
	switch plan.kind {
	case 'i':
		return fastInsertValues(s, plan.table, args)
	case 'u':
		s.materializePending()
		return fastIncrementUpdate(s, simpleIncrementUpdate{
			table: plan.table,
			col:   plan.col,
			where: plan.where,
			inc:   plan.inc,
		}, args, record)
	case 'S':
		s.materializePending()
		return fastIncrementUpdate(s, simpleIncrementUpdate{
			table: plan.table,
			col:   plan.col,
			where: plan.where,
			set:   true,
		}, args, record)
	case 'd':
		s.materializePending()
		return fastDeleteWhere(s, plan.table, plan.where, args, record)
	default:
		return Result{}, false, nil
	}
}

func simplePlan(query string) (simpleDMLPlan, bool) {
	if cached, ok := simpleDMLCache.Load(query); ok {
		plan := cached.(simpleDMLPlan)
		return plan, plan.kind != 0
	}
	var plan simpleDMLPlan
	if table, n, ok := parseSimpleInsertValues(query); ok {
		plan = simpleDMLPlan{kind: 'i', table: table, params: n}
	} else if upd, ok := parseSimpleIncrementUpdate(query); ok {
		plan = simpleDMLPlan{kind: 'u', table: upd.table, col: upd.col, where: upd.where, inc: upd.inc, params: 1}
	} else if upd, ok := parseSimpleSetUpdate(query); ok {
		plan = simpleDMLPlan{kind: 'S', table: upd.table, col: upd.col, where: upd.where, params: 2}
	} else if table, where, ok := parseSimpleDeleteWhere(query); ok {
		plan = simpleDMLPlan{kind: 'd', table: table, where: where, params: 1}
	}
	actual, _ := simpleDMLCache.LoadOrStore(query, plan)
	plan = actual.(simpleDMLPlan)
	return plan, plan.kind != 0
}

func fastInsertValues(s *persistedState, table string, args []any) (Result, bool, error) {
	t, data, err := tableForWrite(s, table)
	if err != nil {
		return Result{}, true, err
	}
	if len(args) != len(t.Columns) {
		return Result{}, false, nil
	}
	if canFastPositionedInsert(s, t) {
		return fastInsertPositioned(s, t, data, args)
	}
	row := make(map[string]any, len(t.Columns))
	for i, col := range t.Columns {
		cv, err := coerce(col, args[i], t.Strict)
		if err != nil {
			return Result{}, true, err
		}
		row[col.Name] = cv
	}
	rowid := t.NextRowID
	if pk := integerPrimaryKeyColumn(t); pk != "" {
		if row[pk] == nil && !t.WithoutRowID {
			row[pk] = rowid
		} else if id, ok := asInt(row[pk]); ok {
			rowid = id
		}
	}
	if err := validateInsertFast(s, t, data, row, rowid); err != nil {
		return Result{}, true, err
	}
	data.stageRow(t, storedRowVersion(t, rowid, row, s.NextTx))
	if rowid >= t.NextRowID {
		t.NextRowID = rowid + 1
	}
	return Result{RowsAffected: 1, LastInsertID: rowid}, true, nil
}

func canFastPositionedInsert(s *persistedState, t *catalog.Table) bool {
	if s.Pragmas.ForeignKeys || len(t.ForeignKeys) > 0 || len(t.Checks) > 0 {
		return false
	}
	ipk := integerPrimaryKeyColumn(t)
	for _, col := range t.Columns {
		if col.Check != "" || col.References != nil || col.Generated != "" {
			return false
		}
		if (col.PrimaryKey || col.Unique) && col.Name != ipk {
			return false
		}
	}
	for _, idx := range t.Indexes {
		if idx.Unique {
			return false
		}
	}
	return ipk != ""
}

// canStorePositionally reports whether a validated row can be retained in its
// positional form without a row map. Constraints still use the input map while
// validating; tables with commit-time uniqueness or foreign-key checks keep the
// map because transaction revalidation needs it.
func canStorePositionally(t *catalog.Table) bool {
	if t == nil || t.WithoutRowID || len(t.ForeignKeys) > 0 || len(t.Checks) > 0 {
		return false
	}
	ipk := integerPrimaryKeyColumn(t)
	if len(t.PrimaryKeyColumns) > 0 && (len(t.PrimaryKeyColumns) != 1 || t.PrimaryKeyColumns[0] != ipk) {
		return false
	}
	for _, col := range t.Columns {
		if (col.Unique || col.PrimaryKey) && col.Name != ipk || col.Check != "" || col.References != nil {
			return false
		}
	}
	for _, idx := range t.Indexes {
		if idx.Unique {
			return false
		}
	}
	return true
}

func storedRowVersion(t *catalog.Table, rowid int64, values map[string]any, created uint64) rowVersion {
	if canStorePositionally(t) {
		return newPositionedRowVersion(rowid, valuesToPositioned(t, values), created)
	}
	return newRowVersion(t, rowid, values, created)
}

func fastInsertPositioned(s *persistedState, t *catalog.Table, data *tableData, args []any) (Result, bool, error) {
	ncols := len(t.Columns)
	// The row retains Pos after this function returns. Carve it from a table-local
	// arena so small rows do not allocate a separate slice for every insert.
	pos := data.positionArena.alloc(ncols)
	rowid := t.NextRowID
	pkName := integerPrimaryKeyColumn(t)
	pkIndex := -1
	for i, col := range t.Columns {
		cv, err := coerce(col, args[i], t.Strict)
		if err != nil {
			clear(pos)
			return Result{}, true, err
		}
		if col.NotNull && cv == nil && (col.Name != pkName || t.WithoutRowID) {
			clear(pos)
			return Result{}, true, fmt.Errorf("column %s cannot be null", col.Name)
		}
		pos[i] = cv
		if col.Name == pkName {
			pkIndex = i
		}
	}
	if pkIndex >= 0 {
		if pos[pkIndex] == nil {
			pos[pkIndex] = rowid
		} else if id, ok := asInt(pos[pkIndex]); ok {
			rowid = id
		}
	}
	if err := validateIntegerPrimaryKeyFast(t, data, rowid, pkName); err != nil {
		clear(pos)
		return Result{}, true, err
	}
	data.stageRow(t, newPositionedRowVersion(rowid, pos, s.NextTx))
	if rowid >= t.NextRowID {
		t.NextRowID = rowid + 1
	}
	return Result{RowsAffected: 1, LastInsertID: rowid}, true, nil
}

func validateIntegerPrimaryKeyFast(t *catalog.Table, data *tableData, rowid int64, pkName string) error {
	if data.rowids == nil {
		if !data.deferRuntime {
			data.rebuildRuntime(t)
		} else {
			for _, row := range data.Rows.All() {
				if row.RowID == rowid && row.Deleted == 0 {
					return fmt.Errorf("unique constraint failed: %s.%s", t.Name, pkName)
				}
			}
		}
	}
	if pos, ok := data.lookupRowID(rowid); ok && pos >= 0 && pos < data.Rows.Len() && data.Rows.Ref(pos).Deleted == 0 {
		return fmt.Errorf("unique constraint failed: %s.%s", t.Name, pkName)
	}
	if data.pendingRowIDConflict(rowid) {
		return fmt.Errorf("unique constraint failed: %s.%s", t.Name, pkName)
	}
	return nil
}

type simpleIncrementUpdate struct {
	table string
	col   string
	where string
	inc   int64
	set   bool // SET col = ? (value is args[0], key args[1])
}

func fastIncrementUpdate(s *persistedState, upd simpleIncrementUpdate, args []any, record rowChangeRecorder) (Result, bool, error) {
	// set updates take (value, key); increments take (key).
	keyArg := 0
	if upd.set {
		if len(args) != 2 {
			return Result{}, false, nil
		}
		keyArg = 1
	} else if len(args) != 1 {
		return Result{}, false, nil
	}
	t, ok := s.Catalog.Table(upd.table)
	if !ok {
		return Result{}, true, fmt.Errorf("table does not exist: %s", upd.table)
	}
	pk := integerPrimaryKeyColumn(t)
	if pk != upd.where && equalityIndexForColumn(s, upd.table, upd.where) == "" {
		return Result{}, false, nil
	}
	col, colIdx, ok := t.Column(upd.col)
	if !ok {
		return Result{}, true, fmt.Errorf("unknown column: %s", upd.col)
	}
	if !canFastUpdateColumn(s, t, col.Name) {
		return Result{}, false, nil
	}
	if upd.set {
		// A column CHECK or generated column must see the new value.
		for _, c := range t.Columns {
			if c.Check != "" || c.Generated != "" {
				return Result{}, false, nil
			}
		}
	}
	data := s.Tables[t.Name]
	if data == nil {
		return Result{RowsAffected: 0}, true, nil
	}
	if data.runtimeDeferred() {
		return Result{}, false, nil
	}
	var setValue any
	if upd.set {
		var err error
		setValue, err = coerce(col, args[0], t.Strict)
		if err != nil {
			return Result{}, true, err
		}
	}
	var affected int64
	apply := func(pos int) (bool, error) {
		if pos < 0 || pos >= data.Rows.Len() {
			return true, nil
		}
		row := data.Rows.Ref(pos)
		if row.Deleted != 0 {
			return true, nil
		}
		cv := setValue
		if !upd.set {
			cur, ok := asInt(row.value(t, col.Name))
			if !ok {
				return false, nil
			}
			var err error
			cv, err = coerce(col, cur+upd.inc, t.Strict)
			if err != nil {
				return false, err
			}
		}
		if record != nil {
			record(t.Name, data, pos, colIdx, col.Name, row.value(t, col.Name))
		}
		data.copyRowForColumnUpdate(pos, colIdx, col.Name, cv)
		affected++
		return true, nil
	}
	if pk != "" && upd.where == pk {
		id, ok := asInt(args[keyArg])
		if !ok {
			return Result{RowsAffected: 0}, true, nil
		}
		pos, ok := data.lookupRowID(id)
		if !ok {
			return Result{RowsAffected: 0}, true, nil
		}
		keepGoing, err := apply(pos)
		if err != nil {
			return Result{}, true, err
		}
		if !keepGoing {
			return Result{}, false, nil
		}
	} else if idxName := equalityIndexForColumn(s, upd.table, upd.where); idxName != "" {
		var fallback bool
		var applyErr error
		val := coerceForColumn(t, upd.where, args[keyArg])
		if val == nil {
			return Result{}, true, nil
		}
		// Collected first: apply moves rows between index entries.
		var matches []int
		data.eachEqual(t, upd.where, idxName, val, func(pos int) bool {
			matches = append(matches, pos)
			return true
		})
		each := func(fn func(int) bool) {
			for _, pos := range matches {
				if !fn(pos) {
					return
				}
			}
		}
		each(func(pos int) bool {
			var keepGoing bool
			keepGoing, applyErr = apply(pos)
			if applyErr != nil {
				fallback = false
				return false
			}
			if !keepGoing {
				fallback = true
				return false
			}
			return true
		})
		if applyErr != nil {
			return Result{}, true, applyErr
		}
		if fallback {
			return Result{}, false, nil
		}
	} else {
		return Result{}, false, nil
	}
	return Result{RowsAffected: affected}, true, nil
}

func fastDeleteWhere(s *persistedState, table, where string, args []any, record rowChangeRecorder) (Result, bool, error) {
	if len(args) != 1 {
		return Result{}, false, nil
	}
	t, ok := s.Catalog.Table(table)
	if !ok {
		return Result{}, true, fmt.Errorf("table does not exist: %s", table)
	}
	data := s.Tables[t.Name]
	if data == nil {
		return Result{RowsAffected: 0}, true, nil
	}
	if data.runtimeDeferred() {
		return Result{}, false, nil
	}
	var affected int64
	apply := func(pos int) (bool, error) {
		if pos < 0 || pos >= data.Rows.Len() {
			return true, nil
		}
		// A copy: filling in Values must not write to a shared row.
		private := data.Rows.At(pos)
		row := &private
		if row.Deleted != 0 {
			return true, nil
		}
		if s.Pragmas.ForeignKeys {
			row.ensureValues(t)
			if err := validateDeleteReferences(s, table, row.Values); err != nil {
				return false, err
			}
		}
		if record != nil {
			record(t.Name, data, pos, -1, "", nil)
		}
		data.markRowDeleted(pos, s.NextTx)
		affected++
		return true, nil
	}
	if pk := integerPrimaryKeyColumn(t); pk == where || where == "rowid" || where == "_rowid_" || where == "oid" {
		id, ok := asInt(args[0])
		if !ok {
			return Result{RowsAffected: 0}, true, nil
		}
		pos, ok := data.lookupRowID(id)
		if !ok {
			return Result{RowsAffected: 0}, true, nil
		}
		if _, err := apply(pos); err != nil {
			return Result{}, true, err
		}
	} else if idxName := equalityIndexForColumn(s, table, where); idxName != "" {
		var applyErr error
		val := coerceForColumn(t, where, args[0])
		if val == nil {
			return Result{}, true, nil
		}
		data.eachEqual(t, where, idxName, val, func(pos int) bool {
			_, applyErr = apply(pos)
			return applyErr == nil
		})
		if applyErr != nil {
			return Result{}, true, applyErr
		}
	} else {
		return Result{}, false, nil
	}
	return Result{RowsAffected: affected}, true, nil
}

func fastInsertDML(s *persistedState, st *ast.InsertStmt, args []any) (Result, bool, error) {
	if st.Replace || st.OnConflictDoNothing || st.Ignore || len(st.OnConflictUpdate) > 0 || len(st.Values) != 1 {
		return Result{}, false, nil
	}
	if st.ValuesExpr != nil {
		return Result{}, false, nil
	}
	t, data, err := tableForWrite(s, qname(st.Table))
	if err != nil {
		return Result{}, true, err
	}
	cols := make([]catalog.Column, 0, len(st.Columns))
	if len(st.Columns) == 0 {
		cols = append(cols, t.Columns...)
	} else {
		for _, id := range st.Columns {
			col, _, ok := t.Column(id.Unquoted)
			if !ok {
				return Result{}, true, fmt.Errorf("unknown column: %s", id.Unquoted)
			}
			cols = append(cols, col)
		}
	}
	values := st.Values[0]
	if len(values) != len(cols) {
		return Result{}, true, errors.New("insert column/value count mismatch")
	}
	if len(values) != len(args) {
		return Result{}, false, nil
	}
	for _, expr := range values {
		if _, ok := expr.(*ast.Param); !ok {
			return Result{}, false, nil
		}
	}
	row := make(map[string]any, len(t.Columns))
	for _, col := range t.Columns {
		row[col.Name] = col.Default
	}
	for i, col := range cols {
		cv, err := coerce(col, args[i], t.Strict)
		if err != nil {
			return Result{}, true, err
		}
		row[col.Name] = cv
	}
	rowid := t.NextRowID
	if pk := integerPrimaryKeyColumn(t); pk != "" {
		if row[pk] == nil && !t.WithoutRowID {
			row[pk] = rowid
		} else if id, ok := asInt(row[pk]); ok {
			rowid = id
		}
	}
	if err := validateInsertFast(s, t, data, row, rowid); err != nil {
		return Result{}, true, err
	}
	data.stageRow(t, storedRowVersion(t, rowid, row, s.NextTx))
	if rowid >= t.NextRowID {
		t.NextRowID = rowid + 1
	}
	collectReturning(s, t, st.Returning, row, rowid)
	return Result{RowsAffected: 1, LastInsertID: rowid}, true, nil
}

// uniqueIndexConflict finds the first live row, other than self, that collides
// with values on the declared unique index idx: all its columns non-NULL and
// equal under the engine's own comparison (and, for a partial index, both rows
// inside the index). It returns the row's position in data.Rows, or -1 when the
// collision is with a staged insert that is not in Rows yet.
func uniqueIndexConflict(s *persistedState, t *catalog.Table, data *tableData, idx catalog.Index, values map[string]any, self int64) (pos int, found bool, err error) {
	for _, c := range idx.Columns {
		if values[c] == nil {
			return 0, false, nil // a NULL never collides
		}
	}
	included, err := partialIndexIncludesRow(s, idx, values)
	if err != nil || !included {
		return 0, false, err
	}
	collides := func(row rowVersion) (bool, error) {
		if row.Deleted != 0 || row.RowID == self {
			return false, nil
		}
		vals := rowValuesOf(t, row)
		if in, err := partialIndexIncludesRow(s, idx, vals); err != nil || !in {
			return false, err
		}
		for _, c := range idx.Columns {
			if vals[c] == nil || !valuesEqual(vals[c], values[c], columnCollation(t, c)) {
				return false, nil
			}
		}
		return true, nil
	}
	shadow, ok := uniqueIndexShadow(t, idx)
	if ok && (data.indexes == nil || data.rowids == nil || data.indexes[shadow.Name] == nil) {
		data.rebuildRuntime(t)
		ok = data.indexes[shadow.Name] != nil
	}
	if !ok { // no index to use: examine every row
		for i := range data.Rows.Len() {
			if hit, err := collides(data.Rows.At(i)); err != nil || hit {
				return i, hit, err
			}
		}
		for _, row := range data.Pending {
			if hit, err := collides(row); err != nil || hit {
				return -1, hit, err
			}
		}
		return 0, false, nil
	}
	var positions []int
	data.eachIndexPosition(shadow.Name, equalityKey(t, idx.Columns, values), func(p int) bool {
		positions = append(positions, p)
		return true
	})
	sort.Ints(positions)
	for _, p := range positions {
		if p < 0 || p >= data.Rows.Len() {
			continue
		}
		if hit, err := collides(data.Rows.At(p)); err != nil || hit {
			return p, hit, err
		}
	}
	// Rows the index does not hold yet: appended while the runtime was deferred,
	// or staged as pending inserts.
	for i := data.baseRows; data.deferRuntime && i < data.Rows.Len(); i++ {
		if hit, err := collides(data.Rows.At(i)); err != nil || hit {
			return i, hit, err
		}
	}
	for _, p := range data.pendingMatches(t, idx, equalityKey(t, idx.Columns, values)) {
		if p < len(data.Pending) {
			if hit, err := collides(data.Pending[p]); err != nil || hit {
				return -1, hit, err
			}
		}
	}
	return 0, false, nil
}

// rowColumn reads a column of a stored row whether it holds map values or only
// positional ones.
func rowColumn(t *catalog.Table, row rowVersion, name string) any {
	if row.Values != nil {
		return row.Values[name]
	}
	if _, i, ok := t.Column(name); ok {
		v, _ := row.positionalAt(i)
		return v
	}
	return nil
}

// uniqueColumnConflict reports whether a live row other than self already holds
// v in col. ok is false when the column has no runtime index and the caller must
// fall back to scanning. Index hits are verified against the row, so a stale
// entry (a row that was deleted or changed since) never counts as a conflict.
func uniqueColumnConflict(t *catalog.Table, data *tableData, col catalog.Column, v any, self int64) (conflict, ok bool) {
	idx, eligible := uniqueColumnIndex(t, col)
	if !eligible {
		return false, false
	}
	if data.indexes == nil || data.rowids == nil || data.indexes[idx.Name] == nil {
		data.rebuildRuntime(t)
		if data.indexes[idx.Name] == nil {
			return false, false
		}
	}
	same := func(row rowVersion) bool {
		return row.Deleted == 0 && row.RowID != self && valuesEqual(rowColumn(t, row, col.Name), v, col.Collation)
	}
	data.eachIndexPosition(idx.Name, valueEqualityKey(col.Collation, v), func(pos int) bool {
		if pos >= 0 && pos < data.Rows.Len() && same(data.Rows.At(pos)) {
			conflict = true
			return false
		}
		return true
	})
	// Rows not yet in the index: appended while the runtime was deferred, or
	// staged as pending inserts.
	for i := data.baseRows; !conflict && data.deferRuntime && i < data.Rows.Len(); i++ {
		conflict = same(data.Rows.At(i))
	}
	for _, pos := range data.pendingMatches(t, idx, valueEqualityKey(col.Collation, v)) {
		if conflict {
			break
		}
		conflict = pos < len(data.Pending) && same(data.Pending[pos])
	}
	return conflict, true
}

func validateInsertFast(s *persistedState, t *catalog.Table, data *tableData, values map[string]any, rowid int64) error {
	if err := computeGenerated(t, values); err != nil {
		return err
	}
	for _, col := range t.Columns {
		v := values[col.Name]
		if col.NotNull && v == nil {
			return fmt.Errorf("column %s cannot be null", col.Name)
		}
		if col.Unique || isSingleColumnPrimaryKey(t, col.Name) {
			if col.PrimaryKey && col.Name == integerPrimaryKeyColumn(t) {
				if data.rowids == nil {
					data.rebuildRuntime(t)
				}
				if pos, ok := data.lookupRowID(rowid); ok && pos >= 0 && pos < data.Rows.Len() && data.Rows.Ref(pos).Deleted == 0 {
					return fmt.Errorf("unique constraint failed: %s.%s", t.Name, col.Name)
				}
				for i := data.baseRows; data.deferRuntime && i < data.Rows.Len(); i++ {
					row := data.Rows.At(i)
					if row.Deleted == 0 && row.RowID == rowid {
						return fmt.Errorf("unique constraint failed: %s.%s", t.Name, col.Name)
					}
				}
				if data.pendingRowIDConflict(rowid) {
					return fmt.Errorf("unique constraint failed: %s.%s", t.Name, col.Name)
				}
				continue
			}
			if values[col.Name] == nil {
				continue
			}
			if conflict, ok := uniqueColumnConflict(t, data, col, values[col.Name], noRow); ok {
				if conflict {
					return fmt.Errorf("unique constraint failed: %s.%s", t.Name, col.Name)
				}
				continue
			}
			return validateRow(s, t, data, values, noRow)
		}
	}
	for _, idx := range t.Indexes {
		if !idx.Unique {
			continue
		}
		if idx.Partial || len(idx.Columns) == 0 {
			return validateRow(s, t, data, values, noRow)
		}
		if _, found, err := uniqueIndexConflict(s, t, data, idx, values, noRow); err != nil {
			return err
		} else if found {
			return fmt.Errorf("unique constraint failed: %s.%s", t.Name, idx.Name)
		}
	}
	if err := validateChecks(t, values); err != nil {
		return err
	}
	if s.Pragmas.ForeignKeys {
		for _, fk := range t.ForeignKeys {
			if err := validateForeignKey(s, t, fk, values); err != nil {
				return err
			}
		}
	}
	return nil
}

func canFastUpdateColumn(s *persistedState, t *catalog.Table, col string) bool {
	if len(t.Checks) > 0 {
		return false
	}
	c, _, ok := t.Column(col)
	if !ok || c.PrimaryKey || c.Unique || c.NotNull || c.References != nil {
		return false
	}
	for _, idx := range t.Indexes {
		for _, idxCol := range idx.Columns {
			if idxCol == col {
				return false
			}
		}
	}
	if s.Pragmas.ForeignKeys {
		for _, fk := range t.ForeignKeys {
			for _, fkCol := range fk.Columns {
				if fkCol == col {
					return false
				}
			}
		}
		for _, child := range s.Catalog.Tables {
			for _, fk := range child.ForeignKeys {
				if fk.RefTable != t.Name {
					continue
				}
				for _, refCol := range resolveFKColumns(t, fk.RefColumns) {
					if refCol == col {
						return false
					}
				}
			}
		}
	}
	return true
}

func fastUpdateValue(expr ast.Expr, row map[string]any) (any, bool, error) {
	bin, ok := expr.(*ast.BinaryExpr)
	if !ok {
		return nil, false, nil
	}
	col := exprColumnName(bin.Left)
	if col == "" {
		return nil, false, nil
	}
	right, err := evalExpr(bin.Right, row, &binder{})
	if err != nil {
		return nil, true, err
	}
	v, err := evalBinary(row[col], right, bin.Op)
	return v, true, err
}

func parseSimpleInsertValues(query string) (string, int, bool) {
	q := strings.TrimSpace(strings.TrimSuffix(query, ";"))
	lower := strings.ToLower(q)
	const prefix = "insert into "
	if !strings.HasPrefix(lower, prefix) {
		return "", 0, false
	}
	rest := strings.TrimSpace(q[len(prefix):])
	lowerRest := strings.ToLower(rest)
	idx := strings.Index(lowerRest, " values")
	if idx <= 0 {
		return "", 0, false
	}
	table := catalog.Normalize(strings.TrimSpace(rest[:idx]))
	if !isBareIdentifier(table) {
		return "", 0, false
	}
	valuesPart := strings.TrimSpace(rest[idx+len(" values"):])
	if !strings.HasPrefix(valuesPart, "(") || !strings.HasSuffix(valuesPart, ")") {
		return "", 0, false
	}
	body := strings.TrimSpace(valuesPart[1 : len(valuesPart)-1])
	if body == "" {
		return "", 0, false
	}
	parts := strings.Split(body, ",")
	for _, part := range parts {
		if strings.TrimSpace(part) != "?" {
			return "", 0, false
		}
	}
	return table, len(parts), true
}

func parseSimpleIncrementUpdate(query string) (simpleIncrementUpdate, bool) {
	q := strings.TrimSpace(strings.TrimSuffix(query, ";"))
	fields := strings.Fields(q)
	if len(fields) != 12 || !strings.EqualFold(fields[0], "update") || !strings.EqualFold(fields[2], "set") || !strings.EqualFold(fields[8], "where") {
		return simpleIncrementUpdate{}, false
	}
	if fields[4] != "=" || fields[6] != "+" || fields[10] != "=" || fields[11] != "?" {
		return simpleIncrementUpdate{}, false
	}
	table := catalog.Normalize(fields[1])
	col := catalog.Normalize(fields[3])
	left := catalog.Normalize(fields[5])
	where := catalog.Normalize(fields[9])
	if !isBareIdentifier(table) || !isBareIdentifier(col) || !isBareIdentifier(left) || !isBareIdentifier(where) || col != left {
		return simpleIncrementUpdate{}, false
	}
	inc, err := strconv.ParseInt(fields[7], 10, 64)
	if err != nil {
		return simpleIncrementUpdate{}, false
	}
	return simpleIncrementUpdate{table: table, col: col, where: where, inc: inc}, true
}

// parseSimpleSetUpdate recognises `UPDATE t SET c = ? WHERE k = ?`.
func parseSimpleSetUpdate(query string) (simpleIncrementUpdate, bool) {
	q := strings.TrimSpace(strings.TrimSuffix(query, ";"))
	fields := strings.Fields(q)
	if len(fields) != 10 || !strings.EqualFold(fields[0], "update") || !strings.EqualFold(fields[2], "set") || !strings.EqualFold(fields[6], "where") {
		return simpleIncrementUpdate{}, false
	}
	if fields[4] != "=" || fields[5] != "?" || fields[8] != "=" || fields[9] != "?" {
		return simpleIncrementUpdate{}, false
	}
	table := catalog.Normalize(fields[1])
	col := catalog.Normalize(fields[3])
	where := catalog.Normalize(fields[7])
	if !isBareIdentifier(table) || !isBareIdentifier(col) || !isBareIdentifier(where) {
		return simpleIncrementUpdate{}, false
	}
	return simpleIncrementUpdate{table: table, col: col, where: where, set: true}, true
}

func parseSimpleDeleteWhere(query string) (string, string, bool) {
	q := strings.TrimSpace(strings.TrimSuffix(query, ";"))
	fields := strings.Fields(q)
	if len(fields) != 7 || !strings.EqualFold(fields[0], "delete") || !strings.EqualFold(fields[1], "from") || !strings.EqualFold(fields[3], "where") {
		return "", "", false
	}
	if fields[5] != "=" || fields[6] != "?" {
		return "", "", false
	}
	table := catalog.Normalize(fields[2])
	where := catalog.Normalize(fields[4])
	if !isBareIdentifier(table) || !isBareIdentifier(where) {
		return "", "", false
	}
	return table, where, true
}

func execSimpleSelectPlan(s *persistedState, query string, args []any) (*Rows, bool, error) {
	plan, ok := parseSimpleSelectPlanCached(query)
	if !ok {
		return nil, false, nil
	}
	if _, isVT := hasVirtualTables(s, plan.table); isVT {
		return nil, false, nil
	}
	t, ok := s.Catalog.Table(plan.table)
	if !ok {
		if _, viewOK := s.Catalog.View(plan.table); viewOK {
			return nil, false, nil
		}
		return nil, true, fmt.Errorf("table does not exist: %s", plan.table)
	}
	plan = coerceSimplePlan(t, plan, args)
	data := s.Tables[catalog.Normalize(plan.table)]
	if data == nil {
		return isql.NewRows(plan.cols, nil), true, nil
	}
	lazyData := data.lazyPath != "" || len(data.lazyRecords) > 0
	if data.deferRuntime && !lazyData {
		return nil, false, nil
	}
	var projectorStack [8]int
	projectors, ok := simpleSelectProjectors(t, plan.cols, projectorStack[:0])
	if !ok {
		return nil, false, nil
	}
	cols := append([]string(nil), plan.cols...)
	if plan.order.col != "" && columnCollation(t, plan.order.col) != "BINARY" {
		return nil, false, nil
	}
	if plan.order.col != "" && len(plan.conds) > 0 && !simpleSelectOrderCompatible(s, t, data, plan, args) {
		return nil, false, nil
	}
	if plan.order.col != "" && plan.limit >= 0 && !simpleSelectHasUniqueEquality(t, plan) {
		return nil, false, nil
	}
	width := len(projectors)
	if row, used, err := simpleSelectLazyPointRow(t, data, plan, args); used || err != nil {
		if err != nil {
			return nil, true, err
		}
		if row.Deleted != 0 || !simpleSelectMatches(t, plan, row, args) {
			// The page point-read can miss a row that is present in the fully
			// materialized view (for example after a committed update). Fall back
			// to the regular executor on misses so projected SELECTs remain
			// consistent with SELECT * and table browsing.
			return nil, false, nil
		}
		out := make([]any, 0, width)
		out = appendSimpleSelectProjection(out, row, projectors, plan.cols)
		return isql.NewFlatRows(cols, out), true, nil
	}
	// Other lazy reads require the full runtime indexes; the caller falls
	// through to the generic path, which materialises them before execution.
	if lazyData {
		return nil, false, nil
	}
	if len(data.lazyRecords) > 0 {
		data.rebuildRuntime(t)
	}
	var out []any
	if plan.order.col == "" {
		out = make([]any, 0, simpleSelectStreamCap(t, plan, data, args)*width)
	}
	emit := func(row rowVersion) {
		out = appendSimpleSelectProjection(out, row, projectors, plan.cols)
	}
	postFilter := !simpleSelectAccessCoversConditions(t, plan, args)
	if plan.order.col == "" {
		if used := simpleSelectEachCandidatePosition(s, plan, data, args, func(pos int) bool {
			if pos < 0 || pos >= data.Rows.Len() {
				return true
			}
			row := data.Rows.At(pos)
			if row.Deleted != 0 || (postFilter && !simpleSelectMatches(t, plan, row, args)) {
				return true
			}
			emit(row)
			return plan.limit < 0 || len(out)/max(width, 1) < plan.limit+plan.offset
		}); used {
			if plan.limit >= 0 {
				out = applySimpleFlatLimit(out, width, plan.limit, plan.offset)
			}
			return isql.NewFlatRows(cols, out), true, nil
		}
	}
	positions := simpleSelectCandidatePositions(s, plan, data, args)
	if positions == nil && plan.order.col != "" {
		positions = simpleSelectOrderPositions(s, plan, data)
	}
	if positions == nil && plan.order.col != "" {
		// No index serves the ORDER BY: the general executor sorts (streaming).
		return nil, false, nil
	}
	if positions != nil && plan.order.desc {
		reverseInts(positions)
	}
	capHint := data.Rows.Len()
	if positions != nil {
		capHint = len(positions)
	}
	out = make([]any, 0, capHint*width)
	if positions != nil {
		for _, pos := range positions {
			if pos < 0 || pos >= data.Rows.Len() {
				continue
			}
			row := data.Rows.At(pos)
			if row.Deleted != 0 || !simpleSelectMatches(t, plan, row, args) {
				continue
			}
			emit(row)
		}
	} else if plan.order.col != "" {
		return nil, false, nil
	} else {
		for _, row := range data.Rows.All() {
			if row.Deleted != 0 || !simpleSelectMatches(t, plan, row, args) {
				continue
			}
			emit(row)
		}
	}
	if plan.limit >= 0 {
		out = applySimpleFlatLimit(out, width, plan.limit, plan.offset)
	}
	return isql.NewFlatRows(cols, out), true, nil
}

func canQueryDeferredSimplePoint(s *persistedState, query string, args []any) bool {
	if s == nil {
		return false
	}
	plan, ok := parseSimpleSelectPlanCached(query)
	if !ok || plan.order.col != "" || len(plan.conds) != 1 || plan.conds[0].op != "=" {
		return false
	}
	table, ok := s.Catalog.Table(plan.table)
	if !ok {
		return false
	}
	data := s.Tables[catalog.Normalize(plan.table)]
	if data == nil || (len(data.lazyRecords) == 0 && data.lazyPath == "") {
		return false
	}
	pk := integerPrimaryKeyColumn(table)
	cond := plan.conds[0]
	if cond.col != pk && cond.col != "rowid" && cond.col != "_rowid_" && cond.col != "oid" {
		column, _, ok := table.Column(cond.col)
		if !ok || !column.PrimaryKey {
			return false
		}
	}
	if !simpleSelectColumnsValid(table, plan.cols) {
		return false
	}
	if plan.order.col != "" && columnCollation(table, plan.order.col) != "BINARY" {
		return false
	}
	if plan.order.col != "" && !simpleSelectOrderCompatible(s, table, data, plan, args) {
		return false
	}
	return true
}

func simpleSelectLazyPointRow(t *catalog.Table, data *tableData, plan simpleSelectPlan, args []any) (rowVersion, bool, error) {
	if data == nil || (len(data.lazyRecords) == 0 && data.lazyPath == "") || plan.order.col != "" || len(plan.conds) != 1 {
		return rowVersion{}, false, nil
	}
	cond := plan.conds[0]
	if cond.op != "=" {
		return rowVersion{}, false, nil
	}
	pk := integerPrimaryKeyColumn(t)
	if cond.col != pk && cond.col != "rowid" && cond.col != "_rowid_" && cond.col != "oid" {
		col, _, ok := t.Column(cond.col)
		if !ok || !col.PrimaryKey {
			return rowVersion{}, false, nil
		}
	}
	v, ok := simpleSelectCondValue(cond, args)
	if !ok {
		return rowVersion{}, true, nil
	}
	id, ok := asInt(v)
	if !ok {
		return rowVersion{}, true, nil
	}
	row, found, err := data.lazyRowByID(t, id)
	if !found {
		return rowVersion{}, true, nil
	}
	return row, true, err
}

// simpleSelectAccessCoversConditions reports whether the chosen access path
// already guarantees every condition, so rows need no recheck. Only exact
// lookups qualify: an integer primary-key range with integer bounds. Index
// ranges return a superset (see indexRangeSegments).
func simpleSelectAccessCoversConditions(t *catalog.Table, plan simpleSelectPlan, args []any) bool {
	if len(plan.conds) == 0 {
		return false
	}
	if len(plan.conds) == 1 && plan.conds[0].op == "=" {
		_, ok := simpleSelectCondValue(plan.conds[0], args)
		return ok
	}
	rangeCol, _, _, ok := simpleSelectRange(plan.conds, args)
	if !ok || !isPrimaryKeyColumn(t, rangeCol) {
		return false
	}
	for _, cond := range plan.conds {
		switch cond.op {
		case "<", "<=", ">", ">=":
			if cond.col != rangeCol {
				return false
			}
			v, ok := simpleSelectCondValue(cond, args)
			if !ok {
				return false
			}
			switch v.(type) {
			case int, int64:
			default:
				return false
			}
		default:
			return false
		}
	}
	return true
}

func simpleSelectStreamCap(table *catalog.Table, plan simpleSelectPlan, data *tableData, args []any) int {
	if data == nil || data.Rows.Len() == 0 {
		return 0
	}
	if simpleSelectHasUniqueEquality(table, plan) {
		return 1
	}
	if _, _, _, ok := simpleSelectRange(plan.conds, args); ok {
		if data.Rows.Len() < 128 {
			return data.Rows.Len()
		}
		return 128
	}
	return 16
}

func simpleSelectHasUniqueEquality(table *catalog.Table, plan simpleSelectPlan) bool {
	if table == nil {
		return false
	}
	for _, cond := range plan.conds {
		if cond.op != "=" {
			continue
		}
		if cond.col == "rowid" || cond.col == "_rowid_" || cond.col == "oid" {
			if _, _, shadowed := table.Column(cond.col); !shadowed {
				return true
			}
		}
		column, _, ok := table.Column(cond.col)
		if ok && (column.Unique || column.PrimaryKey && !isCompositeUniqueColumn(table, cond.col)) {
			return true
		}
		for _, index := range table.Indexes {
			if index.Unique && len(index.Columns) == 1 && index.Columns[0] == cond.col && index.Where == "" {
				return true
			}
		}
	}
	return false
}

func isCompositeUniqueColumn(table *catalog.Table, column string) bool {
	for _, index := range table.Indexes {
		if !index.Unique || len(index.Columns) < 2 {
			continue
		}
		for _, indexColumn := range index.Columns {
			if indexColumn == column {
				return true
			}
		}
	}
	return false
}

func parseSimpleSelectPlanCached(query string) (simpleSelectPlan, bool) {
	if cached, ok := simpleSelectCache.Load(query); ok {
		return cached.(simpleSelectPlan), true
	}
	plan, ok := parseSimpleSelectPlan(query)
	if !ok {
		return simpleSelectPlan{}, false
	}
	simpleSelectCache.Store(query, plan)
	return plan, true
}

func parseSimpleSelectPlan(query string) (simpleSelectPlan, bool) {
	q := strings.TrimSpace(strings.TrimSuffix(query, ";"))
	if !hasFoldPrefix(q, "select ") {
		return simpleSelectPlan{}, false
	}
	fromAt := indexFold(q, " from ")
	if fromAt < 0 {
		return simpleSelectPlan{}, false
	}
	selectPart := strings.TrimSpace(q[len("select "):fromAt])
	rest := strings.TrimSpace(q[fromAt+len(" from "):])
	limit := -1
	offset := 0
	if limitAt := indexFold(rest, " limit "); limitAt >= 0 {
		var ok bool
		limitPart := strings.TrimSpace(rest[limitAt+len(" limit "):])
		limit, offset, ok = parseSimpleLimit(limitPart)
		if !ok {
			return simpleSelectPlan{}, false
		}
		rest = strings.TrimSpace(rest[:limitAt])
	}
	var order simpleSelectOrder
	if orderAt := indexFold(rest, " order by "); orderAt >= 0 {
		var ok bool
		orderPart := strings.TrimSpace(rest[orderAt+len(" order by "):])
		order, ok = parseSimpleOrder(orderPart)
		if !ok {
			return simpleSelectPlan{}, false
		}
		rest = strings.TrimSpace(rest[:orderAt])
	}
	whereAt := indexFold(rest, " where ")
	tablePart := rest
	wherePart := ""
	if whereAt >= 0 {
		tablePart = strings.TrimSpace(rest[:whereAt])
		wherePart = strings.TrimSpace(rest[whereAt+len(" where "):])
	}
	if tablePart == "" || strings.ContainsAny(tablePart, " \t\n\r,()") {
		return simpleSelectPlan{}, false
	}
	table := catalog.Normalize(tablePart)
	if !isBareIdentifier(table) {
		return simpleSelectPlan{}, false
	}
	if table == "sqlite_schema" || table == "sqlite_master" {
		return simpleSelectPlan{}, false
	}
	rawCols := strings.Split(selectPart, ",")
	cols := make([]string, 0, len(rawCols))
	for _, raw := range rawCols {
		col := catalog.Normalize(strings.TrimSpace(raw))
		if col == "" || !isBareIdentifier(col) {
			return simpleSelectPlan{}, false
		}
		cols = append(cols, col)
	}
	conds, ok := parseSimpleSelectConds(wherePart)
	if !ok {
		return simpleSelectPlan{}, false
	}
	return simpleSelectPlan{table: table, cols: cols, conds: conds, order: order, limit: limit, offset: offset}, true
}

func parseSimpleOrder(part string) (simpleSelectOrder, bool) {
	fields := strings.Fields(part)
	if len(fields) == 0 || len(fields) > 2 {
		return simpleSelectOrder{}, false
	}
	col := catalog.Normalize(fields[0])
	if !isBareIdentifier(col) {
		return simpleSelectOrder{}, false
	}
	order := simpleSelectOrder{col: col}
	if len(fields) == 2 {
		switch strings.ToLower(fields[1]) {
		case "asc":
		case "desc":
			order.desc = true
		default:
			return simpleSelectOrder{}, false
		}
	}
	return order, true
}

func parseSimpleLimit(part string) (int, int, bool) {
	fields := strings.Fields(part)
	if len(fields) != 1 && len(fields) != 3 {
		return 0, 0, false
	}
	limit, err := strconv.Atoi(fields[0])
	if err != nil || limit < 0 {
		return 0, 0, false
	}
	offset := 0
	if len(fields) == 3 {
		if !strings.EqualFold(fields[1], "offset") {
			return 0, 0, false
		}
		offset, err = strconv.Atoi(fields[2])
		if err != nil || offset < 0 {
			return 0, 0, false
		}
	}
	return limit, offset, true
}

func parseSimpleSelectConds(wherePart string) ([]simpleSelectCond, bool) {
	if strings.TrimSpace(wherePart) == "" {
		return nil, true
	}
	parts := splitFoldAND(wherePart)
	conds := make([]simpleSelectCond, 0, len(parts))
	param := 0
	for _, part := range parts {
		fields := strings.Fields(strings.TrimSpace(part))
		if len(fields) != 3 {
			return nil, false
		}
		col := catalog.Normalize(fields[0])
		if !isBareIdentifier(col) {
			return nil, false
		}
		op := fields[1]
		switch op {
		case "=", "!=", "<>", "<", "<=", ">", ">=":
		default:
			return nil, false
		}
		cond := simpleSelectCond{col: col, op: op}
		if fields[2] == "?" {
			cond.param = param
			cond.hasParam = true
			param++
		} else {
			lit, ok := parseSimpleLiteral(fields[2])
			if !ok {
				return nil, false
			}
			cond.literal = lit
		}
		conds = append(conds, cond)
	}
	return conds, true
}

func splitFoldAND(s string) []string {
	var out []string
	rest := s
	for {
		i := indexFold(rest, " and ")
		if i < 0 {
			out = append(out, rest)
			return out
		}
		out = append(out, rest[:i])
		rest = rest[i+len(" and "):]
	}
}

func parseSimpleLiteral(raw string) (any, bool) {
	if len(raw) >= 2 && raw[0] == '\'' && raw[len(raw)-1] == '\'' {
		return strings.ReplaceAll(raw[1:len(raw)-1], "''", "'"), true
	}
	if strings.EqualFold(raw, "null") {
		return nil, true
	}
	if i, err := strconv.ParseInt(raw, 10, 64); err == nil {
		return i, true
	}
	if f, err := strconv.ParseFloat(raw, 64); err == nil {
		return f, true
	}
	return nil, false
}

func simpleSelectProjectors(t *catalog.Table, cols []string, projectors []int) ([]int, bool) {
	projectors = projectors[:0]
	for _, col := range cols {
		if col == "rowid" || col == "_rowid_" || col == "oid" {
			projectors = append(projectors, -1)
			continue
		}
		if _, idx, ok := t.Column(col); !ok {
			return nil, false
		} else {
			projectors = append(projectors, idx)
			continue
		}
	}
	return projectors, true
}

func simpleSelectColumnsValid(t *catalog.Table, cols []string) bool {
	var projectors [8]int
	_, ok := simpleSelectProjectors(t, cols, projectors[:0])
	return ok
}

func appendSimpleSelectProjection(out []any, row rowVersion, projectors []int, cols []string) []any {
	for i, projector := range projectors {
		if projector < 0 {
			out = append(out, row.RowID)
			continue
		}
		if value, ok := row.positionalAt(projector); ok {
			out = append(out, value)
		} else {
			out = append(out, row.Values[cols[i]])
		}
	}
	return out
}

func simpleSelectCandidatePositions(s *persistedState, plan simpleSelectPlan, data *tableData, args []any) []int {
	if data.runtimeDeferred() {
		return nil
	}
	if p := simplePlanCompositePositions(s, plan, data, args); p != nil {
		return p
	}
	for _, cond := range plan.conds {
		if cond.op != "=" {
			continue
		}
		v, ok := simpleSelectCondValue(cond, args)
		if !ok {
			return []int{}
		}
		if positions, used := lookupSimpleSelectEquality(s, plan.table, data, cond.col, v); used {
			return positions
		}
	}
	col, start, end, ok := simpleSelectRange(plan.conds, args)
	if !ok {
		return nil
	}
	return rangeCandidatePositions(s, plan.table, data, col, start, end)
}

func simpleSelectEachCandidatePosition(s *persistedState, plan simpleSelectPlan, data *tableData, args []any, fn func(int) bool) bool {
	if data.runtimeDeferred() {
		return false
	}
	if p := simplePlanCompositePositions(s, plan, data, args); p != nil {
		for _, pos := range p {
			if !fn(pos) {
				break
			}
		}
		return true
	}
	for _, cond := range plan.conds {
		if cond.op != "=" {
			continue
		}
		v, ok := simpleSelectCondValue(cond, args)
		if !ok {
			return true
		}
		if used := eachSimpleSelectEquality(s, plan.table, data, cond.col, v, fn); used {
			return true
		}
	}
	col, start, end, ok := simpleSelectRange(plan.conds, args)
	if !ok {
		return false
	}
	return eachRangeCandidatePosition(s, plan.table, data, col, start, end, fn)
}

func eachRangeCandidatePosition(s *persistedState, table string, data *tableData, col string, start, end *rangeBound, fn func(int) bool) bool {
	t, _ := s.Catalog.Table(table)
	start, end = coerceBound(t, col, start), coerceBound(t, col, end)
	if isPrimaryKeyColumn(t, col) {
		lo, hi, ok := rowidRangeBoundsSuperset(start, end)
		if !ok {
			return false
		}
		return data.eachRangeRowID(lo, hi, fn)
	}
	idxName := usableIndexForColumn(s, table, col)
	if idxName == "" {
		return false
	}
	segs, ok := indexRangeSegments(start, end, columnCollation(t, col))
	if !ok {
		return false
	}
	return data.eachRangeSegmentPosition(idxName, segs, fn)
}

func simpleSelectOrderPositions(s *persistedState, plan simpleSelectPlan, data *tableData) []int {
	if data.runtimeDeferred() {
		return nil
	}
	t, _ := s.Catalog.Table(plan.table)
	col := plan.order.col
	if isPrimaryKeyColumn(t, col) {
		return data.rangeRowIDs(nil, nil)
	}
	idxName := usableIndexForColumn(s, plan.table, col)
	if idxName == "" || !data.indexOrderTrusted(idxName) {
		return nil
	}
	return data.orderedIndexPositions(idxName)
}

func simpleSelectOrderCompatible(s *persistedState, t *catalog.Table, data *tableData, plan simpleSelectPlan, args []any) bool {
	for _, cond := range plan.conds {
		if cond.col == plan.order.col && cond.op == "=" {
			return true
		}
	}
	col, _, _, ok := simpleSelectRange(plan.conds, args)
	if !ok || col != plan.order.col {
		return false
	}
	if isPrimaryKeyColumn(t, col) {
		return true
	}
	idx := usableIndexForColumn(s, plan.table, col)
	return idx != "" && data.indexOrderTrusted(idx)
}

func lookupSimpleSelectEquality(s *persistedState, table string, data *tableData, col string, val any) ([]int, bool) {
	if data.runtimeDeferred() {
		return nil, false
	}
	t, _ := s.Catalog.Table(table)
	if pk := integerPrimaryKeyColumn(t); pk == col || col == "rowid" || col == "_rowid_" || col == "oid" {
		id, ok := asInt(val)
		if !ok {
			return []int{}, true
		}
		pos, ok := data.lookupRowID(id)
		if !ok {
			return []int{}, true
		}
		return []int{pos}, true
	}
	idxName := equalityIndexForColumn(s, table, col)
	if idxName == "" {
		return nil, false
	}
	if val == nil {
		return []int{}, true // col = NULL is never true
	}
	return data.lookupEqual(t, col, idxName, val), true
}

func eachSimpleSelectEquality(s *persistedState, table string, data *tableData, col string, val any, fn func(int) bool) bool {
	t, _ := s.Catalog.Table(table)
	if pk := integerPrimaryKeyColumn(t); pk == col || col == "rowid" || col == "_rowid_" || col == "oid" {
		id, ok := asInt(val)
		if !ok {
			return true
		}
		if pos, ok := data.lookupRowID(id); ok {
			fn(pos)
		}
		return true
	}
	idxName := equalityIndexForColumn(s, table, col)
	if idxName == "" {
		return false
	}
	if val == nil {
		return true // col = NULL is never true
	}
	if c, _, found := t.Column(col); found && c.Type == catalog.Integer {
		switch v := val.(type) {
		case int64, int:
			// The common point lookup: an integer on an INTEGER column.
			data.eachIndexPositionBytes(idxName, runtimeIndexLookupKeyBytes(catalog.Index{Columns: []string{col}}, v), fn)
			return true
		}
	}
	data.eachEqual(t, col, idxName, val, fn)
	return true
}

func simpleSelectRange(conds []simpleSelectCond, args []any) (string, *rangeBound, *rangeBound, bool) {
	var col string
	var start, end *rangeBound
	for _, cond := range conds {
		switch cond.op {
		case "<", "<=", ">", ">=":
		default:
			continue
		}
		v, ok := simpleSelectCondValue(cond, args)
		if !ok {
			return "", nil, nil, false
		}
		if col == "" {
			col = cond.col
		} else if col != cond.col {
			return "", nil, nil, false
		}
		bound := &rangeBound{value: v, inclusive: cond.op == "<=" || cond.op == ">="}
		if cond.op == ">" || cond.op == ">=" {
			start = tighterStart(start, bound)
		} else {
			end = tighterEnd(end, bound)
		}
	}
	return col, start, end, col != ""
}

func simpleSelectMatches(t *catalog.Table, plan simpleSelectPlan, row rowVersion, args []any) bool {
	for _, cond := range plan.conds {
		right, ok := simpleSelectCondValue(cond, args)
		if !ok {
			return false
		}
		left := any(nil)
		if cond.col == "rowid" || cond.col == "_rowid_" || cond.col == "oid" {
			left = row.RowID
		} else {
			left = row.value(t, cond.col)
		}
		c, ok := compareSQLite(left, right, columnCollation(t, cond.col))
		if !ok {
			return false
		}
		switch cond.op {
		case "=":
			if c != 0 {
				return false
			}
		case "!=", "<>":
			if c == 0 {
				return false
			}
		case "<":
			if c >= 0 {
				return false
			}
		case "<=":
			if c > 0 {
				return false
			}
		case ">":
			if c <= 0 {
				return false
			}
		case ">=":
			if c < 0 {
				return false
			}
		}
	}
	return true
}

func applySimpleFlatLimit(rows []any, width, limit, offset int) []any {
	if width <= 0 {
		return rows
	}
	total := len(rows) / width
	if offset < 0 {
		offset = 0
	}
	if offset > total {
		offset = total
	}
	end := total
	if limit < total-offset { // written this way so offset+limit cannot overflow
		end = offset + limit
	}
	return rows[offset*width : end*width]
}

func reverseInts(values []int) {
	for i, j := 0, len(values)-1; i < j; i, j = i+1, j-1 {
		values[i], values[j] = values[j], values[i]
	}
}

func simpleSelectCondValue(cond simpleSelectCond, args []any) (any, bool) {
	if !cond.hasParam {
		return cond.literal, true
	}
	if cond.param < 0 || cond.param >= len(args) {
		return nil, false
	}
	return args[cond.param], true
}

func columnCollation(t *catalog.Table, col string) string {
	if t == nil {
		return "BINARY"
	}
	if c, _, ok := t.Column(col); ok && c.Collation != "" {
		return strings.ToUpper(c.Collation)
	}
	return "BINARY"
}

func hasFoldPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && strings.EqualFold(s[:len(prefix)], prefix)
}

func indexFold(s, needle string) int {
	return strings.Index(strings.ToLower(s), strings.ToLower(needle))
}

func queryRows(ctx context.Context, s *persistedState, query string, args ...any) (*Rows, error) {
	s.resetSubqueryCache()
	defer s.resetSubqueryCache()
	if rows, ok, err := queryPragma(s, query); ok || err != nil {
		return rows, err
	}
	// Validate the complete statement before considering text-based fast paths.
	// Those paths intentionally recognize only a subset of SELECT syntax and
	// can otherwise accept a valid prefix while silently ignoring trailing
	// tokens (for example, ORDER BY after LIMIT).
	if err := validateStatementCached(query); err != nil {
		// EXPLAIN QUERY PLAN is a SQLite-specific form supported by the
		// query-plan fast path but not yet represented by the SQL AST.
		if !hasFoldPrefix(strings.TrimSpace(query), "EXPLAIN QUERY PLAN") {
			return nil, err
		}
	}
	if !s.compositeRead {
		if rows, ok, err := queryPlan(s, query); ok {
			return rows, err
		}
		if rows, ok, err := execSimpleSelectPlan(s, query, args); ok || err != nil {
			return rows, err
		}
	}
	s.ensureRuntime()
	return withQueryStatement(query, func(stmt ast.Statement) (*Rows, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
		switch st := stmt.(type) {
		case *ast.SelectStmt:
			return execSelect(s, st, args)
		case *ast.ExplainStmt:
			return explain(st), nil
		default:
			return nil, fmt.Errorf("statement does not return rows in v1: %T", stmt)
		}
	})
}

func execCreateTable(s *persistedState, st *ast.CreateTableStmt, strict bool, rawSQL string) (Result, error) {
	name := qname(st.Table)
	if st.Select != nil {
		return execCreateTableAsSelect(s, st, rawSQL)
	}
	if st.IfNotExists {
		if _, ok := s.Catalog.Table(name); ok {
			return Result{}, nil
		}
	}
	strict = strict || st.Strict
	t := &catalog.Table{Name: name, Strict: strict, WithoutRowID: st.WithoutRowID, SQL: strings.TrimSpace(rawSQL)}
	seenPK := false
	for _, col := range st.Columns {
		typ, err := catalog.ParseType(string(col.Type.Name))
		if err != nil {
			return Result{}, err
		}
		decl := strings.ToUpper(string(col.Type.Name))
		if col.Type.Precision > 0 || col.Type.Scale > 0 {
			if col.Type.Scale > 0 {
				decl = fmt.Sprintf("%s(%d,%d)", decl, col.Type.Precision, col.Type.Scale)
			} else {
				decl = fmt.Sprintf("%s(%d)", decl, col.Type.Precision)
			}
		}
		if len(col.Type.EnumVals) > 0 {
			var vals []string
			for _, ev := range col.Type.EnumVals {
				vals = append(vals, string(ev))
			}
			decl = decl + "(" + strings.Join(vals, ",") + ")"
		}
		collation := columnCollationFromCreate(rawSQL, col.Name.Unquoted)
		if col.Collation != "" {
			collation = strings.ToUpper(strings.Trim(col.Collation, "\"'[]`"))
		}
		c := catalog.Column{
			Name:          catalog.Normalize(col.Name.Unquoted),
			Type:          typ,
			DeclType:      decl,
			NotNull:       col.NotNull || col.PrimaryKey,
			PrimaryKey:    col.PrimaryKey,
			Unique:        col.Unique,
			Collation:     collation,
			AutoIncrement: col.AutoIncrement || declBase(decl) == "SERIAL" || declBase(decl) == "BIGSERIAL",
		}
		if col.Generated != nil {
			c.Generated = exprToSQL(col.Generated.Expr)
			c.Stored = col.Generated.Stored
		}
		if col.Default != nil {
			v, err := evalExpr(col.Default, nil, &binder{})
			if err != nil {
				return Result{}, fmt.Errorf("invalid default for %s: %w", c.Name, err)
			}
			c.Default = applyAffinity(c, v)
			c.DefaultSQL = formatDefaultSQL(c.Default)
		}
		if col.Check != nil {
			c.Check = columnCheckFromCreate(rawSQL, col.Name.Unquoted)
		}
		if col.References != nil {
			refCols := make([]string, 0, len(col.References.Columns))
			for _, id := range col.References.Columns {
				refCols = append(refCols, catalog.Normalize(id.Unquoted))
			}
			if len(refCols) == 0 {
				refCols = []string{primaryKeyNamePlaceholder}
			}
			c.References = &catalog.ForeignKey{
				Columns:    []string{c.Name},
				RefTable:   qname(col.References.Table),
				RefColumns: refCols,
				OnDelete:   refAction(col.References.OnDelete),
				OnUpdate:   refAction(col.References.OnUpdate),
				Deferred:   col.References.Deferred,
			}
			t.ForeignKeys = append(t.ForeignKeys, *c.References)
		}
		if c.PrimaryKey {
			if seenPK {
				return Result{}, errors.New("multiple primary keys are not supported")
			}
			seenPK = true
			t.PrimaryKeyColumns = append(t.PrimaryKeyColumns, c.Name)
		}
		if strict && !strictDeclAllowed(c) {
			return Result{}, fmt.Errorf("unsupported STRICT column type: %s", c.DeclType)
		}
		t.Columns = append(t.Columns, c)
	}
	t.Checks = tableChecksFromCreate(rawSQL)
	for _, tc := range st.Constraints {
		if tc.Type != ast.PrimaryKeyConstraint && tc.Type != ast.UniqueConstraint && tc.Type != ast.ForeignKeyConstraint {
			continue
		}
		cols := make([]string, 0, len(tc.Columns))
		for _, c := range tc.Columns {
			cols = append(cols, catalog.Normalize(c.Name.Unquoted))
		}
		if tc.Type == ast.ForeignKeyConstraint {
			refCols := make([]string, 0, len(tc.RefCols))
			for _, id := range tc.RefCols {
				refCols = append(refCols, catalog.Normalize(id.Unquoted))
			}
			if len(refCols) == 0 {
				refCols = []string{primaryKeyNamePlaceholder}
			}
			t.ForeignKeys = append(t.ForeignKeys, catalog.ForeignKey{
				Columns:    cols,
				RefTable:   qname(tc.RefTable),
				RefColumns: refCols,
				OnDelete:   refAction(tc.OnDelete),
				OnUpdate:   refAction(tc.OnUpdate),
				Deferred:   tc.RefDeferred,
			})
			continue
		}
		if tc.Type == ast.PrimaryKeyConstraint {
			if seenPK {
				return Result{}, errors.New("multiple primary keys are not supported")
			}
			seenPK = true
			t.PrimaryKeyColumns = append(t.PrimaryKeyColumns, cols...)
			for _, c := range cols {
				col, i, ok := t.Column(c)
				if !ok {
					return Result{}, fmt.Errorf("unknown primary key column: %s", c)
				}
				col.PrimaryKey = true
				col.NotNull = true
				t.Columns[i] = col
			}
		}
		t.Indexes = append(t.Indexes, catalog.Index{Name: strings.Join(cols, "_") + "_idx", Columns: cols, Unique: tc.Type != ast.IndexConstraint})
	}
	if t.WithoutRowID && len(t.PrimaryKeyColumns) == 0 {
		return Result{}, errors.New("PRIMARY KEY missing on table " + name)
	}
	if err := s.Catalog.CreateTable(t, st.IfNotExists); err != nil {
		return Result{}, err
	}
	s.Pragmas.SchemaVer++
	s.Tables[catalog.Normalize(name)] = &tableData{Rows: rowStore{mgr: s.mgr}}
	s.Tables[catalog.Normalize(name)].rebuildRuntime(t)
	return Result{}, nil
}

func execCreateTableAsSelect(s *persistedState, st *ast.CreateTableStmt, rawSQL string) (Result, error) {
	name := qname(st.Table)
	rows, err := execSelect(s, st.Select, nil)
	if err != nil {
		return Result{}, err
	}
	t := &catalog.Table{Name: name, SQL: strings.TrimSpace(rawSQL)}
	for i, col := range rows.Columns {
		decl := ctasDeclType(s, st.Select, i)
		typ, _ := catalog.ParseType(decl)
		if decl == "" {
			typ = catalog.Any
		}
		t.Columns = append(t.Columns, catalog.Column{Name: catalog.Normalize(col), Type: typ, DeclType: decl, Collation: "BINARY"})
	}
	if err := s.Catalog.CreateTable(t, st.IfNotExists); err != nil {
		return Result{}, err
	}
	data := &tableData{Rows: rowStore{mgr: s.mgr}}
	s.Tables[catalog.Normalize(name)] = data
	for {
		values, ok := rows.Next()
		if !ok {
			break
		}
		row := make(map[string]any, len(t.Columns))
		for i, col := range t.Columns {
			if i < len(values) {
				row[col.Name] = values[i]
			}
		}
		rowid := t.NextRowID
		data.Rows.Append(storedRowVersion(t, rowid, row, s.NextTx))
		t.NextRowID++
	}
	data.rebuildRuntime(t)
	s.Pragmas.SchemaVer++
	return Result{RowsAffected: int64(data.Rows.Len())}, nil
}

func columnCollationFromCreate(rawSQL, colName string) string {
	defs := tableDefinitionParts(rawSQL)
	needle := catalog.Normalize(strings.Trim(colName, `"'[]`))
	for _, def := range defs {
		fields := strings.Fields(def)
		if len(fields) < 3 || catalog.Normalize(strings.Trim(fields[0], `"'[]`)) != needle {
			continue
		}
		for i := 1; i+1 < len(fields); i++ {
			if strings.EqualFold(fields[i], "collate") {
				switch strings.ToUpper(strings.Trim(fields[i+1], `"'[]`)) {
				case "NOCASE":
					return "NOCASE"
				case "RTRIM":
					return "RTRIM"
				default:
					return "BINARY"
				}
			}
		}
	}
	return "BINARY"
}

func columnCheckFromCreate(rawSQL, colName string) string {
	defs := tableDefinitionParts(rawSQL)
	needle := catalog.Normalize(strings.Trim(colName, `"'[]`))
	for _, def := range defs {
		fields := strings.Fields(def)
		if len(fields) == 0 || catalog.Normalize(strings.Trim(fields[0], `"'[]`)) != needle {
			continue
		}
		return firstCheckExpression(def)
	}
	return ""
}

func tableChecksFromCreate(rawSQL string) []string {
	var checks []string
	for _, def := range tableDefinitionParts(rawSQL) {
		fields := strings.Fields(def)
		if len(fields) == 0 {
			continue
		}
		head := strings.ToLower(strings.Trim(fields[0], `"'[]`))
		if head != "check" && head != "constraint" {
			continue
		}
		if check := firstCheckExpression(def); check != "" {
			checks = append(checks, check)
		}
	}
	return checks
}

func firstCheckExpression(def string) string {
	lower := strings.ToLower(def)
	idx := strings.Index(lower, "check")
	if idx < 0 {
		return ""
	}
	open := strings.Index(def[idx:], "(")
	if open < 0 {
		return ""
	}
	open += idx
	depth := 0
	inQuote := rune(0)
	for i, r := range def[open:] {
		pos := open + i
		if inQuote != 0 {
			if r == inQuote {
				inQuote = 0
			}
			continue
		}
		switch r {
		case '\'', '"':
			inQuote = r
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return strings.TrimSpace(def[open+1 : pos])
			}
		}
	}
	return ""
}

func tableDefinitionParts(rawSQL string) []string {
	start := strings.Index(rawSQL, "(")
	end := strings.LastIndex(rawSQL, ")")
	if start < 0 || end <= start {
		return nil
	}
	body := rawSQL[start+1 : end]
	var parts []string
	depth := 0
	inQuote := rune(0)
	last := 0
	for i, r := range body {
		if inQuote != 0 {
			if r == inQuote {
				inQuote = 0
			}
			continue
		}
		switch r {
		case '\'', '"':
			inQuote = r
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				parts = append(parts, strings.TrimSpace(body[last:i]))
				last = i + 1
			}
		}
	}
	parts = append(parts, strings.TrimSpace(body[last:]))
	return parts
}

func ctasDeclType(s *persistedState, sel *ast.SelectStmt, idx int) string {
	if sel == nil || idx < 0 || idx >= len(sel.Columns) {
		return ""
	}
	name := exprColumnName(sel.Columns[idx].Expr)
	if name == "" {
		return ""
	}
	for _, ref := range sel.From {
		if simple, ok := ref.(*ast.SimpleTable); ok {
			t, ok := s.Catalog.Table(qname(simple.Name))
			if !ok {
				continue
			}
			if col, _, ok := t.Column(name); ok {
				switch col.Type {
				case catalog.Integer:
					return "INT"
				case catalog.Real:
					return "REAL"
				case catalog.Text:
					return "TEXT"
				case catalog.Numeric:
					return "NUM"
				case catalog.Blob:
					return ""
				default:
					return col.DeclType
				}
			}
		}
	}
	return ""
}

func execCreateView(s *persistedState, st *ast.CreateViewStmt, rawSQL string) (Result, error) {
	name := qname(st.Name)
	selectSQL := selectSQLFromCreateView(rawSQL)
	if strings.TrimSpace(selectSQL) == "" {
		return Result{}, errors.New("invalid CREATE VIEW")
	}
	cols, err := inferViewColumns(s, st)
	if err != nil {
		return Result{}, err
	}
	view := &catalog.View{
		Name:      name,
		Columns:   cols,
		SQL:       strings.TrimSpace(rawSQL),
		SelectSQL: selectSQL,
	}
	if err := s.Catalog.CreateView(view, st.OrReplace); err != nil {
		return Result{}, err
	}
	s.Pragmas.SchemaVer++
	return Result{}, nil
}

func inferViewColumns(s *persistedState, st *ast.CreateViewStmt) ([]catalog.Column, error) {
	// A view may start with WITH: its common table expressions must exist while
	// the FROM clause is resolved, or "x" in FROM x is an unknown table.
	restore, err := materializeCTEs(s, st.Select.With, nil)
	if err != nil {
		return nil, err
	}
	defer restore()
	tables, _, err := buildRowSet(s, st.Select.From)
	if err != nil {
		return nil, err
	}
	names, _, err := selectList(tables, st.Select.Columns)
	if err != nil {
		return nil, err
	}
	if len(st.Columns) > 0 {
		names = names[:0]
		for _, id := range st.Columns {
			names = append(names, catalog.Normalize(id.Unquoted))
		}
	}
	cols := make([]catalog.Column, 0, len(names))
	for _, name := range names {
		cols = append(cols, catalog.Column{Name: catalog.Normalize(name), Type: catalog.Any, DeclType: "ANY"})
	}
	return cols, nil
}

// selectSQLFromCreateView returns the SELECT of a CREATE VIEW statement: the
// text after the first AS that is outside parentheses and follows the view
// name. It is found by tokenizing, not by searching for " as ", so an AS followed
// by a newline or tabs (how multi-line SQL is written) is recognised and an "as"
// inside the select list or the column list is not mistaken for it.
func selectSQLFromCreateView(rawSQL string) string {
	q := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(rawSQL), ";"))
	lx := lexer.NewString(q)
	sawView, depth := false, 0
	for {
		t := lx.Next()
		if t.Type == lexer.EOF {
			return ""
		}
		raw := string(t.Raw)
		switch {
		case raw == "(":
			depth++
		case raw == ")":
			if depth > 0 {
				depth--
			}
		case !sawView:
			sawView = strings.EqualFold(raw, "view")
		case depth == 0 && strings.EqualFold(raw, "as"):
			next := lx.Next()
			if next.Type == lexer.EOF {
				return ""
			}
			return strings.TrimSpace(q[next.Pos:])
		}
	}
}

func execDropTable(s *persistedState, st *ast.DropTableStmt, rawSQL string) (Result, error) {
	droppedVirtual := map[string]bool{}
	for _, t := range st.Tables {
		if _, ok := hasVirtualTables(s, qname(t)); ok {
			if err := execDropVirtualTable(s, qname(t)); err != nil {
				return Result{}, err
			}
			droppedVirtual[catalog.Normalize(qname(t))] = true
		}
	}
	if isDropViewSQL(rawSQL) {
		for _, view := range st.Tables {
			if err := s.Catalog.DropView(qname(view), st.IfExists); err != nil {
				return Result{}, err
			}
			s.Pragmas.SchemaVer++
		}
		return Result{}, nil
	}
	for _, table := range st.Tables {
		name := catalog.Normalize(qname(table))
		if droppedVirtual[name] {
			continue // a virtual table is gone with its shadow tables
		}
		if err := s.Catalog.DropTable(name, st.IfExists); err != nil {
			return Result{}, err
		}
		s.Pragmas.SchemaVer++
		delete(s.Tables, name)
	}
	return Result{}, nil
}

// renameTableReferences points triggers and foreign keys at a renamed table.
// Foreign keys are copied first: states share them.
func renameTableReferences(s *persistedState, from, to string) {
	for _, tr := range s.Catalog.Triggers {
		if tr.Table == from {
			tr.Table = to
		}
	}
	for _, t := range s.Catalog.Tables {
		for i, fk := range t.ForeignKeys {
			if catalog.Normalize(fk.RefTable) != from {
				continue
			}
			t.ForeignKeys = append([]catalog.ForeignKey(nil), t.ForeignKeys...)
			t.ForeignKeys[i].RefTable = to
		}
		for i, col := range t.Columns {
			if col.References != nil && catalog.Normalize(col.References.RefTable) == from {
				ref := *col.References
				ref.RefTable = to
				t.Columns[i].References = &ref
			}
		}
	}
}

func isDropViewSQL(query string) bool {
	q := strings.ToLower(strings.TrimSpace(query))
	return strings.HasPrefix(q, "drop view ") || strings.HasPrefix(q, "drop materialized view ")
}

func execManualDropView(s *persistedState, query string) (Result, bool, error) {
	q := strings.TrimSpace(strings.TrimSuffix(query, ";"))
	lower := strings.ToLower(q)
	prefix := "drop view "
	if !strings.HasPrefix(lower, prefix) {
		return Result{}, false, nil
	}
	rest := strings.TrimSpace(q[len(prefix):])
	ifExists := false
	if strings.HasPrefix(strings.ToLower(rest), "if exists ") {
		ifExists = true
		rest = strings.TrimSpace(rest[len("if exists "):])
	}
	if rest == "" || strings.Contains(rest, ",") {
		return Result{}, true, errors.New("invalid DROP VIEW")
	}
	name := strings.Trim(rest, `"'`)
	if err := s.Catalog.DropView(name, ifExists); err != nil {
		return Result{}, true, err
	}
	s.Pragmas.SchemaVer++
	return Result{}, true, nil
}

func execCreateIndex(s *persistedState, st *ast.CreateIndexStmt, rawSQL string) (Result, error) {
	t, ok := s.Catalog.Table(qname(st.Table))
	if !ok {
		return Result{}, fmt.Errorf("table does not exist: %s", qname(st.Table))
	}
	idxName := catalog.Normalize(st.Name.Unquoted)
	if _, ok := catalogIndexByName(s, idxName); ok {
		if st.IfNotExists {
			return Result{}, nil
		}
		return Result{}, fmt.Errorf("index already exists: %s", st.Name.Unquoted)
	}
	cols := make([]string, 0, len(st.Columns))
	for _, c := range st.Columns {
		name := catalog.Normalize(c.Name.Unquoted)
		if _, _, ok := t.Column(name); !ok {
			return Result{}, fmt.Errorf("unknown index column: %s", name)
		}
		cols = append(cols, name)
	}
	where := partialIndexWhereClause(rawSQL)
	idx := catalog.Index{Name: idxName, Columns: cols, Unique: st.Type == ast.UniqueConstraint, SQL: strings.TrimSpace(rawSQL), Where: where, Partial: where != ""}
	if idx.Unique {
		if err := validateUniqueIndexExisting(s, t, s.Tables[t.Name], idx); err != nil {
			return Result{}, err
		}
	}
	t.Indexes = append(t.Indexes, idx)
	if data := s.Tables[t.Name]; data != nil {
		data.rebuildRuntime(t)
	}
	t.SchemaVers++
	s.Pragmas.SchemaVer++
	return Result{}, nil
}

func partialIndexWhereClause(query string) string {
	onAt := indexFold(query, " on ")
	if onAt < 0 {
		return ""
	}
	afterOn := query[onAt+len(" on "):]
	openRel := strings.IndexByte(afterOn, '(')
	if openRel < 0 {
		return ""
	}
	depth := 0
	var quote byte
	closeAt := -1
	for i := openRel; i < len(afterOn); i++ {
		c := afterOn[i]
		if quote != 0 {
			if c == quote {
				if i+1 < len(afterOn) && afterOn[i+1] == quote {
					i++
				} else {
					quote = 0
				}
			}
			continue
		}
		switch c {
		case '\'', '"', '`':
			quote = c
		case '[':
			quote = ']'
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				closeAt = i
				i = len(afterOn)
			}
		}
	}
	if closeAt < 0 {
		return ""
	}
	tail := strings.TrimSpace(afterOn[closeAt+1:])
	if len(tail) >= len("where ") && strings.EqualFold(tail[:len("where ")], "where ") {
		return strings.TrimSpace(tail[len("where "):])
	}
	return ""
}

func execManualCreateIndex(s *persistedState, query string) (Result, bool, error) {
	q := strings.TrimSpace(strings.TrimSuffix(query, ";"))
	lower := strings.ToLower(q)
	if !strings.HasPrefix(lower, "create index ") && !strings.HasPrefix(lower, "create unique index ") {
		return Result{}, false, nil
	}
	unique := strings.HasPrefix(lower, "create unique index ")
	rest := strings.TrimSpace(q[len("create index "):])
	if unique {
		rest = strings.TrimSpace(q[len("create unique index "):])
	}
	ifNotExists := false
	if strings.HasPrefix(strings.ToLower(rest), "if not exists ") {
		ifNotExists = true
		rest = strings.TrimSpace(rest[len("if not exists "):])
	}
	parts := strings.SplitN(rest, " on ", 2)
	if len(parts) != 2 {
		parts = strings.SplitN(rest, " ON ", 2)
	}
	if len(parts) != 2 {
		return Result{}, true, errors.New("invalid CREATE INDEX")
	}
	idxName := catalog.Normalize(parts[0])
	if _, ok := catalogIndexByName(s, idxName); ok {
		if ifNotExists {
			return Result{}, true, nil
		}
		return Result{}, true, fmt.Errorf("index already exists: %s", idxName)
	}
	afterOn := strings.TrimSpace(parts[1])
	open := strings.Index(afterOn, "(")
	close := strings.LastIndex(afterOn, ")")
	if open < 0 || close < open {
		return Result{}, true, errors.New("invalid CREATE INDEX columns")
	}
	tableName := catalog.Normalize(strings.TrimSpace(afterOn[:open]))
	expr := strings.TrimSpace(afterOn[open+1 : close])
	where := strings.TrimSpace(afterOn[close+1:])
	if strings.HasPrefix(strings.ToLower(where), "where ") {
		where = strings.TrimSpace(where[len("where "):])
	} else {
		where = ""
	}
	t, ok := s.Catalog.Table(tableName)
	if !ok {
		return Result{}, true, fmt.Errorf("table does not exist: %s", tableName)
	}
	idx := catalog.Index{Name: idxName, Unique: unique, SQL: q, Expression: expr, Where: where, Partial: where != ""}
	if isBareIdentifier(expr) {
		idx.Columns = []string{catalog.Normalize(expr)}
	}
	if idx.Unique && len(idx.Columns) > 0 {
		if err := validateUniqueIndexExisting(s, t, s.Tables[t.Name], idx); err != nil {
			return Result{}, true, err
		}
	}
	t.Indexes = append(t.Indexes, idx)
	if data := s.Tables[t.Name]; data != nil {
		data.rebuildRuntime(t)
	}
	t.SchemaVers++
	s.Pragmas.SchemaVer++
	return Result{}, true, nil
}

func catalogIndexByName(s *persistedState, name string) (catalog.Index, bool) {
	name = catalog.Normalize(name)
	for _, t := range s.Catalog.Tables {
		for _, idx := range t.Indexes {
			if catalog.Normalize(idx.Name) == name {
				return idx, true
			}
		}
	}
	return catalog.Index{}, false
}

func partialIndexIncludesRow(s *persistedState, idx catalog.Index, values map[string]any) (bool, error) {
	if !idx.Partial || strings.TrimSpace(idx.Where) == "" {
		return true, nil
	}
	// The predicate is parsed once and reused for every row it is tested on.
	where, giveBack, err := borrowExpr(idx.Where)
	if err != nil {
		return false, fmt.Errorf("parse partial index predicate %s: %w", idx.Name, err)
	}
	defer giveBack()
	return matchWhereState(s, where, values, &binder{})
}

func validateUniqueIndexExisting(s *persistedState, t *catalog.Table, data *tableData, idx catalog.Index) error {
	if t == nil || data == nil || !idx.Unique || len(idx.Columns) == 0 {
		return nil
	}
	for i := range data.Rows.Len() {
		left := data.Rows.At(i)
		if left.Deleted != 0 {
			continue
		}
		leftIncluded, err := partialIndexIncludesRow(s, idx, rowValuesOf(t, left))
		if err != nil {
			return err
		}
		if !leftIncluded {
			continue
		}
		for j := i + 1; j < data.Rows.Len(); j++ {
			right := data.Rows.At(j)
			if right.Deleted != 0 {
				continue
			}
			rightIncluded, err := partialIndexIncludesRow(s, idx, rowValuesOf(t, right))
			if err != nil {
				return err
			}
			if !rightIncluded {
				continue
			}
			same := true
			for _, col := range idx.Columns {
				same = same && valuesEqual(left.value(t, col), right.value(t, col), columnCollation(t, col))
			}
			if same {
				return fmt.Errorf("unique constraint failed: %s.%s", t.Name, idx.Name)
			}
		}
	}
	return nil
}

func isBareIdentifier(s string) bool {
	if s == "" {
		return false
	}
	for i, r := range s {
		if !(r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || i > 0 && r >= '0' && r <= '9') {
			return false
		}
	}
	return true
}

func execDropIndex(s *persistedState, st *ast.DropIndexStmt) (Result, error) {
	for _, t := range s.Catalog.Tables {
		for i, idx := range t.Indexes {
			if catalog.Normalize(idx.Name) == catalog.Normalize(st.Name.Unquoted) {
				t.Indexes = append(t.Indexes[:i], t.Indexes[i+1:]...)
				if data := s.Tables[t.Name]; data != nil {
					data.rebuildRuntime(t)
				}
				t.SchemaVers++
				s.Pragmas.SchemaVer++
				return Result{}, nil
			}
		}
	}
	if st.IfExists {
		return Result{}, nil
	}
	return Result{}, fmt.Errorf("index does not exist: %s", st.Name.Unquoted)
}

func refAction(a ast.RefAction) string {
	switch a {
	case ast.Cascade:
		return "cascade"
	case ast.SetNull:
		return "set null"
	case ast.SetDefault:
		return "set default"
	case ast.Restrict:
		return "restrict"
	default:
		return "no action"
	}
}

func execAlterTable(s *persistedState, st *ast.AlterTableStmt) (Result, error) {
	name := qname(st.Table)
	t, ok := s.Catalog.Table(name)
	if !ok {
		return Result{}, fmt.Errorf("table does not exist: %s", name)
	}
	for _, cmd := range st.Cmds {
		switch c := cmd.(type) {
		case *ast.AddColumnCmd:
			if _, _, ok := t.Column(c.Col.Name.Unquoted); ok {
				return Result{}, fmt.Errorf("duplicate column: %s", c.Col.Name.Unquoted)
			}
			typ, err := catalog.ParseType(string(c.Col.Type.Name))
			if err != nil {
				return Result{}, err
			}
			col := catalog.Column{Name: catalog.Normalize(c.Col.Name.Unquoted), Type: typ, DeclType: strings.ToUpper(string(c.Col.Type.Name)), NotNull: c.Col.NotNull, Collation: "BINARY"}
			if c.Col.Default != nil {
				v, err := evalExpr(c.Col.Default, nil, &binder{})
				if err != nil {
					return Result{}, err
				}
				col.Default = applyAffinity(col, v)
				col.DefaultSQL = formatDefaultSQL(col.Default)
			}
			t.Columns = append(t.Columns, col)
			for i := range s.Tables[t.Name].Rows.Len() {
				s.Tables[t.Name].copyRow(i)
				row := s.Tables[t.Name].Rows.Ref(i)
				if row.Values != nil {
					row.Values[col.Name] = col.Default
				}
				row.Pos = append(row.Pos, col.Default)
			}
		case *ast.AlterColumnCmd:
			colName := catalog.Normalize(c.Name.Unquoted)
			_, colIdx, ok := t.Column(colName)
			if !ok {
				return Result{}, fmt.Errorf("no such column: %s", colName)
			}
			switch strings.ToLower(string(c.Action)) {
			case "rename":
				id, ok := c.Expr.(*ast.Ident)
				if !ok {
					return Result{}, errors.New("RENAME COLUMN requires a new column name")
				}
				newCol := catalog.Normalize(id.Unquoted)
				if newCol != colName {
					if _, _, dup := t.Column(newCol); dup {
						return Result{}, fmt.Errorf("duplicate column: %s", newCol)
					}
					t.Columns[colIdx].Name = newCol
					for i := range t.Indexes {
						for j := range t.Indexes[i].Columns {
							if t.Indexes[i].Columns[j] == colName {
								t.Indexes[i].Columns[j] = newCol
							}
						}
					}
					for i := range t.PrimaryKeyColumns {
						if t.PrimaryKeyColumns[i] == colName {
							t.PrimaryKeyColumns[i] = newCol
						}
					}
					for i := range t.ForeignKeys {
						for j := range t.ForeignKeys[i].Columns {
							if t.ForeignKeys[i].Columns[j] == colName {
								t.ForeignKeys[i].Columns[j] = newCol
							}
						}
					}
					if data := s.Tables[t.Name]; data != nil {
						for ri := range data.Rows.Len() {
							data.copyRow(ri)
							row := data.Rows.Ref(ri)
							if row.Values != nil {
								if v, exists := row.Values[colName]; exists {
									delete(row.Values, colName)
									row.Values[newCol] = v
								}
							}
						}
					}
				}
			case "set":
				if c.Expr == nil {
					// ALTER COLUMN ... SET NOT NULL
					t.Columns[colIdx].NotNull = true
					break
				}
				v, err := evalExpr(c.Expr, nil, &binder{})
				if err != nil {
					return Result{}, err
				}
				col := t.Columns[colIdx]
				col.Default = applyAffinity(col, v)
				col.DefaultSQL = formatDefaultSQL(col.Default)
				t.Columns[colIdx] = col
			case "set_not_null":
				t.Columns[colIdx].NotNull = true
			case "drop_default":
				t.Columns[colIdx].Default = nil
				t.Columns[colIdx].DefaultSQL = ""
			case "drop_not_null":
				t.Columns[colIdx].NotNull = false
			case "drop":
				t.Columns[colIdx].Default = nil
				t.Columns[colIdx].DefaultSQL = ""
			default:
				return Result{}, fmt.Errorf("unsupported ALTER COLUMN action: %q", string(c.Action))
			}
		case *ast.RenameTableCmd:
			newName := qname(c.NewName)
			if _, taken := s.Catalog.Table(newName); taken {
				return Result{}, fmt.Errorf("table already exists: %s", newName)
			}
			if _, taken := s.Catalog.Views[newName]; taken {
				return Result{}, fmt.Errorf("view already exists: %s", newName)
			}
			renameTableReferences(s, t.Name, newName)
			delete(s.Catalog.Tables, t.Name)
			s.Catalog.Tables[newName] = t
			s.Tables[newName] = s.Tables[t.Name]
			delete(s.Tables, t.Name)
			t.Name = newName
		case *ast.DropColumnCmd:
			name := catalog.Normalize(c.Name.Unquoted)
			_, idx, ok := t.Column(name)
			if !ok {
				return Result{}, fmt.Errorf("no such column: %s", name)
			}
			if t.Columns[idx].PrimaryKey {
				return Result{}, errors.New("cannot drop primary key column")
			}
			t.Columns = append(t.Columns[:idx], t.Columns[idx+1:]...)
			for i := range t.Indexes {
				t.Indexes[i].Columns = removeString(t.Indexes[i].Columns, name)
			}
			for i := range t.ForeignKeys {
				t.ForeignKeys[i].Columns = removeString(t.ForeignKeys[i].Columns, name)
			}
			for i := range s.Tables[t.Name].Rows.Len() {
				s.Tables[t.Name].copyRow(i)
				row := s.Tables[t.Name].Rows.Ref(i)
				if row.Values != nil {
					delete(row.Values, name)
				}
				if idx < len(row.Pos) {
					row.Pos = append(row.Pos[:idx], row.Pos[idx+1:]...)
				}
			}
		default:
			return Result{}, fmt.Errorf("unsupported ALTER TABLE command: %T", cmd)
		}
	}
	t.SchemaVers++
	s.Pragmas.SchemaVer++
	if data := s.Tables[t.Name]; data != nil {
		data.rebuildRuntime(t)
	}
	return Result{}, nil
}

func removeString(values []string, target string) []string {
	out := values[:0]
	for _, value := range values {
		if value != target {
			out = append(out, value)
		}
	}
	return out
}

// viewRowsMaterialize reads the rows a view currently exposes.
// execViewSelect runs a view's stored SELECT. A view may begin with WITH, and
// its common table expressions must be visible while the SELECT runs.
func execViewSelect(s *persistedState, sel *ast.SelectStmt) (*isql.Rows, error) {
	restore, err := materializeCTEs(s, sel.With, nil)
	if err != nil {
		return nil, err
	}
	defer restore()
	return execSelectGeneric(s, sel, nil)
}

func viewRowsMaterialize(s *persistedState, name string) ([]string, []map[string]any, error) {
	view, ok := s.Catalog.View(name)
	if !ok {
		return nil, nil, fmt.Errorf("no such view: %s", name)
	}
	s.ensureRuntime()
	stmt, release, err := parseViewSelectStatement(view.SelectSQL)
	defer release()
	if err != nil {
		return nil, nil, err
	}
	sel, ok := stmt.(*ast.SelectStmt)
	if !ok {
		return nil, nil, fmt.Errorf("view is not a SELECT: %s", view.Name)
	}
	rows, err := execViewSelect(s, sel)
	if err != nil {
		return nil, nil, err
	}
	cols := make([]string, 0, len(view.Columns))
	for _, c := range view.Columns {
		cols = append(cols, c.Name)
	}
	if len(cols) == 0 {
		cols = append(cols, rows.Columns...)
	}
	var out []map[string]any
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		m := make(map[string]any, len(cols))
		for i, c := range cols {
			if i < len(row) {
				m[c] = row[i]
			}
		}
		out = append(out, m)
	}
	return cols, out, nil
}

// execViewInsteadOfUpdate applies an UPDATE to a view by firing its INSTEAD OF
// trigger for each exposed row the WHERE clause matches.
func execViewInsteadOfUpdate(s *persistedState, st *ast.UpdateStmt, name string, args []any) (Result, error) {
	cols, rows, err := viewRowsMaterialize(s, name)
	if err != nil {
		return Result{}, err
	}
	bind := binder{args: args}
	var affected int64
	for _, row := range rows {
		whereBind := bind
		ok, err := matchWhereState(s, st.Where, row, &whereBind)
		if err != nil {
			return Result{}, err
		}
		if !ok {
			continue
		}
		next := make(map[string]any, len(row))
		for k, v := range row {
			next[k] = v
		}
		setBind := binder{args: args}
		for _, asn := range st.Set {
			col := catalog.Normalize(asn.Column.Unquoted)
			v, err := evalExprState(s, asn.Value, next, &setBind)
			if err != nil {
				return Result{}, err
			}
			next[col] = v
		}
		if _, err := fireInsteadOf(s, name, "update", row, next); err != nil {
			return Result{}, err
		}
		affected++
	}
	_ = cols
	return Result{RowsAffected: affected}, nil
}

// execViewInsteadOfDelete applies a DELETE to a view by firing its INSTEAD OF
// trigger for each exposed row the WHERE clause matches.
func execViewInsteadOfDelete(s *persistedState, st *ast.DeleteStmt, name string, args []any) (Result, error) {
	_, rows, err := viewRowsMaterialize(s, name)
	if err != nil {
		return Result{}, err
	}
	bind := binder{args: args}
	var affected int64
	for _, row := range rows {
		whereBind := bind
		ok, err := matchWhereState(s, st.Where, row, &whereBind)
		if err != nil {
			return Result{}, err
		}
		if !ok {
			continue
		}
		if _, err := fireInsteadOf(s, name, "delete", row, nil); err != nil {
			return Result{}, err
		}
		affected++
	}
	return Result{RowsAffected: affected}, nil
}

// execInsertInsteadOf applies an INSERT to a view by firing its INSTEAD OF
// trigger once per proposed row.
func execInsertInsteadOf(s *persistedState, st *ast.InsertStmt, t *catalog.Table, cols []catalog.Column, args []any) (Result, error) {
	buildRow := func(values []any) (map[string]any, error) {
		if len(values) != len(cols) {
			return nil, errors.New("insert column/value count mismatch")
		}
		row := make(map[string]any, len(t.Columns))
		for _, col := range t.Columns {
			row[col.Name] = col.Default
		}
		for i, v := range values {
			cv, err := coerce(cols[i], v, t.Strict)
			if err != nil {
				return nil, err
			}
			row[cols[i].Name] = cv
		}
		return row, nil
	}
	var affected int64
	emit := func(values []any) error {
		row, err := buildRow(values)
		if err != nil {
			return err
		}
		if _, err := fireInsteadOf(s, t.Name, "insert", nil, row); err != nil {
			return err
		}
		affected++
		return nil
	}
	if st.Select != nil {
		rows, err := execSelect(s, st.Select, args)
		if err != nil {
			return Result{}, err
		}
		for {
			values, ok := rows.Next()
			if !ok {
				break
			}
			if err := emit(values); err != nil {
				return Result{}, err
			}
		}
		return Result{RowsAffected: affected}, nil
	}
	if st.ValuesExpr != nil {
		expanded, err := expandInsertValuesExpr(s, st.ValuesExpr, args, cols)
		if err != nil {
			return Result{}, err
		}
		for _, values := range expanded {
			if err := emit(values); err != nil {
				return Result{}, err
			}
		}
		return Result{RowsAffected: affected}, nil
	}
	for _, valueExprs := range st.Values {
		values := make([]any, 0, len(valueExprs))
		b := binder{args: args}
		for _, e := range valueExprs {
			v, err := evalExpr(e, nil, &b)
			if err != nil {
				return Result{}, err
			}
			values = append(values, v)
		}
		if err := emit(values); err != nil {
			return Result{}, err
		}
	}
	return Result{RowsAffected: affected}, nil
}

func execInsert(s *persistedState, st *ast.InsertStmt, args []any) (Result, error) {
	defer withStmtArgs(s, args)()
	if st.With != nil {
		// WITH ... INSERT/UPDATE/DELETE: the CTEs are visible to the
		// statement's subqueries, FROM clause and source SELECT.
		restore, err := materializeCTEs(s, st.With, args)
		if err != nil {
			return Result{}, err
		}
		defer restore()
	}
	name := qname(st.Table)
	if vt, ok := hasVirtualTables(s, name); ok {
		return execVTabInsert(s, st, vt, args)
	}
	insteadOf := insteadOfTrigger(s, name, "insert")
	t, data, err := tableForWrite(s, name)
	if err != nil {
		if insteadOf {
			if view, ok := s.Catalog.View(name); ok {
				t = &catalog.Table{Name: view.Name, Columns: view.Columns}
				data = &tableData{}
			} else {
				return Result{}, err
			}
		} else {
			return Result{}, err
		}
	}
	cols := make([]catalog.Column, 0, len(st.Columns))
	if len(st.Columns) == 0 {
		cols = append(cols, t.Columns...)
	} else {
		for _, id := range st.Columns {
			col, _, ok := t.Column(id.Unquoted)
			if !ok {
				return Result{}, fmt.Errorf("unknown column: %s", id.Unquoted)
			}
			cols = append(cols, col)
		}
	}
	// A view with an INSTEAD OF trigger has no base rows of its own; the
	// trigger program performs the real work, so build the proposed row and
	// hand it over.
	if insteadOf {
		return execInsertInsteadOf(s, st, t, cols, args)
	}
	var affected int64
	var last int64
	var insert func(row map[string]any) (bool, int64, error)
	insertValues := func(values []any) (bool, int64, error) {
		if len(values) != len(cols) {
			return false, 0, errors.New("insert column/value count mismatch")
		}
		row := make(map[string]any, len(t.Columns))
		for _, col := range t.Columns {
			row[col.Name] = col.Default
		}
		for i, v := range values {
			cv, err := coerce(cols[i], v, t.Strict)
			if err != nil {
				return false, 0, err
			}
			row[cols[i].Name] = cv
		}
		return insert(row)
	}
	insert = func(row map[string]any) (bool, int64, error) {
		if proceed, err := beforeRowChange(s, t.Name, "insert", nil, nil, row); err != nil {
			return false, 0, err
		} else if !proceed {
			return false, 0, nil
		}
		rowid := t.NextRowID
		if pk := integerPrimaryKeyColumn(t); pk != "" {
			if row[pk] == nil && !t.WithoutRowID {
				row[pk] = rowid
			} else if id, ok := asInt(row[pk]); ok {
				rowid = id
			}
		}
		if err := validateRow(s, t, data, row, noRow); err != nil {
			if st.Replace {
				if !deleteReplaceConflicts(s, t, data, row) {
					data.rebuildRuntime(t)
				}
			} else if st.Ignore {
				return false, 0, nil
			} else if len(st.OnConflictUpdate) == 0 && !st.OnConflictDoNothing {
				return false, 0, err
			} else {
				// An ON CONFLICT clause answers only unique-constraint violations
				// (never NOT NULL or CHECK failures), and only the ones SQLite
				// would route to it; see upsertRow.
				vs, verr := violations(s, t, data, row)
				if verr != nil {
					return false, 0, verr
				}
				pos, applies := upsertRow(vs, st.OnConflictTarget)
				if !applies {
					return false, 0, err
				}
				if st.OnConflictDoNothing {
					return false, 0, nil
				}
				applied, err := applyUpsert(s, t, data, pos, row, st.OnConflictUpdate, st.OnConflictWhere, st.Returning, args)
				if err != nil {
					return false, 0, err
				}
				return applied, 0, nil
			}
		}
		if st.Replace {
			if err := validateRow(s, t, data, row, noRow); err != nil {
				return false, 0, err
			}
		}
		data.Rows.Append(storedRowVersion(t, rowid, row, s.NextTx))
		if rowid >= t.NextRowID {
			t.NextRowID = rowid + 1
		}
		data.addRuntime(t, data.Rows.Len()-1)
		if err := afterRowChange(s, t.Name, "insert", nil, nil, row); err != nil {
			return false, 0, err
		}
		collectReturning(s, t, st.Returning, row, rowid)
		return true, rowid, nil
	}
	if st.DefaultValues {
		row := make(map[string]any, len(t.Columns))
		for _, col := range t.Columns {
			row[col.Name] = col.Default
		}
		ok, rowid, err := insert(row)
		if err != nil {
			return Result{}, err
		}
		if ok {
			affected = 1
			last = rowid
		}
		return Result{RowsAffected: affected, LastInsertID: last}, nil
	}
	if st.Select != nil {
		rows, err := execSelect(s, st.Select, args)
		if err != nil {
			return Result{}, err
		}
		for {
			values, ok := rows.Next()
			if !ok {
				break
			}
			if len(values) != len(cols) {
				return Result{}, errors.New("insert column/value count mismatch")
			}
			ok, rowid, err := insertValues(values)
			if err != nil {
				return Result{}, err
			}
			if ok {
				affected++
				if rowid != 0 {
					last = rowid
				}
			}
		}
		return Result{RowsAffected: affected, LastInsertID: last}, nil
	}
	if st.ValuesExpr != nil {
		rows, err := expandInsertValuesExpr(s, st.ValuesExpr, args, cols)
		if err != nil {
			return Result{}, err
		}
		for _, values := range rows {
			ok, rowid, err := insertValues(values)
			if err != nil {
				return Result{}, err
			}
			if ok {
				affected++
				if rowid != 0 {
					last = rowid
				}
			}
		}
		return Result{RowsAffected: affected, LastInsertID: last}, nil
	}
	bind := binder{args: args}
	for _, values := range st.Values {
		if len(values) != len(cols) {
			return Result{}, errors.New("insert column/value count mismatch")
		}
		rawValues := make([]any, len(values))
		for i, expr := range values {
			v, err := evalExprState(s, expr, nil, &bind)
			if err != nil {
				return Result{}, err
			}
			rawValues[i] = v
		}
		ok, rowid, err := insertValues(rawValues)
		if err != nil {
			return Result{}, err
		}
		if ok {
			affected++
			if rowid != 0 {
				last = rowid
			}
		}
	}
	return Result{RowsAffected: affected, LastInsertID: last}, nil
}

func expandInsertValuesExpr(s *persistedState, expr ast.Expr, args []any, cols []catalog.Column) ([][]any, error) {
	bind := binder{args: args}
	var value any
	var err error
	if param, ok := expr.(*ast.Param); ok {
		// Keep row objects intact until insertObjectRows has expanded them into
		// columns. Ordinary bound values still pass through SQLite coercion.
		value, err = bind.rawParamNode(param)
	} else {
		value, err = evalExprState(s, expr, nil, &bind)
	}
	if err != nil {
		return nil, err
	}
	if rows, ok, err := insertObjectRows(value, cols); ok || err != nil {
		return rows, err
	}
	if len(cols) == 1 {
		return [][]any{{value}}, nil
	}
	return nil, errors.New("insert column/value count mismatch")
}

func insertObjectRows(value any, cols []catalog.Column) ([][]any, bool, error) {
	if values, ok, err := insertRowObjectValues(value, cols); ok || err != nil {
		return [][]any{values}, ok, err
	}
	rv := reflect.ValueOf(value)
	if !rv.IsValid() {
		return nil, false, nil
	}
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil, false, nil
		}
		rv = rv.Elem()
	}
	switch rv.Kind() {
	case reflect.Slice:
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			return nil, false, nil
		}
		fallthrough
	case reflect.Array:
		rows := make([][]any, 0, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			elem := rv.Index(i).Interface()
			values, ok, err := insertRowObjectValues(elem, cols)
			if err != nil {
				return nil, true, err
			}
			if !ok {
				if len(cols) == 1 {
					rows = append(rows, []any{elem})
					continue
				}
				return nil, true, errors.New("insert row source must be a map or struct")
			}
			rows = append(rows, values)
		}
		return rows, true, nil
	default:
		return nil, false, nil
	}
}

func insertRowObjectValues(value any, cols []catalog.Column) ([]any, bool, error) {
	named := make(map[string]any, len(cols)*2)
	if !addRowNamedSource(named, value) {
		return nil, false, nil
	}
	values := make([]any, len(cols))
	for i, col := range cols {
		if v, ok := named[col.Name]; ok {
			values[i] = v
			continue
		}
		if v, ok := named[catalog.Normalize(col.Name)]; ok {
			values[i] = v
			continue
		}
		return nil, true, fmt.Errorf("missing insert row value for column: %s", col.Name)
	}
	return values, true, nil
}

func addRowNamedSource(out map[string]any, value any) bool {
	rv := reflect.ValueOf(value)
	if !rv.IsValid() {
		return false
	}
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return false
		}
		rv = rv.Elem()
	}
	switch rv.Kind() {
	case reflect.Map:
		if rv.Type().Key().Kind() != reflect.String {
			return false
		}
		addNamedSource(out, rv.Interface())
		return true
	case reflect.Struct:
		addStructNamedValues(out, rv)
		return true
	default:
		return false
	}
}

// applyUpsert runs the DO UPDATE half of an upsert against the row at position
// i, the row the insert collided with.
func applyUpsert(s *persistedState, t *catalog.Table, data *tableData, i int, incoming map[string]any, assigns []ast.Assignment, where ast.Expr, returning []ast.SelectColumn, args []any) (applied bool, err error) {
	// A copy: filling in Values must not write to a shared row.
	private := data.Rows.At(i)
	row := &private
	row.ensureValues(t)
	if where != nil {
		scope := cloneValues(row.Values)
		for k, v := range incoming {
			scope["excluded."+k] = v
		}
		for _, col := range t.Columns {
			scope[t.Name+"."+col.Name] = row.Values[col.Name]
		}
		wv, err := evalExprState(s, where, scope, &binder{args: args})
		if err != nil {
			return false, err
		}
		if !truthy(wv) {
			return false, nil // DO UPDATE ... WHERE false: row unchanged
		}
	}
	next := cloneValues(row.Values)
	for _, asn := range assigns {
		col, _, ok := t.Column(asn.Column.Unquoted)
		if !ok {
			return false, fmt.Errorf("unknown column: %s", asn.Column.Unquoted)
		}
		scope := cloneValues(next)
		for k, v := range incoming {
			scope["excluded."+k] = v
		}
		v, err := evalExprState(s, asn.Value, scope, &binder{args: args})
		if err != nil {
			return false, err
		}
		cv, err := coerce(col, v, t.Strict)
		if err != nil {
			return false, err
		}
		next[col.Name] = cv
	}
	if err := validateRowFrom(s, t, data, next, row.RowID, row.Values); err != nil {
		return false, err
	}
	// ON CONFLICT DO UPDATE is an UPDATE: BEFORE/AFTER UPDATE triggers fire.
	oldValues := cloneValues(row.Values)
	if proceed, err := beforeRowChange(s, t.Name, "update", changedColumns(assigns), oldValues, next); err != nil {
		return false, err
	} else if !proceed {
		return false, nil
	}
	// Index entries stay valid unless a key the update touched changed.
	keysChanged := false
	for _, idx := range runtimeIndexes(t) {
		if len(idx.Columns) > 0 && indexRuntimeKey(idx, oldValues) != indexRuntimeKey(idx, next) {
			keysChanged = true
			break
		}
	}
	var old rowVersion
	if keysChanged {
		old = data.Rows.At(i)
		old.ensurePositioned(t)
		old.Values = nil
	}
	data.copyRow(i)
	row = data.Rows.Ref(i)
	row.Values = next
	row.syncPositioned(t)
	if keysChanged && !data.reindexRows(t, []rowBefore{{pos: i, row: old}}) {
		data.rebuildRuntime(t)
	}
	collectReturning(s, t, returning, next, row.RowID)
	if err := afterRowChange(s, t.Name, "update", changedColumns(assigns), oldValues, next); err != nil {
		return false, err
	}
	return true, nil
}

// rowValuesOf returns a stored row's column map, building it from the
// positional form when needed.
func rowValuesOf(t *catalog.Table, row rowVersion) map[string]any {
	if row.Values != nil {
		return row.Values
	}
	row.ensureValues(t)
	return row.Values
}

// conflictCandidates returns, in ascending order, the positions in data.Rows of
// rows that might violate a unique constraint of t if incoming were inserted,
// found through indexes. ok is false when some constraint has no usable index
// and the caller must examine every row. The candidates are a superset: the
// caller still applies its exact predicate to each.
func conflictCandidates(t *catalog.Table, data *tableData, incoming map[string]any) (positions []int, ok bool) {
	if data.rowids == nil || data.indexes == nil || data.deferRuntime {
		data.rebuildRuntime(t)
	}
	seen := map[int]bool{}
	add := func(pos int) bool {
		if pos >= 0 && pos < data.Rows.Len() && !seen[pos] {
			seen[pos] = true
			positions = append(positions, pos)
		}
		return true
	}
	for _, col := range t.Columns {
		v := incoming[col.Name]
		if !(col.Unique || isSingleColumnPrimaryKey(t, col.Name)) || v == nil {
			continue
		}
		if !t.WithoutRowID && col.Name == integerPrimaryKeyColumn(t) {
			id, isInt := asInt(v)
			if !isInt {
				return nil, false
			}
			if pos, found := data.lookupRowID(id); found {
				add(pos)
			}
			continue
		}
		idx, eligible := uniqueColumnIndex(t, col)
		if !eligible || data.indexes[idx.Name] == nil {
			return nil, false
		}
		data.eachIndexPosition(idx.Name, valueEqualityKey(col.Collation, v), add)
	}
	for _, idx := range t.Indexes {
		if !idx.Unique || len(idx.Columns) == 0 {
			continue
		}
		hasNull := false
		for _, c := range idx.Columns {
			hasNull = hasNull || incoming[c] == nil
		}
		if hasNull {
			continue // a NULL never conflicts
		}
		shadow, ok := uniqueIndexShadow(t, idx)
		if !ok || data.indexes[shadow.Name] == nil {
			return nil, false
		}
		data.eachIndexPosition(shadow.Name, equalityKey(t, idx.Columns, incoming), add)
	}
	sort.Ints(positions)
	return positions, true
}

func deleteReplaceConflicts(s *persistedState, t *catalog.Table, data *tableData, incoming map[string]any) (indexed bool) {
	if positions, ok := conflictCandidates(t, data, incoming); ok {
		for _, i := range positions {
			row := data.Rows.At(i)
			if row.Deleted == 0 && rowConflictsForReplace(s, t, rowValuesOf(t, row), incoming) {
				data.copyRow(i)
				data.Rows.Mut(i).Deleted = s.NextTx
			}
		}
		return true
	}
	for i := range data.Rows.Len() {
		row := data.Rows.Ref(i)
		if row.Deleted != 0 {
			continue
		}
		if rowConflictsForReplace(s, t, rowValuesOf(t, *row), incoming) {
			data.copyRow(i)
			row = data.Rows.Ref(i)
			row.Deleted = s.NextTx
		}
	}
	return false
}

// rowConflictsForReplace reports whether the existing row collides with incoming
// on a unique constraint, so INSERT OR REPLACE must delete it. A partial unique
// index only constrains rows that satisfy its WHERE: two rows outside it never
// collide, and replacing one must not delete the other.
func rowConflictsForReplace(s *persistedState, t *catalog.Table, existing, incoming map[string]any) bool {
	for _, col := range t.Columns {
		if (col.Unique || isSingleColumnPrimaryKey(t, col.Name)) && incoming[col.Name] != nil && valuesEqual(existing[col.Name], incoming[col.Name], col.Collation) {
			return true
		}
	}
	for _, idx := range t.Indexes {
		if !idx.Unique || len(idx.Columns) == 0 {
			continue
		}
		same := true
		for _, col := range idx.Columns {
			if incoming[col] == nil || !valuesEqual(existing[col], incoming[col], columnCollation(t, col)) {
				same = false
				break
			}
		}
		if !same {
			continue
		}
		if idx.Partial {
			// Both rows must be inside the index for it to constrain them. An
			// error evaluating the predicate counts as inside: replacing is the
			// conservative reading, as before.
			if in, err := partialIndexIncludesRow(s, idx, incoming); err == nil && !in {
				continue
			}
			if in, err := partialIndexIncludesRow(s, idx, existing); err == nil && !in {
				continue
			}
		}
		return true
	}
	return false
}

func execUpdate(s *persistedState, st *ast.UpdateStmt, args []any) (Result, error) {
	defer withLitMemo(s)()
	defer withStmtArgs(s, args)()
	if st.With != nil {
		// WITH ... INSERT/UPDATE/DELETE: the CTEs are visible to the
		// statement's subqueries, FROM clause and source SELECT.
		restore, err := materializeCTEs(s, st.With, args)
		if err != nil {
			return Result{}, err
		}
		defer restore()
	}
	name, err := tableNameFromRefs(st.Tables)
	if err != nil {
		return Result{}, err
	}
	if vt, ok := hasVirtualTables(s, name); ok {
		return execVTabUpdate(s, st, vt, args)
	}
	insteadOf := insteadOfTrigger(s, name, "update")
	t, data, err := tableForWrite(s, name)
	if err != nil {
		if insteadOf {
			if view, ok := s.Catalog.View(name); ok {
				t = &catalog.Table{Name: view.Name, Columns: view.Columns}
				data = &tableData{}
			} else {
				return Result{}, err
			}
		} else {
			return Result{}, err
		}
	}
	if insteadOf {
		return execViewInsteadOfUpdate(s, st, name, args)
	}
	setParamCount := 0
	for _, asn := range st.Set {
		setParamCount += countParams(asn.Value)
	}
	// UPDATE ... FROM: materialize the FROM row set once; each target row
	// joins against the first FROM row satisfying WHERE.
	var fromContexts []rowContext
	if len(st.From) > 0 {
		// Rows staged by earlier fast-path inserts must be visible to the join.
		s.materializePending()
		_, contexts, err := buildRowSet(s, st.From)
		if err != nil {
			return Result{}, err
		}
		fromContexts = contexts
	}
	var affected int64
	// Candidate pushdown evaluates WHERE comparands as constants; with a FROM
	// clause "w.id = src.id" is a join condition, not a constant lookup, so
	// every row is a candidate and the join below decides.
	pushWhere := st.Where
	if len(st.From) > 0 {
		pushWhere = nil
	}
	// WHERE needs the table for column collation and affinity, as in SELECT.
	previousTables := s.currentTables
	s.currentTables = []*catalog.Table{t}
	defer func() { s.currentTables = previousTables }()
	positions := mutationCandidatePositions(s, name, data, pushWhere, args, setParamCount)
	where := st.Where
	if len(st.From) == 0 && whereHasSubquery(where) {
		var err error
		if positions, err = prefilterWhere(s, t, data, positions, where, args, setParamCount); err != nil {
			return Result{}, err
		}
		where = nil // already decided against the unmodified table
	}
	changed, replaced := false, false
	if st.Conflict == "replace" {
		// Rows staged by earlier fast-path inserts can be replaced too.
		s.materializePending()
	}
	runtimeTouched := updateTouchesRuntime(t, st.Set)
	// Rowids this statement has handed out and given up, so a key moved onto
	// another row's is refused (the runtime tree is only rebuilt afterwards).
	movedTo := map[int64]struct{}{}
	vacated := map[int64]struct{}{}
	updCols := changedColumns(st.Set)
	// The changed rows move to their new index keys afterwards; past
	// reindexLimit rows the indexes are rebuilt instead.
	var moved []rowIDMove
	var reindex []rowBefore
	// One scope map reused for every row: expression evaluation reads it
	// synchronously (subqueries included) and never retains it, so cloning
	// the row's values and rebuilding qualified keys per row was pure waste.
	scopeScratch := newMutationScope(t, true)
	evalScratch := make(map[string]any, len(t.Columns)*2+6)
	reader := rowReader{s: &data.Rows}
	defer reader.close()
	for _, i := range positions {
		// A copy: filling in Values must not write to a shared row.
		private := reader.at(i)
		row := &private
		if row.Deleted != 0 {
			continue
		}
		scopeScratch.fill(t, row)
		scope := scopeScratch.vals
		if len(st.From) > 0 {
			matched := false
			for _, fc := range fromContexts {
				merged := cloneValues(scope)
				for k, v := range fc.Values {
					if _, exists := merged[k]; !exists {
						merged[k] = v
					}
					if strings.Contains(k, ".") {
						merged[k] = v
					}
				}
				whereBind := binder{args: args, pos: setParamCount}
				ok, err := matchWhereState(s, st.Where, merged, &whereBind)
				if err != nil {
					return Result{}, err
				}
				if ok {
					scope = merged
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		} else {
			whereBind := binder{args: args, pos: setParamCount}
			ok, err := matchWhereState(s, where, scope, &whereBind)
			if err != nil {
				return Result{}, err
			}
			if !ok {
				continue
			}
		}
		row.ensureValues(t) // matched rows only; candidates stay positioned
		next := cloneValues(row.Values)
		setBind := binder{args: args}
		for _, asn := range st.Set {
			col, _, ok := t.Column(asn.Column.Unquoted)
			if !ok {
				return Result{}, fmt.Errorf("unknown column: %s", asn.Column.Unquoted)
			}
			clear(evalScratch)
			for k, v := range scope {
				evalScratch[k] = v
			}
			for k, v := range next {
				evalScratch[k] = v
			}
			evalScope := evalScratch
			v, err := evalExprState(s, asn.Value, evalScope, &setBind)
			if err != nil {
				return Result{}, err
			}
			cv, err := coerce(col, v, t.Strict)
			if err != nil {
				return Result{}, err
			}
			next[col.Name] = cv
		}
		err := validateRowFrom(s, t, data, next, row.RowID, row.Values)
		if err == nil && st.Conflict != "" {
			// A taken rowid is a conflict too; find it before changing the row.
			if pk := integerPrimaryKeyColumn(t); pk != "" && !t.WithoutRowID {
				if id, ok := asInt(next[pk]); ok && id != row.RowID {
					err = checkRowIDFree(t, data, i, id, movedTo, vacated, pk)
				}
			}
		}
		if err != nil {
			switch st.Conflict {
			case "ignore":
				continue
			case "replace":
				if !replaceOtherRows(s, t, data, next, i) {
					return Result{}, err
				}
				replaced = true
				if err := validateRowFrom(s, t, data, next, row.RowID, row.Values); err != nil {
					return Result{}, err
				}
			default:
				return Result{}, err
			}
		}
		if s.Pragmas.ForeignKeys {
			if err := applyUpdateReferences(s, t.Name, row.Values, next); err != nil {
				return Result{}, err
			}
		}
		if insteadOf {
			if _, err := fireInsteadOf(s, t.Name, "update", row.Values, next); err != nil {
				return Result{}, err
			}
			continue
		}
		if proceed, err := beforeRowChange(s, t.Name, "update", updCols, row.Values, next); err != nil {
			return Result{}, err
		} else if !proceed {
			continue
		}
		oldValues := cloneValues(row.Values)
		if runtimeTouched && data.indexes != nil && len(reindex) <= data.reindexLimit() {
			old := private
			old.ensurePositioned(t)
			old.Values = nil
			reindex = append(reindex, rowBefore{pos: i, row: old})
		}
		data.copyRow(i)
		row = data.Rows.Ref(i)
		row.Values = next
		// An INTEGER PRIMARY KEY is the rowid: changing it moves the row.
		if pk := integerPrimaryKeyColumn(t); pk != "" && !t.WithoutRowID {
			if id, ok := asInt(next[pk]); ok && id != row.RowID {
				if err := checkRowIDFree(t, data, i, id, movedTo, vacated, pk); err != nil {
					return Result{}, err
				}
				movedTo[id] = struct{}{}
				vacated[row.RowID] = struct{}{}
				moved = append(moved, rowIDMove{old: row.RowID, new: id, pos: i})
				row.RowID = id
				if id >= t.NextRowID {
					t.NextRowID = id + 1
				}
			}
		}
		row.syncPositioned(t)
		if runtimeTouched && data.indexes != nil {
			// Later rows of this statement are checked against the runtime
			// indexes (a unique column set to the same value on two rows must
			// fail on the second), so register this row's new keys now. Stale
			// entries under the old keys are harmless until they are removed
			// after the statement: hits are verified.
			for _, idx := range runtimeIndexes(t) {
				if len(idx.Columns) > 0 && indexRuntimeKey(idx, oldValues) != indexRuntimeKey(idx, next) {
					data.addIndexPosition(t, idx, i)
				}
			}
		}
		changed = true
		affected++
		if err := afterRowChange(s, t.Name, "update", updCols, oldValues, next); err != nil {
			return Result{}, err
		}
		collectReturning(s, t, st.Returning, next, row.RowID)
	}
	if replaced {
		data.rebuildRuntime(t)
	} else if changed && runtimeTouched {
		if (len(moved) > 0 && !data.moveRowIDs(moved)) || !data.reindexRows(t, reindex) {
			data.rebuildRuntime(t)
		}
	}
	return Result{RowsAffected: affected}, nil
}

// replaceOtherRows deletes, for UPDATE OR REPLACE, every row other than self
// that collides with incoming on a unique constraint.
func replaceOtherRows(s *persistedState, t *catalog.Table, data *tableData, incoming map[string]any, self int) (deleted bool) {
	for i := range data.Rows.Len() {
		row := data.Rows.At(i)
		if i != self && row.Deleted == 0 && rowConflictsForReplace(s, t, rowValuesOf(t, row), incoming) {
			data.copyRow(i)
			data.Rows.Mut(i).Deleted = s.NextTx
			deleted = true
		}
	}
	return deleted
}

// checkRowIDFree refuses moving the row at pos to rowid id when another live
// row already has it. vacated holds ids earlier rows of the same statement left.
func checkRowIDFree(t *catalog.Table, data *tableData, pos int, id int64, movedTo, vacated map[int64]struct{}, pk string) error {
	conflict := fmt.Errorf("unique constraint failed: %s.%s", t.Name, pk)
	if _, taken := movedTo[id]; taken {
		return conflict
	}
	if _, free := vacated[id]; free {
		return nil
	}
	if p, ok := data.lookupRowID(id); ok && p != pos && p < data.Rows.Len() {
		if r := data.Rows.Ref(p); r.Deleted == 0 && r.RowID == id {
			return conflict
		}
	}
	return data.pendingRowIDConflictErr(conflict, id)
}

func updateTouchesRuntime(t *catalog.Table, assigns []ast.Assignment) bool {
	for _, asn := range assigns {
		name := catalog.Normalize(asn.Column.Unquoted)
		if pk := integerPrimaryKeyColumn(t); pk == name {
			return true
		}
		for _, col := range t.Columns {
			if col.Name == name && (col.PrimaryKey || col.Unique) {
				return true
			}
		}
		for _, idx := range t.Indexes {
			for _, idxCol := range idx.Columns {
				if idxCol == name {
					return true
				}
			}
		}
	}
	return false
}

// whereHasSubquery reports whether a WHERE expression contains a subquery.
func whereHasSubquery(where ast.Expr) bool {
	found := false
	walkExprNodes(where, func(e ast.Expr) {
		switch x := e.(type) {
		case *ast.SubqueryExpr, *ast.ExistsExpr, *ast.SelectStmt:
			found = true
		case *ast.InExpr:
			if x.Subq != nil {
				found = true
			}
		}
	})
	return found
}

// prefilterWhere returns the candidate positions whose rows satisfy where,
// evaluated against the table as it is before the statement changes anything.
// A subquery in the WHERE of an UPDATE or DELETE must not see the rows the
// statement has already changed (SQLite evaluates uncorrelated subqueries
// once): without this, DELETE ... WHERE rowid IN (SELECT ... LIMIT 1) deleted
// one more row for every row it removed.
func prefilterWhere(s *persistedState, t *catalog.Table, data *tableData, positions []int, where ast.Expr, args []any, bindPos int) ([]int, error) {
	out := make([]int, 0, min(len(positions), 256))
	scopeScratch := newMutationScope(t, true)
	reader := rowReader{s: &data.Rows}
	defer reader.close()
	for _, i := range positions {
		// A copy: filling in Values must not write to a shared row.
		private := reader.at(i)
		row := &private
		if row.Deleted != 0 {
			continue
		}
		row.ensureValues(t)
		scopeScratch.fill(t, row)
		b := binder{args: args, pos: bindPos}
		ok, err := matchWhereState(s, where, scopeScratch.vals, &b)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, i)
		}
	}
	return out, nil
}

func execDelete(s *persistedState, st *ast.DeleteStmt, args []any) (Result, error) {
	defer withLitMemo(s)()
	defer withStmtArgs(s, args)()
	if st.With != nil {
		// WITH ... INSERT/UPDATE/DELETE: the CTEs are visible to the
		// statement's subqueries, FROM clause and source SELECT.
		restore, err := materializeCTEs(s, st.With, args)
		if err != nil {
			return Result{}, err
		}
		defer restore()
	}
	name, err := tableNameFromRefs(st.From)
	if err != nil {
		return Result{}, err
	}
	if vt, ok := hasVirtualTables(s, name); ok {
		return execVTabDelete(s, st, vt, args)
	}
	insteadOf := insteadOfTrigger(s, name, "delete")
	if insteadOf {
		return execViewInsteadOfDelete(s, st, name, args)
	}
	t, data, err := tableForWrite(s, name)
	if err != nil {
		if insteadOf {
			if view, ok := s.Catalog.View(name); ok {
				_ = view
				data = &tableData{}
			} else {
				return Result{}, err
			}
		} else {
			return Result{}, err
		}
	}
	// WHERE needs the table for column collation and affinity, as in SELECT.
	previousTables := s.currentTables
	s.currentTables = []*catalog.Table{t}
	defer func() { s.currentTables = previousTables }()
	bind := binder{args: args}
	var affected int64
	positions := mutationCandidatePositions(s, name, data, st.Where, args, 0)
	where := st.Where
	if whereHasSubquery(where) {
		var err error
		if positions, err = prefilterWhere(s, t, data, positions, where, args, 0); err != nil {
			return Result{}, err
		}
		where = nil // already decided against the unmodified table
	}
	var changed []rowBefore
	scopeScratch := newMutationScope(t, false)
	reader := rowReader{s: &data.Rows}
	defer reader.close()
	for _, i := range positions {
		// A copy: filling in Values must not write to a shared row.
		private := reader.at(i)
		row := &private
		if row.Deleted != 0 {
			continue
		}
		whereBind := bind
		var scope map[string]any
		if where != nil {
			scopeScratch.fill(t, row)
			scope = scopeScratch.vals
		}
		ok, err := matchWhereState(s, where, scope, &whereBind)
		if err != nil {
			return Result{}, err
		}
		if ok {
			row.ensureValues(t)
			if s.Pragmas.ForeignKeys {
				if err := validateDeleteReferences(s, name, row.Values); err != nil {
					return Result{}, err
				}
			}
			oldValues := cloneValues(row.Values)
			if insteadOf {
				if _, err := fireInsteadOf(s, name, "delete", oldValues, nil); err != nil {
					return Result{}, err
				}
				continue
			}
			if proceed, err := beforeRowChange(s, name, "delete", nil, oldValues, nil); err != nil {
				return Result{}, err
			} else if !proceed {
				continue
			}
			data.copyRow(i)
			row = data.Rows.Ref(i)
			changed = append(changed, rowBefore{pos: i, row: *row})
			row.Deleted = s.NextTx
			affected++
			if err := afterRowChange(s, name, "delete", nil, oldValues, nil); err != nil {
				return Result{}, err
			}
			collectReturning(s, t, st.Returning, oldValues, row.RowID)
		}
	}
	if len(changed) > 0 {
		schema := s.Catalog.Tables[catalog.Normalize(name)]
		if !data.reindexRows(schema, changed) {
			data.rebuildRuntime(schema)
		}
	}
	return Result{RowsAffected: affected}, nil
}

// mutationScope is a reusable WHERE/SET evaluation scope for one table:
// the row's values plus rowid aliases and (optionally) qualified column
// keys, whose strings are built once instead of per row. fill must be
// called per row; the map is only borrowed for synchronous evaluation.
type mutationScope struct {
	vals       map[string]any
	qualCols   []string // nil when qualified column keys are not wanted
	qualRowids [3]string
}

func newMutationScope(table *catalog.Table, qualifiedCols bool) *mutationScope {
	ms := &mutationScope{vals: make(map[string]any, len(table.Columns)*2+6)}
	for i, name := range rowidAliasNames {
		ms.qualRowids[i] = table.Name + "." + name
	}
	if qualifiedCols {
		ms.qualCols = make([]string, len(table.Columns))
		for i, col := range table.Columns {
			ms.qualCols[i] = table.Name + "." + col.Name
		}
	}
	return ms
}

func (ms *mutationScope) fill(table *catalog.Table, row *rowVersion) {
	clear(ms.vals)
	if row.Values != nil {
		for k, v := range row.Values {
			ms.vals[k] = v
		}
	} else {
		// Positioned rows: read values in place instead of materialising
		// a values map per candidate row (rowValuesOf/ensureValues).
		pos := row.positionedValues()
		for i, col := range table.Columns {
			if i < len(pos) {
				ms.vals[col.Name] = pos[i]
			} else {
				ms.vals[col.Name] = nil
			}
		}
	}
	// Box the rowid once; assigning the int64 to six map entries would
	// box (allocate) six times per row.
	rid := any(row.RowID)
	for i, name := range rowidAliasNames {
		if _, exists := ms.vals[name]; !exists {
			ms.vals[name] = rid
		}
		if _, exists := ms.vals[ms.qualRowids[i]]; !exists {
			ms.vals[ms.qualRowids[i]] = rid
		}
	}
	for i, col := range table.Columns {
		if ms.qualCols == nil {
			break
		}
		ms.vals[ms.qualCols[i]] = ms.vals[col.Name]
	}
}

func mutationCandidatePositions(s *persistedState, table string, data *tableData, where ast.Expr, args []any, argOffset int) []int {
	// Placeholders carry their own index (assigned by the parser from their
	// position in the statement), so the WHERE clause is evaluated against the
	// full argument list whatever precedes it (an UPDATE's SET parameters).
	// Slicing the list here made every `UPDATE ... SET v = ? WHERE id = ?`
	// fail the lookup and scan, and copy, every row of the table.
	if positions := candidatePositions(s, table, data, where, args); positions != nil {
		return positions
	}
	positions := make([]int, data.Rows.Len())
	for i := range data.Rows.Len() {
		positions[i] = i
	}
	return positions
}

func validateDeleteReferences(s *persistedState, table string, old map[string]any) error {
	refTable, ok := s.Catalog.Table(table)
	if !ok {
		return nil
	}
	for _, child := range s.Catalog.Tables {
		for _, fk := range child.ForeignKeys {
			if fk.RefTable != refTable.Name {
				continue
			}
			refCols := resolveFKColumns(refTable, fk.RefColumns)
			if len(refCols) != len(fk.Columns) {
				return errors.New("foreign key mismatch")
			}
			childData, err := allRows(s, child)
			if err != nil {
				return err
			}
			for i := range childData.Rows.Len() {
				row := childData.Rows.Ref(i)
				if row.Deleted != 0 {
					continue
				}
				values := rowValuesOf(child, childData.Rows.At(i))
				match := true
				for i, refCol := range refCols {
					match = match && reflect.DeepEqual(values[fk.Columns[i]], old[refCol])
				}
				if match {
					childData.copyRow(i)
					row = childData.Rows.Ref(i)
					row.ensureValues(child)
					switch fk.OnDelete {
					case "cascade":
						row.syncPositioned(child)
						row.Deleted = s.NextTx
					case "set null":
						for _, col := range fk.Columns {
							row.Values[col] = nil
						}
						row.syncPositioned(child)
					case "set default":
						for _, col := range fk.Columns {
							if def, _, ok := child.Column(col); ok {
								row.Values[col] = def.Default
							}
						}
						values := row.Values
						row.syncPositioned(child)
						if err := validateRow(s, child, childData, values, row.RowID); err != nil {
							return err
						}
					default:
						if fk.OnDelete == "restrict" || !deferForeignKey(s, child, fk, old, refCols) {
							return errForeignKey
						}
					}
				}
			}
		}
	}
	return nil
}

func applyUpdateReferences(s *persistedState, table string, old, next map[string]any) error {
	refTable, ok := s.Catalog.Table(table)
	if !ok {
		return nil
	}
	for _, child := range s.Catalog.Tables {
		for _, fk := range child.ForeignKeys {
			if fk.RefTable != refTable.Name {
				continue
			}
			refCols := resolveFKColumns(refTable, fk.RefColumns)
			if len(refCols) != len(fk.Columns) {
				return errors.New("foreign key mismatch")
			}
			changed := false
			for _, refCol := range refCols {
				if !reflect.DeepEqual(old[refCol], next[refCol]) {
					changed = true
					break
				}
			}
			if !changed {
				continue
			}
			childData, err := allRows(s, child)
			if err != nil {
				return err
			}
			for i := range childData.Rows.Len() {
				row := childData.Rows.Ref(i)
				if row.Deleted != 0 {
					continue
				}
				values := rowValuesOf(child, childData.Rows.At(i))
				match := true
				for i, refCol := range refCols {
					match = match && reflect.DeepEqual(values[fk.Columns[i]], old[refCol])
				}
				if !match {
					continue
				}
				childData.copyRow(i)
				row = childData.Rows.Ref(i)
				row.ensureValues(child)
				switch fk.OnUpdate {
				case "cascade":
					for i, refCol := range refCols {
						row.Values[fk.Columns[i]] = next[refCol]
					}
					row.syncPositioned(child)
				case "set null":
					for _, col := range fk.Columns {
						row.Values[col] = nil
					}
					row.syncPositioned(child)
				case "set default":
					for _, col := range fk.Columns {
						if def, _, ok := child.Column(col); ok {
							row.Values[col] = def.Default
						}
					}
					values := row.Values
					row.syncPositioned(child)
					if err := validateRow(s, child, childData, values, row.RowID); err != nil {
						return err
					}
				default:
					if fk.OnUpdate == "restrict" || !deferForeignKey(s, child, fk, old, refCols) {
						return errForeignKey
					}
				}
			}
		}
	}
	return nil
}

// withStmtArgs publishes the statement's arguments to nested SELECTs and
// returns the function that restores the previous value.
func withStmtArgs(s *persistedState, args []any) func() {
	if args == nil {
		return func() {}
	}
	prev := s.stmtArgs
	s.stmtArgs = args
	s.namedKey, s.namedArgs = nil, nil // the caller may reuse the slice with new values
	return func() { s.stmtArgs = prev; s.namedKey, s.namedArgs = nil, nil }
}

func execSelect(s *persistedState, st *ast.SelectStmt, args []any) (*Rows, error) {
	if args == nil {
		args = s.stmtArgs // nested select: inherit the enclosing statement's arguments
	} else {
		defer withStmtArgs(s, args)()
	}
	if rows, ok, err := execSelectExt(s, st, args); ok || err != nil {
		return rows, err
	}
	if err := checkAmbiguousColumns(s, st); err != nil {
		return nil, err
	}
	if len(s.ctes) > 0 {
		if rows, ok, err := execCTESelect(s, st, args); ok || err != nil {
			return rows, err
		}
	}
	if len(st.From) == 0 {
		if rows, ok, err := execNoFromSelect(s, st, args); ok || err != nil {
			return rows, err
		}
	}
	if len(st.From) == 1 {
		if vt, simple, ok := vtabFromRef(s, st.From[0]); ok {
			// MATCH drives the row set directly and rank/bm25() need relevance
			// scores, so those go through the virtual-table path. Anything else
			// (aggregates, plain scans) uses the generic executor, which reads
			// the virtual table through buildVirtualRows.
			if vt.Module == "columnar" {
				// No relevance scores here: a column called rank or score is just a column.
				if rows, handled, err := columnarSelect(s, st, vt, simple, args); handled || err != nil {
					return rows, err
				}
			} else if usesFTSFeatures(st) {
				return execVTabSelect(s, st, vt, simple, args)
			}
		}
	}
	// A CTE shadows any physical table of the same name, so the catalog-driven
	// fast paths must not run while a WITH scope is active.
	if len(s.ctes) == 0 && len(s.outerRows) == 0 {
		if rows, ok, err := fastScalarAggregateSelect(s, st, args); ok || err != nil {
			return rows, err
		}
		if rows, ok, err := fastJoinAggregateSelect(s, st, args); ok || err != nil {
			return rows, err
		}
		if rows, ok, err := fastSingleTableSelect(s, st, args); ok || err != nil {
			return rows, err
		}
	}
	return execSelectGeneric(s, st, args)
}

// fastScalarAggregateSelect scans positioned row values directly for common
// scalar aggregates. The generic executor builds a map-backed row context for
// every input row, which makes even a one-row aggregate allocate in proportion
// to the entire table.
func fastScalarAggregateSelect(s *persistedState, st *ast.SelectStmt, args []any) (*Rows, bool, error) {
	if st == nil || len(st.From) != 1 || len(st.GroupBy) != 0 || st.Having != nil || st.OrderBy != nil || st.Limit != nil || st.SetOp != nil || st.Distinct || hasWindowSelect(st) {
		return nil, false, nil
	}
	ref, ok := st.From[0].(*ast.SimpleTable)
	if !ok {
		return nil, false, nil
	}
	name := qname(ref.Name)
	if isSchemaTableName(name) {
		return nil, false, nil
	}
	if _, isVT := hasVirtualTables(s, name); isVT {
		return nil, false, nil
	}
	schema := s.Catalog.Tables[catalog.Normalize(name)]
	data := s.Tables[catalog.Normalize(name)]
	if schema == nil || data == nil {
		return nil, false, nil
	}
	predicate, supported, err := fastPredicate(schema, st.Where, &binder{args: args, state: s})
	if err != nil || !supported {
		return nil, supported, err
	}
	type aggSpec struct {
		name      string
		kind      string
		pos       int
		collation string
		star      bool
		seen      bool
		count     int64
		allInt    bool
		intSum    int64
		floatSum  float64
		value     any
	}
	specs := make([]aggSpec, len(st.Columns))
	cols := make([]string, len(st.Columns))
	for i, column := range st.Columns {
		fn, ok := column.Expr.(*ast.FuncCall)
		if !ok || fn.Distinct || fn.Filter != nil || fn.Over != nil || len(fn.OrderBy) != 0 {
			return nil, false, nil
		}
		kind := funcCallName(fn)
		if kind != "count" && kind != "sum" && kind != "total" && kind != "avg" && kind != "min" && kind != "max" {
			return nil, false, nil
		}
		sp := aggSpec{kind: kind, pos: -1, star: fn.Star}
		if kind == "count" && fn.Star {
			// COUNT(*) has no argument to read.
		} else {
			if len(fn.Args) != 1 {
				return nil, false, nil
			}
			argName := exprColumnName(fn.Args[0])
			if argName == "" {
				return nil, false, nil
			}
			col, pos, found := schema.Column(argName)
			ok = found
			sp.pos = pos
			if !ok {
				return nil, false, nil
			}
			sp.collation = strings.ToUpper(col.Collation)
			if storesDecimalText(col) {
				sp.collation = decimalCollation
			}
		}
		if column.Alias != nil {
			cols[i] = column.Alias.Unquoted
		} else {
			cols[i] = "expr"
		}
		specs[i] = sp
	}
	// A plain loop, not range-over-func: with the body in a closure every
	// accumulator is reached through a pointer, which cost over 10% here.
	scan := rowScan{s: &data.Rows}
	ci := 0
	defer func() { scan.stop(ci) }()
	// With an index to narrow them, the candidate rows are gathered a batch at
	// a time instead of reading every chunk.
	var positions []int
	if st.Where != nil {
		positions = candidatePositions(s, name, data, st.Where, args)
	}
	indexed := positions != nil
	reader := rowReader{s: &data.Rows}
	defer reader.close()
	var batch []rowVersion
	for done := false; !done; {
		var chunk []rowVersion
		switch {
		case indexed:
			n := min(len(positions), rowChunkSize)
			batch = batch[:0]
			for _, pos := range positions[:n] {
				if pos >= 0 && pos < data.Rows.Len() {
					batch = append(batch, reader.at(pos))
				}
			}
			positions = positions[n:]
			chunk, done = batch, len(positions) == 0
		case ci < data.Rows.numChunks():
			chunk = scan.rows(ci)
		default:
			done = true
		}
		for _, row := range chunk {
			if row.Deleted != 0 || !predicate(row) {
				continue
			}
			for i := range specs {
				sp := &specs[i]
				if sp.kind == "count" && sp.star {
					sp.count++
					continue
				}
				v, exists := row.positionalAt(sp.pos)
				if !exists {
					if sp.pos >= 0 && sp.pos < len(schema.Columns) {
						v = row.Values[schema.Columns[sp.pos].Name]
					} else {
						return nil, false, nil
					}
				}
				if v == nil {
					continue
				}
				if sp.kind == "count" {
					sp.count++
					continue
				}
				if sp.kind == "min" || sp.kind == "max" {
					if !sp.seen {
						sp.value, sp.seen = v, true
						continue
					}
					cmp, comparable := compareValues(v, sp.value, sp.collation)
					if !comparable {
						continue
					}
					if sp.kind == "min" && cmp < 0 || sp.kind == "max" && cmp > 0 {
						sp.value = v
					}
					continue
				}
				// A REAL column is the common case: decide it in one type
				// check instead of the three the general path makes.
				if number, isFloat := v.(float64); isFloat {
					sp.allInt = false
					sp.count++
					sp.floatSum += number
					sp.seen = true
					continue
				}
				if integer, integerOK := aggregateIntegerValue(v); integerOK {
					if !sp.seen {
						sp.allInt = true
					}
					sp.count++
					if sp.allInt && sp.kind == "sum" {
						if integer > 0 && sp.intSum > math.MaxInt64-integer || integer < 0 && sp.intSum < math.MinInt64-integer {
							return nil, true, errors.New("integer overflow")
						}
						sp.intSum += integer
					}
					sp.floatSum += float64(integer)
					sp.seen = true
				} else if number, numberOK := sumFloatValue(v); numberOK {
					sp.allInt = false
					sp.count++
					sp.floatSum += number
					sp.seen = true
				}
			}
		}
		if !indexed && !done {
			scan.done(ci)
			ci++
		}
	}
	out := make([]any, len(specs))
	for i, sp := range specs {
		switch sp.kind {
		case "count":
			out[i] = sp.count
		case "sum":
			if sp.seen {
				if sp.allInt {
					out[i] = sp.intSum
				} else {
					out[i] = sp.floatSum
				}
			}
		case "total":
			out[i] = sp.floatSum
		case "avg":
			if sp.count > 0 {
				out[i] = sp.floatSum / float64(sp.count)
			}
		case "min", "max":
			if sp.seen {
				out[i] = sp.value
			}
		}
	}
	return isql.NewRows(cols, [][]any{out}), true, nil
}

// streamingAggregate returns an aggregator that can consume the rows of a
// plain single-table scan one at a time, or nil when the statement needs the
// general path.
func streamingAggregate(s *persistedState, st *ast.SelectStmt, args []any) (*aggState, *ast.SimpleTable) {
	if streamingDisabled {
		return nil, nil
	}
	if st.SetOp != nil || len(st.From) != 1 || len(s.outerRows) != 0 || s.compositeRead {
		return nil, nil
	}
	simple, ok := st.From[0].(*ast.SimpleTable)
	if !ok {
		return nil, nil
	}
	name := qname(simple.Name)
	n := catalog.Normalize(name)
	if _, isCTE := s.ctes[n]; isCTE || n == "sqlite_schema" || n == "sqlite_master" {
		return nil, nil
	}
	if _, isVT := hasVirtualTables(s, name); isVT {
		return nil, nil
	}
	t, ok := s.Catalog.Table(name)
	if !ok || s.Tables[catalog.Normalize(name)] == nil {
		return nil, nil
	}
	cols, exprs, err := selectList([]*catalog.Table{t}, st.Columns)
	if err != nil {
		return nil, nil
	}
	if len(st.GroupBy) == 0 && !hasAggregate(exprs) {
		return nil, nil
	}
	if _, winCalls, err := collectWindowCalls(st, exprs); err != nil || len(winCalls) > 0 {
		return nil, nil
	}
	agg := newAggState(s, st, cols, exprs, nil, args)
	if agg == nil {
		return nil, nil
	}
	return agg, simple
}

// finishAggregated orders, de-duplicates and limits aggregated output rows.
func finishAggregated(s *persistedState, st *ast.SelectStmt, tables []*catalog.Table, cols []string, out [][]any, args []any) (*Rows, error) {
	var err error
	if len(st.OrderBy) > 0 {
		sort.SliceStable(out, func(i, j int) bool {
			li := rowFromOutput(cols, out[i])
			lj := rowFromOutput(cols, out[j])
			for _, item := range st.OrderBy {
				var lv, rv any
				if n, isOrdinal := orderOrdinal(item.Expr, len(cols)); isOrdinal {
					// ORDER BY 2 means the second output column.
					lv, rv = out[i][n-1], out[j][n-1]
				} else {
					lv, _ = evalExprState(s, item.Expr, li, &binder{args: args})
					rv, _ = evalExprState(s, item.Expr, lj, &binder{args: args})
				}
				c := orderCompare(lv, rv, item, orderCollation(tables, item.Expr))
				if c == 0 {
					continue
				}
				return c < 0
			}
			return false
		})
	}
	if st.Distinct {
		out = distinctRowsKeepFirst(len(cols), out)
	}
	out, err = applyLimit(out, st.Limit, args, st)
	if err != nil {
		return nil, err
	}
	return isql.NewRows(cols, out), nil
}

// execNoFromSelect evaluates a SELECT with no FROM (one implicit row)
// without building a row set, context map or select-list slices. Anything
// beyond plain projection + WHERE + LIMIT declines to the generic path.
func execNoFromSelect(s *persistedState, st *ast.SelectStmt, args []any) (*Rows, bool, error) {
	if st.SetOp != nil || len(st.GroupBy) > 0 || st.Having != nil || len(st.OrderBy) > 0 ||
		st.Distinct || len(st.DistinctOn) > 0 || len(st.Windows) > 0 || len(s.outerRows) > 0 {
		return nil, false, nil
	}
	names := make([]string, len(st.Columns))
	for i, col := range st.Columns {
		if col.Star || col.Expr == nil {
			return nil, false, nil
		}
		if hasAggregateExpr(col.Expr) {
			return nil, false, nil
		}
		name := "expr"
		switch e := col.Expr.(type) {
		case *ast.Ident:
			name = catalog.Normalize(e.Unquoted)
		case *ast.QualifiedIdent:
			if len(e.Parts) > 0 {
				name = catalog.Normalize(e.Parts[len(e.Parts)-1].Unquoted)
			}
		}
		if col.Alias != nil {
			name = col.Alias.Unquoted
		}
		names[i] = name
	}
	if len(names) == 0 {
		return nil, false, nil
	}
	whereBind := binder{args: args}
	ok, err := matchWhereState(s, st.Where, nil, &whereBind)
	if err != nil {
		return nil, true, err
	}
	flat := make([]any, 0, len(st.Columns))
	if ok {
		rowBind := binder{args: args}
		for _, col := range st.Columns {
			v, err := evalExprState(s, col.Expr, nil, &rowBind)
			if err != nil {
				return nil, true, err
			}
			if _, isRow := v.(rowValue); isRow {
				return nil, true, errRowValueMisused
			}
			flat = append(flat, v)
		}
	}
	flat, err = applyFlatLimit(flat, len(names), st.Limit, args, st)
	if err != nil {
		return nil, true, err
	}
	return isql.NewFlatRows(names, flat), true, nil
}

// withLitMemo installs a per-statement literal memo: a literal
// evaluated once (an IN-list probe, say) is not re-boxed for every
// row the WHERE is re-applied to. Restores the previous memo, so
// nested statements (triggers, subqueries) cannot clear an outer one.
func withLitMemo(s *persistedState) func() {
	prev := s.litMemo
	s.litMemo = make(map[*ast.Literal]any)
	return func() { s.litMemo = prev }
}

func execSelectGeneric(s *persistedState, st *ast.SelectStmt, args []any) (*Rows, error) {
	if rows, ok, err := execJoinPipeline(s, st, args); ok || err != nil {
		return rows, err
	}
	stream, streamRef := streamingAggregate(s, st, args)
	defer withLitMemo(s)()
	var rowStream *selectStream
	if stream != nil {
		s.scanSink = func(vals map[string]any) error { return stream.add(vals, false) }
		s.scanSinkRef = streamRef
	} else if rowStream, streamRef = streamingSelect(s, st, args); rowStream != nil {
		s.scanSink = func(vals map[string]any) error { return rowStream.add(vals, false) }
		s.scanSinkRef = streamRef
		s.scanOrder = rowStream.orderPushdown()
	}
	tables, contexts, err := buildRowSetForSelect(s, st, args)
	s.scanSink, s.scanSinkRef, s.scanOrder = nil, nil, nil
	if err != nil {
		return nil, err
	}

	prevTables := s.currentTables
	s.currentTables = tables
	defer func() { s.currentTables = prevTables }()
	if rowStream != nil {
		// Rows from an index-narrowed scan arrive as contexts.
		for _, row := range contexts {
			if err := rowStream.add(row.Values, true); err != nil {
				if errors.Is(err, errStopScan) {
					break
				}
				return nil, err
			}
		}
		if len(st.OrderBy) == 0 {
			return rowStream.finishFlat()
		}
		out := rowStream.finish()
		if st.Distinct {
			out = distinctRowsKeepFirst(len(rowStream.cols), out)
		}
		out, err = applyLimit(out, st.Limit, args, st)
		if err != nil {
			return nil, err
		}
		return isql.NewRows(rowStream.cols, out), nil
	}
	bind := binder{args: args}
	cols, exprs, err := selectList(tables, st.Columns)
	if err != nil {
		return nil, err
	}
	winKeys, winCalls, err := collectWindowCalls(st, exprs)
	if err != nil {
		return nil, err
	}
	filtered := make([]rowContext, 0, len(contexts))
	for _, row := range contexts {
		whereBind := bind
		ok, err := matchWhereState(s, st.Where, row.Values, &whereBind)
		if err != nil {
			return nil, err
		}
		if ok {
			filtered = append(filtered, row)
		}
	}
	aggregated := len(st.GroupBy) > 0 || hasAggregate(exprs)
	if aggregated {
		auxExprs := collectNestedAggregates(winCalls)
		var out [][]any
		var extraOut [][]any
		var err error
		if stream != nil {
			// Rows from an index-narrowed scan arrive as contexts; the rest
			// were already folded in as they were read.
			for _, row := range contexts {
				if err = stream.add(row.Values, true); err != nil {
					return nil, err
				}
			}
			out, cols, extraOut, err = stream.finish()
		} else {
			out, cols, extraOut, err = aggregateRows(s, contexts, st, cols, exprs, auxExprs, args)
		}
		if err != nil {
			return nil, err
		}
		if len(winCalls) > 0 {
			base := make([]map[string]any, len(out))
			for i, r := range out {
				base[i] = rowFromOutput(cols, r)
			}
			var aux []map[ast.Expr]any
			if len(auxExprs) > 0 {
				aux = make([]map[ast.Expr]any, len(out))
				for i := range out {
					m := make(map[ast.Expr]any, len(auxExprs))
					for j, e := range auxExprs {
						if j < len(extraOut[i]) {
							m[e] = extraOut[i][j]
						}
					}
					aux[i] = m
				}
			}
			winVals, err := evalWindowValues(s, winCalls, base, args, aux)
			if err != nil {
				return nil, err
			}
			substituteWindowValues(out, exprs, winKeys, winVals)
		}
		return finishAggregated(s, st, tables, cols, out, args)
	}

	var winVals map[ast.Expr][]any
	if len(winCalls) > 0 {
		base := make([]map[string]any, len(filtered))
		for i, r := range filtered {
			base[i] = r.Values
		}
		winVals, err = evalWindowValues(s, winCalls, base, args, nil)
		if err != nil {
			return nil, err
		}
	}

	// Projection runs first so that ORDER BY can resolve output column
	// ordinals and aliases, then rows are reordered together with their input
	// contexts so ORDER BY can also reference columns that are not selected.
	out := make([][]any, 0, len(filtered))
	var arena floatArena // typed search scores, boxed without per-row allocs
	if winVals == nil {
		for _, expr := range exprs {
			if _, _, ok := isSearchFloatCall(expr); ok {
				arena.reserve(len(filtered))
				break
			}
		}
	}
	for i, row := range filtered {
		values := make([]any, len(exprs))
		rowBind := bind // restart positional binding for every row
		for j, expr := range exprs {
			var v any
			var err error
			if winVals != nil {
				v, err = evalExprWithWindows(s, expr, row.Values, winVals, i, &rowBind)
			} else if f, isNull, handled, ferr := evalSearchFloatExpr(s, expr, row.Values, &rowBind); handled {
				err = ferr
				if !isNull && err == nil {
					v = arena.box(f)
				}
			} else {
				v, err = evalExprState(s, expr, row.Values, &rowBind)
			}
			if err != nil {
				return nil, err
			}
			if _, isRow := v.(rowValue); isRow {
				return nil, errRowValueMisused
			}
			values[j] = v
		}
		out = append(out, values)
	}
	if len(st.OrderBy) > 0 && len(out) > 1 {
		sortProjectedRows(s, st, tables, cols, out, filtered, winVals, args)
	}
	if st.Distinct {
		out = distinctRowsKeepFirst(len(cols), out)
	}
	out, err = applyLimit(out, st.Limit, args, st)
	if err != nil {
		return nil, err
	}
	return isql.NewRows(cols, out), nil
}

// substituteWindowValues overwrites window-function slots in already-projected
// rows. Window expressions are not visible to ordinary expression evaluation,
// so aggregateRows leaves those positions empty and they are filled here.
func substituteWindowValues(out [][]any, exprs, _ []ast.Expr, winVals map[ast.Expr][]any) {
	if len(winVals) == 0 {
		return
	}
	lookup := make(map[ast.Expr][]any, len(winVals))
	for k, v := range winVals {
		lookup[k] = v
	}
	for rowIdx := range out {
		for colIdx, expr := range exprs {
			if vals, ok := lookup[expr]; ok && rowIdx < len(vals) {
				if colIdx < len(out[rowIdx]) {
					out[rowIdx][colIdx] = vals[rowIdx]
				}
			}
		}
	}
}

// sortProjectedRows reorders projected rows by an ORDER BY clause. Terms may
// reference output ordinals (ORDER BY 1), output column names or aliases, or
// ordinary expressions over the input row including window results.
func sortProjectedRows(s *persistedState, st *ast.SelectStmt, tables []*catalog.Table, cols []string, out [][]any, filtered []rowContext, winVals map[ast.Expr][]any, args []any) {
	// out is indexed together with filtered; sort a permutation so that the
	// input contexts stay reachable for ORDER BY expressions.
	rank := map[string]int{}
	nameCount := map[string]int{}
	for i := range cols {
		rank[strings.ToLower(cols[i])] = i
		nameCount[strings.ToLower(cols[i])]++
	}
	termValue := func(item ast.OrderByItem, idx int) any {
		expr := item.Expr
		if lit, ok := expr.(*ast.Literal); ok {
			raw := strings.TrimSpace(string(lit.Raw))
			if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n >= 1 && int(n) <= len(cols) {
				return out[idx][int(n)-1]
			}
		}
		if name := sortTermName(expr); name != "" {
			// `ORDER BY ja.id, jb.id` with two output columns called id must
			// sort by the two different columns, not by whichever is last.
			_, qualified := expr.(*ast.QualifiedIdent)
			if c, ok := rank[name]; ok && c < len(out[idx]) && !(qualified && nameCount[name] > 1) {
				return out[idx][c]
			}
		}
		if winVals != nil {
			if v, err := evalExprWithWindows(s, expr, filtered[idx].Values, winVals, idx, &binder{args: args}); err == nil {
				return v
			}
		}
		v, _ := evalExprState(s, expr, filtered[idx].Values, &binder{args: args})
		return v
	}
	idxs := make([]int, len(out))
	for i := range idxs {
		idxs[i] = i
	}
	sort.SliceStable(idxs, func(i, j int) bool {
		a, b := idxs[i], idxs[j]
		for _, item := range st.OrderBy {
			lv := termValue(item, a)
			rv := termValue(item, b)
			c := orderCompare(lv, rv, item, orderCollation(tables, item.Expr))
			if c == 0 {
				continue
			}
			return c < 0
		}
		return false
	})
	sortedOut := make([][]any, len(out))
	sortedIn := make([]rowContext, len(filtered))
	for i, src := range idxs {
		sortedOut[i] = out[src]
		if src < len(filtered) {
			sortedIn[i] = filtered[src]
		}
	}
	copy(out, sortedOut)
	copy(filtered, sortedIn)
}

// orderOrdinal reports whether an ORDER BY term is an output-column position
// (an integer literal from 1 to ncols) and which one.
func orderOrdinal(expr ast.Expr, ncols int) (int, bool) {
	lit, ok := expr.(*ast.Literal)
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(lit.Raw)), 10, 64)
	if err != nil || n < 1 || int(n) > ncols {
		return 0, false
	}
	return int(n), true
}

// sortTermName returns the identifier an ORDER BY term names, if any.
func sortTermName(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.Ident:
		return strings.ToLower(e.Unquoted)
	case *ast.QualifiedIdent:
		if len(e.Parts) > 0 {
			return strings.ToLower(e.Parts[len(e.Parts)-1].Unquoted)
		}
	}
	return ""
}

func explain(st *ast.ExplainStmt) *Rows {
	return isql.NewRows([]string{"node", "detail"}, [][]any{{"parse", fmt.Sprintf("%T", st.Stmt)}, {"execute", "single-table v1 executor"}})
}

func fastSingleTableSelect(s *persistedState, st *ast.SelectStmt, args []any) (*Rows, bool, error) {
	if len(st.From) != 1 || len(st.GroupBy) > 0 || st.Having != nil || st.SetOp != nil || hasAggregateSelect(st.Columns) {
		return nil, false, nil
	}
	if st.Distinct || hasWindowSelect(st) {
		return nil, false, nil
	}
	simple, ok := st.From[0].(*ast.SimpleTable)
	if !ok {
		return nil, false, nil
	}
	name := qname(simple.Name)
	if _, isVT := hasVirtualTables(s, name); isVT {
		return nil, false, nil
	}
	if isSchemaTableName(name) {
		return nil, false, nil // served by the generic executor
	}
	t, ok := s.Catalog.Table(name)
	if !ok {
		if _, viewOK := s.Catalog.View(name); viewOK {
			return nil, false, nil
		}
		return nil, true, fmt.Errorf("table does not exist: %s", name)
	}
	data := s.Tables[catalog.Normalize(name)]
	if data == nil {
		return isql.NewRows(nil, nil), true, nil
	}
	cols, projectors, ok := fastProjectors(t, st.Columns)
	if !ok {
		return nil, false, nil
	}
	if len(st.OrderBy) > 0 {
		return nil, false, nil
	}
	whereBind := &binder{args: args}
	predicate, ok, err := fastPredicate(t, st.Where, whereBind)
	if err != nil {
		return nil, true, err
	}
	if !ok {
		return nil, false, nil
	}
	positions := candidatePositions(s, name, data, st.Where, args)
	width := len(projectors)
	capHint := data.Rows.Len()
	if positions != nil {
		capHint = len(positions)
	}
	out := make([]any, 0, capHint*width)
	if positions == nil {
		for _, row := range data.Rows.All() {
			if row.Deleted != 0 || !predicate(row) {
				continue
			}
			for _, p := range projectors {
				out = append(out, p(row))
			}
		}
	} else {
		reader := rowReader{s: &data.Rows}
		defer reader.close()
		for _, pos := range positions {
			if pos < 0 || pos >= data.Rows.Len() {
				continue
			}
			row := reader.at(pos)
			// Candidates are a superset (an index range, one conjunct of an AND):
			// the whole predicate decides.
			if row.Deleted != 0 || !predicate(row) {
				continue
			}
			for _, p := range projectors {
				out = append(out, p(row))
			}
		}
	}
	out, err = applyFlatLimit(out, width, st.Limit, args, st)
	if err != nil {
		return nil, true, err
	}
	return isql.NewFlatRows(cols, out), true, nil
}

func fastJoinAggregateSelect(s *persistedState, st *ast.SelectStmt, args []any) (*Rows, bool, error) {
	if len(st.From) != 1 || st.Where != nil || st.Limit != nil || st.SetOp != nil || st.Having != nil && !fastCountHavingSupported(st.Having) {
		return nil, false, nil
	}
	if _, isVT := hasVirtualTables(s, refSimpleName(st.From[0])); isVT {
		return nil, false, nil
	}
	if st.Distinct || hasWindowSelect(st) {
		return nil, false, nil
	}
	if len(st.Columns) < 2 || len(st.GroupBy) != 1 {
		return nil, false, nil
	}
	join, ok := st.From[0].(*ast.JoinTable)
	if !ok || join.Kind != ast.InnerJoin {
		return nil, false, nil
	}
	leftRef, ok := join.Left.(*ast.SimpleTable)
	if !ok {
		return nil, false, nil
	}
	rightRef, ok := join.Right.(*ast.SimpleTable)
	if !ok {
		return nil, false, nil
	}
	leftName := qname(leftRef.Name)
	rightName := qname(rightRef.Name)
	leftAlias, rightAlias := leftName, rightName
	if leftRef.Alias != nil {
		leftAlias = catalog.Normalize(leftRef.Alias.Unquoted)
	}
	if rightRef.Alias != nil {
		rightAlias = catalog.Normalize(rightRef.Alias.Unquoted)
	}
	resolveTable := func(table string) string {
		if table == leftAlias || table == leftName {
			return leftName
		}
		if table == rightAlias || table == rightName {
			return rightName
		}
		return table
	}
	on, ok := join.On.(*ast.BinaryExpr)
	if !ok || on.Op != lexer.EQ {
		return nil, false, nil
	}
	onLeft, ok := qualifiedColumn(on.Left)
	if !ok {
		return nil, false, nil
	}
	onLeft.table = resolveTable(onLeft.table)
	onRight, ok := qualifiedColumn(on.Right)
	if !ok {
		return nil, false, nil
	}
	onRight.table = resolveTable(onRight.table)
	groupRef, ok := qualifiedColumn(st.GroupBy[0])
	if !ok {
		return nil, false, nil
	}
	groupTable, groupCol := resolveTable(groupRef.table), groupRef.col
	groupIdx := -1
	type outputSpec struct {
		kind string
		name string
	}
	outputs := make([]outputSpec, len(st.Columns))
	sumTable, sumCol := "", ""
	for i, column := range st.Columns {
		if colRef, isCol := qualifiedColumn(column.Expr); isCol && resolveTable(colRef.table) == groupTable && colRef.col == groupCol {
			if groupIdx >= 0 {
				return nil, false, nil
			}
			groupIdx = i
			name := groupCol
			if column.Alias != nil {
				name = column.Alias.Unquoted
			}
			outputs[i] = outputSpec{kind: "group", name: name}
			continue
		}
		fn, isFn := column.Expr.(*ast.FuncCall)
		if !isFn || fn.Distinct || fn.Filter != nil || fn.Over != nil || len(fn.OrderBy) != 0 {
			return nil, false, nil
		}
		kind := funcName(fn)
		switch kind {
		case "count":
			if !fn.Star || len(fn.Args) != 0 {
				return nil, false, nil
			}
		case "sum", "avg":
			if fn.Star || len(fn.Args) != 1 {
				return nil, false, nil
			}
			ref, isRef := qualifiedColumn(fn.Args[0])
			if !isRef {
				return nil, false, nil
			}
			ref.table = resolveTable(ref.table)
			if ref.table != leftName && ref.table != rightName {
				return nil, false, nil
			}
			if sumTable != "" && (sumTable != ref.table || sumCol != ref.col) {
				return nil, false, nil
			}
			sumTable, sumCol = ref.table, ref.col
		default:
			return nil, false, nil
		}
		name := "expr"
		if column.Alias != nil {
			name = column.Alias.Unquoted
		}
		outputs[i] = outputSpec{kind: kind, name: name}
	}
	if groupIdx < 0 {
		return nil, false, nil
	}
	if len(st.OrderBy) > 1 {
		return nil, false, nil
	}
	if len(st.OrderBy) == 1 {
		if st.OrderBy[0].NullsFirst != nil {
			return nil, false, nil
		}
		orderRef, ok := qualifiedColumn(st.OrderBy[0].Expr)
		if !ok || resolveTable(orderRef.table) != groupTable || orderRef.col != groupCol {
			return nil, false, nil
		}
	}
	if !((onLeft.table == leftName && onRight.table == rightName) || (onLeft.table == rightName && onRight.table == leftName)) {
		return nil, false, nil
	}
	if groupTable != leftName && groupTable != rightName {
		return nil, false, nil
	}
	if sumTable == "" {
		if groupTable == leftName {
			sumTable = rightName
		} else {
			sumTable = leftName
		}
	}
	if sumTable != leftName && sumTable != rightName || groupTable == sumTable {
		return nil, false, nil
	}
	groupJoinCol := ""
	sumJoinCol := ""
	if onLeft.table == groupTable {
		groupJoinCol = onLeft.col
		sumJoinCol = onRight.col
	} else if onRight.table == groupTable {
		groupJoinCol = onRight.col
		sumJoinCol = onLeft.col
	} else {
		return nil, false, nil
	}
	groupData := s.Tables[groupTable]
	sumData := s.Tables[sumTable]
	if groupData == nil || sumData == nil {
		return isql.NewRows([]string{groupCol, "expr", "expr"}, nil), true, nil
	}
	groupSchema := s.Catalog.Tables[groupTable]
	sumSchema := s.Catalog.Tables[sumTable]
	if groupSchema == nil || sumSchema == nil {
		return nil, false, nil
	}
	if !hasSingleColumnUniqueKey(groupSchema, groupJoinCol) {
		return nil, false, nil
	}
	_, groupJoinPos, ok := groupSchema.Column(groupJoinCol)
	if !ok {
		return nil, false, nil
	}
	_, groupValuePos, ok := groupSchema.Column(groupCol)
	if !ok {
		return nil, false, nil
	}
	_, sumJoinPos, ok := sumSchema.Column(sumJoinCol)
	if !ok {
		return nil, false, nil
	}
	sumValuePos := -1
	if sumCol != "" {
		_, sumValuePos, ok = sumSchema.Column(sumCol)
		if !ok {
			return nil, false, nil
		}
	}
	type aggregate struct {
		key      any
		count    int64
		sumCount int64
		sumFloat float64
		sumInt   int64
		allInt   bool
		overflow bool
	}
	groupValueByJoin := make(map[int64]int, groupData.Rows.Len())
	groupIndex := make(map[any]int, groupData.Rows.Len())
	groups := make([]aggregate, 0, min(groupData.Rows.Len(), 256))
	usedJoin := make(map[int64]struct{}, min(sumData.Rows.Len(), groupData.Rows.Len()))
	for chunk := range sumData.Rows.Chunks() {
		for _, row := range chunk {
			if row.Deleted != 0 {
				continue
			}
			joinValue, exists := row.positionalAt(sumJoinPos)
			if !exists {
				joinValue = row.Values[sumJoinCol]
			}
			if joinValue == nil {
				continue
			}
			key, ok := integerJoinKey(joinValue)
			if !ok {
				return nil, false, nil
			}
			usedJoin[key] = struct{}{}
		}
	}
	for chunk := range groupData.Rows.Chunks() {
		for _, row := range chunk {
			if row.Deleted != 0 {
				continue
			}
			joinValue, exists := row.positionalAt(groupJoinPos)
			if !exists {
				joinValue = row.Values[groupJoinCol]
			}
			if joinValue == nil {
				continue
			}
			key, ok := integerJoinKey(joinValue)
			if !ok {
				return nil, false, nil
			}
			if _, used := usedJoin[key]; !used {
				continue
			}
			groupValue, exists := row.positionalAt(groupValuePos)
			if !exists {
				groupValue = row.Values[groupCol]
			}
			valueKey, ok := comparableKey(groupValue)
			if !ok {
				return nil, false, nil
			}
			groupID, exists := groupIndex[valueKey]
			if !exists {
				groupID = len(groups)
				groupIndex[valueKey] = groupID
				groups = append(groups, aggregate{key: groupValue})
			}
			groupValueByJoin[key] = groupID
		}
	}
	for chunk := range sumData.Rows.Chunks() {
		for _, row := range chunk {
			if row.Deleted != 0 {
				continue
			}
			joinValue, exists := row.positionalAt(sumJoinPos)
			if !exists {
				joinValue = row.Values[sumJoinCol]
			}
			if joinValue == nil {
				continue
			}
			joinKey, ok := integerJoinKey(joinValue)
			if !ok {
				return nil, false, nil
			}
			groupID, ok := groupValueByJoin[joinKey]
			if !ok {
				continue
			}
			agg := &groups[groupID]
			agg.count++
			if sumCol == "" {
				continue
			}
			scoreValue, exists := row.positionalAt(sumValuePos)
			if !exists {
				scoreValue = row.Values[sumCol]
			}
			if integer, ok := aggregateIntegerValue(scoreValue); ok {
				if agg.sumCount == 0 {
					agg.allInt = true
				}
				agg.sumCount++
				if agg.allInt {
					if (integer > 0 && agg.sumInt > math.MaxInt64-integer) || (integer < 0 && agg.sumInt < math.MinInt64-integer) {
						agg.overflow = true
					} else {
						agg.sumInt += integer
					}
				}
				agg.sumFloat += float64(integer)
			} else if score, ok := sumFloatValue(scoreValue); ok {
				if agg.sumCount == 0 {
					agg.allInt = false
				}
				agg.sumCount++
				agg.allInt = false
				agg.sumFloat += score
			}
		}
	}
	for _, agg := range groups {
		if agg.overflow {
			return nil, true, errors.New("integer overflow")
		}
	}
	groupCollation := columnCollation(groupSchema, groupCol)
	descending := len(st.OrderBy) == 1 && st.OrderBy[0].Desc
	sort.Slice(groups, func(i, j int) bool {
		c, ok := compareGroupOrderValues(groups[i].key, groups[j].key, groupCollation)
		if !ok {
			return fmt.Sprint(groups[i].key) < fmt.Sprint(groups[j].key)
		}
		if descending {
			return c > 0
		}
		return c < 0
	})
	out := make([]any, 0, len(groups)*len(outputs))
	for _, agg := range groups {
		if st.Having != nil {
			keep, err := fastCountHaving(s, st.Having, agg.count, args)
			if err != nil {
				return nil, true, err
			}
			if !keep {
				continue
			}
		}
		var sum any
		if agg.sumCount > 0 {
			if agg.allInt {
				sum = agg.sumInt
			} else {
				sum = agg.sumFloat
			}
		}
		for _, spec := range outputs {
			switch spec.kind {
			case "group":
				out = append(out, agg.key)
			case "count":
				out = append(out, agg.count)
			case "sum":
				out = append(out, sum)
			case "avg":
				if agg.sumCount == 0 {
					out = append(out, nil)
				} else {
					out = append(out, agg.sumFloat/float64(agg.sumCount))
				}
			}
		}
	}
	cols := make([]string, len(outputs))
	for i, spec := range outputs {
		cols[i] = spec.name
	}
	return isql.NewFlatRows(cols, out), true, nil
}

func fastCountHavingSupported(expr ast.Expr) bool {
	be, ok := expr.(*ast.BinaryExpr)
	if !ok || (be.Op != lexer.EQ && be.Op != lexer.NEQ && be.Op != lexer.LT && be.Op != lexer.LTE && be.Op != lexer.GT && be.Op != lexer.GTE) {
		return false
	}
	isCount := func(e ast.Expr) bool {
		fn, ok := e.(*ast.FuncCall)
		return ok && funcName(fn) == "count" && fn.Star && len(fn.Args) == 0 && !fn.Distinct && fn.Filter == nil && fn.Over == nil
	}
	return isCount(be.Left) && isConstantExpr(be.Right) || isCount(be.Right) && isConstantExpr(be.Left)
}

func fastCountHaving(s *persistedState, expr ast.Expr, count int64, args []any) (bool, error) {
	be := expr.(*ast.BinaryExpr) // checked by fastCountHavingSupported before row aggregation
	valueExpr := be.Right
	reverse := false
	if _, ok := be.Left.(*ast.FuncCall); !ok {
		valueExpr = be.Left
		reverse = true
	}
	value, err := evalExprState(s, valueExpr, nil, &binder{args: args, state: s})
	if err != nil {
		return false, err
	}
	cmp, comparable := compareSQLite(count, value, "BINARY")
	if !comparable {
		return false, nil
	}
	if reverse {
		cmp = -cmp
	}
	switch be.Op {
	case lexer.EQ:
		return cmp == 0, nil
	case lexer.NEQ:
		return cmp != 0, nil
	case lexer.LT:
		return cmp < 0, nil
	case lexer.LTE:
		return cmp <= 0, nil
	case lexer.GT:
		return cmp > 0, nil
	case lexer.GTE:
		return cmp >= 0, nil
	default:
		return false, nil
	}
}

func integerJoinKey(value any) (int64, bool) {
	switch v := value.(type) {
	case int:
		return int64(v), true
	case int8:
		return int64(v), true
	case int16:
		return int64(v), true
	case int32:
		return int64(v), true
	case int64:
		return v, true
	case bool:
		if v {
			return 1, true
		}
		return 0, true
	case float32:
		f := float64(v)
		if f == math.Trunc(f) && f >= math.MinInt64 && f < math.MaxInt64 {
			return int64(f), true
		}
	case float64:
		if v == math.Trunc(v) && v >= math.MinInt64 && v < math.MaxInt64 {
			return int64(v), true
		}
	}
	return 0, false
}

func hasSingleColumnUniqueKey(t *catalog.Table, col string) bool {
	if t == nil {
		return false
	}
	if len(t.PrimaryKeyColumns) == 1 && catalog.Normalize(t.PrimaryKeyColumns[0]) == catalog.Normalize(col) {
		return true
	}
	for _, c := range t.Columns {
		if c.PrimaryKey && catalog.Normalize(c.Name) == catalog.Normalize(col) {
			return len(t.PrimaryKeyColumns) <= 1
		}
	}
	for _, idx := range t.Indexes {
		if !idx.Unique || len(idx.Columns) != 1 {
			continue
		}
		if catalog.Normalize(idx.Columns[0]) == catalog.Normalize(col) {
			return true
		}
	}
	return false
}

func compareGroupOrderValues(left, right any, collation string) (int, bool) {
	leftClass, rightClass := sqliteOrderClass(left), sqliteOrderClass(right)
	if leftClass >= 0 && rightClass >= 0 && leftClass != rightClass {
		return leftClass - rightClass, true
	}
	leftText, leftIsText := left.(string)
	rightText, rightIsText := right.(string)
	if leftIsText && rightIsText {
		switch collation {
		case "NOCASE":
			return compareNoCaseASCII(leftText, rightText), true
		case "RTRIM":
			leftText = strings.TrimRight(leftText, " ")
			rightText = strings.TrimRight(rightText, " ")
		}
		return strings.Compare(leftText, rightText), true
	}
	leftBlob, leftIsBlob := left.([]byte)
	rightBlob, rightIsBlob := right.([]byte)
	if leftIsBlob && rightIsBlob {
		return bytes.Compare(leftBlob, rightBlob), true
	}
	if leftClass < 0 || rightClass < 0 {
		return compareValues(left, right, collation)
	}
	return compareValues(left, right, collation)
}

func aggregateIntegerValue(value any) (int64, bool) {
	switch v := value.(type) {
	case int:
		return int64(v), true
	case int64:
		return v, true
	case bool:
		if v {
			return 1, true
		}
		return 0, true
	default:
		if !isIntegerValue(value) {
			return 0, false
		}
		return asInt(value)
	}
}

func sumFloatValue(value any) (float64, bool) {
	switch v := value.(type) {
	case string:
		parsed, _ := sqliteNumericPrefix(v)
		return parsed, true
	case []byte:
		parsed, _ := sqliteNumericPrefix(string(v))
		return parsed, true
	default:
		return asFloat(value)
	}
}

func sqliteNumericPrefix(value string) (float64, bool) {
	value = strings.TrimLeft(value, " \t\n\r\f\v")
	if value == "" {
		return 0, false
	}
	pos := 0
	if value[pos] == '+' || value[pos] == '-' {
		pos++
	}
	digits := 0
	for pos < len(value) && value[pos] >= '0' && value[pos] <= '9' {
		pos++
		digits++
	}
	if pos < len(value) && value[pos] == '.' {
		pos++
		for pos < len(value) && value[pos] >= '0' && value[pos] <= '9' {
			pos++
			digits++
		}
	}
	if digits == 0 {
		return 0, false
	}
	mantissaEnd := pos
	if pos < len(value) && (value[pos] == 'e' || value[pos] == 'E') {
		exponent := pos + 1
		if exponent < len(value) && (value[exponent] == '+' || value[exponent] == '-') {
			exponent++
		}
		exponentDigits := exponent
		for exponent < len(value) && value[exponent] >= '0' && value[exponent] <= '9' {
			exponent++
		}
		if exponent > exponentDigits {
			pos = exponent
		} else {
			pos = mantissaEnd
		}
	}
	parsed, err := strconv.ParseFloat(value[:pos], 64)
	return parsed, err == nil
}

func sqliteOrderClass(value any) int {
	switch value.(type) {
	case nil:
		return 0
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, bool, json.Number:
		return 1
	case string:
		return 2
	case []byte:
		return 3
	default:
		return -1
	}
}

func compareNoCaseASCII(left, right string) int {
	limit := len(left)
	if len(right) < limit {
		limit = len(right)
	}
	for i := 0; i < limit; i++ {
		l, r := left[i], right[i]
		if l >= 'A' && l <= 'Z' {
			l += 'a' - 'A'
		}
		if r >= 'A' && r <= 'Z' {
			r += 'a' - 'A'
		}
		if l < r {
			return -1
		}
		if l > r {
			return 1
		}
	}
	return len(left) - len(right)
}

func comparableKey(v any) (any, bool) {
	switch x := v.(type) {
	case nil, string:
		return x, true
	case int:
		return int64(x), true
	case int8:
		return int64(x), true
	case int16:
		return int64(x), true
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case bool:
		if x {
			return int64(1), true
		}
		return int64(0), true
	case float32:
		return comparableFloatKey(float64(x)), true
	case float64:
		return comparableFloatKey(x), true
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i, true
		}
		if f, err := x.Float64(); err == nil {
			return comparableFloatKey(f), true
		}
		return nil, false
	default:
		return nil, false
	}
}

func comparableFloatKey(value float64) any {
	const int64UpperExclusive = 9223372036854775808.0
	const int64LowerInclusive = -9223372036854775808.0
	if !math.IsNaN(value) && !math.IsInf(value, 0) && value == math.Trunc(value) && value >= int64LowerInclusive && value < int64UpperExclusive {
		return int64(value)
	}
	return value
}

func fastProjectors(t *catalog.Table, cols []ast.SelectColumn) ([]string, []func(rowVersion) any, bool) {
	var names []string
	var projectors []func(rowVersion) any
	for _, sel := range cols {
		if sel.Star {
			for idx, col := range t.Columns {
				c := col.Name
				colIdx := idx
				names = append(names, c)
				projectors = append(projectors, func(row rowVersion) any {
					if v, ok := row.positionalAt(colIdx); ok {
						return v
					}
					return row.Values[c]
				})
			}
			continue
		}
		col := exprColumnName(sel.Expr)
		if col == "" {
			return nil, nil, false
		}
		name := col
		if sel.Alias != nil {
			name = sel.Alias.Unquoted
		}
		if col == "rowid" || col == "_rowid_" || col == "oid" {
			names = append(names, name)
			projectors = append(projectors, func(row rowVersion) any { return row.RowID })
			continue
		}
		if _, idx, ok := t.Column(col); !ok {
			return nil, nil, false
		} else {
			c := col
			colIdx := idx
			names = append(names, name)
			projectors = append(projectors, func(row rowVersion) any {
				if v, ok := row.positionalAt(colIdx); ok {
					return v
				}
				return row.Values[c]
			})
			continue
		}
	}
	return names, projectors, true
}

func fastPredicate(t *catalog.Table, expr ast.Expr, bind *binder) (func(rowVersion) bool, bool, error) {
	if expr == nil {
		return func(rowVersion) bool { return true }, true, nil
	}
	be, ok := expr.(*ast.BinaryExpr)
	if !ok {
		return nil, false, nil
	}
	switch be.Op {
	case lexer.AND, lexer.OR:
		left, ok, err := fastPredicate(t, be.Left, bind)
		if err != nil || !ok {
			return nil, ok, err
		}
		right, ok, err := fastPredicate(t, be.Right, bind)
		if err != nil || !ok {
			return nil, ok, err
		}
		if be.Op == lexer.AND {
			return func(row rowVersion) bool { return left(row) && right(row) }, true, nil
		}
		return func(row rowVersion) bool { return left(row) || right(row) }, true, nil
	}

	leftCol := exprColumnName(be.Left)
	rightCol := exprColumnName(be.Right)
	if leftCol == "" && rightCol == "" || leftCol != "" && rightCol != "" {
		return nil, false, nil
	}
	col := leftCol
	valueExpr := be.Right
	columnOnLeft := true
	if col == "" {
		col = rightCol
		valueExpr = be.Left
		columnOnLeft = false
	}
	colIdx := -1
	if col != "rowid" && col != "_rowid_" && col != "oid" {
		if _, idx, ok := t.Column(col); ok {
			colIdx = idx
		}
	}
	val, err := evalExpr(valueExpr, nil, bind)
	if err != nil {
		if strings.Contains(err.Error(), "unsupported expression") {
			return nil, false, nil
		}
		return nil, true, err
	}
	// A blob compares as a blob: no column type converts it.
	if _, blob := val.([]byte); !blob {
		if colDef, _, found := t.Column(col); found {
			val = applyAffinity(colDef, val)
		}
	}
	return func(row rowVersion) bool {
		rv := any(nil)
		if col == "rowid" || col == "_rowid_" || col == "oid" {
			rv = row.RowID
		} else if v, ok := row.positionalAt(colIdx); ok {
			rv = v
		} else {
			rv = row.value(t, col)
		}
		left, right := rv, val
		if !columnOnLeft {
			left, right = val, rv
		}
		collate := "BINARY"
		if colDef, _, found := t.Column(col); found && colDef.Collation != "" {
			collate = strings.ToUpper(colDef.Collation)
		}
		c, ok := compareSQLite(left, right, collate)
		if !ok {
			return false
		}
		switch be.Op {
		case lexer.EQ:
			return c == 0
		case lexer.NEQ:
			return c != 0
		case lexer.LT:
			return c < 0
		case lexer.LTE:
			return c <= 0
		case lexer.GT:
			return c > 0
		case lexer.GTE:
			return c >= 0
		default:
			return false
		}
	}, true, nil
}

func candidatePositions(s *persistedState, table string, data *tableData, where ast.Expr, args []any) []int {
	if data.runtimeDeferred() {
		return nil
	}
	// Two or more bound columns of one index beat any single-column probe; a
	// lone leading column is the fallback when nothing else narrows the scan.
	if p := compositeCandidatePositions(s, table, data, where, args, 2); p != nil {
		return p
	}
	if p := singleColumnCandidatePositions(s, table, data, where, args); p != nil {
		return p
	}
	return compositeCandidatePositions(s, table, data, where, args, 1)
}

// singleColumnCandidatePositions narrows by one column: an equality or IN list
// among the ANDed terms if there is one, else the range the terms give it. The
// positions are a superset; the caller evaluates the whole WHERE on them. nil
// means nothing narrows the search.
func singleColumnCandidatePositions(s *persistedState, table string, data *tableData, where ast.Expr, args []any) []int {
	if data.runtimeDeferred() {
		return nil
	}
	if p := equalityCandidatePositions(s, table, data, where, args); p != nil {
		return p
	}
	return conjunctRangePositions(s, table, data, where, args)
}

func equalityCandidatePositions(s *persistedState, table string, data *tableData, where ast.Expr, args []any) []int {
	if be, ok := where.(*ast.BinaryExpr); ok && be.Op == lexer.AND {
		if p := equalityCandidatePositions(s, table, data, be.Left, args); p != nil {
			return p
		}
		return equalityCandidatePositions(s, table, data, be.Right, args)
	}
	col, val, ok, err := indexedEqualityPredicate(where, args)
	if err != nil {
		return nil
	}
	if !ok {
		// pk IN (...): probe each value (UPDATE/DELETE ... WHERE pk IN
		// is the sync delete shape).
		if t, tok := s.Catalog.Table(table); tok {
			if pos, ok := pkInListConjunctPositions(s, t, data, where, args); ok {
				return pos
			}
		}
		return nil
	}
	t, _ := s.Catalog.Table(table)
	val = coerceForColumn(t, col, val)
	if pk := integerPrimaryKeyColumn(t); pk == col || col == "rowid" || col == "_rowid_" || col == "oid" {
		id, ok := asInt(val)
		if !ok {
			return []int{}
		}
		pos, ok := data.lookupRowID(id)
		if !ok {
			return []int{}
		}
		return []int{pos}
	}
	idxName := equalityIndexForColumn(s, table, col)
	if idxName == "" {
		return nil
	}
	if val == nil {
		return []int{}
	}
	return data.lookupEqual(t, col, idxName, val)
}

// columnRange is the bounds the ANDed terms of a WHERE put on one column.
type columnRange struct {
	col        string
	start, end *rangeBound
}

// collectRanges adds each term's bounds to those of its column, so that
// "id >= 1 AND id < 9" reads eight rows rather than all from 1 on.
func collectRanges(ranges []columnRange, expr ast.Expr, args []any) []columnRange {
	if be, ok := expr.(*ast.BinaryExpr); ok && be.Op == lexer.AND {
		return collectRanges(collectRanges(ranges, be.Left, args), be.Right, args)
	}
	col, start, end, ok, err := indexedRangePredicate(expr, args)
	if err != nil || !ok {
		return ranges
	}
	for i := range ranges {
		if ranges[i].col == col {
			ranges[i].start = tighterStart(ranges[i].start, start)
			ranges[i].end = tighterEnd(ranges[i].end, end)
			return ranges
		}
	}
	return append(ranges, columnRange{col, start, end})
}

func conjunctRangePositions(s *persistedState, table string, data *tableData, where ast.Expr, args []any) []int {
	ranges := collectRanges(nil, where, args)
	t, ok := s.Catalog.Table(table)
	if !ok || len(ranges) == 0 {
		return nil
	}
	// The primary key first: it is the one known to name single rows.
	for _, primary := range []bool{true, false} {
		for _, r := range ranges {
			if isPrimaryKeyColumn(t, r.col) != primary {
				continue
			}
			if p := rangeCandidatePositions(s, table, data, r.col, r.start, r.end); p != nil {
				return p
			}
		}
	}
	return nil
}

type rangeBound struct {
	value     any
	inclusive bool
}

func rangeCandidatePositions(s *persistedState, table string, data *tableData, col string, start, end *rangeBound) []int {
	t, _ := s.Catalog.Table(table)
	start, end = coerceBound(t, col, start), coerceBound(t, col, end)
	if isPrimaryKeyColumn(t, col) {
		lo, hi, ok := rowidRangeBoundsSuperset(start, end)
		if !ok {
			return nil
		}
		return data.rangeRowIDs(lo, hi)
	}
	idxName := usableIndexForColumn(s, table, col)
	if idxName == "" {
		return nil
	}
	segs, ok := indexRangeSegments(start, end, columnCollation(t, col))
	if !ok {
		return nil
	}
	return data.rangeSegmentPositions(idxName, segs)
}

func runtimeIndexLookupKey(idx catalog.Index, val any) string {
	if len(idx.Columns) == 1 {
		return runtimeValueKey(val)
	}
	return indexRuntimeKey(idx, map[string]any{idx.Columns[0]: val})
}

func runtimeIndexLookupKeyBytes(idx catalog.Index, val any) []byte {
	if len(idx.Columns) != 1 {
		return []byte(runtimeIndexLookupKey(idx, val))
	}
	switch x := val.(type) {
	case string:
		key := make([]byte, 0, len(x)+2)
		key = append(key, 's', ':')
		key = append(key, x...)
		return key
	case int64:
		key := make([]byte, 0, 10)
		key = append(key, 'i', ':')
		return append(key, encodeInt64Key(x)...)
	case int:
		key := make([]byte, 0, 10)
		key = append(key, 'i', ':')
		return append(key, encodeInt64Key(int64(x))...)
	default:
		return []byte(runtimeValueKey(val))
	}
}

func hasAggregateSelect(cols []ast.SelectColumn) bool {
	for _, col := range cols {
		if _, ok := col.Expr.(*ast.FuncCall); ok {
			return true
		}
	}
	return false
}

func queryPlan(s *persistedState, query string) (*Rows, bool, error) {
	q := strings.TrimSpace(strings.TrimSuffix(query, ";"))
	if !hasFoldPrefix(q, "explain query plan ") {
		return nil, false, nil
	}
	parseMu.Lock()
	defer parseMu.Unlock()
	inner := strings.TrimSpace(q[len("explain query plan "):])
	stmt, err := parseStatementCached(inner)
	if err != nil {
		return nil, true, err
	}
	sel, ok := stmt.(*ast.SelectStmt)
	if !ok {
		return isql.NewRows([]string{"id", "parent", "notused", "detail"}, [][]any{{int64(0), int64(0), int64(0), "EXECUTE " + fmt.Sprintf("%T", stmt)}}), true, nil
	}
	var rows [][]any
	var walk func(ast.TableRef)
	walk = func(ref ast.TableRef) {
		switch r := ref.(type) {
		case *ast.SimpleTable:
			name := qname(r.Name)
			detail := "SCAN " + name
			if idx, primary := usableAccessForWhere(s, name, sel.Where); idx != "" {
				if strings.HasPrefix(idx, orderedColumnPrefix) {
					idx = "sqlite_autoindex_" + name + "_1"
				}
				if primary {
					detail = "SEARCH " + name + " USING INTEGER PRIMARY KEY"
				} else if coveringIndexForSelect(s, name, idx, sel.Columns) {
					detail = "SEARCH " + name + " USING COVERING INDEX " + idx
				} else {
					detail = "SEARCH " + name + " USING INDEX " + idx
				}
			}
			rows = append(rows, []any{int64(len(rows)), int64(0), int64(0), detail})
		case *ast.JoinTable:
			rows = append(rows, []any{int64(len(rows)), int64(0), int64(0), "NESTED LOOP JOIN"})
			walk(r.Left)
			walk(r.Right)
		}
	}
	for _, ref := range sel.From {
		walk(ref)
	}
	if len(sel.OrderBy) > 0 && !orderByUsesIndex(s, sel) {
		rows = append(rows, []any{int64(len(rows)), int64(0), int64(0), "USE TEMP B-TREE FOR ORDER BY"})
	}
	if len(sel.GroupBy) > 0 {
		rows = append(rows, []any{int64(len(rows)), int64(0), int64(0), "USE TEMP B-TREE FOR GROUP BY"})
	}
	return isql.NewRows([]string{"id", "parent", "notused", "detail"}, rows), true, nil
}

func coveringIndexForSelect(s *persistedState, table, index string, cols []ast.SelectColumn) bool {
	t, ok := s.Catalog.Table(table)
	if !ok {
		return false
	}
	var idx *catalog.Index
	for i := range t.Indexes {
		if t.Indexes[i].Name == index {
			idx = &t.Indexes[i]
			break
		}
	}
	if idx == nil || len(idx.Columns) == 0 {
		return false
	}
	indexCols := make(map[string]struct{}, len(idx.Columns))
	for _, col := range idx.Columns {
		indexCols[col] = struct{}{}
	}
	for _, sel := range cols {
		if sel.Star {
			return false
		}
		col := exprColumnName(sel.Expr)
		if col == "" {
			return false
		}
		if col == "rowid" || col == "_rowid_" || col == "oid" {
			if integerPrimaryKeyColumn(t) != "" {
				continue
			}
			return false
		}
		if _, ok := indexCols[col]; !ok {
			return false
		}
	}
	return len(cols) > 0
}

func orderByUsesIndex(s *persistedState, sel *ast.SelectStmt) bool {
	if sel == nil || len(sel.From) != 1 || len(sel.OrderBy) != 1 {
		return false
	}
	simple, ok := sel.From[0].(*ast.SimpleTable)
	if !ok {
		return false
	}
	table := qname(simple.Name)
	col := exprColumnName(sel.OrderBy[0].Expr)
	if col == "" {
		return false
	}
	if _, primary := usableAccessForColumn(s, table, col); primary {
		return true
	}
	if usableIndexForColumn(s, table, col) == "" {
		return false
	}
	if sel.Where == nil {
		return true
	}
	rcol, _, _, rok, _ := indexedRangePredicate(sel.Where, nil)
	if rok {
		return rcol == col
	}
	ecol, _, eok, _ := indexedEqualityPredicate(sel.Where, nil)
	return eok && ecol == col
}

func usableAccessForWhere(s *persistedState, table string, expr ast.Expr) (string, bool) {
	if expr == nil {
		return "", false
	}
	if col, _, _, ok, err := indexedRangePredicate(expr, nil); err == nil && ok {
		return usableAccessForColumn(s, table, col)
	}
	if be, ok := expr.(*ast.BinaryExpr); ok {
		if col := exprColumnName(be.Left); col != "" {
			return usableAccessForColumn(s, table, col)
		}
		if col := exprColumnName(be.Right); col != "" {
			return usableAccessForColumn(s, table, col)
		}
	}
	return "", false
}

func execPragma(s *persistedState, query string) (Result, bool, error) {
	name, value, ok := parsePragma(query)
	if !ok || value == "" {
		return Result{}, ok, nil
	}
	switch name {
	case "foreign_keys":
		s.Pragmas.ForeignKeys = value == "1" || strings.EqualFold(value, "on") || strings.EqualFold(value, "true")
	case "journal_mode":
		switch strings.ToLower(value) {
		case "wal", "delete", "memory", "off", "truncate", "persist":
			s.Pragmas.JournalMode = strings.ToLower(value)
		default:
			return Result{}, true, fmt.Errorf("unsupported journal_mode: %s", value)
		}
	case "synchronous":
		switch strings.ToUpper(value) {
		case "FULL", "NORMAL", "OFF", "EXTRA", "0", "1", "2", "3":
			s.Pragmas.Synchronous = strings.ToLower(value)
		default:
			return Result{}, true, fmt.Errorf("unsupported synchronous: %s", value)
		}
	case "user_version":
		i, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return Result{}, true, fmt.Errorf("invalid user_version: %s", value)
		}
		s.Pragmas.UserVersion = i
	case "application_id":
		i, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return Result{}, true, fmt.Errorf("invalid application_id: %s", value)
		}
		s.Pragmas.ApplicationID = i
	case "cache_size":
		i, err := strconv.Atoi(value)
		if err != nil {
			return Result{}, true, fmt.Errorf("invalid cache_size: %s", value)
		}
		s.Pragmas.CacheSize = i
	case "page_size":
		i, err := strconv.Atoi(value)
		if err != nil || i < 512 || i > 65536 || i&(i-1) != 0 {
			return Result{}, true, fmt.Errorf("invalid page_size: %s (power of two, 512..65536)", value)
		}
		// Like SQLite, page_size only takes effect for a new database or
		// after VACUUM; record the requested value.
		s.Pragmas.PageSize = i
	case "auto_vacuum":
		i, _ := strconv.ParseInt(value, 10, 64)
		s.Pragmas.AutoVacuum = i
	case "wal_autocheckpoint":
		i, _ := strconv.ParseInt(value, 10, 64)
		s.Pragmas.WalAutocheckpoint = i
	case "busy_timeout":
		i, _ := strconv.ParseInt(value, 10, 64)
		s.Pragmas.BusyTimeoutMs = i
	case "secure_delete":
		s.Pragmas.SecureDelete = value == "1" || strings.EqualFold(value, "on") || strings.EqualFold(value, "true")
	case "recursive_triggers":
		s.Pragmas.RecursiveTriggers = value == "1" || strings.EqualFold(value, "on") || strings.EqualFold(value, "true")
	default:
		return Result{}, true, nil
	}
	return Result{}, true, nil
}

func execMaintenance(s *persistedState, query string) (Result, bool, error) {
	q := strings.TrimSpace(strings.TrimSuffix(query, ";"))
	if q == "" {
		return Result{}, false, nil
	}
	first, _ := nextSQLField(q)
	switch strings.ToLower(first) {
	case "vacuum", "analyze":
		return Result{}, true, nil
	case "reindex":
		s.rebuildRuntime()
		return Result{}, true, nil
	default:
		return Result{}, false, nil
	}
}

func queryPragma(s *persistedState, query string) (*Rows, bool, error) {
	name, value, ok := parsePragma(query)
	if !ok || value != "" {
		return nil, ok, nil
	}
	switch name {
	case "integrity_check", "quick_check":
		check := "ok"
		for _, table := range s.Catalog.Tables {
			data := s.Tables[table.Name]
			if data == nil {
				continue
			}
			for _, row := range data.Rows.All() {
				if row.Deleted != 0 {
					continue
				}
				if err := validateRow(s, table, data, rowValuesOf(table, row), row.RowID); err != nil {
					check = err.Error()
					break
				}
			}
			if check != "ok" {
				break
			}
		}
		return isql.NewRows([]string{name}, [][]any{{check}}), true, nil
	case "foreign_keys":
		if s.Pragmas.ForeignKeys {
			return isql.NewRows([]string{"foreign_keys"}, [][]any{{int64(1)}}), true, nil
		}
		return isql.NewRows([]string{"foreign_keys"}, [][]any{{int64(0)}}), true, nil
	case "journal_mode":
		return isql.NewRows([]string{"journal_mode"}, [][]any{{s.Pragmas.JournalMode}}), true, nil
	case "synchronous":
		return isql.NewRows([]string{"synchronous"}, [][]any{{s.Pragmas.Synchronous}}), true, nil
	case "schema_version":
		return isql.NewRows([]string{"schema_version"}, [][]any{{s.Pragmas.SchemaVer}}), true, nil
	case "user_version":
		return isql.NewRows([]string{"user_version"}, [][]any{{s.Pragmas.UserVersion}}), true, nil
	case "page_size":
		return isql.NewRows([]string{"page_size"}, [][]any{{int64(s.Pragmas.PageSize)}}), true, nil
	case "cache_size":
		return isql.NewRows([]string{"cache_size"}, [][]any{{int64(s.Pragmas.CacheSize)}}), true, nil
	case "application_id":
		return isql.NewRows([]string{"application_id"}, [][]any{{s.Pragmas.ApplicationID}}), true, nil
	case "auto_vacuum":
		return isql.NewRows([]string{"auto_vacuum"}, [][]any{{s.Pragmas.AutoVacuum}}), true, nil
	case "wal_autocheckpoint":
		v := s.Pragmas.WalAutocheckpoint
		if v == 0 {
			v = 1000
		}
		return isql.NewRows([]string{"wal_autocheckpoint"}, [][]any{{v}}), true, nil
	case "busy_timeout":
		return isql.NewRows([]string{"busy_timeout"}, [][]any{{s.Pragmas.BusyTimeoutMs}}), true, nil
	case "secure_delete":
		return isql.NewRows([]string{"secure_delete"}, [][]any{{boolToInt(s.Pragmas.SecureDelete)}}), true, nil
	case "recursive_triggers":
		return isql.NewRows([]string{"recursive_triggers"}, [][]any{{boolToInt(s.Pragmas.RecursiveTriggers)}}), true, nil
	case "encoding":
		return isql.NewRows([]string{"encoding"}, [][]any{{"UTF-8"}}), true, nil
	case "page_count":
		var pages int64
		for _, data := range s.Tables {
			if data != nil {
				pages += int64(data.Rows.Len()/100 + 1)
			}
		}
		return isql.NewRows([]string{"page_count"}, [][]any{{pages}}), true, nil
	case "freelist_count":
		return isql.NewRows([]string{"freelist_count"}, [][]any{{int64(0)}}), true, nil
	case "compile_options":
		return isql.NewRows([]string{"compile_options"}, [][]any{
			{"CQLITE_VERSION=" + Version}, {"ENABLE_FTS5"}, {"ENABLE_JSON1"},
			{"ENABLE_VECTOR"}, {"ENABLE_GEO"}, {"ENABLE_ENCRYPTION"}, {"THREADSAFE=1"},
		}), true, nil
	default:
		if strings.HasPrefix(name, "table_info(") {
			table := strings.TrimSuffix(strings.TrimPrefix(name, "table_info("), ")")
			return pragmaTableInfo(s, strings.Trim(table, `'"`)), true, nil
		}
		if strings.HasPrefix(name, "index_list(") {
			table := strings.TrimSuffix(strings.TrimPrefix(name, "index_list("), ")")
			return pragmaIndexList(s, strings.Trim(table, `'"`)), true, nil
		}
		if strings.HasPrefix(name, "index_info(") {
			index := strings.TrimSuffix(strings.TrimPrefix(name, "index_info("), ")")
			return pragmaIndexInfo(s, strings.Trim(index, `'"`)), true, nil
		}
		if strings.HasPrefix(name, "foreign_key_list(") {
			table := strings.TrimSuffix(strings.TrimPrefix(name, "foreign_key_list("), ")")
			return pragmaForeignKeyList(s, strings.Trim(table, `'"`)), true, nil
		}
		return isql.NewRows([]string{name}, nil), true, nil
	}
}

func parsePragma(query string) (name, value string, ok bool) {
	q := strings.TrimSpace(strings.TrimSuffix(query, ";"))
	if !hasFoldPrefix(q, "pragma ") {
		return "", "", false
	}
	body := strings.TrimSpace(q[len("pragma "):])
	if i := strings.IndexAny(body, "=("); i >= 0 {
		if body[i] == '(' {
			return strings.ToLower(strings.TrimSpace(body)), "", true
		}
		name = strings.ToLower(strings.TrimSpace(body[:i]))
		value = strings.Trim(strings.TrimSpace(body[i+1:]), `'"`)
		return name, value, true
	}
	return strings.ToLower(body), "", true
}

func stripSQLiteStrict(query string) (string, bool) {
	q := strings.TrimSpace(query)
	semi := strings.HasSuffix(q, ";")
	if semi {
		q = strings.TrimSpace(strings.TrimSuffix(q, ";"))
	}
	upper := strings.ToUpper(q)
	if !strings.HasSuffix(upper, " STRICT") {
		if semi {
			return q + ";", false
		}
		return q, false
	}
	stripped := strings.TrimSpace(q[:len(q)-len(" STRICT")])
	if semi {
		stripped += ";"
	}
	return stripped, true
}

func normalizeInsertOrReplace(query string) string {
	q := strings.TrimSpace(query)
	prefix := "insert or replace into "
	if len(q) >= len(prefix) && strings.EqualFold(q[:len(prefix)], prefix) {
		return "REPLACE INTO " + q[len(prefix):]
	}
	return query
}

func formatDefaultSQL(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case string:
		return "'" + strings.ReplaceAll(x, "'", "''") + "'"
	default:
		return fmt.Sprint(x)
	}
}

func pragmaTableInfo(s *persistedState, table string) *Rows {
	t, ok := s.Catalog.Table(table)
	if !ok {
		if v, viewOK := s.Catalog.View(table); viewOK {
			var rows [][]any
			for i, col := range v.Columns {
				rows = append(rows, []any{int64(i), col.Name, col.DeclType, int64(0), nil, int64(0)})
			}
			return isql.NewRows([]string{"cid", "name", "type", "notnull", "dflt_value", "pk"}, rows)
		}
		return isql.NewRows([]string{"cid", "name", "type", "notnull", "dflt_value", "pk"}, nil)
	}
	var rows [][]any
	for i, col := range t.Columns {
		notnull := int64(0)
		if col.NotNull && !col.PrimaryKey {
			notnull = 1
		}
		pk := int64(0)
		if col.PrimaryKey {
			pk = 1
		}
		var dflt any
		if col.Default != nil {
			dflt = col.DefaultSQL
		}
		rows = append(rows, []any{int64(i), col.Name, col.DeclType, notnull, dflt, pk})
	}
	return isql.NewRows([]string{"cid", "name", "type", "notnull", "dflt_value", "pk"}, rows)
}

func pragmaIndexList(s *persistedState, table string) *Rows {
	t, ok := s.Catalog.Table(table)
	if !ok {
		return isql.NewRows([]string{"seq", "name", "unique", "origin", "partial"}, nil)
	}
	var rows [][]any
	for i, idx := range t.Indexes {
		unique := int64(0)
		if idx.Unique {
			unique = 1
		}
		partial := int64(0)
		if idx.Partial {
			partial = 1
		}
		rows = append(rows, []any{int64(i), idx.Name, unique, "c", partial})
	}
	return isql.NewRows([]string{"seq", "name", "unique", "origin", "partial"}, rows)
}

func pragmaIndexInfo(s *persistedState, index string) *Rows {
	cols := []string{"seqno", "cid", "name"}
	for _, t := range s.Catalog.Tables {
		for _, idx := range t.Indexes {
			if idx.Name != catalog.Normalize(index) && idx.Name != index {
				continue
			}
			rows := make([][]any, 0, len(idx.Columns))
			for seq, name := range idx.Columns {
				cid := int64(-1)
				if _, i, ok := t.Column(name); ok {
					cid = int64(i)
				}
				rows = append(rows, []any{int64(seq), cid, name})
			}
			return isql.NewRows(cols, rows)
		}
	}
	return isql.NewRows(cols, nil)
}

func pragmaForeignKeyList(s *persistedState, table string) *Rows {
	t, ok := s.Catalog.Table(table)
	cols := []string{"id", "seq", "table", "from", "to", "on_update", "on_delete", "match"}
	if !ok {
		return isql.NewRows(cols, nil)
	}
	var rows [][]any
	for i, fk := range t.ForeignKeys {
		refCols := resolveFKColumnsForPragma(fk.RefColumns)
		if parent, ok := s.Catalog.Table(fk.RefTable); ok {
			refCols = resolveFKColumns(parent, fk.RefColumns)
		}
		for j, col := range fk.Columns {
			to := ""
			if j < len(refCols) {
				to = refCols[j]
			}
			rows = append(rows, []any{int64(i), int64(j), fk.RefTable, col, to, sqliteActionName(fk.OnUpdate), sqliteActionName(fk.OnDelete), "NONE"})
		}
	}
	return isql.NewRows(cols, rows)
}

func resolveFKColumnsForPragma(cols []string) []string {
	out := append([]string(nil), cols...)
	for i, col := range out {
		if col == primaryKeyNamePlaceholder {
			out[i] = ""
		}
	}
	return out
}

func sqliteActionName(action string) string {
	switch action {
	case "cascade":
		return "CASCADE"
	case "set null":
		return "SET NULL"
	case "set default":
		return "SET DEFAULT"
	case "restrict":
		return "RESTRICT"
	default:
		return "NO ACTION"
	}
}

// buildSchemaRows serves sqlite_schema / sqlite_master to the generic executor
// so aggregates, GROUP BY, ORDER BY, LIMIT and joins all work over it.
func buildSchemaRows(s *persistedState, r *ast.SimpleTable) ([]*catalog.Table, []rowContext, error) {
	alias := catalog.Normalize(qname(r.Name))
	if r.Alias != nil {
		alias = catalog.Normalize(r.Alias.Unquoted)
	}
	cols := []string{"type", "name", "tbl_name", "rootpage", "sql"}
	var data [][]any
	names := make([]string, 0, len(s.Catalog.Tables))
	for n := range s.Catalog.Tables {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		t := s.Catalog.Tables[n]
		sql := any(t.SQL)
		if t.SQL == "" {
			sql = "CREATE TABLE " + t.Name
		}
		data = append(data, []any{"table", t.Name, t.Name, int64(0), sql})
		for _, idx := range t.Indexes {
			var isql any
			if idx.SQL != "" {
				isql = idx.SQL
			}
			data = append(data, []any{"index", idx.Name, t.Name, int64(0), isql})
		}
	}
	vnames := make([]string, 0, len(s.Catalog.Views))
	for n := range s.Catalog.Views {
		vnames = append(vnames, n)
	}
	sort.Strings(vnames)
	for _, n := range vnames {
		v := s.Catalog.Views[n]
		sql := any(v.SQL)
		if v.SQL == "" {
			sql = "CREATE VIEW " + v.Name + " AS " + v.SelectSQL
		}
		data = append(data, []any{"view", v.Name, v.Name, int64(0), sql})
	}
	t := &catalog.Table{Name: alias}
	for _, c := range cols {
		t.Columns = append(t.Columns, catalog.Column{Name: c, Type: catalog.Any, DeclType: "ANY"})
	}
	return []*catalog.Table{t}, rowsToContexts(cols, alias, data), nil
}

type rowContext struct {
	Values map[string]any
}

func buildRowSet(s *persistedState, refs []ast.TableRef) ([]*catalog.Table, []rowContext, error) {
	return buildRowSetWhere(s, refs, nil)
}

// buildRowSetWhere is buildRowSet that may use the equality conjuncts of where
// to avoid forming the full cross product of comma-separated sources. The
// caller still applies the whole WHERE afterwards, so this only drops pairs
// that the WHERE would reject anyway.
func buildRowSetWhere(s *persistedState, refs []ast.TableRef, where ast.Expr) ([]*catalog.Table, []rowContext, error) {
	if len(refs) == 0 {
		return nil, []rowContext{{Values: map[string]any{}}}, nil
	}
	if len(refs) == 1 && len(s.outerRows) == 0 {
		// No cross product to form: the seed row and merge were identity.
		return buildRefRows(s, refs[0])
	}
	var tables []*catalog.Table
	rows := []rowContext{{Values: map[string]any{}}}
	if len(s.outerRows) > 0 {
		vals := map[string]any{}
		for _, outer := range s.outerRows {
			for k, v := range outer {
				vals[k] = v
			}
		}
		rows = []rowContext{{Values: vals}}
	}
	for _, ref := range refs {
		if fn, ok := funcTableCorrelated(ref); ok {
			ts, out, err := crossLateral(s, rows, fn, nil, false)
			if err != nil {
				return nil, nil, err
			}
			tables = append(tables, ts...)
			rows = out
			continue
		}
		ts, rs, err := buildRefRows(s, ref)
		if err != nil {
			return nil, nil, err
		}
		tables = append(tables, ts...)
		if where != nil && len(s.outerRows) == 0 && len(rows) > 0 && len(rows[0].Values) > 0 && len(rs) > 8 {
			if pairs := equiConjuncts(where, sampleKeys(rows), sampleKeys(rs)); len(pairs) > 0 {
				if idx := buildJoinIndex(tables, pairs, rows, rs); idx != nil {
					rows = crossRowsIndexed(rows, rs, idx)
					continue
				}
			}
		}
		rows = crossRows(rows, rs)
	}
	return tables, rows, nil
}

func buildRowSetForSelect(s *persistedState, st *ast.SelectStmt, args []any) ([]*catalog.Table, []rowContext, error) {
	refs, where := st.From, st.Where
	previousColumns := s.leafColumns
	s.leafColumns = selectedLeafColumns(s, st)
	defer func() { s.leafColumns = previousColumns }()
	if len(refs) > 1 || (len(refs) == 1 && isJoinRef(refs[0])) {
		computeLeafFilters(s, refs, where, args)
		defer func() { s.leafKeep = nil }()
	}
	if len(refs) == 1 && len(s.outerRows) == 0 {
		if simple, ok := refs[0].(*ast.SimpleTable); ok {
			name := qname(simple.Name)
			_, isCTE := s.ctes[catalog.Normalize(name)]
			if n := catalog.Normalize(name); n == "sqlite_schema" || n == "sqlite_master" {
				isCTE = true // synthetic catalog table: no index pushdown
			}
			if !isCTE {
				// The whole WHERE still runs on the rows returned, so any one
				// indexed conjunct may narrow them: `src = ? AND type IN (...)`.
				conj := splitConjuncts(where)
				if len(conj) == 0 {
					conj = []ast.Expr{where}
				}
				try := func(e ast.Expr) (*catalog.Table, []rowContext, bool, error) {
					if col, val, ok, err := indexedEqualityPredicate(e, args); err != nil {
						return nil, nil, false, err
					} else if ok {
						if rows, used, err := buildIndexedRows(s, simple, col, val); used || err != nil {
							t, _ := s.Catalog.Table(name)
							return t, rows, true, err
						}
					} else if col, start, end, ok, err := indexedRangePredicate(e, args); err != nil {
						return nil, nil, false, err
					} else if ok {
						if rows, used, err := buildRangeRows(s, simple, col, start, end); used || err != nil {
							t, _ := s.Catalog.Table(name)
							return t, rows, true, err
						}
					} else if _, _, ok := inListColumn(e); ok {
						// pk IN (...): direct probes per value instead of
						// scanning and re-evaluating the list per row.
						if rows, used, err := buildInListRows(s, simple, e, args); used || err != nil {
							t, _ := s.Catalog.Table(name)
							return t, rows, true, err
						}
					}
					return nil, nil, false, nil
				}
				// The whole expression first (a range on one column spans two conjuncts), then each part.
				for _, e := range append([]ast.Expr{where}, conj...) {
					if e == nil {
						continue
					}
					if t, rows, used, err := try(e); err != nil {
						return nil, nil, err
					} else if used {
						return []*catalog.Table{t}, rows, nil
					}
				}
				// No condition narrows the scan: walk the ORDER BY index, so
				// LIMIT can stop early.
				if o := s.scanOrder; o != nil && s.scanSinkRef == simple {
					if t, ok := s.Catalog.Table(name); ok {
						if _, ok := orderedScan(s, t, s.Tables[catalog.Normalize(name)], o, nil, nil); ok {
							rows, _, err := buildRangeRows(s, simple, o.col, nil, nil)
							return []*catalog.Table{t}, rows, err
						}
					}
				}
			}
		}
	}
	if len(refs) == 1 && len(s.outerRows) == 0 && prefilterableWhere(where) {
		if simple, ok := refs[0].(*ast.SimpleTable); ok {
			s.scanWhere, s.scanRef, s.scanArgs = where, simple, args
			defer func() { s.scanWhere, s.scanRef, s.scanArgs = nil, nil, nil }()
		}
	}
	return buildRowSetWhere(s, refs, where)
}

const (
	leafBareKey uint8 = 1 << iota
	leafQualifiedKey
)

// selectedLeafColumns narrows row-context maps to columns and key forms referenced by this
// SELECT. A nil entry deliberately means "all columns" for stars, natural
// joins and correlated subqueries whose outer references need conservative
// handling.
func selectedLeafColumns(s *persistedState, st *ast.SelectStmt) map[*ast.SimpleTable]map[string]uint8 {
	if st == nil || st.SetOp != nil || len(st.From) == 0 {
		return nil
	}
	refs := make([]*ast.SimpleTable, 0, len(st.From))
	qualified := make(map[string]map[string]struct{})
	unqualified := make(map[string]struct{})
	unsafe := false
	var addExpr func(ast.Expr)
	addExpr = func(expr ast.Expr) {
		walkExprNodes(expr, func(e ast.Expr) {
			switch x := e.(type) {
			case *ast.Ident:
				unqualified[catalog.Normalize(x.Unquoted)] = struct{}{}
			case *ast.QualifiedIdent:
				if len(x.Parts) >= 2 {
					alias := catalog.Normalize(x.Parts[len(x.Parts)-2].Unquoted)
					col := catalog.Normalize(x.Parts[len(x.Parts)-1].Unquoted)
					if qualified[alias] == nil {
						qualified[alias] = make(map[string]struct{})
					}
					qualified[alias][col] = struct{}{}
				}
			case *ast.SubqueryExpr:
				// An uncorrelated subquery reads no outer columns, so
				// the outer row context can still be narrowed; a
				// correlated one may reference any outer column.
				if !s.subqueryIsUncorrelated(x.Subq) {
					unsafe = true
				}
			case *ast.ExistsExpr:
				if !s.subqueryIsUncorrelated(x.Subq) {
					unsafe = true
				}
			case *ast.SelectStmt:
				unsafe = true
			case *ast.InExpr:
				if x.Subq != nil && !s.subqueryIsUncorrelated(x.Subq) {
					unsafe = true
				}
			case *ast.FuncCall:
				if x.Over != nil {
					for _, expr := range x.Over.PartitionBy {
						addExpr(expr)
					}
					for _, item := range x.Over.OrderBy {
						addExpr(item.Expr)
					}
				}
			}
		})
	}
	var walkRef func(ast.TableRef)
	walkRef = func(ref ast.TableRef) {
		switch r := ref.(type) {
		case *ast.SimpleTable:
			refs = append(refs, r)
		case *ast.JoinTable:
			if r.Natural || r.Kind == ast.NaturalJoin {
				unsafe = true
			}
			walkRef(r.Left)
			walkRef(r.Right)
			addExpr(r.On)
			for _, col := range r.Using {
				unqualified[catalog.Normalize(col.Unquoted)] = struct{}{}
			}
		case *ast.FuncTable:
			for _, arg := range r.Args {
				addExpr(arg)
			}
		case *ast.SubqueryTable:
			// The inner SELECT builds its own row contexts. Outer references to
			// this alias do not identify columns of a base table here.
		case *ast.ValuesTable:
		}
	}
	for _, ref := range st.From {
		walkRef(ref)
	}
	for _, col := range st.Columns {
		if col.Star {
			unsafe = true
		}
		addExpr(col.Expr)
	}
	for _, expr := range st.DistinctOn {
		addExpr(expr)
	}
	addExpr(st.Where)
	for _, expr := range st.GroupBy {
		addExpr(expr)
	}
	addExpr(st.Having)
	for _, item := range st.OrderBy {
		addExpr(item.Expr)
	}
	if st.Limit != nil {
		addExpr(st.Limit.Count)
		addExpr(st.Limit.Offset)
	}
	for _, win := range st.Windows {
		if win.Spec == nil {
			continue
		}
		for _, expr := range win.Spec.PartitionBy {
			addExpr(expr)
		}
		for _, item := range win.Spec.OrderBy {
			addExpr(item.Expr)
		}
	}
	if unsafe {
		return nil
	}
	out := make(map[*ast.SimpleTable]map[string]uint8, len(refs))
	for _, ref := range refs {
		name := catalog.Normalize(qname(ref.Name))
		alias := name
		if ref.Alias != nil {
			alias = catalog.Normalize(ref.Alias.Unquoted)
		}
		table, ok := s.Catalog.Table(name)
		var cteCols []string
		if mat, isCTE := s.ctes[name]; isCTE {
			cteCols = mat.cols
			ok = true
		}
		if !ok {
			continue
		}
		needed := make(map[string]uint8, len(qualified[alias])+len(unqualified))
		for col := range qualified[alias] {
			needed[col] |= leafQualifiedKey
		}
		for col := range unqualified {
			if col == "rowid" || col == "_rowid_" || col == "oid" {
				needed[col] |= leafBareKey
			} else if cteCols != nil {
				for _, c := range cteCols {
					if catalog.Normalize(c) == col {
						needed[col] |= leafBareKey
						break
					}
				}
			} else if _, _, exists := table.Column(col); exists {
				needed[col] |= leafBareKey
			}
		}
		out[ref] = needed
	}
	return out
}

// scanSinkFor returns the streaming consumer registered for simple, if
// any, consuming the registration. Index-narrowed scans feed it directly
// with one reused scratch map instead of materialising a context per row
// for the consumer to fold and discard.
func scanSinkFor(s *persistedState, simple *ast.SimpleTable) func(map[string]any) error {
	if s.scanSink == nil || s.scanSinkRef != simple {
		return nil
	}
	sink := s.scanSink
	s.scanSink, s.scanSinkRef = nil, nil
	return sink
}

func buildRangeRows(s *persistedState, simple *ast.SimpleTable, col string, start, end *rangeBound) ([]rowContext, bool, error) {
	name := qname(simple.Name)
	if _, isVT := hasVirtualTables(s, name); isVT {
		return nil, false, nil
	}
	if isSchemaTableName(name) {
		return nil, false, nil
	}
	t, ok := s.Catalog.Table(name)
	if !ok {
		if _, viewOK := s.Catalog.View(name); viewOK {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("table does not exist: %s", name)
	}
	data := s.Tables[catalog.Normalize(name)]
	if data == nil {
		return nil, false, nil
	}
	reader := rowReader{s: &data.Rows}
	defer reader.close()
	var ordered func(func(int) bool)
	if o := s.scanOrder; o != nil && s.scanSinkRef == simple && o.col == col {
		if each, ok := orderedScan(s, t, data, o, start, end); ok {
			ordered = each
			o.apply()
		}
	}
	var positions []int
	if ordered == nil {
		if positions = rangeCandidatePositions(s, name, data, col, start, end); positions == nil {
			return nil, false, nil
		}
		ordered = func(fn func(int) bool) {
			for _, pos := range positions {
				if !fn(pos) {
					return
				}
			}
		}
	}
	if sink := scanSinkFor(s, simple); sink != nil {
		scratch := make(map[string]any, len(t.Columns)*2+6)
		prevTables := s.currentTables
		s.currentTables = []*catalog.Table{t}
		defer func() { s.currentTables = prevTables }()
		needed := s.leafColumns[simple]
		var sinkErr error
		ordered(func(pos int) bool {
			if pos < 0 || pos >= data.Rows.Len() {
				return true
			}
			row := reader.at(pos)
			if row.Deleted != 0 {
				return true
			}
			clear(scratch)
			fillRowContext(scratch, name, simple, t, row, needed)
			sinkErr = sink(scratch)
			return sinkErr == nil
		})
		if sinkErr != nil && !errors.Is(sinkErr, errStopScan) {
			return nil, true, sinkErr
		}
		return nil, true, nil
	}
	rows := make([]rowContext, 0, len(positions))
	for _, pos := range positions {
		if pos < 0 || pos >= data.Rows.Len() {
			continue
		}
		row := reader.at(pos)
		if row.Deleted != 0 {
			continue
		}
		rows = append(rows, rowToContext(name, simple, t, row, s.leafColumns[simple]))
	}
	return rows, true, nil
}

func buildIndexedRows(s *persistedState, simple *ast.SimpleTable, col string, val any) ([]rowContext, bool, error) {
	name := qname(simple.Name)
	if _, isCTE := s.ctes[catalog.Normalize(name)]; isCTE {
		return nil, false, nil
	}
	if _, isVT := hasVirtualTables(s, name); isVT {
		return nil, false, nil
	}
	if isSchemaTableName(name) {
		return nil, false, nil
	}
	t, ok := s.Catalog.Table(name)
	if !ok {
		if _, viewOK := s.Catalog.View(name); viewOK {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("table does not exist: %s", name)
	}
	data := s.Tables[catalog.Normalize(name)]
	if data == nil {
		return nil, false, nil
	}
	reader := rowReader{s: &data.Rows}
	defer reader.close()
	val = coerceForColumn(t, col, val)
	if pk := integerPrimaryKeyColumn(t); pk == col || col == "rowid" || col == "_rowid_" || col == "oid" {
		id, ok := asInt(val)
		if !ok {
			return nil, true, nil
		}
		pos, ok := data.lookupRowID(id)
		if !ok || data.Rows.Ref(pos).Deleted != 0 {
			return nil, true, nil
		}
		if sink := scanSinkFor(s, simple); sink != nil {
			scratch := make(map[string]any, len(t.Columns)*2+6)
			fillRowContext(scratch, name, simple, t, data.Rows.At(pos), s.leafColumns[simple])
			prevTables := s.currentTables
			s.currentTables = []*catalog.Table{t}
			err := sink(scratch)
			s.currentTables = prevTables
			if err != nil && !errors.Is(err, errStopScan) {
				return nil, true, err
			}
			return nil, true, nil
		}
		row := rowToContext(name, simple, t, data.Rows.At(pos), s.leafColumns[simple])
		return []rowContext{row}, true, nil
	}
	idxName := equalityIndexForColumn(s, name, col)
	leading := false
	if idxName == "" {
		if idxName = compositeLeadingIndex(s, name, col); idxName == "" {
			return nil, false, nil
		}
		leading = true
	}
	rows := make([]rowContext, 0, 4)
	if val == nil {
		return rows, true, nil // col = NULL is never true
	}
	each := data.eachEqual
	if leading {
		each = data.eachEqualLeading
	}
	if sink := scanSinkFor(s, simple); sink != nil {
		scratch := make(map[string]any, len(t.Columns)*2+6)
		prevTables := s.currentTables
		s.currentTables = []*catalog.Table{t}
		defer func() { s.currentTables = prevTables }()
		needed := s.leafColumns[simple]
		var sinkErr error
		each(t, col, idxName, val, func(pos int) bool {
			if pos < 0 || pos >= data.Rows.Len() {
				return true
			}
			row := reader.at(pos)
			if row.Deleted != 0 {
				return true
			}
			clear(scratch)
			fillRowContext(scratch, name, simple, t, row, needed)
			if err := sink(scratch); err != nil {
				if !errors.Is(err, errStopScan) {
					sinkErr = err
				}
				return false
			}
			return true
		})
		return nil, true, sinkErr
	}
	each(t, col, idxName, val, func(pos int) bool {
		if pos < 0 || pos >= data.Rows.Len() {
			return true
		}
		row := reader.at(pos)
		if row.Deleted != 0 {
			return true
		}
		rows = append(rows, rowToContext(name, simple, t, row, s.leafColumns[simple]))
		return true
	})
	return rows, true, nil
}

func indexedEqualityPredicate(expr ast.Expr, args []any) (string, any, bool, error) {
	be, ok := expr.(*ast.BinaryExpr)
	if !ok || be.Op != lexer.EQ {
		return "", nil, false, nil
	}
	if col := exprColumnName(be.Left); col != "" && isConstantExpr(be.Right) {
		v, err := evalExpr(be.Right, nil, &binder{args: args})
		if err != nil && strings.Contains(err.Error(), "unsupported expression") {
			return "", nil, false, nil
		}
		return col, v, err == nil, err
	}
	if col := exprColumnName(be.Right); col != "" && isConstantExpr(be.Left) {
		v, err := evalExpr(be.Left, nil, &binder{args: args})
		if err != nil && strings.Contains(err.Error(), "unsupported expression") {
			return "", nil, false, nil
		}
		return col, v, err == nil, err
	}
	return "", nil, false, nil
}

func indexedRangePredicate(expr ast.Expr, args []any) (string, *rangeBound, *rangeBound, bool, error) {
	if between, ok := expr.(*ast.BetweenExpr); ok {
		return betweenRangePredicate(between, args)
	}
	be, ok := expr.(*ast.BinaryExpr)
	if !ok {
		return "", nil, nil, false, nil
	}
	if be.Op == lexer.AND {
		lcol, lstart, lend, lok, err := indexedRangePredicate(be.Left, args)
		if err != nil || !lok {
			return "", nil, nil, lok, err
		}
		rcol, rstart, rend, rok, err := indexedRangePredicate(be.Right, args)
		if err != nil || !rok || lcol != rcol {
			return "", nil, nil, rok, err
		}
		return lcol, tighterStart(lstart, rstart), tighterEnd(lend, rend), true, nil
	}
	col, bound, isStart, ok, err := simpleRangeBound(be, args)
	if err != nil || !ok {
		return "", nil, nil, ok, err
	}
	if isStart {
		return col, bound, nil, true, nil
	}
	return col, nil, bound, true, nil
}

// betweenRangePredicate reads "col BETWEEN lo AND hi" as its two bounds.
func betweenRangePredicate(e *ast.BetweenExpr, args []any) (string, *rangeBound, *rangeBound, bool, error) {
	col := exprColumnName(e.Expr)
	if e.Not || col == "" || !isConstantExpr(e.Lo) || !isConstantExpr(e.Hi) {
		return "", nil, nil, false, nil
	}
	var bounds [2]*rangeBound
	for i, expr := range []ast.Expr{e.Lo, e.Hi} {
		v, err := evalExpr(expr, nil, &binder{args: args})
		if err != nil {
			if strings.Contains(err.Error(), "unsupported expression") {
				return "", nil, nil, false, nil
			}
			return "", nil, nil, false, err
		}
		bounds[i] = &rangeBound{value: v, inclusive: true}
	}
	return col, bounds[0], bounds[1], true, nil
}

func simpleRangeBound(be *ast.BinaryExpr, args []any) (string, *rangeBound, bool, bool, error) {
	if col := exprColumnName(be.Left); col != "" && isConstantExpr(be.Right) {
		v, err := evalExpr(be.Right, nil, &binder{args: args})
		if err != nil {
			if strings.Contains(err.Error(), "unsupported expression") {
				return "", nil, false, false, nil
			}
			return "", nil, false, false, err
		}
		switch be.Op {
		case lexer.GT:
			return col, &rangeBound{value: v, inclusive: false}, true, true, nil
		case lexer.GTE:
			return col, &rangeBound{value: v, inclusive: true}, true, true, nil
		case lexer.LT:
			return col, &rangeBound{value: v, inclusive: false}, false, true, nil
		case lexer.LTE:
			return col, &rangeBound{value: v, inclusive: true}, false, true, nil
		}
	}
	if col := exprColumnName(be.Right); col != "" && isConstantExpr(be.Left) {
		v, err := evalExpr(be.Left, nil, &binder{args: args})
		if err != nil {
			if strings.Contains(err.Error(), "unsupported expression") {
				return "", nil, false, false, nil
			}
			return "", nil, false, false, err
		}
		switch be.Op {
		case lexer.GT:
			return col, &rangeBound{value: v, inclusive: false}, false, true, nil
		case lexer.GTE:
			return col, &rangeBound{value: v, inclusive: true}, false, true, nil
		case lexer.LT:
			return col, &rangeBound{value: v, inclusive: false}, true, true, nil
		case lexer.LTE:
			return col, &rangeBound{value: v, inclusive: true}, true, true, nil
		}
	}
	return "", nil, false, false, nil
}

func tighterStart(a, b *rangeBound) *rangeBound {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	c, ok := compareValues(a.value, b.value, "BINARY")
	if !ok || c > 0 || (c == 0 && !a.inclusive) {
		return a
	}
	return b
}

func tighterEnd(a, b *rangeBound) *rangeBound {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	c, ok := compareValues(a.value, b.value, "BINARY")
	if !ok || c < 0 || (c == 0 && !a.inclusive) {
		return a
	}
	return b
}

func exprColumnName(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.Ident:
		return catalog.Normalize(e.Unquoted)
	case *ast.QualifiedIdent:
		if len(e.Parts) > 0 {
			return catalog.Normalize(e.Parts[len(e.Parts)-1].Unquoted)
		}
	}
	return ""
}

// isConstantExpr reports whether expr can be evaluated without a row: literals,
// parameters and operators/functions over them. Anything that names a column or
// runs a subquery is not constant, so it must not drive a key-lookup shortcut.
func isConstantExpr(expr ast.Expr) bool {
	switch e := expr.(type) {
	case nil:
		return true
	case *ast.Literal, *ast.NullLit, *ast.Param:
		return true
	case *ast.QualifiedIdent:
		// OLD.col / NEW.col inside a running trigger are fixed for the row change.
		if len(e.Parts) == 2 {
			_, ok := triggerLookup(nil, e.Parts[0].Unquoted, e.Parts[1].Unquoted)
			return ok
		}
		return false
	case *ast.UnaryExpr:
		return isConstantExpr(e.Expr)
	case *ast.BinaryExpr:
		return isConstantExpr(e.Left) && isConstantExpr(e.Right)
	case *ast.CastExpr:
		return isConstantExpr(e.Expr)
	case *ast.FuncCall:
		if e.Over != nil || e.Filter != nil {
			return false
		}
		for _, a := range e.Args {
			if !isConstantExpr(a) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func countParams(expr ast.Expr) int {
	switch e := expr.(type) {
	case nil:
		return 0
	case *ast.Param:
		return 1
	case *ast.BinaryExpr:
		return countParams(e.Left) + countParams(e.Right)
	case *ast.UnaryExpr:
		return countParams(e.Expr)
	case *ast.BetweenExpr:
		return countParams(e.Expr) + countParams(e.Lo) + countParams(e.Hi)
	case *ast.InExpr:
		n := countParams(e.Expr)
		for _, item := range e.List {
			n += countParams(item)
		}
		return n
	case *ast.LikeExpr:
		return countParams(e.Expr) + countParams(e.Pattern) + countParams(e.Escape)
	case *ast.CaseExpr:
		n := countParams(e.Operand) + countParams(e.Else)
		for _, when := range e.Whens {
			n += countParams(when.Cond) + countParams(when.Result)
		}
		return n
	case *ast.CastExpr:
		return countParams(e.Expr)
	case *ast.FuncCall:
		n := 0
		for _, arg := range e.Args {
			n += countParams(arg)
		}
		return n
	default:
		return 0
	}
}

// comparisonCollation picks the collation of `left op right` the way SQLite
// does: an explicit COLLATE wins; otherwise the left operand's column collation
// (BINARY included) if the left operand is a column; otherwise the right's.
func comparisonCollation(tables []*catalog.Table, left, right ast.Expr) string {
	if c, ok := left.(*ast.CollateExpr); ok {
		return strings.ToUpper(c.Collation)
	}
	if c, ok := right.(*ast.CollateExpr); ok {
		return strings.ToUpper(c.Collation)
	}
	for _, e := range []ast.Expr{left, right} {
		if c, ok := lookupColumn(tables, e); ok {
			if c.Collation == "" {
				return "BINARY"
			}
			return strings.ToUpper(c.Collation)
		}
	}
	return "BINARY"
}

// lookupColumn finds the column an expression names among the FROM tables,
// honouring a table qualifier that matches a table name (aliases are not
// tracked, so a qualifier that matches none falls back to the first table with
// that column name).
func lookupColumn(tables []*catalog.Table, expr ast.Expr) (catalog.Column, bool) {
	col := exprColumnName(expr)
	if col == "" {
		return catalog.Column{}, false
	}
	if q, ok := expr.(*ast.QualifiedIdent); ok && len(q.Parts) >= 2 {
		qual := catalog.Normalize(q.Parts[len(q.Parts)-2].Unquoted)
		for _, t := range tables {
			if catalog.Normalize(t.Name) == qual {
				if c, _, ok := t.Column(col); ok {
					return c, true
				}
			}
		}
	}
	for _, t := range tables {
		if c, _, ok := t.Column(col); ok {
			return c, true
		}
	}
	return catalog.Column{}, false
}

func collationForExpr(tables []*catalog.Table, expr ast.Expr) string {
	if c, ok := expr.(*ast.CollateExpr); ok {
		return strings.ToUpper(c.Collation)
	}
	if c, ok := lookupColumn(tables, expr); ok && c.Collation != "" {
		return strings.ToUpper(c.Collation)
	}
	return "BINARY"
}

// orderCollation is collationForExpr for ordering (ORDER BY, min, max), which
// also compares decimal text by value.
func orderCollation(tables []*catalog.Table, expr ast.Expr) string {
	if c, ok := lookupColumn(tables, expr); ok && storesDecimalText(c) {
		return decimalCollation
	}
	return collationForExpr(tables, expr)
}

type qualifiedColumnRef struct {
	table string
	col   string
}

func qualifiedColumn(expr ast.Expr) (qualifiedColumnRef, bool) {
	q, ok := expr.(*ast.QualifiedIdent)
	if !ok || len(q.Parts) < 2 {
		return qualifiedColumnRef{}, false
	}
	return qualifiedColumnRef{
		table: catalog.Normalize(q.Parts[len(q.Parts)-2].Unquoted),
		col:   catalog.Normalize(q.Parts[len(q.Parts)-1].Unquoted),
	}, true
}

func funcName(fn *ast.FuncCall) string {
	if fn == nil || fn.Name == nil || len(fn.Name.Parts) == 0 {
		return ""
	}
	return strings.ToLower(fn.Name.Parts[len(fn.Name.Parts)-1].Unquoted)
}

func usableIndexForColumn(s *persistedState, table, col string) string {
	idx, primary := usableAccessForColumn(s, table, col)
	if primary {
		return ""
	}
	return idx
}

// compositeLeadingIndex names a plain multi-column index whose first column is
// col, usable for equality on col alone (a prefix probe). It skips unique
// bookkeeping indexes, partial and expression indexes, and non-binary columns.
func compositeLeadingIndex(s *persistedState, table, col string) string {
	t, ok := s.Catalog.Table(table)
	if !ok {
		return ""
	}
	if c, _, ok := t.Column(col); !ok || (c.Collation != "" && c.Collation != "BINARY") {
		return ""
	}
	for _, idx := range t.Indexes {
		if len(idx.Columns) > 1 && idx.Columns[0] == col && !idx.Partial && idx.Where == "" && idx.Expression == "" &&
			!strings.HasPrefix(idx.Name, uniqueColumnPrefix) && !strings.HasPrefix(idx.Name, uniqueIndexPrefix) {
			return idx.Name
		}
	}
	return ""
}

func usableAccessForColumn(s *persistedState, table, col string) (string, bool) {
	t, ok := s.Catalog.Table(table)
	if !ok {
		return "", false
	}
	if pk := integerPrimaryKeyColumn(t); pk == col || col == "rowid" || col == "_rowid_" || col == "oid" {
		return "PRIMARY", true
	}
	for _, idx := range t.Indexes {
		// Single-column lookups build a single-value index key. A composite
		// index has a tuple key, so using it for only its first column can
		// incorrectly return no rows. Fall back to a scan in that case.
		if len(idx.Columns) == 1 && idx.Columns[0] == col {
			return idx.Name, false
		}
	}
	if c, _, ok := t.Column(col); ok {
		if idx, ok := orderedColumnIndex(t, c); ok {
			return idx.Name, false
		}
	}
	return "", false
}

func buildRefRows(s *persistedState, ref ast.TableRef) ([]*catalog.Table, []rowContext, error) {
	switch r := ref.(type) {
	case *ast.SimpleTable:
		if f := s.leafKeep[r]; f != nil {
			return buildFilteredRows(s, r, f)
		}
		return buildSimpleRows(s, r, nil)
	case *ast.JoinTable:
		return buildJoinRows(s, r)
	case *ast.SubqueryTable:
		return buildSubqueryRows(s, r)
	case *ast.ValuesTable:
		return buildValuesRows(s, r)
	case *ast.FuncTable:
		return buildFuncTableRows(s, r)
	default:
		return nil, nil, fmt.Errorf("unsupported table reference: %T", ref)
	}
}

// isSchemaTableName reports the synthetic catalog tables.
func isSchemaTableName(name string) bool {
	n := catalog.Normalize(name)
	return n == "sqlite_schema" || n == "sqlite_master"
}

func buildSimpleRows(s *persistedState, r *ast.SimpleTable, keep func(rowVersion) bool) ([]*catalog.Table, []rowContext, error) {
	// Consume the prefilter request first: views, CTEs and nested selects
	// reached from here must not see a WHERE meant for this scan.
	pre, preRef := s.scanWhere, s.scanRef
	s.scanWhere, s.scanRef = nil, nil
	sink, sinkRef := s.scanSink, s.scanSinkRef
	s.scanSink, s.scanSinkRef = nil, nil
	name := qname(r.Name)
	if n := catalog.Normalize(name); (n == "sqlite_schema" || n == "sqlite_master") && s.ctes[n] == nil {
		if _, real := s.Catalog.Table(name); !real {
			return buildSchemaRows(s, r)
		}
	}
	if s.compositeRead && r.Name != nil && len(r.Name.Parts) > 1 {
		name = catalog.Normalize(r.Name.Parts[0].Unquoted) + "." + name
	}
	if mat, ok := s.ctes[catalog.Normalize(name)]; ok {
		if keep != nil {
			return nil, nil, errors.New("CTE rows cannot be filtered by row predicate")
		}
		return buildCTERows(r, mat, s.leafColumns[r])
	}
	if vt, isVT := hasVirtualTables(s, name); isVT {
		return buildVirtualRows(s, vt, r, keep)
	}
	t, ok := s.Catalog.Table(name)
	if !ok {
		if view, viewOK := s.Catalog.View(name); viewOK {
			return buildViewRows(s, r, view)
		}
		return nil, nil, fmt.Errorf("table does not exist: %s", name)
	}
	data := s.Tables[catalog.Normalize(name)]
	if sink != nil && sinkRef == r && keep == nil {
		// Streaming consumer: hand each live row over on one reused map.
		scratch := make(map[string]any, len(t.Columns)*2+6)
		prevTables := s.currentTables
		s.currentTables = []*catalog.Table{t}
		defer func() { s.currentTables = prevTables }()
		needed := s.leafColumns[r]
		for _, row := range data.Rows.All() {
			if row.Deleted != 0 {
				continue
			}
			clear(scratch)
			fillRowContext(scratch, name, r, t, row, needed)
			if err := sink(scratch); err != nil {
				if errors.Is(err, errStopScan) {
					break
				}
				return nil, nil, err
			}
		}
		return []*catalog.Table{t}, nil, nil
	}
	var rows []rowContext
	var scratch map[string]any
	var scratchBind binder
	if pre != nil && preRef == r && keep == nil {
		scratch = make(map[string]any, len(t.Columns)*2+6)
		scratchBind = binder{args: s.scanArgs}
		// Comparison affinity is resolved through the tables in scope.
		prevTables := s.currentTables
		s.currentTables = []*catalog.Table{t}
		defer func() { s.currentTables = prevTables }()
	} else if keep == nil {
		rows = make([]rowContext, 0, data.Rows.Len())
	}
	needed := s.leafColumns[r]
	for _, row := range data.Rows.All() {
		if row.Deleted != 0 {
			continue
		}
		if keep != nil && !keep(row) {
			continue
		}
		if scratch != nil {
			clear(scratch)
			fillRowContext(scratch, name, r, t, row, needed)
			b := scratchBind
			if ok, err := matchWhereState(s, pre, scratch, &b); err == nil && !ok {
				continue
			}
		}
		rows = append(rows, rowToContext(name, r, t, row, needed))
	}
	return []*catalog.Table{t}, rows, nil
}

func buildViewRows(s *persistedState, r *ast.SimpleTable, view *catalog.View) ([]*catalog.Table, []rowContext, error) {
	s.ensureRuntime()
	stmt, release, err := parseViewSelectStatement(view.SelectSQL)
	defer release()
	if err != nil {
		return nil, nil, err
	}
	sel, ok := stmt.(*ast.SelectStmt)
	if !ok {
		return nil, nil, fmt.Errorf("view is not a SELECT: %s", view.Name)
	}
	rows, err := execViewSelect(s, sel)
	if err != nil {
		return nil, nil, err
	}
	cols := view.Columns
	if len(cols) == 0 {
		for _, name := range rows.Columns {
			cols = append(cols, catalog.Column{Name: catalog.Normalize(name), Type: catalog.Any, DeclType: "ANY"})
		}
	}
	t := &catalog.Table{Name: view.Name, Columns: cols, SQL: view.SQL}
	var contexts []rowContext
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		contexts = append(contexts, viewRowToContext(view.Name, r, t, row))
	}
	return []*catalog.Table{t}, contexts, nil
}

// parseViewSelectStatement parses a view's SELECT. See parseOneUnpooled for the
// release function.
func parseViewSelectStatement(sql string) (ast.Statement, func(), error) {
	parser := sqlparser.NewString(sql)
	stmt, err := parser.Next()
	return stmt, func() { runtime.KeepAlive(parser) }, err
}

func viewRowToContext(name string, r *ast.SimpleTable, t *catalog.Table, row []any) rowContext {
	alias := name
	if r.Alias != nil {
		alias = catalog.Normalize(r.Alias.Unquoted)
	}
	vals := make(map[string]any, len(t.Columns)*3)
	for i, col := range t.Columns {
		var v any
		if i < len(row) {
			v = row[i]
		}
		vals[col.Name] = v
		vals[qualifiedKey(alias, col.Name)] = v
	}
	return rowContext{Values: vals}
}

func rowToContext(name string, r *ast.SimpleTable, t *catalog.Table, row rowVersion, needed map[string]uint8) rowContext {
	entryCount := len(t.Columns) * 2
	if needed != nil {
		entryCount = 0
		for _, use := range needed {
			if use&leafBareKey != 0 {
				entryCount++
			}
			if use&leafQualifiedKey != 0 {
				entryCount++
			}
		}
	}
	vals := make(map[string]any, entryCount+6)
	fillRowContext(vals, name, r, t, row, needed)
	return rowContext{Values: vals}
}

var rowidAliasNames = [...]string{"rowid", "_rowid_", "oid"}

// Qualified row-context keys ("alias.col") are the same strings for
// every row of every scan; concatenating them per row was several
// allocations per row on star/unsafe scans. Cache them process-wide:
// the key space is bounded by (alias, column) pairs in schemas.
var qualifiedKeyCache = struct {
	sync.RWMutex
	m map[[2]string]string
}{m: map[[2]string]string{}}

func qualifiedKey(alias, col string) string {
	k := [2]string{alias, col}
	qualifiedKeyCache.RLock()
	v, ok := qualifiedKeyCache.m[k]
	qualifiedKeyCache.RUnlock()
	if ok {
		return v
	}
	v = alias + "." + col
	qualifiedKeyCache.Lock()
	if len(qualifiedKeyCache.m) < 65536 {
		qualifiedKeyCache.m[k] = v
	}
	qualifiedKeyCache.Unlock()
	return v
}

// fillRowContext writes the keys of one row into vals. It is the body of
// rowToContext, split out so a scan can reuse one scratch map to test a row
// before deciding to keep it.
func fillRowContext(vals map[string]any, name string, r *ast.SimpleTable, t *catalog.Table, row rowVersion, needed map[string]uint8) {
	alias := name
	if r.Alias != nil {
		alias = catalog.Normalize(r.Alias.Unquoted)
	}
	for _, col := range t.Columns {
		use := leafBareKey | leafQualifiedKey
		if needed != nil {
			use = needed[col.Name]
			if use == 0 {
				continue
			}
		}
		v := row.value(t, col.Name)
		if use&leafBareKey != 0 {
			vals[col.Name] = v
		}
		// Qualified keys use the alias only: with a self-join the table
		// name would collide between the two instances.
		if use&leafQualifiedKey != 0 {
			vals[qualifiedKey(alias, col.Name)] = v
		}
	}
	var rid any // boxed lazily, once, only if a rowid alias is wanted
	for _, rowidName := range rowidAliasNames {
		use := uint8(leafBareKey | leafQualifiedKey)
		if needed != nil {
			use = needed[rowidName]
		}
		if use != 0 && rid == nil {
			rid = row.RowID
		}
		if use&leafBareKey != 0 {
			vals[rowidName] = rid
		}
		if use&leafQualifiedKey != 0 {
			vals[qualifiedKey(alias, rowidName)] = rid
		}
	}
}

// prefilterableWhere reports whether a WHERE clause can be tested on a scratch
// row before the row is materialised: only columns, literals, parameters and
// operators, so repeating the test later (the executor re-applies the whole
// WHERE) cannot change the outcome.
func prefilterableWhere(where ast.Expr) bool {
	if where == nil {
		return false
	}
	ok := true
	walkExprNodes(where, func(e ast.Expr) {
		switch e.(type) {
		case *ast.Ident, *ast.QualifiedIdent, *ast.Literal, *ast.NullLit, *ast.Param,
			*ast.BinaryExpr, *ast.UnaryExpr, *ast.BetweenExpr, *ast.InExpr,
			*ast.LikeExpr, *ast.IsExpr, *ast.IsNullExpr, *ast.CollateExpr, *ast.CastExpr:
		default:
			ok = false
		}
	})
	if !ok {
		return false
	}
	// IN (subquery) and similar keep their own state; only literal lists.
	walkExprNodes(where, func(e ast.Expr) {
		if in, isIn := e.(*ast.InExpr); isIn && in.Subq != nil {
			ok = false
		}
	})
	return ok
}

func crossRows(left, right []rowContext) []rowContext {
	// Crossing with the empty seed row (the usual first FROM item) is the
	// identity. The right-hand maps are built fresh for this statement, so
	// they can be used directly instead of being cloned row by row.
	if len(left) == 1 && len(left[0].Values) == 0 {
		return right
	}
	out := make([]rowContext, 0, len(left)*len(right))
	for _, l := range left {
		for _, r := range right {
			out = append(out, mergeRows(l, r))
		}
	}
	return out
}

func mergeRows(left, right rowContext) rowContext {
	vals := cloneValues(left.Values)
	for k, v := range right.Values {
		vals[k] = v
	}
	return rowContext{Values: vals}
}

func tableForWrite(s *persistedState, name string) (*catalog.Table, *tableData, error) {
	t, ok := s.Catalog.Table(name)
	if !ok {
		return nil, nil, fmt.Errorf("table does not exist: %s", name)
	}
	key := catalog.Normalize(name)
	data := s.Tables[key]
	if data == nil {
		data = &tableData{}
		s.Tables[key] = data
	}
	return t, data, nil
}

// noRow is the self argument of validateRow for a row being inserted: it has no
// existing row of its own to exclude. It must not be 0, because 0 is a valid
// rowid and the row holding it would then never conflict with anything.
const noRow = int64(math.MinInt64)

func validateRow(s *persistedState, t *catalog.Table, data *tableData, values map[string]any, self int64) error {
	return validateRowFrom(s, t, data, values, self, nil)
}

// validateRowFrom validates values as the new state of row self. When old is
// the row's current state, a unique or primary-key value that the update leaves
// unchanged cannot introduce a duplicate, so its table scan is skipped: that
// keeps a bulk UPDATE linear instead of quadratic.
func validateRowFrom(s *persistedState, t *catalog.Table, data *tableData, values map[string]any, self int64, old map[string]any) error {
	if err := computeGenerated(t, values); err != nil {
		return err
	}
	if err := validateChecks(t, values); err != nil {
		return err
	}
	for _, col := range t.Columns {
		v := values[col.Name]
		if col.NotNull && v == nil {
			return fmt.Errorf("column %s cannot be null", col.Name)
		}
		if (col.Unique || isSingleColumnPrimaryKey(t, col.Name)) && v != nil &&
			!(old != nil && valuesEqual(old[col.Name], v, col.Collation)) {
			// A new row whose INTEGER PRIMARY KEY is the rowid is checked with
			// the rowid lookup instead of a scan of every row.
			if self == noRow && !t.WithoutRowID && col.Name == integerPrimaryKeyColumn(t) {
				if id, ok := asInt(v); ok {
					if err := validateIntegerPrimaryKeyFast(t, data, id, col.Name); err != nil {
						return err
					}
					continue
				}
			}
			// A row keeping its own rowid as INTEGER PRIMARY KEY cannot collide:
			// only rows with that rowid hold the value, and the scan below
			// skips them. Without this, integrity_check was quadratic.
			if self != noRow && !t.WithoutRowID && col.Name == integerPrimaryKeyColumn(t) {
				if id, ok := asInt(v); ok && id == self {
					continue
				}
			}
			if conflict, ok := uniqueColumnConflict(t, data, col, v, self); ok {
				if conflict {
					return fmt.Errorf("unique constraint failed: %s.%s", t.Name, col.Name)
				}
				continue
			}
			for _, row := range data.Rows.All() {
				if row.Deleted == 0 && row.RowID != self && valuesEqual(rowColumn(t, row, col.Name), v, col.Collation) {
					return fmt.Errorf("unique constraint failed: %s.%s", t.Name, col.Name)
				}
			}
			for _, row := range data.Pending {
				if row.Deleted == 0 && row.RowID != self && valuesEqual(rowColumn(t, row, col.Name), v, col.Collation) {
					return fmt.Errorf("unique constraint failed: %s.%s", t.Name, col.Name)
				}
			}
		}
	}
	for _, idx := range t.Indexes {
		if !idx.Unique {
			continue
		}
		newIncluded, err := partialIndexIncludesRow(s, idx, values)
		if err != nil {
			return err
		}
		if !newIncluded {
			continue
		}
		if old != nil {
			// Same key values, and the row was already in the index: unchanged.
			same := true
			for _, col := range idx.Columns {
				if values[col] == nil || !valuesEqual(old[col], values[col], columnCollation(t, col)) {
					same = false
					break
				}
			}
			if same {
				wasIn, err := partialIndexIncludesRow(s, idx, old)
				if err != nil {
					return err
				}
				if wasIn {
					continue
				}
			}
		}
		if _, found, err := uniqueIndexConflict(s, t, data, idx, values, self); err != nil {
			return err
		} else if found {
			return fmt.Errorf("unique constraint failed: %s.%s", t.Name, idx.Name)
		}
	}
	if s.Pragmas.ForeignKeys {
		for _, fk := range t.ForeignKeys {
			if err := validateForeignKey(s, t, fk, values); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateChecks(t *catalog.Table, values map[string]any) error {
	for _, col := range t.Columns {
		if col.Check == "" {
			continue
		}
		ok, err := evalCheckExpression(col.Check, values)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("check constraint failed: %s", col.Name)
		}
	}
	for i, check := range t.Checks {
		ok, err := evalCheckExpression(check, values)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("check constraint failed: %s.%d", t.Name, i+1)
		}
	}
	return nil
}

// evalCheckExpression evaluates a CHECK constraint with the ordinary expression
// evaluator, so every operator and function an expression can use works in a
// CHECK too (IN, BETWEEN, LIKE, OR, NOT, CASE, length(), ...). The constraint
// holds unless it evaluates to false; NULL passes, as in SQL.
func evalCheckExpression(expr string, values map[string]any) (bool, error) {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return true, nil
	}
	parsed, giveBack, err := borrowExpr(expr)
	if err != nil {
		return false, fmt.Errorf("invalid check expression %q: %w", expr, err)
	}
	defer giveBack()
	v, err := evalExpr(parsed, values, &binder{})
	if err != nil {
		return false, err
	}
	if v == nil {
		return true, nil
	}
	return truthy(v), nil
}

func validateForeignKey(s *persistedState, child *catalog.Table, fk catalog.ForeignKey, values map[string]any) error {
	err := findForeignKeyParent(s, fk, values)
	if errors.Is(err, errForeignKey) && deferForeignKey(s, child, fk, values, fk.Columns) {
		return nil
	}
	return err
}

func findForeignKeyParent(s *persistedState, fk catalog.ForeignKey, values map[string]any) error {
	refTable, ok := s.Catalog.Table(fk.RefTable)
	if !ok {
		return fmt.Errorf("foreign key mismatch: missing table %s", fk.RefTable)
	}
	refData, err := allRows(s, refTable)
	if err != nil {
		return err
	}
	refCols := resolveFKColumns(refTable, fk.RefColumns)
	if len(refCols) != len(fk.Columns) {
		return errors.New("foreign key mismatch")
	}
	for _, col := range fk.Columns {
		if values[col] == nil {
			return nil
		}
	}
	for _, row := range refData.Rows.All() {
		if row.Deleted != 0 {
			continue
		}
		match := true
		for i, col := range fk.Columns {
			match = match && reflect.DeepEqual(values[col], rowColumn(refTable, row, refCols[i]))
		}
		if match {
			return nil
		}
	}
	return errForeignKey
}

var errForeignKey = errors.New("foreign key constraint failed")

// allRows returns t's data with every row in Rows: a table not yet loaded
// from its checkpoint, or with inserts still staged, would otherwise look
// empty or short to a foreign-key scan.
func allRows(s *persistedState, t *catalog.Table) (*tableData, error) {
	data := s.Tables[t.Name]
	if data == nil {
		return &tableData{}, nil
	}
	if len(data.lazyRecords) > 0 || data.lazyPath != "" {
		data.materializePending(t)
		data.prepareIndexSidecar(t)
		if err := data.materializeLazy(t); err != nil {
			return nil, err
		}
		data.rebuildRuntime(t)
	}
	data.materializePending(t)
	return data, nil
}

// deferredKey is a child key that had no parent when it was last checked.
type deferredKey struct {
	table  string
	fk     catalog.ForeignKey
	values []any
}

// deferForeignKey postpones a violation to commit when the key allows it. The
// key's values are values[from[i]].
func deferForeignKey(s *persistedState, child *catalog.Table, fk catalog.ForeignKey, values map[string]any, from []string) bool {
	if !fk.Deferred || s.deferred == nil || child == nil {
		return false
	}
	k := deferredKey{table: child.Name, fk: fk, values: make([]any, len(from))}
	for i, col := range from {
		k.values[i] = values[col]
	}
	*s.deferred = append(*s.deferred, k)
	return true
}

// checkDeferredKeys fails when a postponed key still has a child row and no
// parent.
func (t *Tx) checkDeferredKeys() error {
	s := &t.writes
	if s.deferred == nil || len(*s.deferred) == 0 {
		return nil
	}
	t.flushPendingInsertLogs()
	s.materializePending()
	for _, k := range *s.deferred {
		child, ok := s.Catalog.Table(k.table)
		if !ok {
			continue
		}
		data := s.Tables[child.Name]
		for i := range data.Rows.Len() {
			row := data.Rows.At(i)
			if row.Deleted != 0 {
				continue
			}
			values := make(map[string]any, len(k.fk.Columns))
			match := true
			for j, col := range k.fk.Columns {
				v := rowColumn(child, row, col)
				values[col] = v
				match = match && reflect.DeepEqual(v, k.values[j])
			}
			if match {
				if err := findForeignKeyParent(s, k.fk, values); err != nil {
					return err
				}
				break
			}
		}
	}
	// The statements would fail if replayed without this deferral, so log the
	// row changes instead.
	t.markDirect()
	return nil
}

func resolveFKColumns(t *catalog.Table, cols []string) []string {
	var out []string
	for _, col := range cols {
		if col == primaryKeyNamePlaceholder {
			out = append(out, primaryKeyColumns(t)...)
		} else {
			out = append(out, col)
		}
	}
	return out
}

func primaryKeyColumns(t *catalog.Table) []string {
	if t == nil {
		return nil
	}
	if len(t.PrimaryKeyColumns) > 0 {
		return t.PrimaryKeyColumns
	}
	// Older snapshots do not store key order explicitly. Preserve their
	// primary-key membership using the table's column order until rewritten.
	var cols []string
	for _, col := range t.Columns {
		if col.PrimaryKey {
			cols = append(cols, col.Name)
		}
	}
	return cols
}

// integerPrimaryKeyColumn returns the INTEGER PRIMARY KEY column of t, if any.
// It is computed on every call: a per-table cache written here raced when
// concurrent readers shared a catalog entry, and the scan over a handful of
// columns is cheaper than the synchronisation a safe cache would need.
func integerPrimaryKeyColumn(t *catalog.Table) string {
	if t == nil {
		return ""
	}
	return integerPrimaryKeyColumnUncached(t)
}

func integerPrimaryKeyColumnUncached(t *catalog.Table) string {
	primaryKeyName := ""
	primaryKeyDecl := ""
	for _, col := range t.Columns {
		if !col.PrimaryKey {
			continue
		}
		if primaryKeyName != "" {
			return ""
		}
		primaryKeyName = col.Name
		primaryKeyDecl = col.DeclType
	}
	base := declBase(primaryKeyDecl)
	if primaryKeyName != "" && (base == "INTEGER" || base == "SERIAL" || base == "BIGSERIAL") {
		return primaryKeyName
	}
	return ""
}

func isSingleColumnPrimaryKey(t *catalog.Table, name string) bool {
	if t == nil {
		return false
	}
	var primaryKey string
	for _, col := range t.Columns {
		if !col.PrimaryKey {
			continue
		}
		if primaryKey != "" {
			return false
		}
		primaryKey = col.Name
	}
	return primaryKey != "" && primaryKey == name
}

func coerce(col catalog.Column, v any, strict bool) (any, error) {
	// These values are already canonical SQLite storage values. Keep common
	// integer and text binds out of the reflection and conversion path.
	switch v.(type) {
	case int64:
	case string:
		// Clone: bound text may alias a caller buffer (unsafe.String)
		// that mutates after Exec returns.
		v = strings.Clone(v.(string))
	default:
		var err error
		v, err = normalizeSQLiteBindValue(v)
		if err != nil {
			return nil, err
		}
	}
	if v == nil {
		// An explicit NULL into an INTEGER PRIMARY KEY (rowid alias) asks for
		// an automatic rowid, as in SQLite; the insert path assigns it.
		if col.NotNull && col.PrimaryKey {
			if base := declBase(col.DeclType); base == "INTEGER" || base == "SERIAL" || base == "BIGSERIAL" {
				return nil, nil
			}
		}
		if col.NotNull {
			return nil, fmt.Errorf("column %s cannot be null", col.Name)
		}
		return nil, nil
	}
	if col.Type == catalog.JSON {
		// JSON columns keep documents as UTF-8 text, but unlike ordinary TEXT
		// columns they reject malformed documents. Structured Go bind values
		// have already been JSON-marshaled by normalizeSQLiteBindValue.
		var document string
		switch value := v.(type) {
		case string:
			document = value
		case []byte:
			document = string(value)
		default:
			return nil, fmt.Errorf("cannot store %T in JSON column %s", v, col.Name)
		}
		if !validJSONString(document) {
			return nil, fmt.Errorf("invalid JSON for column %s", col.Name)
		}
		return document, nil
	}
	if ev, handled, err := coerceExtended(col, v, strict); handled {
		return ev, err
	}
	if !strict {
		return applyAffinity(col, v), nil
	}
	if !strictDeclAllowed(col) {
		return nil, fmt.Errorf("unsupported STRICT column type: %s", col.DeclType)
	}
	switch col.Type {
	case catalog.Any:
		return v, nil
	case catalog.Integer:
		if i, ok := asInt(v); ok {
			return i, nil
		}
	case catalog.Real:
		if f, ok := asFloat(v); ok {
			return f, nil
		}
	case catalog.Text:
		if s, ok := v.(string); ok {
			return s, nil
		}
		return fmt.Sprint(v), nil
	case catalog.JSON:
		return v, nil // handled above; retained for exhaustive type handling
	case catalog.Blob:
		if x, ok := v.([]byte); ok {
			return x, nil
		}
	}
	return nil, fmt.Errorf("cannot store %T in %s column %s", v, col.Type, col.Name)
}

func applyAffinity(col catalog.Column, v any) any {
	if v == nil {
		return nil
	}
	switch col.Type {
	case catalog.Integer, catalog.Numeric:
		if n, ok := affinityNumber(v); ok {
			if f, isReal := n.(float64); isReal && f == math.Trunc(f) && f >= math.MinInt64 && f < math.MaxInt64 {
				return int64(f)
			}
			return n
		}
	case catalog.Real:
		if n, ok := affinityNumber(v); ok {
			f, _ := asFloat(n)
			return f
		}
	case catalog.Text, catalog.JSON:
		switch x := v.(type) {
		case string:
			return v
		case []byte:
			return string(x)
		default:
			return sqliteText(v)
		}
	}
	return v
}

// affinityNumber reads v as a number the way SQLite's column affinity does:
// text converts only when all of it is a decimal number.
func affinityNumber(v any) (any, bool) {
	switch x := v.(type) {
	case int64, float64:
		return x, true
	case int:
		return int64(x), true
	case bool:
		i, _ := asInt(x)
		return i, true
	case string:
		return wellFormedNumber(x)
	case json.Number:
		return wellFormedNumber(string(x))
	}
	return nil, false
}

type binder struct {
	args  []any
	pos   int
	named map[string]any
	// state lets expression evaluation run subqueries (scalar, EXISTS, IN)
	// wherever they are nested. evalExprState fills it in.
	state *persistedState
	// aggVals holds already-computed aggregate results while an expression
	// that wraps aggregates (CASE WHEN count(*) > 2 ...) is evaluated.
	aggVals map[*ast.FuncCall]any
}

func (b *binder) next() (any, error) {
	if b.pos >= len(b.args) {
		return nil, errors.New("not enough bind parameters")
	}
	for b.pos < len(b.args) {
		v := b.args[b.pos]
		b.pos++
		if isNamedSource(v) {
			continue
		}
		return normalizeSQLiteBindValue(v)
	}
	return nil, errors.New("not enough bind parameters")
}

// positional returns the idx-th (0-based) non-named argument.
func (b *binder) positional(idx int) (any, bool) {
	n := 0
	for _, v := range b.args {
		if isNamedSource(v) {
			continue
		}
		if n == idx {
			return v, true
		}
		n++
	}
	return nil, false
}

// paramNode resolves a placeholder. A positional "?" is looked up by the
// ordinal the parser assigned (textual order in the statement), so the result
// never depends on evaluation order, CTE/subquery nesting, short-circuiting or
// per-row re-evaluation.
func (b *binder) paramNode(e *ast.Param) (any, error) {
	if e.Index > 0 {
		v, ok := b.positional(int(e.Index) - 1)
		if !ok {
			return nil, errors.New("not enough bind parameters")
		}
		return normalizeSQLiteBindValue(v)
	}
	return b.param(e.Raw)
}

func (b *binder) rawParamNode(e *ast.Param) (any, error) {
	if e.Index > 0 {
		v, ok := b.positional(int(e.Index) - 1)
		if !ok {
			return nil, errors.New("not enough bind parameters")
		}
		return v, nil
	}
	return b.rawParam(e.Raw)
}

// ensureNamed builds the named-argument map once per statement: row-level
// evaluation makes a new binder per row, and rebuilding the map each time
// dominated join and filter cost.
func (b *binder) ensureNamed() {
	if b.named != nil {
		return
	}
	if st := b.state; st != nil && len(b.args) > 0 && len(st.namedArgs) > 0 && len(st.namedKey) == len(b.args) && &st.namedKey[0] == &b.args[0] {
		b.named = st.namedArgs
		return
	}
	b.named = make(map[string]any)
	for _, arg := range b.args {
		addNamedSource(b.named, arg)
	}
	if st := b.state; st != nil && len(b.args) > 0 {
		st.namedKey, st.namedArgs = b.args, b.named
	}
}

func (b *binder) param(raw []byte) (any, error) {
	name := parameterName(raw)
	if name == "" {
		return b.next()
	}
	b.ensureNamed()
	if v, ok := b.named[name]; ok {
		return normalizeSQLiteBindValue(v)
	}
	if v, ok := b.named[catalog.Normalize(name)]; ok {
		return normalizeSQLiteBindValue(v)
	}
	return nil, fmt.Errorf("missing named bind parameter: %s", name)
}

func (b *binder) rawParam(raw []byte) (any, error) {
	name := parameterName(raw)
	if name == "" {
		if b.pos >= len(b.args) {
			return nil, errors.New("not enough bind parameters")
		}
		value := b.args[b.pos]
		b.pos++
		return value, nil
	}
	b.ensureNamed()
	if value, ok := b.named[name]; ok {
		return value, nil
	}
	if value, ok := b.named[catalog.Normalize(name)]; ok {
		return value, nil
	}
	return nil, fmt.Errorf("missing named bind parameter: %s", name)
}

// normalizeSQLiteBindValue maps common Go inputs onto SQLite's five storage
// classes. database/sql already does this conversion for the driver API, but
// users of DB.Exec and DB.Query can call the embedded API directly.
func normalizeSQLiteBindValue(v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	if valuer, ok := v.(driver.Valuer); ok {
		rv := reflect.ValueOf(v)
		if rv.Kind() == reflect.Pointer && rv.IsNil() {
			return nil, nil
		}
		value, err := valuer.Value()
		if err != nil {
			return nil, err
		}
		if !driver.IsValue(value) {
			return nil, fmt.Errorf("driver.Valuer returned unsupported SQLite value %T", value)
		}
		return normalizeSQLiteBindValue(value)
	}
	if marshaler, ok := v.(encoding.TextMarshaler); ok {
		rv := reflect.ValueOf(v)
		if rv.Kind() == reflect.Pointer && rv.IsNil() {
			return nil, nil
		}
		text, err := marshaler.MarshalText()
		if err != nil {
			return nil, err
		}
		return string(text), nil
	}
	// These are already canonical SQLite bind values. Handle them before
	// reflection to keep ordinary scalar binds on the fast path.
	switch x := v.(type) {
	case bool:
		if x {
			return int64(1), nil
		}
		return int64(0), nil
	case int:
		return int64(x), nil
	case int64:
		return x, nil
	case float64:
		return normalizeSQLiteFloat(x), nil
	case string:
		return x, nil
	case []byte:
		if x == nil {
			return nil, nil
		}
		return cloneSQLiteBlob(x), nil
	}
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil, nil
		}
		v = rv.Elem().Interface()
		rv = reflect.ValueOf(v)
	}
	switch x := v.(type) {
	case bool:
		if x {
			return int64(1), nil
		}
		return int64(0), nil
	case int:
		return int64(x), nil
	case int8:
		return int64(x), nil
	case int16:
		return int64(x), nil
	case int32:
		return int64(x), nil
	case int64:
		return x, nil
	case uint:
		if uint64(x) > math.MaxInt64 {
			return nil, errors.New("unsigned integer exceeds SQLite INTEGER range")
		}
		return int64(x), nil
	case uint8:
		return int64(x), nil
	case uint16:
		return int64(x), nil
	case uint32:
		return int64(x), nil
	case uint64:
		if x > math.MaxInt64 {
			return nil, errors.New("unsigned integer exceeds SQLite INTEGER range")
		}
		return int64(x), nil
	case float32:
		return normalizeSQLiteFloat(float64(x)), nil
	case float64:
		return normalizeSQLiteFloat(x), nil
	case string:
		return v, nil
	case json.Number:
		// database/sql treats json.Number as its underlying string type. Keep
		// the same SQLite TEXT storage class for direct DB bindings.
		return string(x), nil
	case []byte:
		if x == nil {
			return nil, nil
		}
		return cloneSQLiteBlob(x), nil
	case time.Time:
		return x.Format(time.RFC3339Nano), nil
	default:
		rv := reflect.ValueOf(v)
		switch rv.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			return rv.Int(), nil
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
			if rv.Uint() > math.MaxInt64 {
				return nil, errors.New("unsigned integer exceeds SQLite INTEGER range")
			}
			return int64(rv.Uint()), nil
		case reflect.Float32, reflect.Float64:
			return normalizeSQLiteFloat(rv.Convert(reflect.TypeOf(float64(0))).Float()), nil
		case reflect.String:
			return rv.String(), nil
		case reflect.Slice:
			if rv.Type().Elem().Kind() == reflect.Uint8 {
				if rv.IsNil() {
					return nil, nil
				}
				return cloneSQLiteBlob(rv.Bytes()), nil
			}
		}
		// The direct API accepts structured values as JSON text. Convert before
		// storing so live rows and recovered rows have the same SQLite class.
		switch rv.Kind() {
		case reflect.Array, reflect.Slice, reflect.Map, reflect.Struct:
			encoded, err := json.Marshal(v)
			if err != nil {
				return nil, err
			}
			return string(encoded), nil
		default:
			return nil, fmt.Errorf("unsupported SQLite bind type %T", v)
		}
	}
}

func normalizeSQLiteFloat(value float64) any {
	if math.IsNaN(value) {
		return nil
	}
	return value
}

func namedArg(v any) (NamedArg, bool) {
	switch x := v.(type) {
	case NamedArg:
		return x, true
	case *NamedArg:
		if x == nil {
			return NamedArg{}, false
		}
		return *x, true
	default:
		return NamedArg{}, false
	}
}

func isNamedSource(v any) bool {
	if _, ok := namedArg(v); ok {
		return true
	}
	if _, ok := v.(driver.Valuer); ok {
		return false
	}
	if _, ok := v.(encoding.TextMarshaler); ok {
		return false
	}
	if _, ok := v.(time.Time); ok {
		return false
	}
	rv := reflect.ValueOf(v)
	if !rv.IsValid() {
		return false
	}
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return false
		}
		rv = rv.Elem()
	}
	if rv.Type() == reflect.TypeOf(time.Time{}) {
		return false
	}
	switch rv.Kind() {
	case reflect.Map:
		return rv.Type().Key().Kind() == reflect.String
	case reflect.Struct:
		return true
	default:
		return false
	}
}

func addNamedSource(out map[string]any, v any) {
	if n, ok := namedArg(v); ok {
		addNamedValue(out, n.Name, n.Value)
		return
	}
	if !isNamedSource(v) {
		return
	}
	rv := reflect.ValueOf(v)
	if !rv.IsValid() {
		return
	}
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return
		}
		rv = rv.Elem()
	}
	switch rv.Kind() {
	case reflect.Map:
		if rv.Type().Key().Kind() != reflect.String {
			return
		}
		iter := rv.MapRange()
		for iter.Next() {
			addNamedValue(out, iter.Key().String(), iter.Value().Interface())
		}
	case reflect.Struct:
		addStructNamedValues(out, rv)
	}
}

func addStructNamedValues(out map[string]any, rv reflect.Value) {
	rt := rv.Type()
	for i := 0; i < rt.NumField(); i++ {
		field := rt.Field(i)
		if field.PkgPath != "" || field.Anonymous {
			continue
		}
		value := rv.Field(i).Interface()
		addNamedValue(out, field.Name, value)
		addNamedValue(out, camelToSnake(field.Name), value)
		for _, tagName := range []string{"db", "sql", "json"} {
			name := tagBindName(field.Tag.Get(tagName))
			if name != "" {
				addNamedValue(out, name, value)
			}
		}
	}
}

func tagBindName(tag string) string {
	if tag == "" || tag == "-" {
		return ""
	}
	if i := strings.IndexByte(tag, ','); i >= 0 {
		tag = tag[:i]
	}
	if tag == "-" {
		return ""
	}
	return strings.TrimSpace(tag)
}

func addNamedValue(out map[string]any, name string, value any) {
	if name == "" {
		return
	}
	out[name] = value
	out[catalog.Normalize(name)] = value
}

func camelToSnake(s string) string {
	var b strings.Builder
	for i, r := range s {
		if i > 0 && r >= 'A' && r <= 'Z' {
			b.WriteByte('_')
		}
		b.WriteRune(r)
	}
	return strings.ToLower(b.String())
}

func hasNamedArgs(args []any) bool {
	for _, arg := range args {
		if isNamedSource(arg) {
			return true
		}
	}
	return false
}

func parameterName(raw []byte) string {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "?" {
		return ""
	}
	if s[0] == ':' || s[0] == '@' || s[0] == '$' {
		return strings.TrimSpace(s[1:])
	}
	if s[0] == '?' && len(s) > 1 {
		return ""
	}
	return s
}

func evalExpr(expr ast.Expr, row map[string]any, b *binder) (any, error) {
	switch e := expr.(type) {
	case *ast.Literal:
		if b != nil && b.state != nil && b.state.litMemo != nil {
			if v, ok := b.state.litMemo[e]; ok {
				return v, nil
			}
			v, err := literal(e)
			if err == nil {
				b.state.litMemo[e] = v
			}
			return v, err
		}
		return literal(e)
	case *ast.NullLit:
		return nil, nil
	case *ast.Param:
		return b.paramNode(e)
	case *ast.Ident:
		if v, ok := row[catalog.Normalize(e.Unquoted)]; ok {
			return v, nil
		}
		// SQLite double-quoted string literal fallback: "double" with no
		// such column is the string 'double'.
		if len(e.Raw) >= 2 && e.Raw[0] == '"' {
			return e.Unquoted, nil
		}
		return nil, nil
	case *ast.QualifiedIdent:
		if len(e.Parts) == 0 {
			return nil, errors.New("empty identifier")
		}
		var parts []string
		for _, p := range e.Parts {
			parts = append(parts, catalog.Normalize(p.Unquoted))
		}
		if len(e.Parts) >= 2 {
			if v, ok := triggerLookup(b, e.Parts[0].Unquoted, e.Parts[1].Unquoted); ok {
				return v, nil
			}
		}
		if v, ok := row[strings.Join(parts, ".")]; ok {
			return v, nil
		}
		return row[catalog.Normalize(e.Parts[len(e.Parts)-1].Unquoted)], nil
	case *ast.IsNullExpr:
		v, err := evalExpr(e.Expr, row, b)
		if err != nil {
			return nil, err
		}
		isNull := v == nil
		if e.Not {
			isNull = !isNull
		}
		return sqlBool(isNull), nil
	case *ast.CollateExpr:
		return evalExpr(e.Expr, row, b)
	case *ast.IsExpr:
		left, err := evalExpr(e.Left, row, b)
		if err != nil {
			return nil, err
		}
		right, err := evalExpr(e.Right, row, b)
		if err != nil {
			return nil, err
		}
		eq := false
		if left == nil || right == nil {
			eq = left == nil && right == nil
		} else if c, ok := compareSQLite(left, right, collationOf(e.Left, e.Right)); ok {
			eq = c == 0
		}
		if e.Not {
			eq = !eq
		}
		return sqlBool(eq), nil
	case *ast.BetweenExpr:
		v, err := evalExpr(e.Expr, row, b)
		if err != nil {
			return nil, err
		}
		lo, err := evalExpr(e.Lo, row, b)
		if err != nil {
			return nil, err
		}
		hi, err := evalExpr(e.Hi, row, b)
		if err != nil {
			return nil, err
		}
		if v == nil || lo == nil || hi == nil {
			// x BETWEEN a AND b is x>=a AND x<=b under three-valued logic.
			var ge, le any
			if v != nil && lo != nil {
				c, _ := compareSQLite(v, lo, "BINARY")
				ge = sqlBool(c >= 0)
			}
			if v != nil && hi != nil {
				c, _ := compareSQLite(v, hi, "BINARY")
				le = sqlBool(c <= 0)
			}
			res := sqlAnd(ge, le)
			if e.Not {
				return sqlNot(res), nil
			}
			return res, nil
		}
		cl, _ := compareSQLite(v, lo, "BINARY")
		ch, _ := compareSQLite(v, hi, "BINARY")
		ok := cl >= 0 && ch <= 0
		if e.Not {
			ok = !ok
		}
		return sqlBool(ok), nil
	case *ast.RowExpr:
		out := make(rowValue, len(e.Items))
		for i, it := range e.Items {
			v, err := evalExpr(it, row, b)
			if err != nil {
				return nil, err
			}
			if _, nested := v.(rowValue); nested {
				return nil, errRowValueMisused
			}
			out[i] = v
		}
		return out, nil
	case *ast.SubqueryExpr:
		if b == nil || b.state == nil {
			// Callers probing for index pushdown match this phrase to decline.
			return nil, errors.New("unsupported expression: subquery requires database state")
		}
		return evalScalarSubquery(b.state, e, row)
	case *ast.ExistsExpr:
		if b == nil || b.state == nil {
			// Callers probing for index pushdown match this phrase to decline.
			return nil, errors.New("unsupported expression: subquery requires database state")
		}
		return evalExistsSubquery(b.state, e, row)
	case *ast.InExpr:
		if e.Subq != nil {
			if b == nil || b.state == nil {
				return nil, errors.New("unsupported expression: subquery requires database state")
			}
			return evalInExprState(b.state, e, row, b)
		}
		v, err := evalExpr(e.Expr, row, b)
		if err != nil {
			return nil, err
		}
		if len(e.List) == 0 {
			return sqlBool(e.Not), nil // IN () is false even for a NULL probe
		}
		if probe, isRow := v.(rowValue); isRow {
			cands := make([]any, 0, len(e.List))
			for _, item := range e.List {
				iv, err := evalExpr(item, row, b)
				if err != nil {
					return nil, err
				}
				cands = append(cands, iv)
			}
			return inRowValues(probe, cands, e.Not, "BINARY")
		}
		found := false
		sawNull := v == nil
		inCollate := collationOf(e.Expr)
		for _, item := range e.List {
			iv, err := evalExpr(item, row, b)
			if err != nil {
				return nil, err
			}
			if iv == nil {
				sawNull = true
				continue
			}
			if v != nil {
				if c, ok := compareSQLite(v, iv, inCollate); ok && c == 0 {
					found = true
					break
				}
			}
		}
		if !found && sawNull {
			return nil, nil
		}
		if e.Not {
			found = !found
		}
		return sqlBool(found), nil
	case *ast.LikeExpr:
		v, err := evalExpr(e.Expr, row, b)
		if err != nil {
			return nil, err
		}
		pat, err := evalExpr(e.Pattern, row, b)
		if err != nil {
			return nil, err
		}
		escape := byte(0)
		if e.Escape != nil {
			ev, err := evalExpr(e.Escape, row, b)
			if err != nil {
				return nil, err
			}
			es := fmt.Sprint(ev)
			if len(es) != 1 {
				return nil, errors.New("ESCAPE expression must be a single character")
			}
			escape = es[0]
		}
		if v == nil || pat == nil {
			return nil, nil
		}
		ok, err := matchPattern(e.Mode, e.Glob, sqliteText(v), sqliteText(pat), rune(escape))
		if err != nil {
			return nil, err
		}
		if e.Not {
			ok = !ok
		}
		return sqlBool(ok), nil
	case *ast.CaseExpr:
		var operand any
		if e.Operand != nil {
			v, err := evalExpr(e.Operand, row, b)
			if err != nil {
				return nil, err
			}
			operand = v
		}
		for _, w := range e.Whens {
			cv, err := evalExpr(w.Cond, row, b)
			if err != nil {
				return nil, err
			}
			matched := false
			if e.Operand != nil {
				if operand != nil && cv != nil {
					c, ok := compareSQLite(operand, cv, collationOf(e.Operand, w.Cond))
					matched = ok && c == 0
				}
			} else {
				matched = truthy(cv)
			}
			if matched {
				return evalExpr(w.Result, row, b)
			}
		}
		if e.Else != nil {
			return evalExpr(e.Else, row, b)
		}
		return nil, nil
	case *ast.CastExpr:
		v, err := evalExpr(e.Expr, row, b)
		if err != nil {
			return nil, err
		}
		return castValue(v, string(e.Type.Name)), nil
	case *ast.FuncCall:
		if b != nil && b.aggVals != nil {
			if v, ok := b.aggVals[e]; ok {
				return v, nil
			}
		}
		return evalFunc(e, row, b)
	case *ast.BinaryExpr:
		left, err := evalExpr(e.Left, row, b)
		if err != nil {
			return nil, err
		}
		if v, skip := shortCircuit(e.Op, left); skip {
			return v, nil
		}
		right, err := evalExpr(e.Right, row, b)
		if err != nil {
			return nil, err
		}
		left, right = coerceGeoDistanceOperands(e, left, right)
		return evalBinaryCollate(left, right, e.Op, collationOf(e.Left, e.Right))
	case *ast.UnaryExpr:
		v, err := evalExpr(e.Expr, row, b)
		if err != nil {
			return nil, err
		}
		switch e.Op {
		case lexer.MINUS:
			if v == nil {
				return nil, nil
			}
			return negateNumeric(v)
		case lexer.PLUS:
			return v, nil
		case lexer.TILDE:
			if v == nil {
				return nil, nil
			}
			i, _ := asInt(castValue(v, "INTEGER"))
			return ^i, nil
		case lexer.NOT:
			return sqlNot(v), nil
		}
		if strings.EqualFold(e.Op.String(), "UNKNOWN") || fmt.Sprint(e.Op) == "UNKNOWN" {
			return sqlNot(v), nil
		}
		return nil, fmt.Errorf("unsupported unary operator: %s", e.Op)
	default:
		return nil, fmt.Errorf("unsupported expression in v1: %T", expr)
	}
}

func literal(l *ast.Literal) (any, error) {
	// Alias the parser's bytes instead of copying per evaluation; Raw is
	// never mutated after parsing, and unquoteSQL already returns
	// substrings of it.
	raw := ""
	if len(l.Raw) > 0 {
		raw = unsafe.String(&l.Raw[0], len(l.Raw))
	}
	switch l.Kind {
	case lexer.INT:
		return strconv.ParseInt(raw, 10, 64)
	case lexer.FLOAT:
		return strconv.ParseFloat(raw, 64)
	case lexer.DISTANCE:
		// 1km, 2.5mi ... evaluate to metres, the unit of geo_distance().
		m, ok := geo.ParseDistance(raw)
		if !ok {
			return nil, fmt.Errorf("invalid distance literal %q", raw)
		}
		return m, nil
	case lexer.STRING, lexer.DQUOTE:
		return unquoteSQL(raw), nil
	case lexer.HEXLIT:
		if strings.HasPrefix(raw, "0x") || strings.HasPrefix(raw, "0X") {
			return strconv.ParseInt(raw[2:], 16, 64)
		}
		clean := strings.TrimPrefix(strings.TrimPrefix(raw, "x'"), "X'")
		clean = strings.TrimSuffix(clean, "'")
		return hex.DecodeString(clean)
	case lexer.TRUE_KW:
		return int64(1), nil
	case lexer.FALSE_KW:
		return int64(0), nil
	default:
		if strings.EqualFold(raw, "true") {
			return int64(1), nil
		}
		if strings.EqualFold(raw, "false") {
			return int64(0), nil
		}
		return raw, nil
	}
}

func unquoteSQL(raw string) string {
	if len(raw) >= 2 {
		q := raw[0]
		if (q == '\'' || q == '"') && raw[len(raw)-1] == q {
			body := raw[1 : len(raw)-1]
			if q == '\'' {
				return strings.ReplaceAll(body, "''", "'")
			}
			if s, err := strconv.Unquote(raw); err == nil {
				return s
			}
			return body
		}
	}
	return raw
}

// collationOf returns the explicit COLLATE collation on either operand.
func collationOf(exprs ...ast.Expr) string {
	for _, e := range exprs {
		if c, ok := e.(*ast.CollateExpr); ok {
			return strings.ToUpper(c.Collation)
		}
	}
	return "BINARY"
}

// coerceGeoDistanceOperands lets a quoted distance such as '5km' be compared
// with geo_distance(...) (which yields metres): geo_distance(...) < '5km'.
func coerceGeoDistanceOperands(e *ast.BinaryExpr, left, right any) (any, any) {
	switch e.Op {
	case lexer.EQ, lexer.NEQ, lexer.LT, lexer.LTE, lexer.GT, lexer.GTE:
	default:
		return left, right
	}
	isGeo := func(x ast.Expr) bool {
		fn, ok := x.(*ast.FuncCall)
		if !ok {
			return false
		}
		switch funcCallName(fn) {
		case "geo_distance":
			return len(fn.Args) == 4
		case "geo_distance_to":
			return len(fn.Args) == 3
		}
		return false
	}
	conv := func(v any) any {
		if str, ok := v.(string); ok {
			if m, ok := geo.ParseDistance(str); ok {
				return m
			}
		}
		return v
	}
	if isGeo(e.Left) {
		right = conv(right)
	} else if isGeo(e.Right) {
		left = conv(left)
	}
	return left, right
}

// shortCircuit reports whether the right operand of AND/OR need not be
// evaluated given the left value: AND stops on a definite false, OR on a
// definite true. NULL never short-circuits (NULL AND false is false).
// Placeholders are bound by ordinal, so skipping an operand cannot shift
// later parameters.
func shortCircuit(op lexer.TokenType, left any) (any, bool) {
	if left == nil {
		return nil, false
	}
	switch op {
	case lexer.AND:
		if !truthy(left) {
			return int64(0), true
		}
	case lexer.OR:
		if truthy(left) {
			return int64(1), true
		}
	}
	return nil, false
}

// orderCompare orders two values for ORDER BY: NULLs sort first ascending and
// last descending unless NULLS FIRST/LAST says otherwise (SQLite semantics),
// and non-NULL values follow SQLite's cross-type ordering. The result already
// accounts for DESC.
func orderCompare(lv, rv any, item ast.OrderByItem, collation string) int {
	if lv == nil || rv == nil {
		return compareForSort(lv, rv, item.Desc, item.NullsFirst)
	}
	c, _ := compareSQLite(lv, rv, collation)
	if item.Desc {
		return -c
	}
	return c
}

func evalBinary(left, right any, op lexer.TokenType) (any, error) {
	return evalBinaryCollate(left, right, op, "BINARY")
}

func evalBinaryCollate(left, right any, op lexer.TokenType, collate string) (any, error) {
	_, lrow := left.(rowValue)
	_, rrow := right.(rowValue)
	if lrow || rrow {
		return rowCompare(left, right, op, collate)
	}
	switch op {
	case lexer.EQ, lexer.NEQ, lexer.LT, lexer.LTE, lexer.GT, lexer.GTE:
		if left == nil || right == nil {
			return nil, nil
		}
		c, _ := compareSQLite(left, right, collate)
		switch op {
		case lexer.EQ:
			return sqlBool(c == 0), nil
		case lexer.NEQ:
			return sqlBool(c != 0), nil
		case lexer.LT:
			return sqlBool(c < 0), nil
		case lexer.LTE:
			return sqlBool(c <= 0), nil
		case lexer.GT:
			return sqlBool(c > 0), nil
		case lexer.GTE:
			return sqlBool(c >= 0), nil
		}
	case lexer.AND:
		return sqlAnd(left, right), nil
	case lexer.OR:
		return sqlOr(left, right), nil
	case lexer.PLUS, lexer.MINUS, lexer.STAR, lexer.SLASH, lexer.PERCENT:
		if left == nil || right == nil {
			return nil, nil
		}
		value, err := arithmetic(left, right, op)
		if err != nil {
			return nil, err
		}
		if number, ok := value.(float64); ok && math.IsNaN(number) {
			return nil, nil
		}
		return value, nil
	case lexer.AMPERSAND, lexer.PIPE, lexer.LSHIFT, lexer.RSHIFT:
		if left == nil || right == nil {
			return nil, nil
		}
		li, _ := asInt(castValue(left, "INTEGER"))
		ri, _ := asInt(castValue(right, "INTEGER"))
		switch op {
		case lexer.AMPERSAND:
			return li & ri, nil
		case lexer.PIPE:
			return li | ri, nil
		case lexer.LSHIFT:
			if ri < 0 {
				return int64(0), nil
			}
			if ri >= 64 {
				return int64(0), nil
			}
			return li << uint(ri), nil
		case lexer.RSHIFT:
			if ri < 0 {
				return int64(0), nil
			}
			if ri >= 64 {
				if li < 0 {
					return int64(-1), nil
				}
				return int64(0), nil
			}
			return li >> uint(ri), nil
		}
	case lexer.DBAR:
		if left == nil || right == nil {
			return nil, nil
		}
		return sqliteText(left) + sqliteText(right), nil
	}
	if op == lexer.MATCH {
		return nil, errors.New("unable to use function MATCH in the requested context")
	}
	if op == lexer.ARROW || op == lexer.DARROW2 {
		return jsonArrow(left, right, op == lexer.DARROW2)
	}
	return nil, fmt.Errorf("unsupported binary operator: %s", op)
}

// compareValues compares two values as SQLite does: by storage class, with no
// text-to-number conversion (affinity is applied when values are stored).
func compareValues(left, right any, collate string) (int, bool) {
	return compareSQLite(left, right, collate)
}

func valuesEqual(left, right any, collate string) bool {
	if c, ok := compareValues(left, right, collate); ok {
		return c == 0
	}
	return reflect.DeepEqual(left, right)
}

func evalFunc(fn *ast.FuncCall, row map[string]any, b *binder) (any, error) {
	// Evaluate every argument first (errors and side effects happen in
	// argument order, before any arity check, as before), into a stack
	// buffer. Common built-ins are then dispatched on the values directly:
	// passing a slice to callScalarFunc made the buffer escape to the heap
	// on every call.
	n := len(fn.Args)
	if n > 4 {
		args := make([]any, 0, n)
		for _, expr := range fn.Args {
			v, err := evalExpr(expr, row, b)
			if err != nil {
				return nil, err
			}
			args = append(args, v)
		}
		return callScalarFunc(funcCallName(fn), args)
	}
	// Locals, not an array: slicing an array for the fallback path would
	// make the whole buffer escape even on the direct path.
	var a0, a1, a2, a3 any
	for i, expr := range fn.Args {
		v, err := evalExpr(expr, row, b)
		if err != nil {
			return nil, err
		}
		switch i {
		case 0:
			a0 = v
		case 1:
			a1 = v
		case 2:
			a2 = v
		case 3:
			a3 = v
		}
	}
	name := funcCallName(fn)
	value, handled, err := callScalarFuncDirect(name, a0, a1, a2, a3, n)
	if !handled {
		return callScalarFunc(name, []any{a0, a1, a2, a3}[:n])
	}
	if err != nil {
		return nil, err
	}
	if number, ok := value.(float64); ok && math.IsNaN(number) {
		return nil, nil
	}
	return value, nil
}

// callScalarFuncDirect mirrors callScalarFuncRaw/callExtendedFunc for the
// common built-ins, without an argument slice. handled is false for names
// it does not cover; the caller then uses the slice path. Arity errors and
// NULL behaviour match the slice implementations exactly.
func callScalarFuncDirect(name string, a0, a1, a2, a3 any, n int) (value any, handled bool, err error) {
	switch name {
	case "upper", "lower":
		if n != 1 {
			return nil, true, errors.New(name + " expects 1 argument")
		}
		if a0 == nil {
			return nil, true, nil
		}
		return asciiCase(stringifySQL(a0), name == "upper"), true, nil
	case "length":
		if n != 1 {
			return nil, true, errors.New("length expects 1 argument")
		}
		if a0 == nil {
			return nil, true, nil
		}
		if blob, ok := a0.([]byte); ok {
			return int64(len(blob)), true, nil
		}
		return int64(utf8.RuneCountInString(stringifySQL(a0))), true, nil
	case "typeof":
		if n != 1 {
			return nil, true, errors.New("typeof expects 1 argument")
		}
		return sqliteTypeOf(a0), true, nil
	case "coalesce":
		if a0 != nil {
			return a0, true, nil
		}
		if n > 1 && a1 != nil {
			return a1, true, nil
		}
		if n > 2 && a2 != nil {
			return a2, true, nil
		}
		if n > 3 && a3 != nil {
			return a3, true, nil
		}
		return nil, true, nil
	case "ifnull":
		if n != 2 {
			return nil, true, errors.New("ifnull expects 2 arguments")
		}
		if a0 != nil {
			return a0, true, nil
		}
		return a1, true, nil
	case "nullif":
		if n != 2 {
			return nil, true, errors.New("nullif expects 2 arguments")
		}
		if c, ok := compareValues(a0, a1, "BINARY"); ok && c == 0 {
			return nil, true, nil
		}
		return a0, true, nil
	case "abs":
		if n != 1 || a0 == nil {
			return nil, true, nil
		}
		if isIntegerValue(a0) {
			i, _ := asInt(a0)
			if i == math.MinInt64 {
				return nil, true, errors.New("integer overflow")
			}
			if i < 0 {
				return -i, true, nil
			}
			return i, true, nil
		}
		f, ok := asFloat(a0)
		if !ok {
			return nil, true, nil
		}
		return math.Abs(f), true, nil
	case "sign":
		if n != 1 || a0 == nil {
			return nil, true, nil
		}
		f, ok := asFloat(a0)
		if !ok {
			return nil, true, nil
		}
		switch {
		case f < 0:
			return int64(-1), true, nil
		case f > 0:
			return int64(1), true, nil
		default:
			return int64(0), true, nil
		}
	case "substr", "substring":
		v, err := fnSubstrN(a0, a1, a2, n)
		return v, true, err
	case "count", "sum", "avg", "total", "group_concat", "string_agg":
		return nil, true, nil
	case "min", "max":
		if n <= 1 {
			return nil, true, nil
		}
	case "text_score", "similarity", "hybrid_score", "fuzzy_match", "levenshtein":
		return callSearchFuncDirect(name, a0, a1, a2, a3, n)
	}
	return nil, false, nil
}

// callSearchFuncDirect is the search.go scalar functions (registered in
// its init) without the argument slice: the slice path cost an extra
// allocation per row on top of boxing the result. Semantics — arity
// errors, NULL handling, types, fallbacks — mirror fnTextScore and
// friends exactly, and the typed API in search.go. The functions are
// registered, not built in, so a user override (or unregister) of the
// name must win: unless the registry still holds the original function,
// handled is false and the caller takes the slice path.
func callSearchFuncDirect(name string, a0, a1, a2, a3 any, n int) (value any, handled bool, err error) {
	if !searchFuncIsOriginal(name) {
		return nil, false, nil
	}
	switch name {
	case "text_score":
		if n != 2 {
			return nil, true, errors.New("text_score expects (text, query)")
		}
		if a0 == nil || a1 == nil {
			return nil, true, nil
		}
		switch text := a0.(type) {
		case string:
			switch query := a1.(type) {
			case string:
				if v, ok := textScoreASCII(text, query); ok {
					return v, true, nil
				}
			case []byte:
				if v, ok := textScoreASCII(text, query); ok {
					return v, true, nil
				}
			}
		case []byte:
			switch query := a1.(type) {
			case string:
				if v, ok := textScoreASCII(text, query); ok {
					return v, true, nil
				}
			case []byte:
				if v, ok := textScoreASCII(text, query); ok {
					return v, true, nil
				}
			}
		}
		return textScoreGeneral(textOf(a0), textOf(a1)), true, nil
	case "similarity":
		if n != 2 {
			return nil, true, errors.New("similarity expects (vector, vector)")
		}
		if a0 == nil || a1 == nil {
			return nil, true, nil
		}
		a, aok := a0.(string)
		b, bok := a1.(string)
		if aok && bok {
			v, err := similarityText(a, b)
			return v, true, err
		}
		v, err := callScalarFunc("vector_distance_cosine", []any{a0, a1})
		if err != nil || v == nil {
			return v, true, err
		}
		return 1 - toFloat(v), true, nil
	case "hybrid_score":
		if n != 2 && n != 4 {
			return nil, true, errors.New("hybrid_score expects (s1, s2) or (s1, s2, w1, w2)")
		}
		if a0 == nil && a1 == nil {
			return nil, true, nil
		}
		w1, w2 := 1.0, 1.0
		if n == 4 {
			w1, w2 = toFloat(a2), toFloat(a3)
		}
		if w1 < 0 || w2 < 0 || w1+w2 == 0 {
			return nil, true, errors.New("hybrid_score weights must be non-negative and not both zero")
		}
		return (w1*toFloat(a0) + w2*toFloat(a1)) / (w1 + w2), true, nil
	case "fuzzy_match":
		if n != 3 {
			return nil, true, errors.New("fuzzy_match expects (text, word, max_edits)")
		}
		if a0 == nil || a1 == nil {
			return nil, true, nil
		}
		k := int(toInt64(a2))
		if text, ok := a0.(string); ok {
			if target, ok := a1.(string); ok {
				if v, ok := fuzzyASCII(text, target, k); ok {
					return v, true, nil
				}
			}
		}
		target := strings.ToLower(textOf(a1))
		for _, w := range words(textOf(a0)) {
			if abs(len(w)-len(target)) <= k && levenshtein(w, target) <= k {
				return int64(1), true, nil
			}
		}
		return int64(0), true, nil
	case "levenshtein":
		if n != 2 {
			return nil, true, errors.New("levenshtein expects (a, b)")
		}
		if a0 == nil || a1 == nil {
			return nil, true, nil
		}
		if a, ok := a0.(string); ok {
			if b, ok := a1.(string); ok && isASCII(a) && isASCII(b) {
				return int64(levenshteinASCII(a, b)), true, nil
			}
		}
		return int64(levenshtein(strings.ToLower(textOf(a0)), strings.ToLower(textOf(a1)))), true, nil
	}
	return nil, false, nil
}

// callScalarFunc dispatches a scalar function by name. It is shared by ordinary
// expression evaluation and window-function argument evaluation, where nested
// aggregates must be substituted before the call.
func callScalarFunc(name string, args []any) (any, error) {
	value, err := callScalarFuncRaw(name, args)
	if err != nil {
		return nil, err
	}
	if number, ok := value.(float64); ok && math.IsNaN(number) {
		return nil, nil
	}
	return value, nil
}

func callScalarFuncRaw(name string, args []any) (any, error) {
	switch name {
	case "sqlite_version":
		return Version, nil
	case "sqlite_source_id":
		return "cqlite " + Version, nil
	case "changes", "total_changes", "last_insert_rowid":
		return int64(0), nil
	case "now":
		if len(args) != 0 {
			return nil, errors.New("now expects 0 arguments")
		}
		return time.Now().UTC().Format("2006-01-02 15:04:05"), nil
	case "lower":
		if len(args) != 1 {
			return nil, errors.New("lower expects 1 argument")
		}
		if args[0] == nil {
			return nil, nil
		}
		// SQLite's lower() only folds ASCII unless an extension like ICU is
		// loaded, so non-ASCII runes are left alone.
		return asciiCase(stringifySQL(args[0]), false), nil
	case "upper":
		if len(args) != 1 {
			return nil, errors.New("upper expects 1 argument")
		}
		if args[0] == nil {
			return nil, nil
		}
		return asciiCase(stringifySQL(args[0]), true), nil
	case "length":
		if len(args) != 1 {
			return nil, errors.New("length expects 1 argument")
		}
		if args[0] == nil {
			return nil, nil
		}
		if b, ok := args[0].([]byte); ok {
			return int64(len(b)), nil
		}
		// Text length counts characters, not bytes.
		return int64(utf8.RuneCountInString(stringifySQL(args[0]))), nil
	case "hex":
		if len(args) != 1 {
			return nil, errors.New("hex expects 1 argument")
		}
		switch x := args[0].(type) {
		case []byte:
			return strings.ToUpper(hex.EncodeToString(x)), nil
		default:
			return strings.ToUpper(hex.EncodeToString([]byte(fmt.Sprint(x)))), nil
		}
	case "typeof":
		if len(args) != 1 {
			return nil, errors.New("typeof expects 1 argument")
		}
		return sqliteTypeOf(args[0]), nil
	case "coalesce":
		for _, arg := range args {
			if arg != nil {
				return arg, nil
			}
		}
		return nil, nil
	case "ifnull":
		if len(args) != 2 {
			return nil, errors.New("ifnull expects 2 arguments")
		}
		if args[0] != nil {
			return args[0], nil
		}
		return args[1], nil
	case "nullif":
		if len(args) != 2 {
			return nil, errors.New("nullif expects 2 arguments")
		}
		if c, ok := compareValues(args[0], args[1], "BINARY"); ok && c == 0 {
			return nil, nil
		}
		return args[0], nil
	case "count", "sum", "avg", "total", "group_concat", "string_agg":
		// Single-argument aggregates are resolved by the grouping machinery,
		// not here.
		return nil, nil
	case "min", "max":
		if len(args) <= 1 {
			return nil, nil
		}
		// min(a, b, c) with several arguments is a scalar function.
		return callExtendedFunc(name, args)
	default:
		return callExtendedFunc(name, args)
	}
}

// asciiCase upper- or lower-cases ASCII letters only, matching SQLite's
// built-in lower()/upper() without an ICU extension.
func asciiCase(s string, upper bool) string {
	needs := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if upper && c >= 'a' && c <= 'z' || !upper && c >= 'A' && c <= 'Z' {
			needs = true
			break
		}
	}
	if !needs {
		return s
	}
	b := []byte(s)
	for i := range b {
		c := b[i]
		if upper {
			if c >= 'a' && c <= 'z' {
				b[i] = c - 32
			}
		} else {
			if c >= 'A' && c <= 'Z' {
				b[i] = c + 32
			}
		}
	}
	// b is never mutated after this; alias it instead of copying again.
	return unsafe.String(&b[0], len(b))
}

func sqliteTypeOf(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case int, int64, bool:
		return "integer"
	case float64:
		return "real"
	case []byte:
		return "blob"
	default:
		return "text"
	}
}

// arithmetic applies SQLite's binary numeric operators. When both operands are
// integers the result stays an integer and division truncates toward zero;
// introducing a real anywhere makes the result a real. Division by zero yields
// NULL rather than an error.
func arithmetic(left, right any, op lexer.TokenType) (any, error) {
	lf, lok := asFloat(left)
	rf, rok := asFloat(right)
	if !lok || !rok {
		return nil, errors.New("arithmetic requires numeric values")
	}
	bothInt := isIntegerValue(left) && isIntegerValue(right)
	switch op {
	case lexer.PLUS:
		if bothInt {
			li, _ := asInt(left)
			ri, _ := asInt(right)
			if (ri > 0 && li > math.MaxInt64-ri) || (ri < 0 && li < math.MinInt64-ri) {
				return lf + rf, nil // SQLite falls back to REAL
			}
			return li + ri, nil
		}
		return lf + rf, nil
	case lexer.MINUS:
		if bothInt {
			li, _ := asInt(left)
			ri, _ := asInt(right)
			if (ri < 0 && li > math.MaxInt64+ri) || (ri > 0 && li < math.MinInt64+ri) {
				return lf - rf, nil
			}
			return li - ri, nil
		}
		return lf - rf, nil
	case lexer.STAR:
		if bothInt {
			li, _ := asInt(left)
			ri, _ := asInt(right)
			p := li * ri
			if li != 0 && (p/li != ri || li == -1 && ri == math.MinInt64) {
				return lf * rf, nil
			}
			return p, nil
		}
		return lf * rf, nil
	case lexer.SLASH:
		if rf == 0 {
			return nil, nil
		}
		if bothInt {
			li, _ := asInt(left)
			ri, _ := asInt(right)
			if ri == 0 {
				return nil, nil
			}
			if ri == -1 && li == math.MinInt64 {
				return lf / rf, nil
			}
			// SQLite truncates integer division toward zero.
			q := li / ri
			return q, nil
		}
		return lf / rf, nil
	case lexer.PERCENT:
		if rf == 0 {
			return nil, nil
		}
		li, lok := asInt(left)
		ri, rok := asInt(right)
		if !lok || !rok {
			return nil, errors.New("modulo requires integer values")
		}
		if ri == 0 {
			return nil, nil
		}
		return li % ri, nil
	default:
		return nil, errors.New("unknown arithmetic operator")
	}
}

// negateNumeric applies unary minus, preserving integer-ness.
func negateNumeric(v any) (any, error) {
	if isIntegerValue(v) {
		i, ok := asInt(v)
		if !ok {
			return nil, errors.New("unary minus requires a numeric value")
		}
		if i == math.MinInt64 {
			return -float64(i), nil
		}
		return -i, nil
	}
	f, ok := asFloat(v)
	if !ok {
		return nil, errors.New("unary minus requires a numeric value")
	}
	return -f, nil
}

// isIntegerValue reports whether a value carries SQLite's INTEGER class after
// numeric conversion. Text that parses as an integer counts as an integer —
// '3'+1 is 4, not 4.0 — while text that parses only as a real does not.
func isIntegerValue(v any) bool {
	switch x := v.(type) {
	case int, int64, bool:
		return true
	case string:
		_, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		return err == nil
	case json.Number:
		_, err := x.Int64()
		return err == nil
	}
	return false
}

func asFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case float64:
		return x, true
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f, err == nil
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

func asInt(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int64:
		return x, true
	case float64:
		if x == float64(int64(x)) {
			return int64(x), true
		}
		return 0, false
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	case string:
		i, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		return i, err == nil
	case json.Number:
		i, err := x.Int64()
		return i, err == nil
	default:
		return 0, false
	}
}

func truthy(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case int64:
		return x != 0
	case int:
		return x != 0
	case float64:
		return x != 0
	case string:
		// SQLite converts text to its leading numeric prefix: '1abc' is true,
		// 'abc' and '' are false.
		f, ok := sqliteNumericPrefix(x)
		return ok && f != 0
	case []byte:
		f, ok := sqliteNumericPrefix(string(x))
		return ok && f != 0
	default:
		return false
	}
}

func matchWhereState(s *persistedState, expr ast.Expr, row map[string]any, b *binder) (bool, error) {
	if expr == nil {
		return true, nil
	}
	v, err := evalExprState(s, expr, row, b)
	if err != nil {
		return false, err
	}
	return truthy(v), nil
}

// evalBetween is "x >= lo AND x <= hi", with the column affinity and collation
// those two comparisons have.
func evalBetween(s *persistedState, e *ast.BetweenExpr, row map[string]any, b *binder) (any, error) {
	var v, lo, hi any
	var err error
	if v, err = evalExprState(s, e.Expr, row, b); err == nil {
		if lo, err = evalExprState(s, e.Lo, row, b); err == nil {
			hi, err = evalExprState(s, e.Hi, row, b)
		}
	}
	if err != nil {
		return nil, err
	}
	compare := func(bound ast.Expr, value any, op lexer.TokenType) (any, error) {
		left, right := v, value
		collate := collationOf(e.Expr, bound)
		if s != nil && len(s.currentTables) > 0 {
			if collate == "BINARY" {
				collate = comparisonCollation(s.currentTables, e.Expr, bound)
			}
			left, right = applyComparisonAffinity(s.currentTables, e.Expr, left, bound, right)
		}
		return evalBinaryCollate(left, right, op, collate)
	}
	ge, err := compare(e.Lo, lo, lexer.GTE)
	if err != nil {
		return nil, err
	}
	le, err := compare(e.Hi, hi, lexer.LTE)
	if err != nil {
		return nil, err
	}
	res := sqlAnd(ge, le)
	if e.Not {
		return sqlNot(res), nil
	}
	return res, nil
}

func evalExprState(s *persistedState, expr ast.Expr, row map[string]any, b *binder) (any, error) {
	if b != nil && b.state == nil {
		b.state = s
	}
	switch e := expr.(type) {
	case *ast.BinaryExpr:
		if v, handled, err := evalSearchComparison(s, e, row, b); handled {
			return v, err
		}
		left, err := evalExprState(s, e.Left, row, b)
		if err != nil {
			return nil, err
		}
		if v, skip := shortCircuit(e.Op, left); skip {
			return v, nil
		}
		right, err := evalExprState(s, e.Right, row, b)
		if err != nil {
			return nil, err
		}
		collate := collationOf(e.Left, e.Right)
		if collate == "BINARY" && s != nil && len(s.currentTables) > 0 {
			collate = comparisonCollation(s.currentTables, e.Left, e.Right)
		}
		if s != nil && len(s.currentTables) > 0 {
			left, right = applyComparisonAffinity(s.currentTables, e.Left, left, e.Right, right)
		}
		left, right = coerceGeoDistanceOperands(e, left, right)
		return evalBinaryCollate(left, right, e.Op, collate)
	case *ast.BetweenExpr:
		return evalBetween(s, e, row, b)
	case *ast.UnaryExpr:
		v, err := evalExprState(s, e.Expr, row, b)
		if err != nil {
			return nil, err
		}
		switch e.Op {
		case lexer.MINUS:
			if v == nil {
				return nil, nil
			}
			return negateNumeric(v)
		case lexer.PLUS:
			return v, nil
		case lexer.TILDE:
			if v == nil {
				return nil, nil
			}
			i, _ := asInt(castValue(v, "INTEGER"))
			return ^i, nil
		case lexer.NOT:
			return sqlNot(v), nil
		}
		if strings.EqualFold(e.Op.String(), "UNKNOWN") || fmt.Sprint(e.Op) == "UNKNOWN" {
			return sqlNot(v), nil
		}
		return nil, fmt.Errorf("unsupported unary operator: %s", e.Op)
	case *ast.FuncCall:
		switch funcCallName(e) {
		case "changes", "total_changes", "last_insert_rowid", "sqlite_version", "sqlite_source_id":
			return evalConnFunc(s, funcCallName(e))
		}
		return evalExpr(expr, row, b)
	case *ast.InExpr:
		return evalInExprState(s, e, row, b)
	case *ast.SubqueryExpr:
		return evalScalarSubquery(s, e, row)
	case *ast.ExistsExpr:
		return evalExistsSubquery(s, e, row)
	default:
		return evalExpr(expr, row, b)
	}
}

func evalScalarSubquery(s *persistedState, e *ast.SubqueryExpr, outer map[string]any) (any, error) {
	if s == nil {
		return nil, errors.New("subquery requires database state")
	}
	flat, width, vals, _, err := s.subqueryData(e.Subq, outer, nil)
	if err != nil {
		return nil, err
	}
	if width > 0 {
		if len(flat) == 0 {
			return nil, nil
		}
		return flat[0], nil
	}
	if len(vals) == 0 || len(vals[0]) == 0 {
		return nil, nil
	}
	return vals[0][0], nil
}

func evalExistsSubquery(s *persistedState, e *ast.ExistsExpr, outer map[string]any) (any, error) {
	if s == nil {
		return nil, errors.New("subquery requires database state")
	}
	flat, width, vals, _, err := s.subqueryData(e.Subq, outer, nil)
	if err != nil {
		return nil, err
	}
	ok := len(vals) > 0 || width > 0 && len(flat) >= width
	if e.Not {
		ok = !ok
	}
	return sqlBool(ok), nil
}

// inRowValues implements (a, b) [NOT] IN (...) over row-valued candidates with
// three-valued logic.
func inRowValues(probe rowValue, cands []any, not bool, collate string) (any, error) {
	found, sawUnknown := false, false
	for _, c := range cands {
		cv, ok := c.(rowValue)
		if !ok {
			return nil, errRowValueMisused
		}
		eq, known, err := rowEquals(probe, cv, collate)
		if err != nil {
			return nil, err
		}
		if known && eq {
			found = true
			break
		}
		if !known {
			sawUnknown = true
		}
	}
	switch {
	case found:
		return sqlBool(!not), nil
	case sawUnknown:
		return nil, nil
	}
	return sqlBool(not), nil
}

// inEval folds IN candidates into a three-valued result one at a time.
// A struct (not closures) so evaluating IN per outer row allocates nothing.
type inEval struct {
	s          *persistedState
	e          *ast.InExpr
	v          any
	probe      rowValue
	probeIsRow bool
	collate    string
	count      int
	found      bool
	sawNull    bool
	sawUnknown bool
	misused    bool
}

// consider folds one candidate into the result. expr is the list item it
// came from (nil for subquery rows) for comparison affinity.
func (in *inEval) consider(val any, expr ast.Expr) error {
	in.count++
	if in.probeIsRow {
		cv, ok := val.(rowValue)
		if !ok {
			if !in.found {
				in.misused = true
			}
			return nil
		}
		if in.found || in.misused {
			return nil
		}
		eq, known, err := rowEquals(in.probe, cv, "BINARY")
		if err != nil {
			return err
		}
		if known && eq {
			in.found = true
		} else if !known {
			in.sawUnknown = true
		}
		return nil
	}
	if val == nil {
		in.sawNull = true
		return nil
	}
	if in.v == nil || in.found {
		return nil
	}
	left, right := in.v, val
	if in.s != nil && len(in.s.currentTables) > 0 {
		left, right = applyComparisonAffinity(in.s.currentTables, in.e.Expr, in.v, expr, val)
	}
	if cmp, ok := compareSQLite(left, right, in.collate); ok && cmp == 0 {
		in.found = true
	}
	return nil
}

func (in *inEval) considerSubrow(subrow []any) error {
	if len(subrow) == 0 {
		return nil
	}
	if in.probeIsRow {
		if len(subrow) != len(in.probe) {
			return fmt.Errorf("sub-select returns %d columns - expected %d", len(subrow), len(in.probe))
		}
		return in.consider(rowValue(subrow), nil)
	}
	if len(subrow) > 1 {
		return fmt.Errorf("sub-select returns %d columns - expected 1", len(subrow))
	}
	return in.consider(subrow[0], nil)
}

// evalInExprState evaluates [NOT] IN over a subquery or a list, streaming
// candidates into the comparison instead of materialising them per row.
// Every candidate is still evaluated (list items may error or have side
// effects, subquery column counts are validated) exactly as when the
// candidate slice was built first; only the storage is gone.
//
// SQLite three-valued IN: an empty set is always false (NOT IN: true);
// otherwise a NULL probe, or a NULL candidate with no match, is NULL.
func evalInExprState(s *persistedState, e *ast.InExpr, row map[string]any, b *binder) (any, error) {
	v, err := evalExprState(s, e.Expr, row, b)
	if err != nil {
		return nil, err
	}
	in := inEval{s: s, e: e, v: v, collate: collationOf(e.Expr)}
	in.probe, in.probeIsRow = v.(rowValue)
	if in.collate == "BINARY" && s != nil && len(s.currentTables) > 0 {
		in.collate = collationForExpr(s.currentTables, e.Expr)
	}
	if e.Subq != nil {
		if s == nil {
			return nil, errors.New("subquery requires database state")
		}
		flat, width, vals, subCols, err := s.subqueryData(e.Subq, row, b.args)
		if err != nil {
			return nil, err
		}
		// Column count is validated even when the subquery returns no
		// rows, as SQLite does at prepare time.
		if want := 1; in.probeIsRow {
			want = len(in.probe)
			if len(subCols) != want {
				return nil, fmt.Errorf("sub-select returns %d columns - expected %d", len(subCols), want)
			}
		} else if len(subCols) != want {
			return nil, fmt.Errorf("sub-select returns %d columns - expected %d", len(subCols), want)
		}
		if !in.probeIsRow {
			if found, sawNull, count, ok := s.inSubqueryLookup(e, flat, width, vals, v, in.collate); ok {
				in.found, in.sawNull, in.count = found, sawNull, count
				goto inDone
			}
		}
		if width > 0 {
			for i := 0; i+width <= len(flat); i += width {
				if err := in.considerSubrow(flat[i : i+width]); err != nil {
					return nil, err
				}
			}
		} else {
			for _, subrow := range vals {
				if err := in.considerSubrow(subrow); err != nil {
					return nil, err
				}
			}
		}
	} else {
		for _, item := range e.List {
			iv, err := evalExprState(s, item, row, b)
			if err != nil {
				return nil, err
			}
			if err := in.consider(iv, item); err != nil {
				return nil, err
			}
		}
	}
inDone:
	if in.count == 0 {
		return sqlBool(e.Not), nil
	}
	if in.probeIsRow {
		if in.misused {
			return nil, errRowValueMisused
		}
		switch {
		case in.found:
			return sqlBool(!e.Not), nil
		case in.sawUnknown:
			return nil, nil
		}
		return sqlBool(e.Not), nil
	}
	if v == nil {
		return nil, nil
	}
	switch {
	case in.found:
		return sqlBool(!e.Not), nil
	case in.sawNull:
		return nil, nil
	}
	return sqlBool(e.Not), nil
}

// collectAggregateCalls returns every group-aggregate call inside expr
// (not descending into an aggregate's own arguments or window calls).
func collectAggregateCalls(expr ast.Expr) []*ast.FuncCall {
	var out []*ast.FuncCall
	var walk func(ast.Expr)
	walk = func(e ast.Expr) {
		switch x := e.(type) {
		case nil:
		case *ast.FuncCall:
			if isWindowCall(x) {
				return
			}
			if isAggregateCall(x) {
				out = append(out, x)
				return
			}
			for _, a := range x.Args {
				walk(a)
			}
		case *ast.BinaryExpr:
			walk(x.Left)
			walk(x.Right)
		case *ast.UnaryExpr:
			walk(x.Expr)
		case *ast.CastExpr:
			walk(x.Expr)
		case *ast.CollateExpr:
			walk(x.Expr)
		case *ast.CaseExpr:
			walk(x.Operand)
			walk(x.Else)
			for _, w := range x.Whens {
				walk(w.Cond)
				walk(w.Result)
			}
		case *ast.BetweenExpr:
			walk(x.Expr)
			walk(x.Lo)
			walk(x.Hi)
		case *ast.IsNullExpr:
			walk(x.Expr)
		case *ast.IsExpr:
			walk(x.Left)
			walk(x.Right)
		case *ast.LikeExpr:
			walk(x.Expr)
			walk(x.Pattern)
			walk(x.Escape)
		case *ast.InExpr:
			walk(x.Expr)
			for _, it := range x.List {
				walk(it)
			}
		}
	}
	walk(expr)
	return out
}

func hasAggregate(exprs []ast.Expr) bool {
	return slices.ContainsFunc(exprs, hasAggregateExpr)
}

// hasAggregateExpr reports whether an expression contains a bare aggregate
// function call. Window invocations such as sum(x) OVER () are not aggregates:
// they are evaluated per row after grouping.
func hasAggregateExpr(expr ast.Expr) bool {
	switch x := expr.(type) {
	case *ast.FuncCall:
		if isWindowCall(x) {
			return false
		}
		if isAggregateCall(x) {
			return true
		}
		for _, a := range x.Args {
			if hasAggregateExpr(a) {
				return true
			}
		}
	case *ast.BinaryExpr:
		return hasAggregateExpr(x.Left) || hasAggregateExpr(x.Right)
	case *ast.UnaryExpr:
		return hasAggregateExpr(x.Expr)
	case *ast.CastExpr:
		return hasAggregateExpr(x.Expr)
	case *ast.CollateExpr:
		return hasAggregateExpr(x.Expr)
	case *ast.CaseExpr:
		if hasAggregateExpr(x.Operand) || hasAggregateExpr(x.Else) {
			return true
		}
		for _, w := range x.Whens {
			if hasAggregateExpr(w.Cond) || hasAggregateExpr(w.Result) {
				return true
			}
		}
	case *ast.BetweenExpr:
		return hasAggregateExpr(x.Expr) || hasAggregateExpr(x.Lo) || hasAggregateExpr(x.Hi)
	case *ast.IsNullExpr:
		return hasAggregateExpr(x.Expr)
	case *ast.IsExpr:
		return hasAggregateExpr(x.Left) || hasAggregateExpr(x.Right)
	case *ast.LikeExpr:
		return hasAggregateExpr(x.Expr) || hasAggregateExpr(x.Pattern) || hasAggregateExpr(x.Escape)
	case *ast.InExpr:
		if hasAggregateExpr(x.Expr) {
			return true
		}
		for _, it := range x.List {
			if hasAggregateExpr(it) {
				return true
			}
		}
	}
	return false
}

// isAggregateCall reports whether a function call is a group aggregate.
// min()/max() are aggregates only in their single-argument form; min(a,b,c) is
// an ordinary scalar function.
func isAggregateCall(fn *ast.FuncCall) bool {
	if fn == nil || isWindowCall(fn) {
		return false
	}
	name := funcCallName(fn)
	if name == "min" || name == "max" {
		return len(fn.Args) <= 1
	}
	return isAggregateFuncName(name)
}

// isAggregateFuncName reports whether a function name is an aggregate.
func isAggregateFuncName(name string) bool {
	switch name {
	case "count", "sum", "total", "avg", "min", "max", "group_concat", "string_agg", "json_group_array", "json_group_object", "jsonb_group_array", "jsonb_group_object":
		return true
	}
	return false
}

// funcCallName lowercases the trailing identifier of a function call.
func funcCallName(fn *ast.FuncCall) string {
	if fn == nil || fn.Name == nil || len(fn.Name.Parts) == 0 {
		return ""
	}
	return strings.ToLower(fn.Name.Parts[len(fn.Name.Parts)-1].Unquoted)
}

// resolveGroupAlias lets GROUP BY name a select-list alias (SQLite allows
// it): an identifier that is not a column of the row but matches an output
// column stands for that column's expression.
func resolveGroupAlias(g ast.Expr, row map[string]any, cols []string, exprs []ast.Expr) ast.Expr {
	// GROUP BY 2 means the second select-list column, not the constant 2.
	if lit, ok := g.(*ast.Literal); ok && lit.Kind == lexer.INT {
		if n, err := strconv.Atoi(string(lit.Raw)); err == nil && n >= 1 && n <= len(exprs) {
			return exprs[n-1]
		}
		return g
	}
	id, ok := g.(*ast.Ident)
	if !ok {
		return g
	}
	name := catalog.Normalize(id.Unquoted)
	if _, isCol := row[name]; isCol {
		return g
	}
	for i, c := range cols {
		if i < len(exprs) && catalog.Normalize(c) == name {
			return exprs[i]
		}
	}
	return g
}

// groupKeyPart renders a GROUP BY value so equal values (of the same Go type)
// share a key. It matches the former "%T:%v" form without fmt for the common
// scalar types.
func groupKeyPart(v any) string {
	switch x := v.(type) {
	case nil:
		return "<nil>:<nil>"
	case int64:
		return "int64:" + strconv.FormatInt(x, 10)
	case string:
		return "string:" + x
	case float64:
		return "float64:" + strconv.FormatFloat(x, 'g', -1, 64)
	case bool:
		if x {
			return "bool:true"
		}
		return "bool:false"
	}
	return fmt.Sprintf("%T:%v", v, v)
}

func aggregateRows(s *persistedState, contexts []rowContext, st *ast.SelectStmt, cols []string, exprs, extra []ast.Expr, args []any) ([][]any, []string, [][]any, error) {
	if agg := newAggState(s, st, cols, exprs, extra, args); agg != nil {
		for _, row := range contexts {
			if err := agg.add(row.Values, true); err != nil {
				return nil, nil, nil, err
			}
		}
		return agg.finish()
	}
	groups := map[string][]rowContext{}
	order := []string{}
	var keybuf []byte
	for _, row := range contexts {
		b := binder{args: args}
		ok, err := matchWhereState(s, st.Where, row.Values, &b)
		if err != nil {
			return nil, nil, nil, err
		}
		if !ok {
			continue
		}
		keybuf = keybuf[:0]
		if len(st.GroupBy) == 0 {
			keybuf = append(keybuf, '*')
		}
		for _, g := range st.GroupBy {
			g = resolveGroupAlias(g, row.Values, cols, exprs)
			v, err := evalExprState(s, g, row.Values, &binder{args: args})
			if err != nil {
				return nil, nil, nil, err
			}
			keybuf = appendGroupKey(keybuf, v)
		}
		key := string(keybuf)
		if _, ok := groups[key]; !ok {
			order = append(order, key)
		}
		groups[key] = append(groups[key], row)
	}
	if len(groups) == 0 && len(st.GroupBy) == 0 && hasAggregate(exprs) {
		groups["*"] = nil
		order = append(order, "*")
	}
	var out [][]any
	var extraOut [][]any
	for _, key := range order {
		group := groups[key]
		var values []any
		for _, expr := range exprs {
			v, err := evalAggregateExpr(s, expr, group, args)
			if err != nil {
				return nil, nil, nil, err
			}
			values = append(values, v)
		}
		if st.Having != nil {
			// HAVING may reference output aliases (HAVING s > 10).
			for _, row := range group {
				for i, col := range cols {
					if i < len(values) {
						if _, exists := row.Values[catalog.Normalize(col)]; !exists {
							row.Values[catalog.Normalize(col)] = values[i]
						}
					}
				}
			}
			hv, err := evalAggregateExpr(s, st.Having, group, args)
			if err != nil {
				return nil, nil, nil, err
			}
			if !truthy(hv) {
				continue
			}
		}
		var extraVals []any
		for _, expr := range extra {
			v, err := evalAggregateExpr(s, expr, group, args)
			if err != nil {
				return nil, nil, nil, err
			}
			extraVals = append(extraVals, v)
		}
		out = append(out, values)
		extraOut = append(extraOut, extraVals)
	}
	return out, cols, extraOut, nil
}

func evalAggregateExpr(s *persistedState, expr ast.Expr, group []rowContext, args []any) (any, error) {
	switch e := expr.(type) {
	case *ast.BinaryExpr:
		left, err := evalAggregateExpr(s, e.Left, group, args)
		if err != nil {
			return nil, err
		}
		right, err := evalAggregateExpr(s, e.Right, group, args)
		if err != nil {
			return nil, err
		}
		return evalBinary(left, right, e.Op)
	case *ast.UnaryExpr:
		v, err := evalAggregateExpr(s, e.Expr, group, args)
		if err != nil {
			return nil, err
		}
		switch e.Op {
		case lexer.MINUS:
			if v == nil {
				return nil, nil
			}
			return negateNumeric(v)
		case lexer.PLUS:
			return v, nil
		case lexer.NOT:
			return sqlNot(v), nil
		}
		if strings.EqualFold(e.Op.String(), "UNKNOWN") || fmt.Sprint(e.Op) == "UNKNOWN" {
			return sqlNot(v), nil
		}
		return nil, fmt.Errorf("unsupported unary operator: %s", e.Op)
	}
	fn, ok := expr.(*ast.FuncCall)
	if !ok {
		// CASE, CAST, BETWEEN, IN, LIKE, IS ... may wrap aggregates
		// (CASE WHEN count(*) > 2 ...): evaluate those over the group first,
		// then the wrapper over the group's first row.
		var row map[string]any
		if len(group) > 0 {
			row = group[0].Values
		}
		calls := collectAggregateCalls(expr)
		// With no rows (an aggregate query without GROUP BY over an empty
		// input still yields one row) there is no row to read columns from, but
		// the expression is still evaluated: count(*) + 1 is 1, not NULL.
		bind := &binder{args: args, state: s}
		if len(calls) > 0 {
			bind.aggVals = make(map[*ast.FuncCall]any, len(calls))
			for _, c := range calls {
				v, err := evalAggregateExpr(s, c, group, args)
				if err != nil {
					return nil, err
				}
				bind.aggVals[c] = v
			}
		}
		return evalExprState(s, expr, row, bind)
	}
	// Window invocations are not group aggregates. They are computed after
	// grouping, over the grouped rows, and their slots are filled in by
	// substituteWindowValues.
	if isWindowCall(fn) {
		return nil, nil
	}
	if !isAggregateCall(fn) {
		// A scalar function wrapping aggregates, e.g. round(avg(x), 2), must
		// evaluate its arguments over the whole group first.
		if hasAggregate(fn.Args) {
			vals := make([]any, len(fn.Args))
			for i, arg := range fn.Args {
				v, err := evalAggregateExpr(s, arg, group, args)
				if err != nil {
					return nil, err
				}
				vals[i] = v
			}
			return callScalarFunc(funcCallName(fn), vals)
		}
		// Scalar functions (including multi-argument min/max) evaluate against
		// the group's first row, matching SQL's bare-column rules. An empty
		// group has no row: columns read as NULL, constants still evaluate.
		var row map[string]any
		if len(group) > 0 {
			row = group[0].Values
		}
		return evalFunc(fn, row, &binder{args: args, state: s})
	}
	if v, ok := s.aggPre[fn]; ok {
		return v, nil
	}
	name := ""
	if fn.Name != nil && len(fn.Name.Parts) > 0 {
		name = strings.ToLower(fn.Name.Parts[len(fn.Name.Parts)-1].Unquoted)
	}
	// FILTER (WHERE ...), aggregate ORDER BY and DISTINCT apply to the
	// row set the aggregate consumes.
	if fn.Filter != nil {
		var kept []rowContext
		for _, row := range group {
			v, err := evalExpr(fn.Filter, row.Values, &binder{args: args, state: s})
			if err != nil {
				return nil, err
			}
			if truthy(v) {
				kept = append(kept, row)
			}
		}
		group = kept
	}
	if len(fn.OrderBy) > 0 {
		ordered := make([]rowContext, len(group))
		copy(ordered, group)
		sort.SliceStable(ordered, func(i, j int) bool {
			for _, item := range fn.OrderBy {
				lv, _ := evalExpr(item.Expr, ordered[i].Values, &binder{args: args, state: s})
				rv, _ := evalExpr(item.Expr, ordered[j].Values, &binder{args: args, state: s})
				c := compareForSort(lv, rv, item.Desc, item.NullsFirst)
				if c != 0 {
					return c < 0
				}
			}
			return false
		})
		group = ordered
	}
	if fn.Distinct && len(fn.Args) > 0 {
		seen := map[string]bool{}
		var kept []rowContext
		for _, row := range group {
			var parts []string
			for _, argExpr := range fn.Args {
				v, err := evalExpr(argExpr, row.Values, &binder{args: args, state: s})
				if err != nil {
					return nil, err
				}
				parts = append(parts, fmt.Sprintf("%T:%v", v, v))
			}
			key := strings.Join(parts, "\x00")
			if !seen[key] {
				seen[key] = true
				kept = append(kept, row)
			}
		}
		group = kept
	}
	switch name {
	case "json_group_array", "json_group_object", "jsonb_group_array", "jsonb_group_object":
		toBlob := strings.HasPrefix(name, "jsonb")
		out := func(text string) any {
			if toBlob {
				return jsonTextToJSONB(text)
			}
			return text
		}
		if name == "json_group_array" || name == "jsonb_group_array" {
			if len(fn.Args) == 0 {
				return nil, errors.New("json_group_array expects 1 argument")
			}
			var elems []string
			for _, row := range group {
				v, err := evalExpr(fn.Args[0], row.Values, &binder{args: args, state: s})
				if err != nil {
					return nil, err
				}
				elems = append(elems, jsonValueRender(v))
			}
			return out("[" + strings.Join(elems, ",") + "]"), nil
		}
		if len(fn.Args) < 2 {
			return nil, errors.New("json_group_object expects 2 arguments")
		}
		var pairs []string
		for _, row := range group {
			k, err := evalExpr(fn.Args[0], row.Values, &binder{args: args, state: s})
			if err != nil {
				return nil, err
			}
			v, err := evalExpr(fn.Args[1], row.Values, &binder{args: args, state: s})
			if err != nil {
				return nil, err
			}
			pairs = append(pairs, jsonValueRender(sqliteText(k))+":"+jsonValueRender(v))
		}
		return out("{" + strings.Join(pairs, ",") + "}"), nil
	case "count":
		if fn.Star {
			return int64(len(group)), nil
		}
		if len(fn.Args) == 0 {
			return nil, errors.New("count expects 1 argument")
		}
		var n int64
		for _, row := range group {
			v, err := evalExpr(fn.Args[0], row.Values, &binder{args: args, state: s})
			if err != nil {
				return nil, err
			}
			if v != nil {
				n++
			}
		}
		return n, nil
	case "sum", "avg", "total":
		if len(fn.Args) == 0 {
			return nil, fmt.Errorf("%s expects 1 argument", name)
		}
		sumF := float64(0)
		var sumI int64
		allInt := true
		var n int64
		overflow := false
		for _, row := range group {
			v, err := evalExpr(fn.Args[0], row.Values, &binder{args: args, state: s})
			if err != nil {
				return nil, err
			}
			if v == nil {
				continue
			}
			f, ok := sumFloatValue(v)
			if !ok {
				continue
			}
			if !isIntegerValue(v) {
				allInt = false
			}
			if allInt {
				iv, iok := asInt(v)
				if !iok {
					allInt = false
				} else if (iv > 0 && sumI > math.MaxInt64-iv) || (iv < 0 && sumI < math.MinInt64-iv) {
					// SQLite raises an error on integer overflow in sum().
					overflow = true
				} else {
					sumI += iv
				}
			}
			sumF += f
			n++
		}
		if overflow {
			return nil, errors.New("integer overflow")
		}
		if name == "total" {
			return sumF, nil
		}
		if n == 0 {
			return nil, nil
		}
		if name == "avg" {
			// avg always yields a real, even for all-integer input.
			return sumF / float64(n), nil
		}
		if allInt {
			return sumI, nil
		}
		return sumF, nil
	case "min", "max":
		if len(fn.Args) == 0 {
			return nil, fmt.Errorf("%s expects 1 argument", name)
		}
		var best any
		for _, row := range group {
			v, err := evalExpr(fn.Args[0], row.Values, &binder{args: args, state: s})
			if err != nil {
				return nil, err
			}
			if v == nil {
				continue
			}
			if best == nil {
				best = v
				continue
			}
			c, ok := compareValues(v, best, orderCollation(s.currentTables, fn.Args[0]))
			if ok && ((name == "min" && c < 0) || (name == "max" && c > 0)) {
				best = v
			}
		}
		return best, nil
	case "group_concat", "string_agg":
		if len(fn.Args) == 0 {
			return nil, fmt.Errorf("%s expects 1 argument", name)
		}
		sep := ","
		if len(fn.Args) > 1 {
			if s, ok := fn.Args[1].(*ast.Literal); ok {
				sep = unquoteSQL(string(s.Raw))
			}
		}
		var parts []string
		for _, row := range group {
			v, err := evalExpr(fn.Args[0], row.Values, &binder{args: args, state: s})
			if err != nil {
				return nil, err
			}
			if v == nil {
				continue
			}
			parts = append(parts, stringifySQL(v))
		}
		if len(parts) == 0 {
			return nil, nil
		}
		return strings.Join(parts, sep), nil
	default:
		if len(group) == 0 {
			return nil, nil
		}
		return evalFunc(fn, group[0].Values, &binder{args: args, state: s})
	}
}

// stringifySQL renders a value the way SQLite text-concatenates it.
func stringifySQL(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	case bool:
		if x {
			return "1"
		}
		return "0"
	case int:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	default:
		return fmt.Sprint(x)
	}
}

func rowFromOutput(cols []string, values []any) map[string]any {
	row := make(map[string]any, len(cols))
	for i, col := range cols {
		if i < len(values) {
			row[catalog.Normalize(col)] = values[i]
		}
	}
	return row
}

func countPositionalParamsBefore(root any, position int32) int {
	paramType := reflect.TypeOf((*ast.Param)(nil))
	seen := make(map[uintptr]bool)
	count := 0
	var walk func(reflect.Value)
	walk = func(value reflect.Value) {
		if !value.IsValid() {
			return
		}
		if value.Kind() == reflect.Interface {
			if !value.IsNil() {
				walk(value.Elem())
			}
			return
		}
		if value.Kind() == reflect.Pointer {
			if value.IsNil() {
				return
			}
			if value.Type() == paramType {
				param := value.Interface().(*ast.Param)
				if param.Pos() < position && parameterName(param.Raw) == "" {
					count++
				}
				return
			}
			ptr := value.Pointer()
			if seen[ptr] {
				return
			}
			seen[ptr] = true
			walk(value.Elem())
			return
		}
		switch value.Kind() {
		case reflect.Struct:
			for i := 0; i < value.NumField(); i++ {
				walk(value.Field(i))
			}
		case reflect.Slice, reflect.Array:
			for i := 0; i < value.Len(); i++ {
				walk(value.Index(i))
			}
		}
	}
	walk(reflect.ValueOf(root))
	return count
}

func applyLimit(rows [][]any, lim *ast.LimitClause, args []any, statement ...any) ([][]any, error) {
	if lim == nil {
		return rows, nil
	}
	count := int64(len(rows))
	offset := int64(0)
	if lim.Count != nil {
		start := 0
		if len(statement) > 0 {
			start = countPositionalParamsBefore(statement[0], lim.Count.Pos())
		}
		v, err := evalExpr(lim.Count, nil, &binder{args: args, pos: start})
		if err != nil {
			return nil, err
		}
		count, _ = asInt(v)
	}
	if lim.Offset != nil {
		start := 0
		if len(statement) > 0 {
			start = countPositionalParamsBefore(statement[0], lim.Offset.Pos())
		}
		v, err := evalExpr(lim.Offset, nil, &binder{args: args, pos: start})
		if err != nil {
			return nil, err
		}
		offset, _ = asInt(v)
	}
	if offset < 0 {
		offset = 0
	}
	if count < 0 {
		count = int64(len(rows))
	}
	if offset > int64(len(rows)) {
		return nil, nil
	}
	end := int64(len(rows))
	if count < end-offset { // offset+count could overflow int64
		end = offset + count
	}
	return rows[int(offset):int(end)], nil
}

func applyFlatLimit(rows []any, width int, lim *ast.LimitClause, args []any, statement ...any) ([]any, error) {
	if lim == nil || width <= 0 {
		return rows, nil
	}
	rowCount := int64(len(rows) / width)
	count := rowCount
	offset := int64(0)
	if lim.Count != nil {
		v, err := evalExpr(lim.Count, nil, &binder{args: args})
		if err != nil {
			return nil, err
		}
		count, _ = asInt(v)
	}
	if lim.Offset != nil {
		v, err := evalExpr(lim.Offset, nil, &binder{args: args})
		if err != nil {
			return nil, err
		}
		offset, _ = asInt(v)
	}
	if offset < 0 {
		offset = 0
	}
	if count < 0 {
		count = rowCount
	}
	if offset > rowCount {
		return nil, nil
	}
	end := rowCount
	if count < end-offset {
		end = offset + count
	}
	return rows[int(offset)*width : int(end)*width], nil
}

func selectList(tables []*catalog.Table, cols []ast.SelectColumn) ([]string, []ast.Expr, error) {
	names := make([]string, 0, len(cols))
	exprs := make([]ast.Expr, 0, len(cols))
	for _, col := range cols {
		if col.Star {
			for _, t := range tables {
				for _, c := range t.Columns {
					names = append(names, c.Name)
					exprs = append(exprs, &ast.Ident{Unquoted: c.Name})
				}
			}
			continue
		}
		name := "expr"
		switch e := col.Expr.(type) {
		case *ast.Ident:
			name = catalog.Normalize(e.Unquoted)
		case *ast.QualifiedIdent:
			if len(e.Parts) > 0 {
				name = catalog.Normalize(e.Parts[len(e.Parts)-1].Unquoted)
			}
		}
		if col.Alias != nil {
			name = col.Alias.Unquoted
		}
		names = append(names, name)
		exprs = append(exprs, col.Expr)
	}
	if len(names) == 0 {
		return nil, nil, errors.New("empty select list")
	}
	return names, exprs, nil
}

func tableNameFromRefs(refs []ast.TableRef) (string, error) {
	if len(refs) != 1 {
		return "", errors.New("v1 supports exactly one table")
	}
	switch r := refs[0].(type) {
	case *ast.SimpleTable:
		return qname(r.Name), nil
	default:
		return "", fmt.Errorf("unsupported table reference in v1: %T", refs[0])
	}
}

func refSimpleName(ref ast.TableRef) string {
	if r, ok := ref.(*ast.SimpleTable); ok {
		return qname(r.Name)
	}
	return ""
}

func qname(q *ast.QualifiedIdent) string {
	if q == nil || len(q.Parts) == 0 {
		return ""
	}
	return catalog.Normalize(q.Parts[len(q.Parts)-1].Unquoted)
}

// evalConnFunc implements connection-state scalar functions.
func evalConnFunc(s *persistedState, name string) (any, error) {
	switch name {
	case "sqlite_version":
		return Version, nil
	case "sqlite_source_id":
		return "cqlite " + Version, nil
	}
	if s == nil || s.conn == nil {
		return int64(0), nil
	}
	switch name {
	case "changes":
		return s.conn.changes.Load(), nil
	case "total_changes":
		return s.conn.totalChanges.Load(), nil
	case "last_insert_rowid":
		return s.conn.lastInsertRow.Load(), nil
	}
	return int64(0), nil
}

// collectReturning records one RETURNING row for INSERT/UPDATE/DELETE.
func collectReturning(s *persistedState, t *catalog.Table, cols []ast.SelectColumn, values map[string]any, rowid int64) {
	if s == nil || len(cols) == 0 {
		return
	}
	if s.returning == nil {
		s.returning = &returningCapture{}
	}
	scope := cloneValues(values)
	for _, col := range t.Columns {
		scope[t.Name+"."+col.Name] = values[col.Name]
	}
	for _, n := range []string{"rowid", "_rowid_", "oid"} {
		if _, ok := scope[n]; !ok {
			scope[n] = rowid
		}
	}
	var outCols []string
	var out []any
	for _, c := range cols {
		if c.Star {
			for _, col := range t.Columns {
				outCols = append(outCols, col.Name)
				out = append(out, values[col.Name])
			}
			continue
		}
		v, err := evalExpr(c.Expr, scope, &binder{})
		if err != nil {
			v = nil
		}
		name := ""
		if c.Alias != nil {
			name = c.Alias.Unquoted
		} else if id, ok := c.Expr.(*ast.Ident); ok {
			name = id.Unquoted
		} else if qi, ok := c.Expr.(*ast.QualifiedIdent); ok && len(qi.Parts) > 0 {
			name = qi.Parts[len(qi.Parts)-1].Unquoted
		} else {
			name = exprToSQL(c.Expr)
		}
		outCols = append(outCols, name)
		out = append(out, v)
	}
	if s.returning.cols == nil {
		s.returning.cols = outCols
	}
	s.returning.rows = append(s.returning.rows, out)
}

// buildFilteredRows reads a table through a pushed-down filter.
func buildFilteredRows(s *persistedState, r *ast.SimpleTable, f *leafFilter) ([]*catalog.Table, []rowContext, error) {
	name := qname(r.Name)
	t, _ := s.Catalog.Table(name)
	data := s.Tables[catalog.Normalize(name)]
	capHint := data.Rows.Len()
	if f.hasPositions {
		capHint = len(f.positions)
	}
	rows := make([]rowContext, 0, capHint)
	emit := func(row rowVersion) {
		if row.Deleted == 0 && (f.keep == nil || f.keep(row)) {
			rows = append(rows, rowToContext(name, r, t, row, s.leafColumns[r]))
		}
	}
	if f.hasPositions {
		for _, p := range f.positions {
			if p >= 0 && p < data.Rows.Len() {
				emit(data.Rows.At(p))
			}
		}
	} else {
		for _, row := range data.Rows.All() {
			emit(row)
		}
	}
	return []*catalog.Table{t}, rows, nil
}

// ExpandInsertRows turns the payload of `INSERT ... VALUES :rows` (a map or
// struct for one row, or a slice of them) into value rows in the order of
// columns. It is what the engine itself does, exposed for layers that must
// look at the rows before they are inserted (the shard router routes by key).
func ExpandInsertRows(value any, columns []string) ([][]any, error) {
	cols := make([]catalog.Column, len(columns))
	for i, c := range columns {
		cols[i] = catalog.Column{Name: catalog.Normalize(c)}
	}
	rows, ok, err := insertObjectRows(value, cols)
	if err != nil {
		return nil, err
	}
	if !ok {
		if len(cols) == 1 {
			return [][]any{{value}}, nil
		}
		return nil, errors.New("insert row source must be a map, a struct or a slice of them")
	}
	return rows, nil
}
