package cqlite

import (
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"

	catalog "github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/sqlparser"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
)

// triggerSignal is a control-flow outcome raised by RAISE() inside a trigger.
type triggerSignal struct {
	action  string // ignore, rollback, abort, fail
	message string
}

func (t *triggerSignal) Error() string {
	if t.message == "" {
		return "trigger raised " + strings.ToUpper(t.action)
	}
	return t.message
}

func raiseSignal(action, message string) error {
	return &triggerSignal{action: action, message: message}
}

// Trigger OLD/NEW bindings are scoped to the goroutine running the statement.
// A statement (including every trigger program it fires) executes
// synchronously on one goroutine, so concurrent statements on any number of
// databases bind their own rows without excluding one another. trigActive is a
// cheap gate: while no trigger is running anywhere, lookups cost one atomic load.
var (
	trigBindings sync.Map // goroutine id -> map[string]map[string]any
	trigActive   atomic.Int64
	// trigScopePool recycles OLD/NEW scope maps: a trigger firing per
	// row otherwise allocates one map per row change.
	trigScopePool = sync.Pool{New: func() any { return make(map[string]map[string]any, 2) }}
)

// goroutineID returns the current goroutine's id (never reused within a process).
func goroutineID() uint64 {
	var buf [32]byte
	n := runtime.Stack(buf[:], false)
	// "goroutine 123 [running]..."
	var id uint64
	for _, c := range buf[10:n] {
		if c < '0' || c > '9' {
			break
		}
		id = id*10 + uint64(c-'0')
	}
	return id
}

// currentTriggerRows returns the OLD/NEW bindings of the trigger running on
// this goroutine, or nil.
func currentTriggerRows() map[string]map[string]any {
	if trigActive.Load() == 0 {
		return nil
	}
	if v, ok := trigBindings.Load(goroutineID()); ok {
		return v.(map[string]map[string]any)
	}
	return nil
}

// triggerLookup resolves an identifier against the active trigger's OLD/NEW
// pseudo-rows. A missing binding reports not-ok so ordinary row resolution
// still applies. When the evaluator knows its state (b.state) the bindings come
// from it directly; otherwise they are found by goroutine.
func triggerLookup(b *binder, qualifier, name string) (any, bool) {
	if qualifier == "" || trigActive.Load() == 0 {
		return nil, false
	}
	q := catalog.Normalize(qualifier)
	if q != "old" && q != "new" {
		return nil, false
	}
	var rows map[string]map[string]any
	if b != nil && b.state != nil && b.state.trig != nil {
		rows = b.state.trig
	} else {
		rows = currentTriggerRows()
	}
	if rows == nil {
		return nil, false
	}
	row, ok := rows[q]
	if !ok {
		return nil, false
	}
	v, ok := row[catalog.Normalize(name)]
	return v, ok
}

// withTriggerRows installs OLD/NEW bindings for the duration of one trigger
// program, on the executing state and on this goroutine, and returns a restore
// function.
func withTriggerRows(s *persistedState, oldRow, newRow map[string]any) func() {
	id := goroutineID()
	prev, hadPrev := trigBindings.Load(id)
	scope := trigScopePool.Get().(map[string]map[string]any)
	if oldRow != nil {
		scope["old"] = oldRow
	}
	if newRow != nil {
		scope["new"] = newRow
	}
	trigBindings.Store(id, scope)
	trigActive.Add(1)
	var prevState map[string]map[string]any
	if s != nil {
		prevState = s.trig
		s.trig = scope
	}
	return func() {
		if s != nil {
			s.trig = prevState
		}
		if hadPrev {
			trigBindings.Store(id, prev)
		} else {
			trigBindings.Delete(id)
		}
		trigActive.Add(-1)
		clear(scope)
		trigScopePool.Put(scope)
	}
}

// execCreateTrigger persists a trigger definition.
func execCreateTrigger(s *persistedState, st *ast.CreateTriggerStmt, rawSQL string) (Result, error) {
	if st == nil || st.Name == nil || st.Table == nil {
		return Result{}, errors.New("CREATE TRIGGER requires a name and a table")
	}
	name := catalog.Normalize(st.Name.Unquoted)
	if _, exists := s.Catalog.TriggerByName(name); exists {
		if !st.OrReplace && !st.IfNotExists {
			return Result{}, fmt.Errorf("trigger already exists: %s", name)
		}
		if st.IfNotExists {
			return Result{}, nil
		}
	} else if st.IfNotExists {
		if s.Catalog.Triggers == nil {
			s.Catalog.Triggers = map[string]*catalog.Trigger{}
		}
	}
	tableName := catalog.Normalize(st.Table.Unquoted)
	if _, ok := s.Catalog.Table(tableName); !ok {
		if _, ok := s.Catalog.View(tableName); !ok {
			return Result{}, fmt.Errorf("no such table: %s", tableName)
		}
	}
	trig := &catalog.Trigger{
		Name:       name,
		Table:      tableName,
		Timing:     triggerTimingName(st.Timing),
		Event:      triggerEventName(st.Event),
		ForEachRow: st.ForEachRow,
		Temporary:  st.Temporary,
		SQL:        rawSQL,
	}
	for _, col := range st.UpdateOf {
		trig.UpdateOf = append(trig.UpdateOf, catalog.Normalize(col.Unquoted))
	}
	if st.When != nil {
		trig.WhenSQL = strings.TrimSpace(string(st.WhenRaw))
	}
	trig.BodySQL = strings.TrimSpace(string(st.BodyRaw))
	// Validate the body now so a bad trigger fails at creation time.
	if _, err := parseTriggerBody(trig.BodySQL); err != nil {
		return Result{}, err
	}
	if s.Catalog.Triggers == nil {
		s.Catalog.Triggers = map[string]*catalog.Trigger{}
	}
	s.Catalog.Triggers[name] = trig
	s.Pragmas.SchemaVer++
	return Result{}, nil
}

func triggerTimingName(t ast.TriggerTiming) string {
	switch t {
	case ast.TriggerBefore:
		return "before"
	case ast.TriggerAfter:
		return "after"
	case ast.TriggerInsteadOf:
		return "instead_of"
	}
	return ""
}

func triggerEventName(e ast.TriggerEvent) string {
	switch e {
	case ast.TriggerInsert:
		return "insert"
	case ast.TriggerDelete:
		return "delete"
	case ast.TriggerUpdate:
		return "update"
	}
	return ""
}

// execDropTrigger removes a trigger definition.
func execDropTrigger(s *persistedState, st *ast.DropTriggerStmt) (Result, error) {
	if st == nil || st.Name == nil {
		return Result{}, errors.New("DROP TRIGGER requires a name")
	}
	name := catalog.Normalize(st.Name.Unquoted)
	if _, ok := s.Catalog.TriggerByName(name); !ok {
		if st.IfExists {
			return Result{}, nil
		}
		return Result{}, fmt.Errorf("no such trigger: %s", name)
	}
	delete(s.Catalog.Triggers, name)
	s.Pragmas.SchemaVer++
	return Result{}, nil
}

// Parsed trigger programs are pooled by their SQL text, so a trigger firing once
// per row does not re-parse its WHEN clause and body each time. A pool hands an
// AST to one goroutine at a time, so no AST is ever executed concurrently.
var (
	bodyPools sync.Map // body SQL -> *sync.Pool of *sqlparser.OwnedStatements
	whenPools sync.Map // WHEN SQL -> *sync.Pool of ast.Expr
)

func poolFor(m *sync.Map, key string, _ func() (any, error)) *sync.Pool {
	if v, ok := m.Load(key); ok {
		return v.(*sync.Pool)
	}
	v, _ := m.LoadOrStore(key, &sync.Pool{})
	return v.(*sync.Pool)
}

// borrowTriggerBody returns a parsed body and a function giving it back.
func borrowTriggerBody(body string) (*sqlparser.OwnedStatements, func(), error) {
	pool := poolFor(&bodyPools, body, nil)
	if v := pool.Get(); v != nil {
		owned := v.(*sqlparser.OwnedStatements)
		return owned, func() { pool.Put(owned) }, nil
	}
	owned, err := parseTriggerBody(body)
	if err != nil {
		return nil, nil, err
	}
	return owned, func() { pool.Put(owned) }, nil
}

// pooledWhen keeps a parsed WHEN expression together with its source text. The
// AST aliases the source string through arena memory that the garbage collector
// does not scan, so the string must stay reachable for as long as the AST does.
type pooledWhen struct {
	expr ast.Expr
	src  string
}

func borrowTriggerWhen(when string) (ast.Expr, func(), error) {
	expr, giveBack, err := borrowExpr(when)
	if err != nil {
		return nil, nil, fmt.Errorf("invalid trigger WHEN clause: %w", err)
	}
	return expr, giveBack, nil
}

// borrowExpr returns a parsed expression for src from a pool keyed by its text,
// and a function that gives it back. An expression is handed to one goroutine at
// a time, so evaluating it never races, and it is parsed once however often it
// runs (a trigger's WHEN, a CHECK constraint).
func borrowExpr(src string) (ast.Expr, func(), error) {
	pool := poolFor(&whenPools, src, nil)
	if v := pool.Get(); v != nil {
		pw := v.(*pooledWhen)
		return pw.expr, func() { pool.Put(pw) }, nil
	}
	own := strings.Clone(src) // private copy: its lifetime is tied to the pooled entry, not the caller's
	expr, err := sqlparser.ParseExpression(own)
	if err != nil {
		return nil, nil, err
	}
	pw := &pooledWhen{expr: expr, src: own}
	return pw.expr, func() { pool.Put(pw) }, nil
}

// parseTriggerBody splits a trigger body into statements. The returned list
// owns its parse arena: trigger steps execute further SQL, and those nested
// parses must not clobber the body's AST.
func parseTriggerBody(body string) (*sqlparser.OwnedStatements, error) {
	body = strings.TrimSpace(body)
	if body == "" {
		return nil, errors.New("trigger body is empty")
	}
	body = strings.TrimSuffix(body, ";")
	owned, err := sqlparser.ParseStatementsOwned(body + ";")
	if err != nil {
		return nil, fmt.Errorf("invalid trigger body: %w", err)
	}
	return owned, nil
}

// triggerContext carries a row change into trigger evaluation.
type triggerContext struct {
	oldRow map[string]any
	newRow map[string]any
}

// fireTriggers runs the triggers attached to a table for one row change.
// before=true runs BEFORE triggers, before=false runs AFTER/INSTEAD OF ones.
// The returned bool reports whether the row change should proceed.
func fireTriggers(s *persistedState, table, event string, before bool, updateOf []string, ctx triggerContext) (proceed bool, err error) {
	proceed = true
	// Collect the matching triggers in firing order (name order, as
	// Catalog.TriggersFor) without its sorted-names slice: this runs
	// per row change. The common case is one trigger, kept on the stack.
	table = catalog.Normalize(table)
	type namedTrigger struct {
		name string
		tr   *catalog.Trigger
	}
	var small [4]namedTrigger
	trigs := small[:0]
	for name, tr := range s.Catalog.Triggers {
		if tr.Table != table || tr.Event != event || before != (tr.Timing == "before") {
			continue
		}
		// Insertion sort by name; trigger counts per table are tiny.
		i := len(trigs)
		trigs = append(trigs, namedTrigger{name, tr})
		for i > 0 && trigs[i-1].name > name {
			trigs[i] = trigs[i-1]
			i--
		}
		trigs[i] = namedTrigger{name, tr}
	}
	for _, nt := range trigs {
		tr := nt.tr
		if event == "update" && len(tr.UpdateOf) > 0 && !updateOfTouches(tr.UpdateOf, updateOf) {
			continue
		}
		ok, err := runOneTrigger(s, tr, ctx)
		if err != nil {
			return false, err
		}
		if !ok {
			// RAISE(IGNORE) in a BEFORE trigger cancels the row change.
			return false, nil
		}
	}
	return true, nil
}

func updateOfTouches(triggerCols, changedCols []string) bool {
	if len(changedCols) == 0 {
		// The caller could not determine the changed columns; fire conservatively.
		return true
	}
	// Both lists are short and already normalized by their producers;
	// EqualFold covers any casing difference without a map allocation.
	for _, c := range triggerCols {
		for _, changed := range changedCols {
			if strings.EqualFold(c, changed) {
				return true
			}
		}
	}
	return false
}

// runOneTrigger evaluates a WHEN clause and, if it passes, runs the body.
// It returns false when the body raised RAISE(IGNORE).
func runOneTrigger(s *persistedState, tr *catalog.Trigger, ctx triggerContext) (bool, error) {
	if tr.WhenSQL != "" {
		restore := withTriggerRows(s, ctx.oldRow, ctx.newRow)
		pass, err := evalTriggerWhen(s, tr.WhenSQL, ctx)
		restore()
		if err != nil {
			var sig *triggerSignal
			if errors.As(err, &sig) {
				return false, err
			}
			return false, err
		}
		if !pass {
			return true, nil
		}
	}
	owned, giveBack, err := borrowTriggerBody(tr.BodySQL)
	if err != nil {
		return false, err
	}
	defer giveBack()
	restore := withTriggerRows(s, ctx.oldRow, ctx.newRow)
	defer restore()
	for _, stmt := range owned.Stmts() {
		if err := execTriggerStep(s, stmt); err != nil {
			var sig *triggerSignal
			if errors.As(err, &sig) {
				if sig.action == "ignore" {
					return false, nil
				}
				return false, err
			}
			return false, err
		}
	}
	return true, nil
}

// evalTriggerWhen evaluates a trigger WHEN clause.
func evalTriggerWhen(s *persistedState, whenSQL string, _ triggerContext) (bool, error) {
	expr, giveBack, err := borrowTriggerWhen(whenSQL)
	if err != nil {
		return false, err
	}
	defer giveBack()
	b := binder{}
	v, err := evalExprState(s, expr, map[string]any{}, &b)
	if err != nil {
		return false, err
	}
	return truthy(v), nil
}

// execTriggerStep runs one statement of a trigger program.
func execTriggerStep(s *persistedState, stmt ast.Statement) error {
	// A trigger changes data in the middle of the statement that fired it, so
	// cached subquery results from before it are stale.
	s.resetSubqueryCache()
	defer s.resetSubqueryCache()
	switch st := stmt.(type) {
	case *ast.RaiseTriggerStmt:
		action := strings.ToLower(string(st.Action))
		msg := ""
		if len(st.Message) > 0 {
			msg = unquoteSQL(string(st.Message))
		}
		switch action {
		case "ignore", "rollback", "abort", "fail":
			return raiseSignal(action, msg)
		default:
			return fmt.Errorf("unknown RAISE action: %s", action)
		}
	case *ast.SelectStmt:
		_, err := execSelect(s, st, nil)
		return err
	case *ast.InsertStmt:
		_, err := execInsert(s, st, nil)
		return err
	case *ast.UpdateStmt:
		_, err := execUpdate(s, st, nil)
		return err
	case *ast.DeleteStmt:
		_, err := execDelete(s, st, nil)
		return err
	default:
		return fmt.Errorf("statement not allowed in a trigger body: %T", stmt)
	}
}

// dmlStatementTouchesTriggers reports whether a DML statement targets a table
// that has triggers for its event. Fast paths must bail out for such tables so
// that no change is applied without firing the trigger program.
func dmlStatementTouchesTriggers(s *persistedState, stmt ast.Statement) bool {
	switch st := stmt.(type) {
	case *ast.InsertStmt:
		return tableHasTriggers(s, qname(st.Table), "insert")
	case *ast.UpdateStmt:
		name, err := tableNameFromRefs(st.Tables)
		if err != nil {
			return false
		}
		return tableHasTriggers(s, name, "update")
	case *ast.DeleteStmt:
		name, err := tableNameFromRefs(st.From)
		if err != nil {
			return false
		}
		return tableHasTriggers(s, name, "delete")
	}
	return false
}

// insteadOfTrigger reports whether a name resolves to a view carrying an
// INSTEAD OF trigger for an event. Such views swallow the base mutation and
// run the trigger program instead.
func insteadOfTrigger(s *persistedState, name, event string) bool {
	if s == nil || s.Catalog.Triggers == nil {
		return false
	}
	if _, isView := s.Catalog.View(name); !isView {
		return false
	}
	norm := catalog.Normalize(name)
	for _, tr := range s.Catalog.Triggers {
		if tr.Table == norm && tr.Event == event && tr.Timing == "instead_of" {
			return true
		}
	}
	return false
}

// fireInsteadOf runs the INSTEAD OF triggers for a view row change and returns
// the number of rows the statement should report as affected.
func fireInsteadOf(s *persistedState, name, event string, oldRow, newRow map[string]any) (int64, error) {
	if !tableHasTriggers(s, name, event) {
		return 0, fmt.Errorf("no INSTEAD OF %s trigger on view %s", event, name)
	}
	_, err := fireTriggers(s, name, event, false, nil, rowTriggerContext(oldRow, newRow))
	if err != nil {
		var sig *triggerSignal
		if errors.As(err, &sig) {
			return 0, errors.New(sig.Error())
		}
		return 0, err
	}
	return 1, nil
}

// tableHasTriggers reports whether any trigger is attached to a table for an
// event. Fast mutation paths consult this so they never bypass trigger firing.
func tableHasTriggers(s *persistedState, table, event string) bool {
	if s == nil || s.Catalog.Triggers == nil {
		return false
	}
	// Scan without TriggersFor's sorted-name slice allocation: this runs
	// per row change / per DML statement.
	table = catalog.Normalize(table)
	for _, tr := range s.Catalog.Triggers {
		if tr.Table == table && tr.Event == event {
			return true
		}
	}
	return false
}

// tableHasAnyTrigger reports whether any trigger is attached to a table,
// for direct-write gates that must not bypass trigger firing.
func tableHasAnyTrigger(s *persistedState, table string) bool {
	if s == nil || s.Catalog.Triggers == nil {
		return false
	}
	table = catalog.Normalize(table)
	for _, tr := range s.Catalog.Triggers {
		if tr.Table == table {
			return true
		}
	}
	return false
}

// changedColumns returns the normalized column names a SET clause assigns.
func changedColumns(assigns []ast.Assignment) []string {
	out := make([]string, 0, len(assigns))
	for _, asn := range assigns {
		if asn.Column == nil {
			continue
		}
		out = append(out, catalog.Normalize(asn.Column.Unquoted))
	}
	return out
}

// beforeRowChange runs BEFORE triggers for one pending row change. It returns
// false when RAISE(IGNORE) cancels the change.
func beforeRowChange(s *persistedState, table, event string, updateOf []string, oldRow, newRow map[string]any) (bool, error) {
	if !tableHasTriggers(s, table, event) {
		return true, nil
	}
	proceed, err := fireTriggers(s, table, event, true, updateOf, rowTriggerContext(oldRow, newRow))
	if err != nil {
		var sig *triggerSignal
		if errors.As(err, &sig) && sig.action == "ignore" {
			return false, nil
		}
		return false, err
	}
	return proceed, nil
}

// afterRowChange runs AFTER/INSTEAD OF triggers for one completed row change.
func afterRowChange(s *persistedState, table, event string, updateOf []string, oldRow, newRow map[string]any) error {
	if !tableHasTriggers(s, table, event) {
		return nil
	}
	_, err := fireTriggers(s, table, event, false, updateOf, rowTriggerContext(oldRow, newRow))
	if err != nil {
		var sig *triggerSignal
		if errors.As(err, &sig) {
			return errors.New(sig.Error())
		}
		return err
	}
	return nil
}

// rowTriggerContext builds trigger bindings from a row change.
func rowTriggerContext(oldRow, newRow map[string]any) triggerContext {
	ctx := triggerContext{}
	if oldRow != nil {
		ctx.oldRow = copyTriggerRow(oldRow)
	}
	if newRow != nil {
		ctx.newRow = copyTriggerRow(newRow)
	}
	return ctx
}

func copyTriggerRow(row map[string]any) map[string]any {
	out := make(map[string]any, len(row))
	for k, v := range row {
		out[k] = v
	}
	return out
}
