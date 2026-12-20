package cqlite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"

	catalog "github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/sqlparser"
)

// ---------------------------------------------------------------------------
// Event rules: declarative, trigger-backed event emission
//
// An EventRule maps row changes of a table to events on a topic. EmitOn
// compiles the rule into AFTER INSERT/UPDATE/DELETE triggers that append to
// _cq_events inside the writing transaction, so the data change and its event
// commit or roll back together (the transactional outbox, without a hand
// written Tx.Emit). Rules are stored in _cq_event_rules; the triggers are
// derived from them and are regenerated after ALTER TABLE.
// ---------------------------------------------------------------------------

const eventRulesDDL = `CREATE TABLE IF NOT EXISTS _cq_event_rules (name TEXT PRIMARY KEY, tbl TEXT NOT NULL, spec TEXT NOT NULL, last_error TEXT)`

// EventRule declares which row changes become events and what they carry.
//
// With only Table set, every insert, update and delete of the table emits an
// event on "<table>.<op>" whose payload is the row state:
//
//	insert  {"table","op","after"}
//	update  {"table","op","before","after","dirty"}   dirty = changed columns
//	delete  {"table","op","before"}
//
// Updates that change nothing (or only excluded columns) emit no event.
type EventRule struct {
	// Name identifies the rule; it must be unique and made of letters, digits
	// and underscores. Registering an existing name replaces that rule.
	Name string `json:"name"`
	// Table is the table to watch. System tables (_cq_*) are rejected.
	Table string `json:"table"`
	// On lists the operations (ChangeInsert, ChangeUpdate, ChangeDelete).
	// Empty means all three.
	On []string `json:"on,omitempty"`
	// Topic is the event topic. "{table}" and "{op}" are substituted. Empty
	// means "{table}.{op}".
	Topic string `json:"topic,omitempty"`
	// When is an optional SQL predicate over NEW and OLD that must hold for an
	// event to be emitted, for example "NEW.status = 'paid'".
	When string `json:"when,omitempty"`
	// Columns restricts update events to changes of at least one of these
	// columns (for example only when "status" changes).
	Columns []string `json:"columns,omitempty"`
	// Include and Exclude shape the default payload. Exclude removes columns
	// (for example secrets) before they ever reach the event table. BLOB
	// columns are left out unless listed in Include.
	Include []string `json:"include,omitempty"`
	Exclude []string `json:"exclude,omitempty"`
	// Payload replaces the default payload with name -> SQL expression pairs
	// over NEW and OLD. The expression "$dirty" yields the changed-column
	// list of an update.
	Payload map[string]string `json:"payload,omitempty"`
	// Key is a SQL expression for the event's ordering key. Empty means the
	// primary key.
	Key string `json:"key,omitempty"`
	// IncludeRemote also emits for changes applied by Sync. By default only
	// local changes emit, so replicas do not re-announce what a peer already did.
	IncludeRemote bool `json:"include_remote,omitempty"`
}

var ruleNameRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func (r EventRule) ops() []string {
	if len(r.On) == 0 {
		return []string{ChangeInsert, ChangeUpdate, ChangeDelete}
	}
	return r.On
}

func opSuffix(op string) string {
	switch op {
	case ChangeInsert:
		return "i"
	case ChangeUpdate:
		return "u"
	default:
		return "d"
	}
}

func eventTriggerName(rule, op string) string { return "_cq_ev_" + rule + "_" + opSuffix(op) }

var (
	newRefRE = regexp.MustCompile(`(?i)\bnew\s*\.`)
	oldRefRE = regexp.MustCompile(`(?i)\bold\s*\.`)
)

// validate checks a rule that does not depend on the table schema.
func (r EventRule) validate() error {
	if !ruleNameRE.MatchString(r.Name) {
		return fmt.Errorf("event rule name %q must be letters, digits and underscores", r.Name)
	}
	if r.Table == "" {
		return errors.New("event rule needs a table")
	}
	if strings.HasPrefix(strings.ToLower(r.Table), "_cq_") {
		return fmt.Errorf("event rules cannot watch system table %s", r.Table)
	}
	seen := map[string]bool{}
	for _, op := range r.ops() {
		switch op {
		case ChangeInsert, ChangeUpdate, ChangeDelete:
		default:
			return fmt.Errorf("unknown operation %q (use insert, update or delete)", op)
		}
		if seen[op] {
			return fmt.Errorf("operation %q listed twice", op)
		}
		seen[op] = true
	}
	if len(r.Payload) > 0 && (len(r.Include) > 0 || len(r.Exclude) > 0) {
		return errors.New("Payload cannot be combined with Include/Exclude")
	}
	if len(r.Columns) > 0 && !seen[ChangeUpdate] {
		return errors.New("Columns only applies to update rules")
	}
	for _, e := range []string{r.When, r.Key} {
		if e == "" {
			continue
		}
		if _, err := sqlparser.ParseExpression(e); err != nil {
			return fmt.Errorf("invalid expression %q: %w", e, err)
		}
	}
	for name, e := range r.Payload {
		if name == "" {
			return errors.New("payload field names cannot be empty")
		}
		if e == "$dirty" {
			continue
		}
		if _, err := sqlparser.ParseExpression(e); err != nil {
			return fmt.Errorf("invalid payload expression for %q: %w", name, err)
		}
	}
	// NEW does not exist on delete and OLD does not exist on insert.
	exprs := []string{r.When, r.Key}
	for _, e := range r.Payload {
		exprs = append(exprs, e)
	}
	joined := strings.Join(exprs, "\n")
	if seen[ChangeInsert] && oldRefRE.MatchString(joined) {
		return errors.New("OLD cannot be referenced by a rule that includes insert; split it into per-operation rules")
	}
	if seen[ChangeDelete] && newRefRE.MatchString(joined) {
		return errors.New("NEW cannot be referenced by a rule that includes delete; split it into per-operation rules")
	}
	return nil
}

// payloadColumns resolves the columns that appear in the default payload.
func (r EventRule) payloadColumns(t *catalog.Table) ([]catalog.Column, error) {
	byName := map[string]catalog.Column{}
	for _, c := range t.Columns {
		byName[strings.ToLower(c.Name)] = c
	}
	check := func(names []string, what string) error {
		for _, n := range names {
			if _, ok := byName[strings.ToLower(n)]; !ok {
				return fmt.Errorf("%s: no column %q in table %s", what, n, t.Name)
			}
		}
		return nil
	}
	if err := check(r.Include, "Include"); err != nil {
		return nil, err
	}
	if err := check(r.Exclude, "Exclude"); err != nil {
		return nil, err
	}
	if err := check(r.Columns, "Columns"); err != nil {
		return nil, err
	}
	incl := map[string]bool{}
	for _, n := range r.Include {
		incl[strings.ToLower(n)] = true
	}
	excl := map[string]bool{}
	for _, n := range r.Exclude {
		excl[strings.ToLower(n)] = true
	}
	var out []catalog.Column
	for _, c := range t.Columns {
		k := strings.ToLower(c.Name)
		if excl[k] {
			continue
		}
		if len(incl) > 0 && !incl[k] {
			continue
		}
		if c.Type == catalog.Blob && !incl[k] {
			continue
		}
		out = append(out, c)
	}
	if len(out) == 0 {
		return nil, errors.New("the payload would have no columns")
	}
	return out, nil
}

func colRef(prefix string, c catalog.Column) string {
	ref := prefix + "." + quoteIdent(c.Name)
	if c.Type == catalog.JSON {
		return "json(" + ref + ")"
	}
	return ref
}

func rowObject(prefix string, cols []catalog.Column) string {
	parts := make([]string, 0, len(cols)*2)
	for _, c := range cols {
		parts = append(parts, litSQL(c.Name), colRef(prefix, c))
	}
	return "json_object(" + strings.Join(parts, ", ") + ")"
}

// dirtyExpr is a JSON array of the columns whose value differs between OLD
// and NEW. IS NOT treats a NULL <-> value change as a change.
func dirtyExpr(cols []catalog.Column) string {
	parts := make([]string, len(cols))
	for i, c := range cols {
		parts[i] = fmt.Sprintf("SELECT %s AS k WHERE OLD.%s IS NOT NEW.%s", litSQL(c.Name), quoteIdent(c.Name), quoteIdent(c.Name))
	}
	return "json((SELECT json_group_array(k) FROM (" + strings.Join(parts, " UNION ALL ") + ")))"
}

func changedPredicate(cols []catalog.Column) string {
	parts := make([]string, len(cols))
	for i, c := range cols {
		parts[i] = fmt.Sprintf("OLD.%s IS NOT NEW.%s", quoteIdent(c.Name), quoteIdent(c.Name))
	}
	return "(" + strings.Join(parts, " OR ") + ")"
}

func (r EventRule) topicFor(op string) string {
	t := r.Topic
	if t == "" {
		t = "{table}.{op}"
	}
	t = strings.ReplaceAll(t, "{table}", r.Table)
	return strings.ReplaceAll(t, "{op}", op)
}

// compile renders the CREATE TRIGGER statements of a rule for the table's
// current schema.
func (r EventRule) compile(t *catalog.Table) ([]string, error) {
	pcols, err := r.payloadColumns(t)
	if err != nil {
		return nil, err
	}
	pk := pkColumns(t)
	var stmts []string
	for _, op := range r.ops() {
		prefix := "NEW"
		if op == ChangeDelete {
			prefix = "OLD"
		}
		// Payload.
		var payload string
		if len(r.Payload) > 0 {
			names := make([]string, 0, len(r.Payload))
			for n := range r.Payload {
				names = append(names, n)
			}
			sort.Strings(names)
			parts := make([]string, 0, len(names)*2)
			for _, n := range names {
				e := r.Payload[n]
				if e == "$dirty" {
					if op != ChangeUpdate {
						return nil, errors.New("$dirty only exists for update events")
					}
					e = dirtyExpr(pcols)
				}
				parts = append(parts, litSQL(n), "("+e+")")
			}
			payload = "json_object(" + strings.Join(parts, ", ") + ")"
		} else {
			switch op {
			case ChangeInsert:
				payload = fmt.Sprintf("json_object('table', %s, 'op', 'insert', 'after', %s)", litSQL(t.Name), rowObject("NEW", pcols))
			case ChangeUpdate:
				payload = fmt.Sprintf("json_object('table', %s, 'op', 'update', 'before', %s, 'after', %s, 'dirty', %s)",
					litSQL(t.Name), rowObject("OLD", pcols), rowObject("NEW", pcols), dirtyExpr(pcols))
			default:
				payload = fmt.Sprintf("json_object('table', %s, 'op', 'delete', 'before', %s)", litSQL(t.Name), rowObject("OLD", pcols))
			}
		}
		// Key.
		key := "NULL"
		switch {
		case r.Key != "":
			key = "CAST((" + r.Key + ") AS TEXT)"
		case len(pk) == 1:
			key = fmt.Sprintf("CAST(%s.%s AS TEXT)", prefix, quoteIdent(pk[0]))
		case len(pk) > 1:
			parts := make([]string, len(pk))
			for i, c := range pk {
				parts[i] = fmt.Sprintf("CAST(%s.%s AS TEXT)", prefix, quoteIdent(c))
			}
			key = strings.Join(parts, " || ':' || ")
		}
		// WHEN clause.
		var conds []string
		if !r.IncludeRemote {
			conds = append(conds, "NOT EXISTS (SELECT 1 FROM _cq_origin)")
		}
		if op == ChangeUpdate {
			watch := pcols
			if len(r.Columns) > 0 {
				watch = nil
				want := map[string]bool{}
				for _, n := range r.Columns {
					want[strings.ToLower(n)] = true
				}
				for _, c := range t.Columns {
					if want[strings.ToLower(c.Name)] {
						watch = append(watch, c)
					}
				}
			}
			conds = append(conds, changedPredicate(watch))
		}
		if r.When != "" {
			conds = append(conds, "("+r.When+")")
		}
		when := ""
		if len(conds) > 0 {
			when = " WHEN " + strings.Join(conds, " AND ")
		}
		event := strings.ToUpper(op)
		n := quoteIdent(eventTriggerName(r.Name, op))
		stmts = append(stmts,
			"DROP TRIGGER IF EXISTS "+n,
			fmt.Sprintf(`CREATE TRIGGER %s AFTER %s ON %s%s BEGIN INSERT INTO _cq_events(topic, ekey, payload, ts, available_at) VALUES (%s, %s, %s, cq_now_us(), cq_now_us()); END`,
				n, event, quoteIdent(t.Name), when, litSQL(r.topicFor(op)), key, payload))
	}
	return stmts, nil
}

func (d *DB) ensureEventRules(ctx context.Context) error {
	if err := d.EnableEvents(ctx); err != nil {
		return err
	}
	// _cq_origin (written by Sync while applying remote changes) must exist for
	// the local-only check in the trigger.
	if err := d.ensureSys(ctx, "log", logDDL, cursorDDL, originDDL, mergeDDL); err != nil {
		return err
	}
	return d.ensureSys(ctx, "eventrules", eventRulesDDL)
}

func (d *DB) dropRuleTriggers(ctx context.Context, name string) error {
	for _, op := range []string{ChangeInsert, ChangeUpdate, ChangeDelete} {
		if _, err := d.Exec(ctx, "DROP TRIGGER IF EXISTS "+quoteIdent(eventTriggerName(name, op))); err != nil {
			return err
		}
	}
	return nil
}

// EmitOn registers an event rule: from now on matching row changes emit
// events inside the transaction that made them. It is idempotent (registering
// an existing name replaces the rule) and validates the rule by installing it,
// so a bad expression fails here rather than on the first write.
//
// Use Tx.Emit only for events that are not a row change.
func (d *DB) EmitOn(ctx context.Context, r EventRule) error {
	if err := r.validate(); err != nil {
		return err
	}
	if err := d.ensureEventRules(ctx); err != nil {
		return err
	}
	t, err := d.userTable(r.Table)
	if err != nil {
		return err
	}
	stmts, err := r.compile(t)
	if err != nil {
		return err
	}
	if err := d.dropRuleTriggers(ctx, r.Name); err != nil {
		return err
	}
	if err := d.execAll(ctx, stmts...); err != nil {
		d.dropRuleTriggers(ctx, r.Name)
		return fmt.Errorf("event rule %s: %w", r.Name, err)
	}
	spec, err := jsonText(r)
	if err != nil {
		return err
	}
	_, err = d.Exec(ctx, `INSERT OR REPLACE INTO _cq_event_rules(name, tbl, spec, last_error) VALUES (?, ?, ?, NULL)`, r.Name, t.Name, spec)
	return err
}

// DropEventRule removes a rule and its triggers. Events already emitted stay.
func (d *DB) DropEventRule(ctx context.Context, name string) error {
	if err := d.ensureEventRules(ctx); err != nil {
		return err
	}
	if err := d.dropRuleTriggers(ctx, name); err != nil {
		return err
	}
	_, err := d.Exec(ctx, `DELETE FROM _cq_event_rules WHERE name = ?`, name)
	return err
}

// EventRules lists the registered rules, ordered by name.
func (d *DB) EventRules(ctx context.Context) ([]EventRule, error) {
	if !d.tableExists("_cq_event_rules") {
		return nil, nil
	}
	rows, err := d.queryMaps(ctx, `SELECT name, spec FROM _cq_event_rules ORDER BY name`)
	if err != nil {
		return nil, err
	}
	out := make([]EventRule, 0, len(rows))
	for _, r := range rows {
		var rule EventRule
		if err := json.Unmarshal([]byte(fmt.Sprint(r["spec"])), &rule); err != nil {
			return nil, err
		}
		out = append(out, rule)
	}
	return out, nil
}

// ReconcileEventRules regenerates the triggers of every rule from the current
// schema. ALTER TABLE does this automatically; call it yourself after DDL run
// inside a transaction. A rule that no longer fits its table (a dropped column
// it names, say) is left as it was and its error is recorded in
// _cq_event_rules.last_error; the first such error is returned.
func (d *DB) ReconcileEventRules(ctx context.Context) error {
	rules, err := d.EventRules(ctx)
	if err != nil || len(rules) == 0 {
		return err
	}
	var first error
	for _, r := range rules {
		err := d.reinstall(ctx, r)
		msg := any(nil)
		if err != nil {
			msg = err.Error()
			if first == nil {
				first = fmt.Errorf("event rule %s: %w", r.Name, err)
			}
		}
		d.Exec(ctx, `UPDATE _cq_event_rules SET last_error = ? WHERE name = ?`, msg, r.Name)
	}
	return first
}

func (d *DB) reinstall(ctx context.Context, r EventRule) error {
	t, err := d.userTable(r.Table)
	if err != nil {
		return err
	}
	stmts, err := r.compile(t)
	if err != nil {
		return err
	}
	return d.execAll(ctx, stmts...)
}

// afterDDL keeps event-rule triggers in step with the schema: a column added
// by ALTER TABLE must show up in later events.
func (d *DB) afterDDL(ctx context.Context, query string) {
	q := strings.TrimSpace(query)
	if len(q) < 5 || !strings.EqualFold(q[:5], "ALTER") {
		return
	}
	if !d.tableExists("_cq_event_rules") {
		return
	}
	d.ReconcileEventRules(ctx)
}

// afterDDL is DB.afterDDL for a transaction: the schema it reads and the
// triggers it rewrites are the transaction's own, so they commit or roll back
// with the ALTER TABLE that caused them.
func (t *Tx) afterDDL(ctx context.Context, query string) {
	q := strings.TrimSpace(query)
	if len(q) < 5 || !strings.EqualFold(q[:5], "ALTER") {
		return
	}
	if _, ok := t.writes.Catalog.Table("_cq_event_rules"); !ok {
		return
	}
	rows, err := t.Query(ctx, `SELECT name, spec FROM _cq_event_rules ORDER BY name`)
	if err != nil {
		return
	}
	for {
		r, ok := rows.Next()
		if !ok {
			break
		}
		var rule EventRule
		if json.Unmarshal([]byte(fmt.Sprint(r[1])), &rule) != nil {
			continue
		}
		tbl, ok := t.writes.Catalog.Table(rule.Table)
		if !ok {
			continue
		}
		cp := *tbl
		cp.Columns = append([]catalog.Column(nil), tbl.Columns...)
		stmts, err := rule.compile(&cp)
		msg := any(nil)
		if err == nil {
			for _, st := range stmts {
				if _, err = t.Exec(ctx, st); err != nil {
					break
				}
			}
		}
		if err != nil {
			msg = err.Error()
		}
		t.Exec(ctx, `UPDATE _cq_event_rules SET last_error = ? WHERE name = ?`, msg, rule.Name)
	}
}
