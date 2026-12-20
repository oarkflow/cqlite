package cqlite

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
	sqlparser "github.com/oarkflow/cqlite/internal/sqlparser/parser"
)

// Row-level security, column masking and sessions.
//
//	db.CreatePolicy(ctx, Policy{Name: "tenant", Table: "orders",
//		Using: "tenant_id = session.tenant_id"})
//	s := db.Session(SessionConfig{Values: map[string]any{"tenant_id": 7}})
//	rows, _ := s.Query(ctx, "SELECT * FROM orders")   // only tenant 7's rows
//
// A Session is the enforcement point: statements run through it see protected
// tables through filtered (and masked) views of them, and everything it writes
// is checked against the policies. Code that uses the DB directly is trusted
// and unrestricted, exactly as with a database superuser.
//
// How it is enforced (and why it fails closed):
//   - reads: a protected table is shadowed by a CTE of the same name that holds
//     the visible, masked rows, so every mention of the table (joins,
//     subqueries, INSERT ... SELECT, UPDATE ... SET x = (SELECT ...)) sees only
//     what the session may see;
//   - UPDATE / DELETE: the policy predicate is added to the WHERE clause, so
//     rows outside it are silently left alone;
//   - every write is run in a transaction and the rows it actually changed
//     (including through triggers) are verified against the policies; a
//     violation rolls the whole statement back with ErrPolicyViolation;
//   - scripts, DDL, PRAGMA, ATTACH, WITH-prefixed writes, the _cq_ system
//     tables, views over protected tables, and a CTE that reuses a protected
//     table's name are refused for non-admin sessions.
//
// Policy and mask expressions may reference session values as session.<name>.

// ErrPolicyViolation is returned when a statement would write a row the
// session's policies do not allow.
var ErrPolicyViolation = errors.New("row-level security policy violation")

// Policy restricts the rows of a table for the listed commands.
type Policy struct {
	Name  string
	Table string
	// Commands: "select", "insert", "update", "delete" (empty = all four).
	Commands []string
	// Using decides which existing rows are visible / can be updated or deleted.
	Using string
	// Check decides which new row versions may be written (insert, update).
	// Empty means the same as Using.
	Check string
	// Roles limits the policy to sessions holding one of these roles (empty =
	// every session). Several applicable policies are combined with OR.
	Roles []string
}

// Mask replaces a column's value with Func(column) for sessions that do not
// hold one of ExceptRoles. Func is any scalar function, e.g. mask_email.
type Mask struct {
	Table       string
	Column      string
	Func        string
	ExceptRoles []string
}

// SessionConfig describes who is running statements.
type SessionConfig struct {
	// Values are the session.<name> variables available to policies.
	Values map[string]any
	// Roles select which policies apply and which masks are lifted.
	Roles []string
	// Admin bypasses all policies, masks and restrictions.
	Admin bool
}

const policyDDL = `CREATE TABLE IF NOT EXISTS _cq_policies (name TEXT PRIMARY KEY, tbl TEXT NOT NULL, commands TEXT, using_expr TEXT, check_expr TEXT, roles TEXT)`
const maskDDL = `CREATE TABLE IF NOT EXISTS _cq_masks (tbl TEXT NOT NULL, col TEXT NOT NULL, fn TEXT NOT NULL, except_roles TEXT, PRIMARY KEY (tbl, col))`

func (d *DB) ensurePolicyTables(ctx context.Context) error {
	return d.ensureSys(ctx, "policy", policyDDL, maskDDL)
}

func joinList(l []string) any {
	if len(l) == 0 {
		return nil
	}
	return strings.Join(l, ",")
}

func splitList(v any) []string {
	if v == nil {
		return nil
	}
	s := strings.TrimSpace(fmt.Sprint(v))
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	for i := range parts {
		parts[i] = strings.ToLower(strings.TrimSpace(parts[i]))
	}
	return parts
}

// CreatePolicy stores (or replaces) a policy.
func (d *DB) CreatePolicy(ctx context.Context, p Policy) error {
	if err := d.requireTrusted(ctx, "CreatePolicy"); err != nil {
		return err
	}
	if p.Name == "" || p.Table == "" {
		return errors.New("policy needs a name and a table")
	}
	if !d.tableExists(p.Table) {
		return fmt.Errorf("table does not exist: %s", p.Table)
	}
	for _, c := range p.Commands {
		switch strings.ToLower(c) {
		case "select", "insert", "update", "delete":
		default:
			return fmt.Errorf("unknown policy command %q", c)
		}
	}
	for _, e := range []string{p.Using, p.Check} {
		if e != "" {
			if _, err := sqlparser.ParseExpression(sessionPlaceholder.ReplaceAllString(e, "NULL")); err != nil {
				return fmt.Errorf("policy expression %q: %w", e, err)
			}
		}
	}
	if err := d.ensurePolicyTables(ctx); err != nil {
		return err
	}
	defer d.invalidateProtected()
	cmds := make([]string, len(p.Commands))
	for i, c := range p.Commands {
		cmds[i] = strings.ToLower(c)
	}
	_, err := d.Exec(ctx, `INSERT INTO _cq_policies(name, tbl, commands, using_expr, check_expr, roles) VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(name) DO UPDATE SET tbl = excluded.tbl, commands = excluded.commands, using_expr = excluded.using_expr, check_expr = excluded.check_expr, roles = excluded.roles`,
		p.Name, strings.ToLower(p.Table), joinList(cmds), nullIfEmpty(p.Using), nullIfEmpty(p.Check), joinList(p.Roles))
	return err
}

// DropPolicy removes a policy.
func (d *DB) DropPolicy(ctx context.Context, name string) error {
	if err := d.requireTrusted(ctx, "DropPolicy"); err != nil {
		return err
	}
	defer d.invalidateProtected()
	if err := d.ensurePolicyTables(ctx); err != nil {
		return err
	}
	_, err := d.Exec(ctx, `DELETE FROM _cq_policies WHERE name = ?`, name)
	return err
}

// CreateMask stores (or replaces) a column mask.
func (d *DB) CreateMask(ctx context.Context, m Mask) error {
	if err := d.requireTrusted(ctx, "CreateMask"); err != nil {
		return err
	}
	defer d.invalidateProtected()
	t, err := d.userTable(m.Table)
	if err != nil {
		return err
	}
	found := false
	for _, c := range t.Columns {
		if strings.EqualFold(c.Name, m.Column) {
			found = true
		}
	}
	if !found {
		return fmt.Errorf("no column %s.%s", m.Table, m.Column)
	}
	if !identRe.MatchString(m.Func) {
		return fmt.Errorf("invalid mask function %q", m.Func)
	}
	if err := d.ensurePolicyTables(ctx); err != nil {
		return err
	}
	_, err = d.Exec(ctx, `INSERT INTO _cq_masks(tbl, col, fn, except_roles) VALUES (?, ?, ?, ?)
		ON CONFLICT(tbl, col) DO UPDATE SET fn = excluded.fn, except_roles = excluded.except_roles`,
		strings.ToLower(m.Table), strings.ToLower(m.Column), m.Func, joinList(m.ExceptRoles))
	return err
}

// DropMask removes a column mask.
func (d *DB) DropMask(ctx context.Context, table, column string) error {
	if err := d.requireTrusted(ctx, "DropMask"); err != nil {
		return err
	}
	defer d.invalidateProtected()
	if err := d.ensurePolicyTables(ctx); err != nil {
		return err
	}
	_, err := d.Exec(ctx, `DELETE FROM _cq_masks WHERE tbl = ? AND col = ?`, strings.ToLower(table), strings.ToLower(column))
	return err
}

var (
	identRe            = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	sessionPlaceholder = regexp.MustCompile(`(?i)\bsession\.([A-Za-z_][A-Za-z0-9_]*)`)
)

type policyRec struct {
	Policy
	cmds map[string]bool
}

type maskRec struct {
	Mask
	except []string
}

type secRules struct {
	policies map[string][]policyRec // by lower-case table
	masks    map[string][]maskRec
}

func (d *DB) loadRules(ctx context.Context) (*secRules, error) {
	ctx = Trusted(ctx)
	if err := d.ensurePolicyTables(ctx); err != nil {
		return nil, err
	}
	r := &secRules{policies: map[string][]policyRec{}, masks: map[string][]maskRec{}}
	ps, err := d.queryMaps(ctx, `SELECT name, tbl, commands, using_expr, check_expr, roles FROM _cq_policies ORDER BY name`)
	if err != nil {
		return nil, err
	}
	for _, m := range ps {
		p := Policy{Name: fmt.Sprint(m["name"]), Table: fmt.Sprint(m["tbl"]), Commands: splitList(m["commands"]), Roles: splitList(m["roles"])}
		if m["using_expr"] != nil {
			p.Using = fmt.Sprint(m["using_expr"])
		}
		if m["check_expr"] != nil {
			p.Check = fmt.Sprint(m["check_expr"])
		}
		rec := policyRec{Policy: p, cmds: map[string]bool{}}
		if len(p.Commands) == 0 {
			p.Commands = []string{"select", "insert", "update", "delete"}
		}
		for _, c := range p.Commands {
			rec.cmds[c] = true
		}
		r.policies[p.Table] = append(r.policies[p.Table], rec)
	}
	ms, err := d.queryMaps(ctx, `SELECT tbl, col, fn, except_roles FROM _cq_masks ORDER BY tbl, col`)
	if err != nil {
		return nil, err
	}
	for _, m := range ms {
		mk := Mask{Table: fmt.Sprint(m["tbl"]), Column: fmt.Sprint(m["col"]), Func: fmt.Sprint(m["fn"])}
		r.masks[mk.Table] = append(r.masks[mk.Table], maskRec{Mask: mk, except: splitList(m["except_roles"])})
	}
	return r, nil
}

// Session runs statements on behalf of a user, subject to policies and masks.
type Session struct {
	db  *DB
	cfg SessionConfig
}

// Session returns a handle that enforces policies for cfg.
func (d *DB) Session(cfg SessionConfig) *Session {
	for i := range cfg.Roles {
		cfg.Roles[i] = strings.ToLower(cfg.Roles[i])
	}
	return &Session{db: d, cfg: cfg}
}

func (s *Session) hasRole(roles []string) bool {
	for _, r := range roles {
		for _, have := range s.cfg.Roles {
			if r == have {
				return true
			}
		}
	}
	return false
}

// bind substitutes session.<name> in an expression with the session's values.
func (s *Session) bind(expr string) (string, error) {
	var missing string
	out := sessionPlaceholder.ReplaceAllStringFunc(expr, func(m string) string {
		name := m[strings.IndexByte(m, '.')+1:]
		for k, v := range s.cfg.Values {
			if strings.EqualFold(k, name) {
				return litSQL(v)
			}
		}
		missing = name
		return "NULL"
	})
	if missing != "" {
		return "", fmt.Errorf("session value %q is not set", missing)
	}
	return out, nil
}

// predicate builds the visibility/permission expression for table and command.
// Policies apply to the session when their roles match; none applicable means
// no rows (once any policy exists for the table).
func (s *Session) predicate(r *secRules, table, cmd string, check bool) (string, error) {
	ps := r.policies[table]
	if len(ps) == 0 {
		return "1", nil
	}
	var terms []string
	for _, p := range ps {
		if !p.cmds[cmd] || (len(p.Roles) > 0 && !s.hasRole(p.Roles)) {
			continue
		}
		e := p.Using
		if check && p.Check != "" {
			e = p.Check
		}
		if strings.TrimSpace(e) == "" {
			e = "1"
		}
		b, err := s.bind(e)
		if err != nil {
			return "", err
		}
		terms = append(terms, "("+b+")")
	}
	if len(terms) == 0 {
		return "0", nil
	}
	return strings.Join(terms, " OR "), nil
}

// secTok is a lexed token with its source span.
type secTok struct {
	up       string // upper-case text
	name     string // lower-case identifier text with quotes removed
	pos, end int
	depth    int // parenthesis depth before the token
}

func scanSQL(sql string) []secTok {
	lx := lexer.NewString(sql)
	var out []secTok
	depth := 0
	for {
		t := lx.Next()
		if t.Type == lexer.EOF {
			break
		}
		raw := string(t.Raw)
		tk := secTok{up: strings.ToUpper(raw), name: strings.ToLower(strings.Trim(raw, "\"`[]")), pos: int(t.Pos), end: int(t.Pos) + len(raw), depth: depth}
		switch raw {
		case "(":
			depth++
		case ")":
			depth--
			tk.depth = depth
		}
		out = append(out, tk)
	}
	return out
}

var errSecDenied = errors.New("statement is not allowed for this session")

func denied(format string, a ...any) error {
	return fmt.Errorf("%w: %s", errSecDenied, fmt.Sprintf(format, a...))
}

// rewritten is a statement made safe for a session.
type rewritten struct {
	sql    string
	write  bool
	cmd    string
	target string
	// protected lists the lower-case tables whose rows must be verified after a write.
	protected map[string]bool
}

func (s *Session) rewrite(ctx context.Context, sql string) (*rewritten, error) {
	rules, err := s.db.loadRules(ctx)
	if err != nil {
		return nil, err
	}
	if stmts, err := s.db.scriptOf(sql); err != nil {
		return nil, err
	} else if stmts != nil {
		return nil, denied("scripts are not allowed")
	}
	toks := scanSQL(sql)
	if len(toks) == 0 {
		return nil, denied("empty statement")
	}
	kind := statementKind(sql)
	first := toks[0].up
	var cmd string
	switch first {
	case "SELECT", "WITH", "VALUES":
		cmd = "select"
	case "INSERT", "REPLACE":
		cmd = "insert"
	case "UPDATE":
		cmd = "update"
	case "DELETE":
		cmd = "delete"
	default:
		return nil, denied("only SELECT, INSERT, UPDATE and DELETE are allowed")
	}
	if cmd == "select" && kind == "write" { // WITH ... INSERT/UPDATE/DELETE
		return nil, denied("WITH-prefixed writes are not allowed")
	}
	// Which protected tables / system tables / views does the statement mention?
	mentioned := map[string]bool{}
	for _, t := range toks {
		mentioned[t.name] = true
	}
	protected := map[string]bool{}
	for tbl := range rules.policies {
		if mentioned[tbl] {
			protected[tbl] = true
		}
	}
	for tbl := range rules.masks {
		if mentioned[tbl] {
			protected[tbl] = true
		}
	}
	for n := range mentioned {
		if strings.HasPrefix(n, "_cq_") {
			return nil, denied("system table %s", n)
		}
	}
	s.db.mu.RLock()
	for _, v := range s.db.state.Catalog.Views {
		if !mentioned[catalog.Normalize(v.Name)] {
			continue
		}
		for _, vt := range scanSQL(v.SQL + " " + v.SelectSQL) {
			if rules.policies[vt.name] != nil || rules.masks[vt.name] != nil || strings.HasPrefix(vt.name, "_cq_") {
				s.db.mu.RUnlock()
				return nil, denied("view %s reads a protected table", v.Name)
			}
		}
	}
	s.db.mu.RUnlock()
	if len(protected) == 0 {
		return &rewritten{sql: sql, write: cmd != "select", cmd: cmd}, nil
	}
	// A CTE that reuses a protected table's name could capture reads of it.
	bodyStart := len(toks)
	for i, t := range toks {
		if t.depth == 0 && (t.up == "SELECT" || t.up == "INSERT" || t.up == "UPDATE" || t.up == "DELETE" || t.up == "VALUES") && (i > 0 || first != "WITH") {
			bodyStart = i
			break
		}
	}
	if first == "WITH" {
		for i := 1; i < bodyStart; i++ {
			t := toks[i]
			if protected[t.name] && t.depth == 0 && (toks[i-1].up == "WITH" || toks[i-1].up == "RECURSIVE" || toks[i-1].up == ",") {
				return nil, denied("a CTE may not reuse the protected table name %s", t.name)
			}
		}
	}

	out := &rewritten{write: cmd != "select", cmd: cmd, protected: protected}
	text := sql
	if cmd == "update" || cmd == "delete" {
		target := writeTarget(toks, cmd)
		out.target = target
		if protected[target] {
			pred, err := s.predicate(rules, target, cmd, false)
			if err != nil {
				return nil, err
			}
			text = injectWhere(sql, toks, pred)
		}
	} else if cmd == "insert" {
		out.target = writeTarget(toks, cmd)
	}
	// Reads of protected tables (including those inside writes) go through CTEs.
	var ctes []string
	for tbl := range protected {
		c, err := s.shadowCTE(rules, tbl)
		if err != nil {
			return nil, err
		}
		ctes = append(ctes, c)
	}
	text = addCTEs(text, scanSQL(text), ctes)
	out.sql = text
	return out, nil
}

// shadowCTE builds "tbl AS (SELECT <masked columns> FROM tbl WHERE <visible>)".
func (s *Session) shadowCTE(r *secRules, tbl string) (string, error) {
	t, err := s.db.userTable(tbl)
	if err != nil {
		return "", err
	}
	pred, err := s.predicate(r, tbl, "select", false)
	if err != nil {
		return "", err
	}
	masks := map[string]maskRec{}
	for _, m := range r.masks[tbl] {
		if !s.hasRole(m.except) {
			masks[strings.ToLower(m.Column)] = m
		}
	}
	cols := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		if m, ok := masks[strings.ToLower(c.Name)]; ok {
			cols[i] = fmt.Sprintf("%s(%s) AS %s", m.Func, quoteIdent(c.Name), quoteIdent(c.Name))
		} else {
			cols[i] = quoteIdent(c.Name)
		}
	}
	return fmt.Sprintf("%s AS (SELECT %s FROM %s WHERE %s)", quoteIdent(t.Name), strings.Join(cols, ", "), quoteIdent(t.Name), pred), nil
}

// writeTarget finds the table an INSERT/UPDATE/DELETE writes to.
func writeTarget(toks []secTok, cmd string) string {
	for i, t := range toks {
		switch cmd {
		case "insert":
			if t.up == "INTO" && i+1 < len(toks) {
				return toks[i+1].name
			}
		case "delete":
			if t.up == "FROM" && i+1 < len(toks) {
				return toks[i+1].name
			}
		case "update":
			if i == 0 {
				j := 1
				if j < len(toks) && toks[j].up == "OR" { // UPDATE OR REPLACE t
					j += 2
				}
				if j < len(toks) {
					return toks[j].name
				}
			}
		}
	}
	return ""
}

// injectWhere ANDs pred into the top-level WHERE clause of an UPDATE/DELETE,
// adding a WHERE when there is none. The clause ends at the first top-level
// RETURNING, ORDER or LIMIT.
func injectWhere(sql string, toks []secTok, pred string) string {
	tailAt := len(sql)
	for _, t := range toks {
		if t.depth == 0 && (t.up == "RETURNING" || t.up == "ORDER" || t.up == "LIMIT") {
			tailAt = t.pos
			break
		}
	}
	whereEnd := -1
	for _, t := range toks {
		if t.depth == 0 && t.up == "WHERE" && t.pos < tailAt {
			whereEnd = t.end
			break
		}
	}
	if whereEnd < 0 {
		return sql[:tailAt] + " WHERE (" + pred + ") " + sql[tailAt:]
	}
	return sql[:whereEnd] + " (" + pred + ") AND (" + sql[whereEnd:tailAt] + ") " + sql[tailAt:]
}

// Query runs a SELECT as the session.
func (s *Session) Query(ctx context.Context, sql string, args ...any) (*Rows, error) {
	ctx = Trusted(ctx)
	if s.cfg.Admin {
		return s.db.Query(ctx, sql, args...)
	}
	rw, err := s.rewrite(ctx, sql)
	if err != nil {
		return nil, err
	}
	if rw.write {
		return nil, denied("Query only runs SELECT; use Exec for writes")
	}
	return s.db.Query(ctx, rw.sql, args...)
}

// Exec runs an INSERT, UPDATE or DELETE as the session. Rows it would write
// outside the policies make it fail with ErrPolicyViolation and change nothing.
func (s *Session) Exec(ctx context.Context, sql string, args ...any) (Result, error) {
	ctx = Trusted(ctx)
	if s.cfg.Admin {
		return s.db.Exec(ctx, sql, args...)
	}
	rw, err := s.rewrite(ctx, sql)
	if err != nil {
		return Result{}, err
	}
	if !rw.write {
		return Result{}, denied("Exec only runs INSERT, UPDATE and DELETE")
	}
	rules, err := s.db.loadRules(ctx)
	if err != nil {
		return Result{}, err
	}
	if len(rules.policies) == 0 {
		return s.db.Exec(ctx, rw.sql, args...)
	}
	// Run the write verified: whatever rows it changes, directly or through
	// triggers, are checked against the policies before it commits.
	tx, err := s.db.Begin(ctx, TxOptions{})
	if err != nil {
		return Result{}, err
	}
	before := tx.writes.clone()
	res, err := tx.Exec(ctx, rw.sql, args...)
	if err != nil {
		tx.Rollback()
		return Result{}, err
	}
	only := map[string]bool{}
	for t := range rules.policies {
		only[t] = true
	}
	if verr := s.verify(rules, diffStatesOnly(before, tx.writes, 0, only)); verr != nil {
		tx.Rollback()
		return Result{}, verr
	}
	if err := tx.Commit(); err != nil {
		return Result{}, err
	}
	return res, nil
}

// verify checks every row a write changed against the policies.
func (s *Session) verify(r *secRules, events []ChangeEvent) error {
	for _, ev := range events {
		tbl := strings.ToLower(ev.Table)
		if r.policies[tbl] == nil {
			continue
		}
		type step struct {
			cmd   string
			check bool
			row   map[string]any
		}
		var steps []step
		switch ev.Op {
		case ChangeInsert:
			steps = []step{{"insert", true, ev.After}}
		case ChangeUpdate:
			steps = []step{{"update", false, ev.Before}, {"update", true, ev.After}}
		case ChangeDelete:
			steps = []step{{"delete", false, ev.Before}}
		}
		for _, st := range steps {
			pred, err := s.predicate(r, tbl, st.cmd, st.check)
			if err != nil {
				return err
			}
			ok, err := evalRowPredicate(pred, st.row)
			if err != nil || !ok {
				return fmt.Errorf("%w: %s on %s", ErrPolicyViolation, ev.Op, ev.Table)
			}
		}
	}
	return nil
}

func evalRowPredicate(pred string, row map[string]any) (bool, error) {
	// Parsed once per distinct predicate and reused for every row checked.
	expr, giveBack, err := borrowExpr(pred)
	if err != nil {
		return false, err
	}
	defer giveBack()
	norm := make(map[string]any, len(row))
	for k, v := range row {
		norm[catalog.Normalize(k)] = v
	}
	v, err := evalExpr(expr, norm, &binder{})
	if err != nil {
		return false, err
	}
	return truthy(v), nil
}

// addCTEs puts CTE definitions in front of a statement, merging them into an
// existing WITH [RECURSIVE] clause when there is one.
func addCTEs(sql string, toks []secTok, ctes []string) string {
	if len(ctes) == 0 {
		return sql
	}
	list := strings.Join(ctes, ", ")
	if len(toks) > 0 && toks[0].up == "WITH" {
		at := toks[0].end
		if len(toks) > 1 && toks[1].up == "RECURSIVE" {
			at = toks[1].end
		}
		return sql[:at] + " " + list + "," + sql[at:]
	}
	return "WITH " + list + " " + sql
}

// ---------------------------------------------------------------------------
// Enforcement on plain handles
// ---------------------------------------------------------------------------

// ErrProtectedTable is returned when a statement on an enforcing DB handle
// touches a protected table without going through a Session.
var ErrProtectedTable = errors.New("table is protected by security policies: use a Session or a Trusted context")

type trustedKey struct{}

// Trusted marks ctx as coming from trusted code: statements run with it are
// not blocked by EnforcePolicies. Use it for administration (creating policies,
// backups, migrations, change-log consumers); never derive it from client input.
func Trusted(ctx context.Context) context.Context {
	return context.WithValue(ctx, trustedKey{}, true)
}

func isTrusted(ctx context.Context) bool {
	v, _ := ctx.Value(trustedKey{}).(bool)
	return v
}

// SetEnforcePolicies turns enforcement on plain handles on or off at run time.
func (d *DB) SetEnforcePolicies(on bool) {
	d.flags.Or(flagEnforceSet)
	if on {
		d.flags.Or(flagEnforceOn)
	} else {
		d.flags.And(^flagEnforceOn)
	}
	d.invalidateProtected()
}

func (d *DB) enforcing() bool {
	f := d.flags.Load()
	if f&flagEnforceSet != 0 {
		return f&flagEnforceOn != 0
	}
	return d.opts.EnforcePolicies
}

func (d *DB) requireTrusted(ctx context.Context, what string) error {
	if d.enforcing() && !isTrusted(ctx) {
		return fmt.Errorf("%w (%s)", ErrProtectedTable, what)
	}
	return nil
}

type protectedSet struct {
	names map[string]bool
	at    time.Time
}

var protectedCache sync.Map // *DB -> *protectedSet

func (d *DB) invalidateProtected() { protectedCache.Delete(d) }

// protectedNames lists the (lower-case) table names that need a Session:
// tables with policies or masks, the policy tables themselves, and the copies
// of their data kept by the change log and history.
func (d *DB) protectedNames(ctx context.Context) (map[string]bool, error) {
	if v, ok := protectedCache.Load(d); ok {
		if ps := v.(*protectedSet); time.Since(ps.at) < time.Second {
			return ps.names, nil
		}
	}
	if !d.tableExists("_cq_policies") && !d.tableExists("_cq_masks") {
		ps := &protectedSet{names: map[string]bool{}, at: time.Now()}
		protectedCache.Store(d, ps)
		return ps.names, nil
	}
	rules, err := d.loadRules(Trusted(ctx))
	if err != nil {
		return nil, err
	}
	names := map[string]bool{}
	for t := range rules.policies {
		names[t] = true
		names["_cq_hist_"+t] = true
	}
	for t := range rules.masks {
		names[t] = true
		names["_cq_hist_"+t] = true
	}
	if len(names) > 0 {
		names["_cq_policies"], names["_cq_masks"], names["_cq_log"] = true, true, true
	}
	protectedCache.Store(d, &protectedSet{names: names, at: time.Now()})
	return names, nil
}

// guardPolicies is the check run before every statement on a DB or Tx handle.
func (d *DB) guardPolicies(ctx context.Context, query string) error {
	if !d.enforcing() || isTrusted(ctx) {
		return nil
	}
	names, err := d.protectedNames(ctx)
	if err != nil {
		return err
	}
	if len(names) == 0 {
		return nil
	}
	mentioned := map[string]bool{}
	for _, t := range scanSQL(query) {
		mentioned[t.name] = true
	}
	for n := range mentioned {
		if names[n] {
			return fmt.Errorf("%w: %s", ErrProtectedTable, n)
		}
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	for _, v := range d.state.Catalog.Views {
		if !mentioned[catalog.Normalize(v.Name)] {
			continue
		}
		for _, vt := range scanSQL(v.SQL + " " + v.SelectSQL) {
			if names[vt.name] {
				return fmt.Errorf("%w: view %s reads %s", ErrProtectedTable, v.Name, vt.name)
			}
		}
	}
	return nil
}
