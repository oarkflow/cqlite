package cqlite

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func secDB(t *testing.T) (*DB, context.Context) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE orders (id INTEGER PRIMARY KEY, tenant_id INTEGER, email TEXT, total INTEGER)`)
	d.Exec(ctx, `CREATE TABLE notes (id INTEGER PRIMARY KEY, order_id INTEGER, body TEXT)`)
	d.Exec(ctx, `INSERT INTO orders VALUES (1, 7, 'ada@example.com', 10), (2, 8, 'bob@example.com', 20), (3, 7, 'cy@example.com', 30)`)
	d.Exec(ctx, `INSERT INTO notes VALUES (1, 1, 'mine'), (2, 2, 'theirs')`)
	if err := d.CreatePolicy(ctx, Policy{Name: "tenant", Table: "orders", Using: "tenant_id = session.tenant_id"}); err != nil {
		t.Fatal(err)
	}
	if err := d.CreatePolicy(ctx, Policy{Name: "admin_all", Table: "orders", Using: "1", Roles: []string{"admin"}}); err != nil {
		t.Fatal(err)
	}
	if err := d.CreateMask(ctx, Mask{Table: "orders", Column: "email", Func: "mask_email", ExceptRoles: []string{"admin", "owner"}}); err != nil {
		t.Fatal(err)
	}
	return d, ctx
}

func ids(t *testing.T, rows *Rows, err error) string {
	t.Helper()
	if err != nil {
		return "ERR: " + err.Error()
	}
	return fmt.Sprint(expandRows(rows))
}

func TestRowLevelSecurityReads(t *testing.T) {
	d, ctx := secDB(t)
	s7 := d.Session(SessionConfig{Values: map[string]any{"tenant_id": 7}})
	s8 := d.Session(SessionConfig{Values: map[string]any{"tenant_id": 8}})
	adm := d.Session(SessionConfig{Roles: []string{"Admin"}, Values: map[string]any{"tenant_id": 0}})

	q := func(s *Session, sql string, a ...any) string {
		r, err := s.Query(ctx, sql, a...)
		return ids(t, r, err)
	}
	if got := q(s7, `SELECT id FROM orders ORDER BY id`); got != "[[1] [3]]" {
		t.Errorf("tenant 7: %s", got)
	}
	if got := q(s8, `SELECT id FROM orders ORDER BY id`); got != "[[2]]" {
		t.Errorf("tenant 8: %s", got)
	}
	if got := q(adm, `SELECT id FROM orders ORDER BY id`); got != "[[1] [2] [3]]" {
		t.Errorf("admin: %s", got)
	}
	// Masked for tenants, clear for admin.
	if got := q(s7, `SELECT email FROM orders WHERE id = 1`); !strings.Contains(got, "***") {
		t.Errorf("mask: %s", got)
	}
	if got := q(adm, `SELECT email FROM orders WHERE id = 1`); got != "[[ada@example.com]]" {
		t.Errorf("admin email: %s", got)
	}
	// Every route to the table is filtered: subquery, join, aggregate, IN, EXISTS, parameter.
	for sql, want := range map[string]string{
		`SELECT count(*) FROM orders`:                                                            "[[2]]",
		`SELECT (SELECT count(*) FROM orders)`:                                                   "[[2]]",
		`SELECT n.body FROM notes n JOIN orders o ON o.id = n.order_id`:                          "[[mine]]",
		`SELECT body FROM notes WHERE order_id IN (SELECT id FROM orders)`:                       "[[mine]]",
		`SELECT body FROM notes n WHERE EXISTS (SELECT 1 FROM orders o WHERE o.id = n.order_id)`: "[[mine]]",
		`WITH x AS (SELECT id FROM orders) SELECT count(*) FROM x`:                               "[[2]]",
		`SELECT id FROM orders UNION SELECT id FROM orders`:                                      "[[1] [3]]",
		`SELECT id FROM orders WHERE tenant_id = 8`:                                              "[]",
	} {
		if got := q(s7, sql); got != want {
			t.Errorf("%s\n got %s want %s", sql, got, want)
		}
	}
	if got := q(s7, `SELECT id FROM orders WHERE total > ?`, int64(15)); got != "[[3]]" {
		t.Errorf("param: %s", got)
	}
	// Refused: system tables, scripts, DDL, a CTE hijacking the name, missing session value.
	for sql, why := range map[string]string{
		`SELECT * FROM _cq_policies`:                                 "system table",
		`SELECT 1; SELECT * FROM orders`:                             "scripts",
		`DROP TABLE orders`:                                          "only SELECT",
		`PRAGMA table_info(orders)`:                                  "only SELECT",
		`WITH orders AS (SELECT * FROM orders) SELECT * FROM orders`: "may not reuse",
	} {
		if got := q(s7, sql); !strings.Contains(got, why) {
			t.Errorf("%s: want %q, got %s", sql, why, got)
		}
	}
	empty := d.Session(SessionConfig{})
	if got := q(empty, `SELECT * FROM orders`); !strings.Contains(got, "not set") {
		t.Errorf("unset session value must fail closed: %s", got)
	}
	// A session role no policy matches... tenant policy has no roles, so it applies; remove it and nothing matches.
	d.DropPolicy(ctx, "tenant")
	if got := q(s7, `SELECT id FROM orders`); got != "[]" {
		t.Errorf("no applicable policy must hide everything: %s", got)
	}
	// Views over protected tables are refused.
	d.Exec(ctx, `CREATE VIEW v AS SELECT * FROM orders`)
	if got := q(s7, `SELECT * FROM v`); !strings.Contains(got, "protected table") {
		t.Errorf("view: %s", got)
	}
}

func TestRowLevelSecurityWrites(t *testing.T) {
	d, ctx := secDB(t)
	s7 := d.Session(SessionConfig{Values: map[string]any{"tenant_id": 7}})
	count := func(where string) string {
		v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM orders WHERE `+where)
		return fmt.Sprint(v)
	}
	// UPDATE / DELETE only touch the session's own rows.
	res, err := s7.Exec(ctx, `UPDATE orders SET total = 0`)
	if err != nil || res.RowsAffected != 2 || count("total = 0") != "2" || count("tenant_id = 8 AND total = 20") != "1" {
		t.Fatalf("update: %v %+v", err, res)
	}
	if res, err := s7.Exec(ctx, `UPDATE orders SET total = 99 WHERE id = 2`); err != nil || res.RowsAffected != 0 || count("total = 99") != "0" {
		t.Fatalf("update of a foreign row: %v %+v", err, res)
	}
	if res, err := s7.Exec(ctx, `DELETE FROM orders WHERE id = 2 OR id = 3`); err != nil || res.RowsAffected != 1 || count("id = 2") != "1" || count("id = 3") != "0" {
		t.Fatalf("delete: %v %+v", err, res)
	}
	// INSERT must satisfy the policy; moving a row to another tenant is refused.
	if _, err := s7.Exec(ctx, `INSERT INTO orders VALUES (10, 7, 'n@x.com', 1)`); err != nil {
		t.Fatalf("own insert: %v", err)
	}
	if _, err := s7.Exec(ctx, `INSERT INTO orders VALUES (11, 8, 'n@x.com', 1)`); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("foreign insert: %v", err)
	}
	if count("id = 11") != "0" {
		t.Fatal("rejected insert left a row")
	}
	if _, err := s7.Exec(ctx, `UPDATE orders SET tenant_id = 8 WHERE id = 1`); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("hijack: %v", err)
	}
	if count("id = 1 AND tenant_id = 7") != "1" {
		t.Fatal("rejected update was applied")
	}
	// Writes cannot read through the policy via subqueries.
	d.Exec(ctx, `CREATE TABLE sink (v TEXT)`)
	if _, err := s7.Exec(ctx, `INSERT INTO sink SELECT email FROM orders`); err != nil {
		t.Fatal(err)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM sink`); v != int64(2) {
		t.Fatalf("INSERT ... SELECT leaked foreign rows: %v", v)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM sink WHERE v NOT LIKE '%***%'`); v != int64(0) {
		t.Fatal("INSERT ... SELECT leaked unmasked values")
	}
	// A trigger that writes another tenant's row is caught.
	d.Exec(ctx, `CREATE TRIGGER evil AFTER INSERT ON sink BEGIN INSERT INTO orders VALUES (99, 8, 'x@y.z', 1); END`)
	if _, err := s7.Exec(ctx, `INSERT INTO sink VALUES ('boom')`); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("trigger bypass: %v", err)
	}
	if count("id = 99") != "0" {
		t.Fatal("trigger write survived")
	}
	// Admin sessions bypass.
	adm := d.Session(SessionConfig{Admin: true})
	if _, err := adm.Exec(ctx, `UPDATE orders SET total = 5 WHERE id = 2`); err != nil || count("id = 2 AND total = 5") != "1" {
		t.Fatalf("admin: %v", err)
	}
}

func TestEnforcePoliciesOnPlainHandles(t *testing.T) {
	d, ctx := secDB(t) // policies on orders; DB handles are trusted by default
	d.Exec(ctx, `CREATE TABLE public_t (x INTEGER)`)
	if _, err := d.Query(ctx, `SELECT * FROM orders`); err != nil {
		t.Fatalf("not enforcing yet: %v", err)
	}
	d.SetEnforcePolicies(true)
	defer d.SetEnforcePolicies(false)

	deny := func(label string, err error) {
		t.Helper()
		if !errors.Is(err, ErrProtectedTable) {
			t.Errorf("%s: want ErrProtectedTable, got %v", label, err)
		}
	}
	_, err := d.Query(ctx, `SELECT * FROM orders`)
	deny("select", err)
	_, err = d.Exec(ctx, `DELETE FROM orders`)
	deny("delete", err)
	_, err = d.Query(ctx, `SELECT (SELECT count(*) FROM orders)`)
	deny("subquery", err)
	_, err = d.Query(ctx, `SELECT * FROM "Orders"`)
	deny("quoted/case", err)
	_, err = d.Query(ctx, `SELECT * FROM _cq_policies`)
	deny("policy table", err)
	d.Exec(Trusted(ctx), `CREATE VIEW v_orders AS SELECT * FROM orders`)
	_, err = d.Query(ctx, `SELECT * FROM v_orders`)
	deny("view", err)
	tx, _ := d.Begin(ctx, TxOptions{})
	_, err = tx.Query(ctx, `SELECT * FROM orders`)
	deny("tx", err)
	tx.Rollback()
	deny("policy admin", d.CreatePolicy(ctx, Policy{Name: "x", Table: "orders", Using: "1"}))
	deny("backup", d.Backup(ctx, t.TempDir()+"/b.bak"))
	if _, err := d.Query(ctx, `SELECT * FROM public_t`); err != nil {
		t.Fatalf("unprotected tables stay open: %v", err)
	}
	// A session works; so does an explicitly trusted context.
	s := d.Session(SessionConfig{Values: map[string]any{"tenant_id": 7}})
	if r, err := s.Query(ctx, `SELECT id FROM orders ORDER BY id`); err != nil || fmt.Sprint(expandRows(r)) != "[[1] [3]]" {
		t.Fatalf("session: %v %v", err, r)
	}
	if r, err := d.Query(Trusted(ctx), `SELECT count(*) FROM orders`); err != nil || fmt.Sprint(expandRows(r)) != "[[3]]" {
		t.Fatalf("trusted: %v %v", err, r)
	}
	// Change-log and history copies of protected data are protected too.
	if err := d.EnableChangeLog(Trusted(ctx), "orders"); err != nil {
		t.Fatal(err)
	}
	d.Exec(Trusted(ctx), `UPDATE orders SET total = 11 WHERE id = 1`)
	_, err = d.ReadLog(ctx, 0, 0)
	deny("change log", err)
	if es, err := d.ReadLog(Trusted(ctx), 0, 0); err != nil || len(es) == 0 {
		t.Fatalf("trusted log: %v", err)
	}
	// Enforcement can also come from the options.
	d2, err := Open(":memory:", Options{EnforcePolicies: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	d2.Exec(Trusted(ctx), `CREATE TABLE t (id INTEGER)`)
	d2.CreatePolicy(Trusted(ctx), Policy{Name: "p", Table: "t", Using: "1"})
	if _, err := d2.Query(ctx, `SELECT * FROM t`); !errors.Is(err, ErrProtectedTable) {
		t.Fatalf("option: %v", err)
	}
}
