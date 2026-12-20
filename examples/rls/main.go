// Row-level security for a multi-tenant invoicing SaaS.
//
// Scenario: every customer company (tenant) shares one invoices table. The
// application opens a session per request with the caller's tenant and role;
// the database, not the application's WHERE clauses, guarantees that tenant 7
// can never read or change tenant 8's invoices, that support staff see masked
// e-mail addresses, and that only finance admins see everything.
//
// Run:      go run ./examples/rls
package main

import (
	"context"
	"errors"
	"fmt"

	db "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func show(s *db.Session, label, sql string) {
	rows, err := s.Query(context.Background(), sql)
	if err != nil {
		fmt.Printf("%-26s error: %v\n", label, err)
		return
	}
	var out [][]any
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		out = append(out, append([]any(nil), r...))
	}
	fmt.Printf("%-26s %v\n", label, out)
}

func main() {
	ctx := context.Background()
	d, err := db.Open(":memory:", db.Options{})
	must(err)
	defer d.Close()
	d.Exec(ctx, `CREATE TABLE invoices (id INTEGER PRIMARY KEY, tenant_id INTEGER, billing_email TEXT, amount_cents INTEGER)`)
	d.Exec(ctx, `INSERT INTO invoices VALUES
		(1, 7, 'ada@acme-widgets.example', 120000),
		(2, 8, 'bob@globex.example',       450000),
		(3, 7, 'cy@acme-widgets.example',   30000)`)

	// Tenants see only their own rows. Finance admins see all. Everyone except
	// finance admins gets e-mail addresses masked.
	must(d.CreatePolicy(ctx, db.Policy{Name: "tenant_isolation", Table: "invoices", Using: "tenant_id = session.tenant_id"}))
	must(d.CreatePolicy(ctx, db.Policy{Name: "finance_sees_all", Table: "invoices", Using: "1", Roles: []string{"finance_admin"}}))
	must(d.CreateMask(ctx, db.Mask{Table: "invoices", Column: "billing_email", Func: "mask_email", ExceptRoles: []string{"finance_admin"}}))

	acme := d.Session(db.SessionConfig{Values: map[string]any{"tenant_id": 7}})
	finance := d.Session(db.SessionConfig{Roles: []string{"finance_admin"}, Values: map[string]any{"tenant_id": 0}})

	show(acme, "Acme's invoice list:", `SELECT id, billing_email FROM invoices ORDER BY id`)
	show(finance, "finance's invoice list:", `SELECT id, billing_email FROM invoices ORDER BY id`)
	show(acme, "Acme's totals:", `SELECT count(*), sum(amount_cents) FROM invoices`) // aggregates are confined too
	show(finance, "company-wide totals:", `SELECT count(*), sum(amount_cents) FROM invoices`)
	show(acme, "peeking at policies:", `SELECT * FROM _cq_policies`) // system tables are closed to sessions

	// Writes are confined: a bulk "write off" by Acme cannot reach Globex.
	res, _ := acme.Exec(ctx, `UPDATE invoices SET amount_cents = 0`)
	fmt.Println("Acme's write-off touched", res.RowsAffected, "rows; Globex's invoice is untouched")
	// And a forged tenant_id in an insert is rejected.
	_, err = acme.Exec(ctx, `INSERT INTO invoices VALUES (9, 8, 'x@y.z', 1)`)
	fmt.Println("Acme inserting an invoice for Globex rejected:", errors.Is(err, db.ErrPolicyViolation))
	show(finance, "what finance sees now:", `SELECT id, tenant_id, amount_cents FROM invoices ORDER BY id`)
}
