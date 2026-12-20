// Security: protecting a vault of secrets.
//
// Scenario: a password-vault service must keep data safe at rest and in use.
// The file is encrypted (a wrong passphrase is refused and the key can be
// rotated), a read-only handle cannot write, roles limit what each user may do
// and mask sensitive columns, and every administrative action lands in a
// tamper-evident, hash-chained audit log that can be verified.
//
// Shows:    encryption at rest, ErrWrongKey, Rekey, read-only handles, RBAC
//
//	grants, column masking, resource limits, the audit log and
//	VerifyAuditLog.
//
// Run:      go run ./examples/security
// Expect:   "encrypted: true", a refused wrong passphrase, a denied write on
//
//	a read-only handle, a denied DELETE for the reader role, masked
//	values, and a verified audit chain.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	db "github.com/oarkflow/cqlite"
)

func main() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "cqlite-security")
	check(err)
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "vault.cq")

	// --- 1. Encryption at rest -------------------------------------------
	fmt.Println("== encryption ==")
	d, err := db.Open(path, db.Options{Passphrase: "correct horse"})
	check(err)
	exec(ctx, d, `CREATE TABLE secrets (id INTEGER PRIMARY KEY, owner TEXT, note TEXT)`)
	exec(ctx, d, `INSERT INTO secrets VALUES (1,'ada','launch code 0000'),(2,'bob','wifi: hunter2')`)
	fmt.Println("encrypted:", d.Stats().Encrypted)
	check(d.Close())

	_, err = db.Open(path, db.Options{Passphrase: "wrong"})
	fmt.Println("wrong passphrase ->", errors.Is(err, db.ErrWrongKey))

	d, err = db.Open(path, db.Options{Passphrase: "correct horse"})
	check(err)
	fmt.Println("rows after reopen:", scalar(ctx, d, `SELECT count(*) FROM secrets`))

	// Rotate the passphrase (take a backup first in real deployments).
	check(d.Rekey(nil, "new passphrase"))
	check(d.Close())
	d, err = db.Open(path, db.Options{Passphrase: "new passphrase"})
	check(err)
	fmt.Println("opened with rotated key, rows:", scalar(ctx, d, `SELECT count(*) FROM secrets`))
	check(d.Close())

	// --- 2. Read-only handle ---------------------------------------------
	fmt.Println("\n== read-only ==")
	ro, err := db.Open(path, db.Options{Passphrase: "new passphrase", ReadOnly: true})
	check(err)
	_, err = ro.Exec(ctx, `DELETE FROM secrets`)
	fmt.Println("write on read-only handle ->", errors.Is(err, db.ErrReadOnly))
	check(ro.Close())

	// --- 3. RBAC + audit log ---------------------------------------------
	fmt.Println("\n== RBAC ==")
	rbac := db.RBACAuthorizer(
		db.Role{Name: "reader", Grants: map[string][]db.Privilege{"secrets": {db.PrivilegeSelect}}},
	)
	d, err = db.Open(path, db.Options{Passphrase: "new passphrase", Authorizer: rbac})
	check(err)
	defer d.Close()

	auditPath := filepath.Join(dir, "audit.log")
	audit, err := db.NewFileAuditLogger(auditPath)
	check(err)
	d.SetAuditLogger(audit)

	fmt.Println("reader SELECT:", scalar(ctx, d, `SELECT count(*) FROM secrets`))
	_, err = d.Exec(ctx, `DELETE FROM secrets WHERE id = 1`)
	fmt.Println("reader DELETE denied ->", errors.Is(err, db.ErrUnauthorized))

	// Masking helpers for least-privilege views of PII.
	fmt.Println("masked:", scalar(ctx, d, `SELECT mask_email('ada@example.com') || ' ' || mask_phone('+977-9812345678')`))

	check(audit.Close())
	n, err := db.VerifyAuditLog(auditPath)
	fmt.Printf("audit chain verified: %d events, err=%v\n", n, err)

	// Tamper with the log: the hash chain must detect it.
	raw, err := os.ReadFile(auditPath)
	check(err)
	raw[len(raw)/2] ^= 0x01
	check(os.WriteFile(auditPath, raw, 0o600))
	_, err = db.VerifyAuditLog(auditPath)
	fmt.Println("tampered audit log detected:", err != nil)

	// --- 4. Resource limits ----------------------------------------------
	fmt.Println("\n== limits ==")
	lim, err := db.Open(":memory:", db.Options{MaxResultRows: 5, MaxSQLBytes: 256, QueryTimeout: 2 * time.Second})
	check(err)
	defer lim.Close()
	exec(ctx, lim, `CREATE TABLE n (i INTEGER)`)
	exec(ctx, lim, `INSERT INTO n WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i < 20) SELECT i FROM c`)
	_, err = lim.Query(ctx, `SELECT * FROM n`)
	fmt.Println("too many rows ->", errors.Is(err, db.ErrLimitExceeded))
	_, err = lim.Exec(ctx, fmt.Sprintf("SELECT '%0300d'", 0))
	fmt.Println("oversized SQL ->", errors.Is(err, db.ErrLimitExceeded))
}

func exec(ctx context.Context, d *db.DB, q string, args ...any) {
	if _, err := d.Exec(ctx, q, args...); err != nil {
		log.Fatalf("%s: %v", q, err)
	}
}

func scalar(ctx context.Context, d *db.DB, q string) any {
	rows, err := d.Query(ctx, q)
	check(err)
	row, _ := rows.Next()
	return row[0]
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
