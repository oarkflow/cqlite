// Command saas_identity is the identity layer of a small SaaS: one account
// signs in with a password and a one-time code, the same allow/deny policy
// governs its files (S3), sessions (KV) and records (SQL), and every attempt
// lands in an audit chain that is verified at the end.
//
// Run: go run ./examples/saas_identity
package main

import (
	"context"
	"encoding/base32"
	"fmt"
	"log"
	"os"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/auditlog"
	"github.com/oarkflow/cqlite/auth"
)

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "saas-identity")
	check(err)
	defer os.RemoveAll(dir)

	id, err := auth.OpenService(dir, auth.ServiceOptions{AuditKey: []byte("keep this key away from the data")})
	check(err)
	defer id.Close()

	check(id.Users.Create("priya", "a long passphrase", "support"))
	secret, uri, err := id.Users.EnrollTOTP("priya", "Acme")
	check(err)
	fmt.Println("scan in an authenticator app:", uri[:40]+"...")
	check(id.Users.PutPolicy(auth.Policy{Name: "support", Statements: []auth.Statement{
		{Effect: auth.Allow, Actions: []string{"sql:query"}, Resources: []string{"sql/tickets"}},
		{Effect: auth.Allow, Actions: []string{"kv:*"}, Resources: []string{"kv/session:*"}},
		{Effect: auth.Allow, Actions: []string{"s3:GetObject"}, Resources: []string{"arn:aws:s3:::attachments/*"}},
		{Effect: auth.Deny, Actions: []string{"s3:*"}, Resources: []string{"arn:aws:s3:::attachments/payroll/*"}},
	}}))
	check(id.Users.Attach(auth.RoleSubject("support"), "support"))

	_, _, err = id.Login("priya", "a long passphrase", "", "10.0.0.9")
	fmt.Println("password alone:", err)
	_, _, err = id.Login("priya", "guess", "000000", "203.0.113.7")
	fmt.Println("wrong password:", err)
	key, err := base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(secret)
	check(err)
	token, _, err := id.Login("priya", "a long passphrase", auth.TOTP(key, time.Now()), "10.0.0.9")
	check(err)
	who, err := id.Token(token)
	check(err)
	fmt.Println("signed in:", who.ID, who.Roles)

	for _, try := range [][2]string{
		{"sql:query", "sql/tickets"},
		{"sql:query", "sql/invoices"},
		{"kv:set", "kv/session:priya"},
		{"kv:set", "kv/config:billing"},
		{"s3:GetObject", "arn:aws:s3:::attachments/ticket-7.png"},
		{"s3:GetObject", "arn:aws:s3:::attachments/payroll/march.csv"},
	} {
		verdict := "allowed"
		if id.Authorize(ctx, who, try[0], try[1]) != nil {
			verdict = "denied"
		}
		fmt.Printf("  %-8s %s %s\n", verdict, try[0], try[1])
	}

	// Inside an allowed table, row policies narrow what is seen.
	db, err := cqlite.Open(dir+"/app", cqlite.Options{})
	check(err)
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE tickets (id INTEGER PRIMARY KEY, agent TEXT, title TEXT)",
		"INSERT INTO tickets (agent, title) VALUES ('priya', 'refund'), ('sam', 'outage')",
	} {
		_, err = db.Exec(ctx, q)
		check(err)
	}
	check(db.CreatePolicy(ctx, cqlite.Policy{Name: "own", Table: "tickets", Using: "agent = session.user", Roles: []string{"support"}}))
	session := db.Session(cqlite.SessionConfig{Roles: who.Roles, Values: map[string]any{"user": who.ID}})
	rows, err := session.Query(ctx, "SELECT title FROM tickets")
	check(err)
	for row, ok := rows.Next(); ok; row, ok = rows.Next() {
		fmt.Println("priya's ticket:", row[0])
	}

	denied, err := id.Log.Query(auditlog.Filter{Outcome: auditlog.Denied})
	check(err)
	seq, head := id.Log.Head()
	check(id.Log.Verify(seq, head))
	fmt.Printf("audit: %d events, %d refusals, chain verified\n", seq, len(denied))
}
