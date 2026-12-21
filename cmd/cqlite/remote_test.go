package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/pem"
	"net"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	db "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/client"
	"github.com/oarkflow/cqlite/sambandha"
	"github.com/oarkflow/cqlite/server/binaryproto"
	"github.com/oarkflow/cqlite/server/httpapi"
)

// remoteSession starts a server (cQlite + Sambandha) behind both transports and
// returns a CLI session connected to one of them.
func remoteSession(t *testing.T, transport string, withSambandha bool) (*session, *bytes.Buffer, *bytes.Buffer) {
	t.Helper()
	database, err := db.Open(t.TempDir(), db.Options{SyncPolicy: db.SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.Close() })
	var samb *sambandha.DB
	if withSambandha {
		samb, err = sambandha.Open(":memory:", sambandha.Options{})
		if err != nil {
			t.Fatal(err)
		}
		samb.AttachSource(database)
		t.Cleanup(func() { samb.Close() })
	}
	target := ""
	switch transport {
	case "http":
		h := httptest.NewServer((&httpapi.Server{DB: database, Token: "tok", Sambandha: samb}).Handler())
		t.Cleanup(h.Close)
		target = h.URL
	case "tcp":
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			(&binaryproto.Server{DB: database, Token: "tok", Sambandha: samb}).Serve(ctx, ln)
		}()
		t.Cleanup(func() { cancel(); <-done })
		target = "tcp://" + ln.Addr().String()
	}
	conn, err := client.Dial(target, client.Options{Token: "tok"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	var out, errOut bytes.Buffer
	return newRemoteSession(context.Background(), conn, &out, &errOut), &out, &errOut
}

func TestRemoteSQLWithMultiLineStatementsAndParameters(t *testing.T) {
	for _, transport := range []string{"tcp", "http"} {
		t.Run(transport, func(t *testing.T) {
			s, out, errOut := remoteSession(t, transport, false)
			script := `
CREATE TABLE people (
  id INTEGER PRIMARY KEY,
  name TEXT,
  age INTEGER
);
.param set name Ada
.param set age 36
INSERT INTO people (name, age) VALUES (:name, :age) RETURNING id, name;
SELECT name, age
  FROM people
 WHERE age >= :age;
.tables
.schema people
.mode json
SELECT COUNT(*) AS n FROM people
`
			if err := runScript(t, s, script); err != nil {
				t.Fatalf("%v\nstderr: %s", err, errOut.String())
			}
			got := out.String()
			for _, want := range []string{"1\tAda\n", "Ada\t36\n", "people\n", "CREATE TABLE people", `[{"n":1}]`} {
				if !strings.Contains(got, want) {
					t.Fatalf("missing %q in:\n%s", want, got)
				}
			}
		})
	}
}

func TestRemoteSambandhaMultiLineCTEAndRecursion(t *testing.T) {
	for _, transport := range []string{"tcp", "http"} {
		t.Run(transport, func(t *testing.T) {
			s, out, errOut := remoteSession(t, transport, true)
			s.params.set("email", "ada@x.com")
			s.params.set("a", "10.50")
			s.params.set("b", "4.50")
			s.params.set("min", "10")
			script := `
.lang sambandha
thing Customer {
  email: text NATURAL KEY,
  name: text
}
relation Purchase {
  customer: Customer REFERENCED RESTRICT,
  amount: decimal > 0
}
INSERT INTO Customer { email: :email, name: 'Ada' }
INSERT INTO Purchase { customer: :email, amount: :a }
INSERT INTO Purchase { customer: :email, amount: :b }

WITH spend AS (
  SELECT customer.email AS email, SUM(amount) AS total
    FROM Purchase
   GROUP BY customer.email
)
SELECT email, total
  FROM spend
 WHERE total > :min
.mode table
SELECT email FROM Customer
UNION SELECT name FROM Customer
ORDER BY email DESC
.tables
.schema Customer
.sambandha verify
`
			if err := runScript(t, s, script); err != nil {
				t.Fatalf("%v\nstderr: %s\nstdout: %s", err, errOut.String(), out.String())
			}
			got := out.String()
			for _, want := range []string{
				"email\ttotal\n", "ada@x.com\t15\n", // the CTE, columns in select-list order
				"email\n-----", "ada@x.com\nAda\n", // UNION ordered over the whole result, as a table
				"Customer\nPurchase\n",
				"thing Customer {\n  email: text NATURAL KEY\n  name: text\n}",
				"ok\n",
			} {
				if !strings.Contains(got, want) {
					t.Fatalf("missing %q in:\n%s", want, got)
				}
			}
		})
	}
}

func TestRemoteLimitsAndErrors(t *testing.T) {
	s, out, errOut := remoteSession(t, "http", false)
	// the server was started without a Sambandha database
	s.lang = "sambandha"
	if err := runScript(t, s, "SELECT 1"); err == nil || !strings.Contains(strings.ToLower(errOut.String()), "sambandha") {
		t.Fatalf("err=%v stderr=%s", err, errOut.String())
	}
	s2, _, errOut2 := remoteSession(t, "tcp", true)
	err := runScript(t, s2, ".dump\n.backup /tmp/nope\n.integrity\n.sambandha open x\n.sambandha compact\n")
	if err == nil {
		t.Fatal("file-only commands must fail on a remote connection")
	}
	for _, want := range []string{".dump", ".backup", ".integrity", ".sambandha open", ".sambandha compact"} {
		if !strings.Contains(errOut2.String(), want+" is not available on a remote connection") {
			t.Fatalf("no refusal for %s in:\n%s", want, errOut2.String())
		}
	}
	// a transaction cannot be held across statements on a connection
	s3, _, errOut3 := remoteSession(t, "http", true)
	s3.lang = "sambandha"
	if err := runScript(t, s3, "thing X { k: text NATURAL KEY }\nBEGIN\nINSERT INTO X { k: 'a' }\nCOMMIT\n"); err == nil || !strings.Contains(errOut3.String(), "atomic") {
		t.Fatalf("err=%v stderr=%s", err, errOut3.String())
	}
	_ = out
}

// ---------- TLS ----------

func writeCert(t *testing.T, dir string, ts *httptest.Server) (caFile string) {
	t.Helper()
	caFile = dir + "/ca.pem"
	pemData := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ts.Certificate().Raw})
	if err := os.WriteFile(caFile, pemData, 0o600); err != nil {
		t.Fatal(err)
	}
	return caFile
}

func TestTLSFlagsConnectOverHTTPSAndTCPS(t *testing.T) {
	database, err := db.Open(t.TempDir(), db.Options{SyncPolicy: db.SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	samb, _ := sambandha.Open(":memory:", sambandha.Options{})
	defer samb.Close()
	samb.AttachSource(database)

	ts := httptest.NewUnstartedServer((&httpapi.Server{DB: database, Token: "tok", Sambandha: samb}).Handler())
	ts.StartTLS()
	defer ts.Close()
	ca := writeCert(t, t.TempDir(), ts)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		(&binaryproto.Server{DB: database, Token: "tok", Sambandha: samb, TLSConfig: &tls.Config{Certificates: ts.TLS.Certificates}}).Serve(ctx, ln)
	}()
	defer func() { cancel(); <-done }()

	for name, target := range map[string]string{"https": ts.URL, "tcps": "tcps://" + ln.Addr().String()} {
		t.Run(name, func(t *testing.T) {
			// trusted through -tls-ca
			cfg, err := clientTLS(target, ca, "", "", "", false)
			if err != nil {
				t.Fatal(err)
			}
			conn, err := client.Dial(target, client.Options{Token: "tok", TLS: cfg})
			if err != nil {
				t.Fatalf("with the CA: %v", err)
			}
			rows, err := conn.Query(context.Background(), "SELECT 41 + 1")
			conn.Close()
			if err != nil || rows.Data[0][0] != int64(42) {
				t.Fatalf("%v %v", rows, err)
			}
			// not trusted without it
			if c, err := client.Dial(target, client.Options{Token: "tok"}); err == nil {
				_, qerr := c.Query(context.Background(), "SELECT 1")
				c.Close()
				if qerr == nil {
					t.Fatal("a self-signed certificate was accepted without -tls-ca")
				}
			}
			// -tls-insecure skips verification
			cfg, err = clientTLS(target, "", "", "", "", true)
			if err != nil {
				t.Fatal(err)
			}
			conn, err = client.Dial(target, client.Options{Token: "tok", TLS: cfg})
			if err != nil {
				t.Fatalf("insecure: %v", err)
			}
			conn.Close()
		})
	}
}

func TestTLSFlagsAreValidated(t *testing.T) {
	dir := t.TempDir()
	// an option on a plaintext address is an error, not a silent no-op
	for _, target := range []string{"tcp://h:1", "http://h:1", "h:1"} {
		if _, err := clientTLS(target, dir+"/ca.pem", "", "", "", false); err == nil || !strings.Contains(err.Error(), "encrypted address") {
			t.Fatalf("%s: %v", target, err)
		}
	}
	if cfg, err := clientTLS("tcp://h:1", "", "", "", "", false); cfg != nil || err != nil {
		t.Fatalf("no options should mean no TLS settings: %v %v", cfg, err)
	}
	if _, err := clientTLS("https://h", dir+"/missing.pem", "", "", "", false); err == nil {
		t.Fatal("a missing CA file was accepted")
	}
	bad := dir + "/bad.pem"
	os.WriteFile(bad, []byte("not a certificate"), 0o600)
	if _, err := clientTLS("https://h", bad, "", "", "", false); err == nil || !strings.Contains(err.Error(), "no certificate") {
		t.Fatalf("%v", err)
	}
	if _, err := clientTLS("https://h", "", "cert.pem", "", "", false); err == nil || !strings.Contains(err.Error(), "go together") {
		t.Fatalf("%v", err)
	}
	if _, err := clientTLS("https://h", "", bad, bad, "", false); err == nil {
		t.Fatal("an invalid client certificate pair was accepted")
	}
	cfg, err := clientTLS("https://h", "", "", "", "db.internal", false)
	if err != nil || cfg.ServerName != "db.internal" {
		t.Fatalf("%v %v", cfg, err)
	}
}
