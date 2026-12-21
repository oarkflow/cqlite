package main

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"

	db "github.com/oarkflow/cqlite"
)

func TestCLIDotCommandsAndMultilineStatements(t *testing.T) {
	database, err := db.Open(t.TempDir(), db.Options{SyncPolicy: db.SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	input := strings.NewReader(strings.Join([]string{
		"CREATE TABLE users (",
		"id INTEGER PRIMARY KEY,",
		"name TEXT",
		");",
		"INSERT INTO users VALUES (1, 'Ada');",
		".tables",
		".schema users",
		".headers off",
		".mode list",
		"SELECT id, name FROM users;",
		".quit",
	}, "\n"))
	var stdout, stderr bytes.Buffer
	if err := runCLI(context.Background(), database, input, &stdout, &stderr, false); err != nil {
		t.Fatal(err)
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q", stderr.String())
	}
	got := stdout.String()
	for _, want := range []string{
		"users\n",
		"CREATE TABLE users",
		"ok rows=1 last_insert_id=1\n",
		"1|Ada\n",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("CLI output missing %q\nfull output:\n%s", want, got)
		}
	}
	if strings.Contains(got, "id|name") {
		t.Fatalf(".headers off did not suppress headers:\n%s", got)
	}
}

func TestCLIHeadersAndCSVMode(t *testing.T) {
	database, err := db.Open(t.TempDir(), db.Options{SyncPolicy: db.SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if _, err := database.Exec(context.Background(), `CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(context.Background(), `INSERT INTO users VALUES (?, ?)`, int64(1), "Ada, Lovelace"); err != nil {
		t.Fatal(err)
	}

	input := strings.NewReader(".headers on\n.mode csv\nSELECT id, name FROM users;\n")
	var stdout, stderr bytes.Buffer
	if err := runCLI(context.Background(), database, input, &stdout, &stderr, false); err != nil {
		t.Fatal(err)
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q", stderr.String())
	}
	got := stdout.String()
	if !strings.Contains(got, "id,name\n") || !strings.Contains(got, "1,\"Ada, Lovelace\"\n") {
		t.Fatalf("unexpected csv output:\n%s", got)
	}
}

// ---------- multi-line input, scripts, Sambandha, parameters ----------

func newTestSession(t *testing.T) (*session, *bytes.Buffer, *bytes.Buffer) {
	t.Helper()
	database, err := db.Open(t.TempDir(), db.Options{SyncPolicy: db.SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.Close() })
	var out, errOut bytes.Buffer
	s := newSession(context.Background(), database, &out, &errOut)
	t.Cleanup(s.close)
	return s, &out, &errOut
}

func runScript(t *testing.T, s *session, script string) error {
	t.Helper()
	return s.run(strings.NewReader(script), false)
}

func TestMultiLineStatementsKeepTheirSemicolonsInStringsCommentsAndTriggers(t *testing.T) {
	s, out, errOut := newTestSession(t)
	script := `
-- a comment with a ; in it
CREATE TABLE log (msg TEXT);
CREATE TABLE a (
  id INTEGER PRIMARY KEY, /* a block comment; with a semicolon */
  note TEXT
);
CREATE TRIGGER a_ins AFTER INSERT ON a
BEGIN
  INSERT INTO log VALUES ('inserted;' || NEW.id);
  INSERT INTO log VALUES ('twice');
END;
INSERT INTO a (id, note) VALUES (1, 'semi;colon'), (2, 'it''s; fine');
SELECT msg FROM log
 ORDER BY msg;
SELECT note FROM a WHERE id = 1; SELECT note FROM a WHERE id = 2;
`
	if err := runScript(t, s, script); err != nil {
		t.Fatalf("%v\nstderr: %s", err, errOut.String())
	}
	got := out.String()
	for _, want := range []string{"inserted;1\n", "inserted;2\n", "twice\n", "semi;colon\n", "it's; fine\n"} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %q in:\n%s", want, got)
		}
	}
	if errOut.Len() != 0 {
		t.Fatalf("stderr: %s", errOut.String())
	}
}

func TestLastStatementNeedsNoSemicolon(t *testing.T) {
	s, out, _ := newTestSession(t)
	if err := runScript(t, s, "CREATE TABLE t (n INTEGER);\nINSERT INTO t VALUES (7);\nSELECT n FROM t"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "7\n") {
		t.Fatalf("the final SELECT did not run:\n%s", out.String())
	}
}

func TestRowReturningStatementsPrintRows(t *testing.T) {
	s, out, errOut := newTestSession(t)
	script := `
CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT);
INSERT INTO t (name) VALUES ('Ada') RETURNING id, name;
WITH n(x) AS (VALUES (1), (2), (3)) SELECT SUM(x) AS total FROM n;
VALUES (41 + 1);
UPDATE t SET name = 'Grace' WHERE id = 1 RETURNING name;
`
	if err := runScript(t, s, script); err != nil {
		t.Fatalf("%v\n%s", err, errOut.String())
	}
	got := out.String()
	for _, want := range []string{"1\tAda\n", "6\n", "42\n", "Grace\n"} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %q in:\n%s", want, got)
		}
	}
}

func TestErrorsGiveANonZeroResultInScriptsAndStopWithBail(t *testing.T) {
	s, out, errOut := newTestSession(t)
	err := runScript(t, s, "SELECT 1;\nSELECT * FROM nope;\nSELECT 2;")
	if err == nil || !strings.Contains(err.Error(), "1 statement(s) failed") {
		t.Fatalf("err = %v", err)
	}
	if !strings.Contains(out.String(), "2\n") || !strings.Contains(errOut.String(), "nope") {
		t.Fatalf("a failure must not stop the rest:\nout=%s\nerr=%s", out.String(), errOut.String())
	}
	s2, out2, _ := newTestSession(t)
	s2.bail = true
	if err := runScript(t, s2, "SELECT 1;\nSELECT * FROM nope;\nSELECT 22222;"); err == nil {
		t.Fatal("-bail should stop with an error")
	}
	if strings.Contains(out2.String(), "22222") {
		t.Fatalf("-bail ran a statement after the failure:\n%s", out2.String())
	}
}

func TestNamedParametersBindInSQL(t *testing.T) {
	s, out, errOut := newTestSession(t)
	script := `
CREATE TABLE people (name TEXT, age INTEGER, tag TEXT);
.param set :n Ada
.param set age 36
.param set tag 'with spaces; and a semicolon'
INSERT INTO people VALUES (:n, :age, :tag);
SELECT name, age, tag FROM people WHERE name = :n AND age >= :age AND tag <> ':not_a_param';
.param list
`
	if err := runScript(t, s, script); err != nil {
		t.Fatalf("%v\n%s", err, errOut.String())
	}
	got := out.String()
	if !strings.Contains(got, "Ada\t36\twith spaces; and a semicolon\n") {
		t.Fatalf("parameters were not bound:\n%s", got)
	}
	if !strings.Contains(got, ":age = 36 (int)") || !strings.Contains(got, ":n = Ada (string)") {
		t.Fatalf(".param list:\n%s", got)
	}
}

const sambandhaModel = `
thing Customer {
  email: text NATURAL KEY,
  name: text
}
relation Purchase {
  customer: Customer REFERENCED RESTRICT,
  amount: decimal > 0
}
`

func TestSambandhaMultiLineStatementsAndParameters(t *testing.T) {
	s, out, errOut := newTestSession(t)
	script := sambandhaModel + `
INSERT INTO Customer { email: :email, name: :name }
INSERT INTO Purchase { customer: :email, amount: :a1 }
INSERT INTO Purchase { customer: :email, amount: :a2 }

WITH spend AS (
  SELECT customer.email AS email, SUM(amount) AS total
    FROM Purchase
   GROUP BY customer.email
)
SELECT email, total
  FROM spend
 WHERE total > :min
`
	s.lang = "sambandha"
	if err := s.ensureSambandha(); err != nil {
		t.Fatal(err)
	}
	s.params.set("email", "ada@x.com")
	s.params.set("name", "Ada")
	s.params.set("a1", "10.50")
	s.params.set("a2", "4.50")
	s.params.set("min", "10")
	if err := runScript(t, s, script); err != nil {
		t.Fatalf("%v\nstderr: %s", err, errOut.String())
	}
	got := out.String()
	if !strings.Contains(got, "email\ttotal\n") || !strings.Contains(got, "ada@x.com\t15\n") {
		t.Fatalf("CTE result missing or in the wrong column order:\n%s", got)
	}
}

func TestSambandhaDotCommandsAndModes(t *testing.T) {
	s, out, errOut := newTestSession(t)
	script := `
.lang sambandha
` + sambandhaModel + `
INSERT INTO Customer { email: :email, name: :name }
.mode json
SELECT name, email FROM Customer
.mode table
SELECT name, email FROM Customer
.tables
.schema Customer
.sambandha verify
.sambandha stats
`
	s.params.set("email", "ada@x.com")
	s.params.set("name", "Ada")
	if err := runScript(t, s, script); err != nil {
		t.Fatalf("%v\nstderr: %s\nstdout: %s", err, errOut.String(), out.String())
	}
	got := out.String()
	for _, want := range []string{
		`[{"email":"ada@x.com","name":"Ada"}]`,
		"name | email\n",
		"Ada  | ada@x.com\n",
		"Customer\nPurchase\n",
		"thing Customer {\n  email: text NATURAL KEY\n  name: text\n}",
		"ok\n",
		"live_nodes=",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %q in:\n%s", want, got)
		}
	}
}

func TestSambandhaWithoutSemicolonsAndOlderStyleScripts(t *testing.T) {
	s, out, errOut := newTestSession(t)
	s.lang = "sambandha"
	if err := s.ensureSambandha(); err != nil {
		t.Fatal(err)
	}
	script := `thing Item { sku: text NATURAL KEY, qty: int }
INSERT INTO Item { sku: 'A', qty: 1 }
INSERT INTO Item { sku: 'B', qty: 2 }
BEGIN
UPDATE Item SET qty = qty + 10 WHERE sku = 'A'
COMMIT
SELECT sku, qty
  FROM Item
 ORDER BY sku
`
	if err := runScript(t, s, script); err != nil {
		t.Fatalf("%v\n%s", err, errOut.String())
	}
	if !strings.Contains(out.String(), "A\t11\n") || !strings.Contains(out.String(), "B\t2\n") {
		t.Fatalf("output:\n%s", out.String())
	}
}

func TestSambandhaAdoptsSQLTablesAndRoutesPlainSQLThroughContracts(t *testing.T) {
	s, out, errOut := newTestSession(t)
	script := `
CREATE TABLE persons (id INTEGER PRIMARY KEY, email TEXT);
CREATE TABLE orders (id INTEGER PRIMARY KEY, person_id INTEGER, total INTEGER);
INSERT INTO persons VALUES (1, 'ada@x.com');
.lang sambandha
ADOPT TABLE persons AS thing Person { email: NATURAL KEY }
ADOPT TABLE orders AS relation Order { person_id -> person: Person REFERENCED RESTRICT }
INSERT INTO orders (id, person_id, total) VALUES (:id, :pid, :total);
.lang sql
SELECT id, person_id, total FROM orders;
`
	s.params.set("id", "7")
	s.params.set("pid", "1")
	s.params.set("total", "30")
	if err := runScript(t, s, script); err != nil {
		t.Fatalf("%v\n%s", err, errOut.String())
	}
	if !strings.Contains(out.String(), "7\t1\t30\n") {
		t.Fatalf("the adopted write did not reach the table:\n%s", out.String())
	}
	// a write that breaks the contract is refused before anything changes
	s.params.set("pid", "99")
	s.params.set("id", "8")
	err := runScript(t, s, `.lang sambandha
INSERT INTO orders (id, person_id, total) VALUES (:id, :pid, :total);`)
	if err == nil {
		t.Fatal("an order for a missing person was accepted")
	}
}

func TestReadRunsScriptFilesAndStopsRunawayNesting(t *testing.T) {
	s, out, errOut := newTestSession(t)
	dir := t.TempDir()
	inner := dir + "/inner.sql"
	loop := dir + "/loop.sql"
	if err := os.WriteFile(inner, []byte("CREATE TABLE r (n INTEGER);\nINSERT INTO r\nVALUES (5);\nSELECT n\n  FROM r;\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(loop, []byte(".read "+loop+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := runScript(t, s, ".read "+inner+"\n"); err != nil {
		t.Fatalf("%v\n%s", err, errOut.String())
	}
	if !strings.Contains(out.String(), "5\n") {
		t.Fatalf("output:\n%s", out.String())
	}
	if err := runScript(t, s, ".read "+loop+"\n"); err == nil {
		t.Fatal("a script that reads itself must stop")
	}
}

func TestOutputModes(t *testing.T) {
	s, out, _ := newTestSession(t)
	script := `CREATE TABLE t (a INTEGER, b TEXT);
INSERT INTO t VALUES (1, 'x'), (22, 'long value');
.mode table
SELECT a, b FROM t;
.mode json
SELECT a, b FROM t;
.mode column
.headers off
SELECT a, b FROM t;
`
	if err := runScript(t, s, script); err != nil {
		t.Fatal(err)
	}
	got := out.String()
	for _, want := range []string{
		"a  | b\n---+-----------\n1  | x\n22 | long value\n",
		`[{"a":1,"b":"x"},{"a":22,"b":"long value"}]`,
		"1             x", // 12-wide first column, then two spaces
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %q in:\n%s", want, got)
		}
	}
}
