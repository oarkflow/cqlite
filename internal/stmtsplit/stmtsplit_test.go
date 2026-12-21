package stmtsplit

import (
	"reflect"
	"testing"
)

var sql = Options{}
var samb = Options{Sambandha: true}

func TestSQLBoundaries(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want []string
	}{
		{"two statements", "SELECT 1; SELECT 2;", []string{"SELECT 1", "SELECT 2"}},
		{"multi-line", "SELECT a,\n       b\n  FROM t\n WHERE a = 1;", []string{"SELECT a,\n       b\n  FROM t\n WHERE a = 1"}},
		{"semicolon in string", "SELECT 'a;b'; SELECT 2", []string{"SELECT 'a;b'", "SELECT 2"}},
		{"escaped quote", "SELECT 'it''s; fine'; SELECT 2;", []string{"SELECT 'it''s; fine'", "SELECT 2"}},
		{"semicolon in quoted identifier", `SELECT "a;b" FROM t; SELECT 2;`, []string{`SELECT "a;b" FROM t`, "SELECT 2"}},
		{"bracket identifier", "SELECT [a;b] FROM t; SELECT 2;", []string{"SELECT [a;b] FROM t", "SELECT 2"}},
		{"line comment", "SELECT 1 -- not the end;\n + 1;", []string{"SELECT 1 -- not the end;\n + 1"}},
		{"block comment", "SELECT 1 /* ; \n ; */ + 1;", []string{"SELECT 1 /* ; \n ; */ + 1"}},
		{"parentheses", "INSERT INTO t VALUES (1;2);", []string{"INSERT INTO t VALUES (1;2)"}},
		{"trigger body", "CREATE TRIGGER t1 AFTER INSERT ON a BEGIN\n UPDATE b SET n = n + 1;\n DELETE FROM c;\nEND;\nSELECT 1;",
			[]string{"CREATE TRIGGER t1 AFTER INSERT ON a BEGIN\n UPDATE b SET n = n + 1;\n DELETE FROM c;\nEND", "SELECT 1"}},
		{"case expression", "SELECT CASE WHEN a THEN 1 ELSE 2 END FROM t; SELECT 2;", []string{"SELECT CASE WHEN a THEN 1 ELSE 2 END FROM t", "SELECT 2"}},
		{"transaction BEGIN is a statement", "BEGIN; INSERT INTO t VALUES (1); END;", []string{"BEGIN", "INSERT INTO t VALUES (1)", "END"}},
		{"comment only chunks vanish", "-- hello\n;\n/* x */ ; SELECT 1;", []string{"SELECT 1"}},
		{"unterminated tail is kept by All", "SELECT 1; SELECT 2", []string{"SELECT 1", "SELECT 2"}},
		{"unterminated string is not split", "SELECT 'abc;\ndef';", []string{"SELECT 'abc;\ndef'"}},
		{"leading comment stays with its statement", "-- who\nSELECT 1;", []string{"-- who\nSELECT 1"}},
		{"blank", "  \n -- nothing\n", nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := All(c.in, sql); !reflect.DeepEqual(got, c.want) {
				t.Fatalf("All(%q)\n got %q\nwant %q", c.in, got, c.want)
			}
		})
	}
}

func TestNextWaitsForMoreInput(t *testing.T) {
	for _, partial := range []string{
		"SELECT 1", "SELECT 1,\n", "SELECT 'open", "SELECT (1;", "SELECT 1 /* open",
		"CREATE TRIGGER t AFTER INSERT ON a BEGIN UPDATE b SET n = 1;", "SELECT CASE WHEN 1 THEN 2;",
	} {
		if s, _, ok := Next(partial, sql); ok {
			t.Errorf("Next(%q) = %q, want it to wait", partial, s)
		}
	}
	s, rest, ok := Next("SELECT 1;\nSELECT 2", sql)
	if !ok || s != "SELECT 1" || rest != "\nSELECT 2" {
		t.Fatalf("got %q %q %v", s, rest, ok)
	}
}

func TestSambandhaMultiLineAndOptionalSemicolons(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want []string
	}{
		{"declaration ends at its brace", "thing Person {\n  name: text,\n  email: text NATURAL KEY\n}\nthing Drug { name: text NATURAL KEY }",
			[]string{"thing Person {\n  name: text,\n  email: text NATURAL KEY\n}", "thing Drug { name: text NATURAL KEY }"}},
		{"relation with unique clause", "relation Rx {\n doctor: Person REFERENCED,\n unique (doctor, on)\n}",
			[]string{"relation Rx {\n doctor: Person REFERENCED,\n unique (doctor, on)\n}"}},
		{"multi-line select, no semicolon", "SELECT doctor.name,\n       SUM(dose_mg)\n  FROM Prescription\n GROUP BY doctor.name\n HAVING COUNT(*) > :n\nSELECT 1",
			[]string{"SELECT doctor.name,\n       SUM(dose_mg)\n  FROM Prescription\n GROUP BY doctor.name\n HAVING COUNT(*) > :n", "SELECT 1"}},
		{"nested insert across lines", "INSERT INTO Customer {\n  email: :email,\n  addresses: [{ street: :s }]\n} KEY :k\nUPDATE Customer SET name = :n WHERE email = :email",
			[]string{"INSERT INTO Customer {\n  email: :email,\n  addresses: [{ street: :s }]\n} KEY :k", "UPDATE Customer SET name = :n WHERE email = :email"}},
		{"semicolons still work", "INSERT INTO A { x: 1 }; INSERT INTO A { x: 2 };", []string{"INSERT INTO A { x: 1 }", "INSERT INTO A { x: 2 }"}},
		{"insert ... select stays together", "INSERT INTO Archive\nSELECT name FROM Old", []string{"INSERT INTO Archive\nSELECT name FROM Old"}},
		{"explain stays with its statement", "EXPLAIN\nDELETE FROM Customer WHERE email = :e", []string{"EXPLAIN\nDELETE FROM Customer WHERE email = :e"}},
		{"transaction words", "BEGIN\nINSERT INTO A { x: 1 }\nCOMMIT", []string{"BEGIN", "INSERT INTO A { x: 1 }", "COMMIT"}},
		{"semicolon inside braces is data", "INSERT INTO A { note: 'a;b', other: [1;2] }", []string{"INSERT INTO A { note: 'a;b', other: [1;2] }"}},
		{"with stays whole, the next statement starts at its keyword", "WITH r AS (SELECT 1 AS a)\nSELECT a FROM r\nSELECT 2",
			[]string{"WITH r AS (SELECT 1 AS a)\nSELECT a FROM r", "SELECT 2"}},
		{"union lines continue", "SELECT a FROM x\nUNION ALL\nSELECT a FROM y\nORDER BY a", []string{"SELECT a FROM x\nUNION ALL\nSELECT a FROM y\nORDER BY a"}},
		{"purge", "PURGE FROM Customer\n WHERE email = :a OR email = :b", []string{"PURGE FROM Customer\n WHERE email = :a OR email = :b"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := All(c.in, samb); !reflect.DeepEqual(got, c.want) {
				t.Fatalf("All(%q)\n got %q\nwant %q", c.in, got, c.want)
			}
		})
	}
	// interactive: a lone BEGIN is complete at its newline, a half-typed query is not
	if s, _, ok := Next("BEGIN\n", samb); !ok || s != "BEGIN" {
		t.Fatalf("lone BEGIN: %q %v", s, ok)
	}
	if _, _, ok := Next("SELECT a\n", samb); ok {
		t.Fatal("a half-typed query must wait")
	}
	if _, _, ok := Next("thing X {\n  a: text,\n", samb); ok {
		t.Fatal("an open declaration must wait")
	}
}

func TestFirstWordHasWordAndBlank(t *testing.T) {
	if got := FirstWord("  -- c\n /* d */ select 1"); got != "SELECT" {
		t.Fatal(got)
	}
	if FirstWord("-- only") != "" || FirstWord("") != "" {
		t.Fatal("blank statements have no first word")
	}
	if !HasWord("INSERT INTO t VALUES (1) returning id", "RETURNING", sql) {
		t.Fatal("RETURNING not found")
	}
	if HasWord("SELECT 'returning' -- returning\n FROM t", "RETURNING", sql) {
		t.Fatal("matched inside a string or comment")
	}
	if !Blank(" -- a\n /* b */ ") || Blank("x") {
		t.Fatal("Blank")
	}
}

func TestNamedParams(t *testing.T) {
	got := NamedParams("SELECT :a, ':not', ':a' -- :nope\n, :b, :a /* :c */, x::text, :1", sql)
	if !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Fatalf("sql: %v", got)
	}
	got = NamedParams("INSERT INTO T { code::code, name: :name, n: :n }", samb)
	if !reflect.DeepEqual(got, []string{"code", "name", "n"}) {
		t.Fatalf("sambandha shorthand: %v", got)
	}
	if got := NamedParams("SELECT 1", sql); len(got) != 0 {
		t.Fatal(got)
	}
}

func TestHasNamedPlaceholder(t *testing.T) {
	for stmt, want := range map[string]bool{
		"SELECT :a":                       true,
		"SELECT @a, 1":                    true,
		"SELECT $name":                    true,
		"SELECT ?":                        false,
		"SELECT $1, $2":                   false,
		"SELECT x::text":                  false,
		"SELECT ':a', \"@b\" -- :c\n":     false,
		"SELECT [a:b] /* :c */ FROM t":    false,
		"INSERT INTO t VALUES ?":          false,
		"INSERT INTO t VALUES :row":       true,
		"SELECT 1 WHERE a = ? AND b = :b": true,
	} {
		if got := HasNamedPlaceholder(stmt); got != want {
			t.Errorf("HasNamedPlaceholder(%q) = %v, want %v", stmt, got, want)
		}
	}
}
