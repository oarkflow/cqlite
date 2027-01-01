package cqlite

import (
	"fmt"
	"os/exec"
	"strings"
	"testing"
)

// Each script runs statement by statement through cqlite and through the
// sqlite3 binary. Statements that return rows must print the same, and a
// statement must fail in one exactly when it fails in the other.
func TestSQLiteParityGaps(t *testing.T) {
	if _, err := exec.LookPath("sqlite3"); err != nil {
		t.Skip("sqlite3 binary not available")
	}
	scripts := map[string][]string{
		"order by storage class": {
			`CREATE TABLE t(id INTEGER PRIMARY KEY, s TEXT, i INTEGER, r REAL, n NUMERIC, a)`,
			`INSERT INTO t VALUES(1,'9','5.0','5','1e0','10'),(2,'10',' 12 ','1.5e1','0x10',9),(3,'x','abc','abc','1.5','9')`,
			`INSERT INTO t VALUES(4,1.0,3.5,7,3.0,NULL),(5,1e20,'', '', '', 2.5)`,
			`SELECT quote(s), quote(i), quote(r), quote(n), quote(a) FROM t ORDER BY id`,
			`SELECT id FROM t ORDER BY s`,
			`SELECT id FROM t ORDER BY i, id`,
			`SELECT id FROM t ORDER BY a DESC`,
			`SELECT min(s), max(s), min(a), max(a), min(i), max(i) FROM t`,
			`SELECT nullif('1',1), max('9','10'), min(2,'1')`,
			`SELECT id, row_number() OVER (ORDER BY a) FROM t ORDER BY id`,
		},
		"text uniqueness": {
			`CREATE TABLE t(k TEXT UNIQUE)`,
			`INSERT INTO t VALUES('1')`,
			`INSERT INTO t VALUES('1.0')`,
			`INSERT INTO t VALUES(1.0)`,
			`INSERT INTO t VALUES(1)`,
			`SELECT k FROM t ORDER BY k`,
		},
		"timediff": {
			`SELECT timediff('2027-02-01','2027-01-01'), timediff('2027-01-01','2027-02-01')`,
			`SELECT timediff('2027-03-15','2027-03-01'), timediff('2027-03-01','2027-01-31')`,
			`SELECT timediff('2028-02-29','2027-02-28'), timediff('2027-01-31 12:30:00','2027-03-01 00:00:01.250')`,
			`SELECT timediff('2027-01-01','2027-01-01'), timediff('2030-07-04','2027-12-25')`,
		},
		"change counters": {
			`CREATE TABLE t(a)`,
			`INSERT INTO t VALUES(1),(2),(3),(4)`,
			`CREATE TABLE u(a)`,
			`SELECT total_changes()`,
			`INSERT INTO u VALUES(1),(2),(3)`,
			`SELECT changes(), total_changes()`,
		},
		"integer overflow": {
			`SELECT typeof(9223372036854775807+1), typeof(-9223372036854775807-2), typeof(4294967296*4294967296)`,
			`SELECT typeof(9223372036854775807-1), 7/2, -7/2, 3*-4`,
		},
		"update or": {
			`CREATE TABLE t(id INTEGER PRIMARY KEY, u UNIQUE, v)`,
			`INSERT INTO t VALUES(1,'a',1),(2,'b',2),(3,'c',3)`,
			`UPDATE OR IGNORE t SET u='b' WHERE id=1`,
			`UPDATE OR IGNORE t SET id=2 WHERE id=1`,
			`SELECT * FROM t ORDER BY id`,
			`UPDATE OR REPLACE t SET u='b' WHERE id=1`,
			`SELECT * FROM t ORDER BY id`,
			`UPDATE OR REPLACE t SET id=3 WHERE id=1`,
			`SELECT * FROM t ORDER BY id`,
			`SELECT id FROM t WHERE u='c'`,
			`UPDATE OR IGNORE t SET v=v+1`,
			`UPDATE OR ABORT t SET v=0 WHERE id=3`,
			`SELECT * FROM t ORDER BY id`,
		},
		"savepoint": {
			`CREATE TABLE t(a)`,
			`SAVEPOINT one`,
			`INSERT INTO t VALUES(1)`,
			`SAVEPOINT two`,
			`INSERT INTO t VALUES(2)`,
			`ROLLBACK TO two`,
			`RELEASE two`,
			`RELEASE one`,
			`SELECT a FROM t`,
			`SAVEPOINT three`,
			`INSERT INTO t VALUES(3)`,
			`ROLLBACK`,
			`SELECT a FROM t`,
			`RELEASE three`,
		},
		"generated columns": {
			`CREATE TABLE t(a INT, b INT AS (a*2), c AS (a+1) VIRTUAL, d GENERATED ALWAYS AS (a-1) STORED, e TEXT AS (a||'x') STORED)`,
			`INSERT INTO t(a) VALUES(3)`,
			`UPDATE t SET a=5`,
			`SELECT * FROM t`,
		},
		"deferred foreign keys": {
			`PRAGMA foreign_keys=ON`,
			`CREATE TABLE p(id INTEGER PRIMARY KEY)`,
			`CREATE TABLE c(id INTEGER PRIMARY KEY, p INT REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED)`,
			`CREATE TABLE i(id INTEGER PRIMARY KEY, p INT REFERENCES p(id) DEFERRABLE INITIALLY IMMEDIATE)`,
			`CREATE TABLE n(id INTEGER PRIMARY KEY, p INT REFERENCES p(id) NOT DEFERRABLE)`,
			`CREATE TABLE k(p INT, FOREIGN KEY(p) REFERENCES p(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED)`,
			`INSERT INTO c VALUES(1,9)`,
			`BEGIN`,
			`INSERT INTO i VALUES(1,9)`,
			`INSERT INTO n VALUES(1,9)`,
			`INSERT INTO c VALUES(1,9)`,
			`INSERT INTO k VALUES(9)`,
			`COMMIT`,
			`INSERT INTO p VALUES(9)`,
			`COMMIT`,
			`BEGIN`,
			`DELETE FROM p WHERE id=9`,
			`COMMIT`,
			`ROLLBACK`,
			`BEGIN`,
			`DELETE FROM p WHERE id=9`,
			`INSERT INTO p VALUES(9)`,
			`COMMIT`,
			`SELECT * FROM c`,
			`SELECT * FROM p`,
		},
		"fts3 and fts4": {
			`CREATE VIRTUAL TABLE a USING fts3(title, body)`,
			`CREATE VIRTUAL TABLE b USING fts4(body)`,
			`INSERT INTO a VALUES('one','hello world')`,
			`INSERT INTO a(docid, title, body) VALUES(7,'two','goodbye world')`,
			`INSERT INTO b VALUES('hello there')`,
			`SELECT rowid, title FROM a WHERE a MATCH 'world' ORDER BY rowid`,
			`SELECT docid FROM a WHERE body MATCH 'goodbye'`,
			`SELECT body FROM b WHERE b MATCH 'hel*'`,
			`DELETE FROM a WHERE docid=7`,
			`SELECT count(*) FROM a`,
		},
	}
	for name, script := range scripts {
		t.Run(name, func(t *testing.T) {
			d, err := Open(t.TempDir(), Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			// One sqlite3 process per script prefix keeps transactions alive.
			var prefix strings.Builder
			previous := ""
			for _, q := range script {
				var got []string
				var qerr error
				if strings.HasPrefix(q, "SELECT") {
					rows, err := d.Query(t.Context(), q)
					if qerr = err; err == nil {
						for {
							r, ok := rows.Next()
							if !ok {
								break
							}
							got = append(got, strings.Join(normalizeRow(r), "|"))
						}
					}
				} else {
					_, qerr = d.Exec(t.Context(), q)
				}
				prefix.WriteString(q + ";\n")
				cmd := exec.Command("sqlite3", ":memory:")
				cmd.Stdin = strings.NewReader(prefix.String())
				var out, errOut strings.Builder
				cmd.Stdout, cmd.Stderr = &out, &errOut
				_ = cmd.Run()
				fresh := strings.TrimPrefix(out.String(), previous)
				previous = out.String()
				lastFailed := strings.Contains(errOut.String(), fmt.Sprintf("line %d:", strings.Count(prefix.String(), "\n")))
				if (qerr != nil) != lastFailed {
					t.Fatalf("%s\ncqlite err: %v\nsqlite3 stderr: %s", q, qerr, errOut.String())
				}
				if want := strings.TrimRight(fresh, "\n"); strings.HasPrefix(q, "SELECT") && strings.Join(got, "\n") != want {
					t.Errorf("%s\ncqlite: %q\nsqlite: %q", q, strings.Join(got, "\n"), want)
				}
			}
		})
	}
}

// The new statements must replay from the WAL to the same rows.
func TestSQLGapsSurviveReopen(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`PRAGMA foreign_keys=ON`,
		`CREATE TABLE p(id INTEGER PRIMARY KEY)`,
		`CREATE TABLE c(id INTEGER PRIMARY KEY, p INT REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED)`,
		`BEGIN`, `INSERT INTO c VALUES(1,9)`, `INSERT INTO p VALUES(9)`, `COMMIT`,
		`CREATE TABLE t(id INTEGER PRIMARY KEY, u UNIQUE, v)`,
		`INSERT INTO t VALUES(1,'a',1),(2,'b',2),(3,'c',3)`,
		`UPDATE OR REPLACE t SET u='b' WHERE id=1`,
		`UPDATE OR REPLACE t SET id=3 WHERE id=1`,
		`SAVEPOINT s`, `INSERT INTO t VALUES(4,'d',4)`, `RELEASE s`,
		`CREATE VIRTUAL TABLE f USING fts4(body)`,
		`INSERT INTO f(docid, body) VALUES(5,'five')`, `INSERT INTO f VALUES('six')`,
	} {
		if _, err := d.Exec(t.Context(), q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	state := func() string {
		return fmt.Sprint(
			queryAll(t, d, `SELECT * FROM t ORDER BY id`),
			queryAll(t, d, `SELECT * FROM t WHERE id = 3`),
			queryAll(t, d, `SELECT * FROM c`),
			queryAll(t, d, `SELECT docid, body FROM f ORDER BY docid`))
	}
	before := state()
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if d, err = Open(dir, Options{}); err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if after := state(); after != before {
		t.Fatalf("after reopen\n%s\nbefore\n%s", after, before)
	}
	t.Log(before)
}
