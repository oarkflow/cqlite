package cqlite

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

func uniqDB(t *testing.T, ddl ...string) (*DB, context.Context) {
	t.Helper()
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	for _, q := range ddl {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	return d, ctx
}

func isUnique(err error) bool {
	return err != nil && strings.Contains(err.Error(), "unique constraint failed")
}

func count(t *testing.T, d *DB, ctx context.Context, q string) int64 {
	t.Helper()
	rows, err := d.Query(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	r, _ := rows.Next()
	return r[0].(int64)
}

// Every shape of constraint must reject a duplicate, whether the first row is
// committed, staged in the same transaction, or inserted by a trigger.
func TestUniqueConstraintsRejectDuplicates(t *testing.T) {
	shapes := map[string][]string{
		"unique column":           {`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT UNIQUE, n INTEGER)`},
		"text primary key":        {`CREATE TABLE u (code TEXT PRIMARY KEY, id INTEGER, n INTEGER)`},
		"unique index":            {`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT, n INTEGER)`, `CREATE UNIQUE INDEX u_code ON u(code)`},
		"table-level two columns": {`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT, n INTEGER, UNIQUE(code, n))`},
		"nocase column":           {`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT UNIQUE COLLATE NOCASE, n INTEGER)`},
	}
	for name, ddl := range shapes {
		t.Run(name, func(t *testing.T) {
			ins := func(x execer, ctx context.Context, id int, code string, n int) error {
				var err error
				if strings.HasPrefix(ddl[0], "CREATE TABLE u (code") {
					_, err = x.Exec(ctx, `INSERT INTO u VALUES (?, ?, ?)`, code, id, n)
				} else {
					_, err = x.Exec(ctx, `INSERT INTO u VALUES (?, ?, ?)`, id, code, n)
				}
				return err
			}
			d, ctx := uniqDB(t, ddl...)
			twoCol := name == "table-level two columns"
			dupN := 1
			if twoCol {
				dupN = 1 // same (code, n) is the duplicate; a different n is not
			}

			if err := ins(d, ctx, 1, "a", 1); err != nil {
				t.Fatal(err)
			}
			if err := ins(d, ctx, 2, "a", dupN); !isUnique(err) {
				t.Fatalf("committed duplicate: %v", err)
			}
			if twoCol {
				if err := ins(d, ctx, 3, "a", 2); err != nil {
					t.Fatalf("same code, different n must be allowed: %v", err)
				}
			}

			// Staged rows in an open transaction are seen too, in bulk.
			tx, _ := d.Begin(ctx, TxOptions{})
			for i := 10; i < 60; i++ {
				if err := ins(tx, ctx, i, fmt.Sprint("t", i), i); err != nil {
					t.Fatal(err)
				}
			}
			if err := ins(tx, ctx, 100, "t30", 30); !isUnique(err) {
				t.Fatalf("staged duplicate: %v", err)
			}
			if err := ins(tx, ctx, 101, "a", dupN); !isUnique(err) {
				t.Fatalf("duplicate of a committed row inside a transaction: %v", err)
			}
			tx.Rollback()

			// A rolled-back row no longer blocks its value.
			if err := ins(d, ctx, 200, "t30", 30); err != nil {
				t.Fatalf("value of a rolled-back row: %v", err)
			}
			if name == "nocase column" {
				if err := ins(d, ctx, 201, "T30", 30); !isUnique(err) {
					t.Fatalf("NOCASE duplicate: %v", err)
				}
			}
		})
	}
}

func TestUniqueColumnLifecycle(t *testing.T) {
	d, ctx := uniqDB(t, `CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT UNIQUE, n INTEGER)`)
	mustExecU := func(q string, args ...any) error { _, err := d.Exec(ctx, q, args...); return err }

	for i := 0; i < 5; i++ {
		if err := mustExecU(`INSERT INTO u VALUES (?, ?, 0)`, i, fmt.Sprint("c", i)); err != nil {
			t.Fatal(err)
		}
	}
	// NULLs are never duplicates.
	for i := 100; i < 103; i++ {
		if err := mustExecU(`INSERT INTO u VALUES (?, NULL, 0)`, i); err != nil {
			t.Fatalf("NULL unique values must repeat: %v", err)
		}
	}
	// Deleting frees the value.
	if err := mustExecU(`DELETE FROM u WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if err := mustExecU(`INSERT INTO u VALUES (50, 'c1', 0)`); err != nil {
		t.Fatalf("value of a deleted row: %v", err)
	}
	// Updating to a taken value fails; updating away frees the old one.
	if err := mustExecU(`UPDATE u SET code = 'c2' WHERE id = 3`); !isUnique(err) {
		t.Fatalf("update to a taken value: %v", err)
	}
	if err := mustExecU(`UPDATE u SET code = 'moved' WHERE id = 3`); err != nil {
		t.Fatal(err)
	}
	if err := mustExecU(`INSERT INTO u VALUES (51, 'c3', 0)`); err != nil {
		t.Fatalf("value an update moved away from: %v", err)
	}
	if err := mustExecU(`INSERT INTO u VALUES (52, 'moved', 0)`); !isUnique(err) {
		t.Fatalf("value an update moved to: %v", err)
	}
	// Updating a row without touching the column is fine (self is not a duplicate).
	if err := mustExecU(`UPDATE u SET n = 9 WHERE id = 2`); err != nil {
		t.Fatal(err)
	}
	// One statement with a duplicate inside it.
	if err := mustExecU(`INSERT INTO u VALUES (60, 'dup', 0), (61, 'dup', 0)`); !isUnique(err) {
		t.Fatalf("duplicate inside one statement: %v", err)
	}
	if n := count(t, d, ctx, `SELECT count(*) FROM u WHERE code = 'dup'`); n != 0 {
		t.Fatalf("a failed statement left %d rows", n)
	}
	// Reopening the data from a checkpointed/rebuilt runtime keeps enforcing it.
	d.Checkpoint(ctx)
	if err := mustExecU(`INSERT INTO u VALUES (70, 'c0', 0)`); !isUnique(err) {
		t.Fatalf("after checkpoint: %v", err)
	}
}

func TestUniqueSavepointRollbackAndTriggerInserts(t *testing.T) {
	d, ctx := uniqDB(t,
		`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT UNIQUE)`,
		`CREATE TABLE src (id INTEGER PRIMARY KEY, code TEXT)`,
		`CREATE TRIGGER copy AFTER INSERT ON src BEGIN INSERT INTO u(code) VALUES (NEW.code); END`)
	tx, _ := d.Begin(ctx, TxOptions{})
	tx.Exec(ctx, `INSERT INTO u VALUES (1, 'a')`)
	tx.Exec(ctx, `SAVEPOINT s`)
	tx.Exec(ctx, `INSERT INTO u VALUES (2, 'b')`)
	tx.Exec(ctx, `ROLLBACK TO s`)
	if _, err := tx.Exec(ctx, `INSERT INTO u VALUES (3, 'b')`); err != nil {
		t.Fatalf("value rolled back to a savepoint: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO u VALUES (4, 'a')`); !isUnique(err) {
		t.Fatalf("duplicate of a row before the savepoint: %v", err)
	}
	tx.Commit()

	// Rows inserted by a trigger body go through the general insert path.
	if _, err := d.Exec(ctx, `INSERT INTO src VALUES (1, 'x')`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `INSERT INTO src VALUES (2, 'x')`); !isUnique(err) {
		t.Fatalf("trigger insert duplicate: %v", err)
	}
	if n := count(t, d, ctx, `SELECT count(*) FROM src`); n != 1 {
		t.Fatalf("a failing trigger left %d src rows", n)
	}
}

// A uniqueness check must not cost a scan of the table: before, 32,000 inserts
// into a table with a UNIQUE column took over a minute.
func TestUniqueInsertsAreLinear(t *testing.T) {
	for _, ddl := range []string{
		`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT UNIQUE, n INTEGER)`,
		`CREATE TABLE u (code TEXT PRIMARY KEY, id INTEGER, n INTEGER)`,
		`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT, n INTEGER)`,
	} {
		d, ctx := uniqDB(t, ddl)
		if strings.Contains(ddl, "id INTEGER PRIMARY KEY, code TEXT, n") {
			d.Exec(ctx, `CREATE UNIQUE INDEX u_code ON u(code)`)
		}
		start := time.Now()
		tx, _ := d.Begin(ctx, TxOptions{})
		const n = 20000
		for i := 0; i < n; i++ {
			var err error
			if strings.HasPrefix(ddl, "CREATE TABLE u (code") {
				_, err = tx.Exec(ctx, `INSERT INTO u VALUES (?, ?, ?)`, fmt.Sprint("c", i), i, i)
			} else {
				_, err = tx.Exec(ctx, `INSERT INTO u VALUES (?, ?, ?)`, i, fmt.Sprint("c", i), i)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if el := time.Since(start); el > 8*time.Second {
			t.Fatalf("%d inserts took %v for %q: the uniqueness check is scanning", n, el, ddl)
		}
		if got := count(t, d, ctx, `SELECT count(*) FROM u`); got != n {
			t.Fatalf("rows = %d", got)
		}
	}
}

// A row with rowid 0 used to be mistaken for "the row being written" (inserts
// passed 0 for "no row"), so nothing ever conflicted with it.
func TestUniqueConflictWithRowidZero(t *testing.T) {
	for name, ddl := range map[string][]string{
		"unique column": {`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT UNIQUE)`},
		"unique index":  {`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT)`, `CREATE UNIQUE INDEX u_code ON u(code)`},
		"nocase column": {`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT UNIQUE COLLATE NOCASE)`},
	} {
		t.Run(name, func(t *testing.T) {
			d, ctx := uniqDB(t, ddl...)
			if _, err := d.Exec(ctx, `INSERT INTO u VALUES (0, 'zero')`); err != nil {
				t.Fatal(err)
			}
			if _, err := d.Exec(ctx, `INSERT INTO u VALUES (1, 'zero')`); !isUnique(err) {
				t.Fatalf("duplicate of the row with rowid 0: %v", err)
			}
			if _, err := d.Exec(ctx, `INSERT INTO u(code) VALUES ('zero')`); !isUnique(err) {
				t.Fatalf("duplicate via an automatic rowid: %v", err)
			}
			if _, err := d.Exec(ctx, `UPDATE u SET code = 'x' WHERE id = 0`); err != nil {
				t.Fatalf("updating rowid 0 to a free value: %v", err)
			}
			tx, _ := d.Begin(ctx, TxOptions{})
			tx.Exec(ctx, `INSERT INTO u VALUES (5, 'five')`)
			if _, err := tx.Exec(ctx, `INSERT INTO u VALUES (6, 'x')`); !isUnique(err) {
				t.Fatalf("in a transaction: %v", err)
			}
			tx.Rollback()
			d.Checkpoint(ctx)
			if _, err := d.Exec(ctx, `INSERT INTO u VALUES (7, 'x')`); !isUnique(err) {
				t.Fatalf("after a checkpoint: %v", err)
			}
		})
	}
}

// The engine compares numeric-looking text as numbers and folds NOCASE / RTRIM;
// the fast uniqueness check must find exactly the duplicates a scan would.
func TestUniqueKeysMatchEngineEquality(t *testing.T) {
	type c struct {
		ddl      string
		first    any
		dups     []any // each must conflict with first
		distinct []any // each must be accepted
	}
	cases := map[string]c{
		"text, numeric looking": {`code TEXT UNIQUE`, "1", []any{"1.0", " 1", "01", int64(1), 1.0, "1e0"}, []any{"2", "a1", "1a"}},
		"integer column":        {`code INTEGER UNIQUE`, int64(5), []any{int64(5), "5", 5.0, "5.0"}, []any{int64(6), "x"}},
		"real column":           {`code REAL UNIQUE`, 2.5, []any{2.5, "2.5"}, []any{2.0, 3.5}},
		"nocase":                {`code TEXT UNIQUE COLLATE NOCASE`, "Hello", []any{"hello", "HELLO", "hElLo"}, []any{"hell", "hello!"}},
		"rtrim":                 {`code TEXT UNIQUE COLLATE RTRIM`, "abc", []any{"abc ", "abc   "}, []any{" abc", "abcd"}},
		"untyped (any) column":  {`code UNIQUE`, "7", []any{"7", int64(7), 7.0}, []any{"8", "seven"}},
		"blob":                  {`code BLOB UNIQUE`, []byte{1, 2}, []any{[]byte{1, 2}}, []any{[]byte{1, 3}}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			for _, mode := range []string{"autocommit", "transaction"} {
				d, ctx := uniqDB(t, `CREATE TABLE u (id INTEGER PRIMARY KEY, `+tc.ddl+`)`)
				if _, err := d.Exec(ctx, `INSERT INTO u(code) VALUES (?)`, tc.first); err != nil {
					t.Fatal(err)
				}
				var x execer = d
				var tx *Tx
				if mode == "transaction" {
					tx, _ = d.Begin(ctx, TxOptions{})
					x = tx
					// Stage a second row so lookups cross committed and pending rows.
					if _, err := x.Exec(ctx, `INSERT INTO u(code) VALUES (?)`, "staged-only"); err != nil {
						t.Fatal(err)
					}
				}
				for _, dup := range tc.dups {
					if _, err := x.Exec(ctx, `INSERT INTO u(code) VALUES (?)`, dup); !isUnique(err) {
						t.Errorf("%s/%s: %#v should conflict with %#v, got %v", name, mode, dup, tc.first, err)
					}
				}
				for _, ok := range tc.distinct {
					if _, err := x.Exec(ctx, `INSERT INTO u(code) VALUES (?)`, ok); err != nil {
						t.Errorf("%s/%s: %#v should not conflict with %#v: %v", name, mode, ok, tc.first, err)
					}
				}
				// A value staged in this transaction conflicts with itself too.
				if mode == "transaction" {
					if _, err := x.Exec(ctx, `INSERT INTO u(code) VALUES (?)`, "staged-only"); !isUnique(err) {
						t.Errorf("%s: staged duplicate: %v", name, err)
					}
					tx.Rollback()
				}
			}
		})
	}
}

// Differential test: for random sequences of inserts, updates and deletes the
// database must accept and reject exactly what a brute-force scan with the
// engine's own valuesEqual would.
func TestUniqueMatchesBruteForce(t *testing.T) {
	pool := []any{"a", "A", "a ", " a", "1", "1.0", "01", " 1", "1e0", int64(1), 1.0, int64(2), 2.5, "2.5", "b", "B", "", " ", "x y", []byte("k"), []byte("K")}
	for _, collation := range []string{"", " COLLATE NOCASE", " COLLATE RTRIM"} {
		for _, inTx := range []bool{false, true} {
			name := fmt.Sprintf("collate=%q tx=%v", collation, inTx)
			t.Run(name, func(t *testing.T) {
				d, ctx := uniqDB(t, `CREATE TABLE u (id INTEGER PRIMARY KEY, code UNIQUE`+collation+`)`)
				coll := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(collation), "COLLATE"))
				var x execer = d
				var tx *Tx
				if inTx {
					tx, _ = d.Begin(ctx, TxOptions{})
					x = tx
				}
				live := map[int]any{} // id -> value
				next := 1
				rng := uint64(12345)
				rnd := func(n int) int {
					rng = rng*6364136223846793005 + 1442695040888963407
					return int((rng >> 33) % uint64(n))
				}
				conflicts := func(v any, skip int) bool {
					for id, o := range live {
						if id != skip && valuesEqual(o, v, coll) {
							return true
						}
					}
					return false
				}
				for step := 0; step < 600; step++ {
					v := pool[rnd(len(pool))]
					switch rnd(5) {
					case 0, 1, 2: // insert
						want := conflicts(v, -1)
						_, err := x.Exec(ctx, `INSERT INTO u(id, code) VALUES (?, ?)`, next, v)
						if want != isUnique(err) || (!want && err != nil) {
							t.Fatalf("step %d insert %#v: model conflict=%v, db err=%v", step, v, want, err)
						}
						if !want {
							live[next] = v
						}
						next++
					case 3: // update a random live row to v
						for id := range live {
							want := conflicts(v, id)
							_, err := x.Exec(ctx, `UPDATE u SET code = ? WHERE id = ?`, v, id)
							if want != isUnique(err) || (!want && err != nil) {
								t.Fatalf("step %d update id %d to %#v: model conflict=%v, db err=%v", step, id, v, want, err)
							}
							if !want {
								live[id] = v
							}
							break
						}
					case 4: // delete one
						for id := range live {
							if _, err := x.Exec(ctx, `DELETE FROM u WHERE id = ?`, id); err != nil {
								t.Fatal(err)
							}
							delete(live, id)
							break
						}
					}
				}
				if tx != nil {
					tx.Rollback()
				}
			})
		}
	}
}

func TestReplaceAndUpsertUseTheUniqueKeys(t *testing.T) {
	d, ctx := uniqDB(t, `CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT UNIQUE, email TEXT UNIQUE COLLATE NOCASE, hits INTEGER DEFAULT 0)`)
	run := func(q string, args ...any) {
		t.Helper()
		if _, err := d.Exec(ctx, q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	run(`INSERT INTO u VALUES (1, 'a', 'A@X.COM', 0), (2, 'b', 'b@x.com', 0), (3, 'c', 'c@x.com', 0)`)

	// REPLACE removes every row it conflicts with, on any unique column, and
	// honours collation: 'a@x.com' collides with 'A@X.COM'.
	run(`INSERT OR REPLACE INTO u VALUES (10, 'b', 'a@x.com', 1)`)
	if got := rowsOf(d, ctx, `SELECT id, code, email FROM u ORDER BY id`); got != "[[3 c c@x.com] [10 b a@x.com]]" {
		t.Fatalf("after REPLACE: %s", got)
	}
	// Replacing by primary key.
	run(`INSERT OR REPLACE INTO u VALUES (3, 'cc', 'c2@x.com', 5)`)
	if got := rowsOf(d, ctx, `SELECT id, code, hits FROM u WHERE id = 3`); got != "[[3 cc 5]]" {
		t.Fatalf("replace by pk: %s", got)
	}
	// The replaced values are free again, and the new ones are taken.
	run(`INSERT INTO u VALUES (20, 'c', 'c@x.com', 0)`)
	if _, err := d.Exec(ctx, `INSERT INTO u VALUES (21, 'cc', 'z@x.com', 0)`); !isUnique(err) {
		t.Fatalf("replacement values should be taken: %v", err)
	}

	// Upserts: counter, no-op, and a change to a unique column.
	run(`INSERT INTO u(code, email, hits) VALUES ('b', 'new@x.com', 1) ON CONFLICT(code) DO UPDATE SET hits = hits + 1`)
	run(`INSERT INTO u(code, email, hits) VALUES ('b', 'new@x.com', 1) ON CONFLICT(code) DO UPDATE SET hits = hits + 1`)
	if got := rowsOf(d, ctx, `SELECT hits FROM u WHERE code = 'b'`); got != "[[3]]" {
		t.Fatalf("upsert counter: %s", got)
	}
	run(`INSERT INTO u(code, email, hits) VALUES ('cc', 'x@x.com', 0) ON CONFLICT DO NOTHING`)
	run(`INSERT INTO u(code, email) VALUES ('cc', 'x@x.com') ON CONFLICT(code) DO UPDATE SET code = 'moved'`)
	if _, err := d.Exec(ctx, `INSERT INTO u(code, email) VALUES ('moved', 'm@x.com')`); !isUnique(err) {
		t.Fatalf("the value an upsert moved a row to must be taken: %v", err)
	}
	run(`INSERT INTO u(code, email) VALUES ('cc', 'free@x.com')`) // and the old one is free
}

func TestReplaceMatchesBruteForce(t *testing.T) {
	pool := []any{"a", "A", "1", "1.0", int64(1), "b", "B ", "b", "x"}
	for _, collation := range []string{"", " COLLATE NOCASE", " COLLATE RTRIM"} {
		d, ctx := uniqDB(t, `CREATE TABLE u (id INTEGER PRIMARY KEY, code UNIQUE`+collation+`, tag UNIQUE)`)
		coll := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(collation), "COLLATE"))
		type row struct{ code, tag any }
		model := map[int]row{}
		rng := uint64(99)
		rnd := func(n int) int {
			rng = rng*6364136223846793005 + 1442695040888963407
			return int((rng >> 33) % uint64(n))
		}
		for step := 0; step < 400; step++ {
			id := rnd(12)
			r := row{pool[rnd(len(pool))], pool[rnd(len(pool))]}
			// What INSERT OR REPLACE should do: remove every row sharing the id,
			// the code or the tag, then add the new row.
			for k, o := range model {
				if k == id || valuesEqual(o.code, r.code, coll) || valuesEqual(o.tag, r.tag, "") {
					delete(model, k)
				}
			}
			model[id] = r
			if _, err := d.Exec(ctx, `INSERT OR REPLACE INTO u VALUES (?, ?, ?)`, id, r.code, r.tag); err != nil {
				t.Fatalf("collate=%q step %d: %v", collation, step, err)
			}
			if step%25 == 0 || step == 399 {
				if got := int(count(t, d, ctx, `SELECT count(*) FROM u`)); got != len(model) {
					t.Fatalf("collate=%q step %d: table has %d rows, model %d", collation, step, got, len(model))
				}
			}
		}
		for id, r := range model {
			rows, _ := d.Query(ctx, `SELECT code, tag FROM u WHERE id = ?`, id)
			got, ok := rows.Next()
			if !ok || !valuesEqual(got[0], r.code, coll) || !valuesEqual(got[1], r.tag, "") {
				t.Fatalf("collate=%q: row %d = %v, model %v", collation, id, got, r)
			}
		}
	}
}

func TestReplaceAndUpsertAreLinear(t *testing.T) {
	d, ctx := uniqDB(t, `CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT UNIQUE, n INTEGER)`)
	start := time.Now()
	tx, _ := d.Begin(ctx, TxOptions{})
	const n = 20000
	for i := 0; i < n; i++ {
		if _, err := tx.Exec(ctx, `INSERT OR REPLACE INTO u(code, n) VALUES (?, ?)`, fmt.Sprint("c", i%5000), i); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO u(code, n) VALUES (?, 1) ON CONFLICT(code) DO UPDATE SET n = n + 1`, fmt.Sprint("c", i%7000)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if el := time.Since(start); el > 20*time.Second {
		t.Fatalf("%d replace + upsert pairs took %v: they are scanning", n, el)
	}
}

// Setting a unique column to one value on several rows in a single UPDATE must
// fail on the second row, which has to see the first row's new value.
func TestMultiRowUpdateOfUniqueColumn(t *testing.T) {
	for _, ddl := range []string{
		`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT UNIQUE, grp INTEGER)`,
		`CREATE TABLE u (code TEXT PRIMARY KEY, id INTEGER, grp INTEGER)`,
	} {
		d, ctx := uniqDB(t, ddl)
		for i := 1; i <= 4; i++ {
			if _, err := d.Exec(ctx, `INSERT INTO u(id, code, grp) VALUES (?, ?, 1)`, i, fmt.Sprint("c", i)); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := d.Exec(ctx, `UPDATE u SET code = 'same' WHERE grp = 1`); !isUnique(err) {
			t.Fatalf("%s: two rows given the same unique value: %v", ddl, err)
		}
		if n := count(t, d, ctx, `SELECT count(*) FROM u WHERE code = 'same'`); n > 1 {
			t.Fatalf("%s: %d rows share a unique value", ddl, n)
		}
		// A permutation is fine only if no step collides: shifting codes up by one
		// collides immediately, so it must fail rather than corrupt.
		if _, err := d.Exec(ctx, `UPDATE u SET code = 'c' || (id + 1)`); !isUnique(err) {
			t.Fatalf("%s: shift: %v", ddl, err)
		}
	}
}

// ON CONFLICT answers a collision on its own target, whatever else the new row
// collides with, and nothing else. These are the cases SQLite 3.x gives.
func TestUpsertTargetSemantics(t *testing.T) {
	setup := func() (*DB, context.Context) {
		d, ctx := uniqDB(t, `CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT UNIQUE, n INTEGER NOT NULL DEFAULT 0)`)
		d.Exec(ctx, `INSERT INTO u VALUES (1, 'a', 0), (2, 'b', 0)`)
		return d, ctx
	}
	cases := []struct {
		name, sql string
		fail      bool
		want      string // id,n of rows 1 and 2 afterwards
	}{
		{"target collides, rowid collides elsewhere", `INSERT INTO u VALUES (1, 'b', 0) ON CONFLICT(code) DO UPDATE SET n = n + 100`, false, "[[1 0] [2 100]]"},
		{"target collides on the same row", `INSERT INTO u VALUES (1, 'a', 0) ON CONFLICT(code) DO UPDATE SET n = n + 100`, false, "[[1 100] [2 0]]"},
		{"target is the rowid", `INSERT INTO u VALUES (1, 'b', 0) ON CONFLICT(id) DO UPDATE SET n = n + 100`, false, "[[1 100] [2 0]]"},
		{"only a non-target key collides", `INSERT INTO u VALUES (2, 'zz', 0) ON CONFLICT(code) DO UPDATE SET n = n + 100`, true, "[[1 0] [2 0]]"},
		{"DO NOTHING without target", `INSERT INTO u VALUES (1, 'b', 0) ON CONFLICT DO NOTHING`, false, "[[1 0] [2 0]]"},
		{"DO NOTHING on its target", `INSERT INTO u VALUES (3, 'b', 0) ON CONFLICT(code) DO NOTHING`, false, "[[1 0] [2 0]]"},
		{"DO NOTHING does not hide another key", `INSERT INTO u VALUES (2, 'zz', 0) ON CONFLICT(code) DO NOTHING`, true, "[[1 0] [2 0]]"},
		{"DO NOTHING does not hide NOT NULL", `INSERT INTO u VALUES (9, 'q', NULL) ON CONFLICT DO NOTHING`, true, "[[1 0] [2 0]]"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d, ctx := setup()
			_, err := d.Exec(ctx, c.sql)
			if (err != nil) != c.fail {
				t.Fatalf("err = %v, want failure=%v", err, c.fail)
			}
			if got := rowsOf(d, ctx, `SELECT id, n FROM u WHERE id IN (1, 2) ORDER BY id`); got != c.want {
				t.Fatalf("rows = %s, want %s", got, c.want)
			}
		})
	}
}

// An upsert reports the rows it changed. A DO UPDATE whose WHERE is false, DO
// NOTHING and OR IGNORE change nothing, so an idempotent import can count its
// real writes. Expected counts are what SQLite reports.
func TestUpsertRowsAffectedMatchesSQLite(t *testing.T) {
	d, ctx := uniqDB(t, `CREATE TABLE p (sku TEXT PRIMARY KEY, price INTEGER)`)
	if _, err := d.Exec(ctx, `INSERT INTO p VALUES ('a', 10)`); err != nil {
		t.Fatal(err)
	}
	steps := []struct {
		sql  string
		want int64
	}{
		{`INSERT INTO p VALUES ('a', 10) ON CONFLICT(sku) DO UPDATE SET price = excluded.price WHERE price <> excluded.price`, 0},
		{`INSERT INTO p VALUES ('a', 11) ON CONFLICT(sku) DO UPDATE SET price = excluded.price WHERE price <> excluded.price`, 1},
		{`INSERT INTO p VALUES ('b', 5) ON CONFLICT(sku) DO UPDATE SET price = excluded.price`, 1},
		{`INSERT INTO p VALUES ('b', 5) ON CONFLICT(sku) DO NOTHING`, 0},
		{`INSERT OR IGNORE INTO p VALUES ('b', 6)`, 0},
		{`INSERT OR REPLACE INTO p VALUES ('b', 7)`, 1},
	}
	for _, s := range steps {
		res, err := d.Exec(ctx, s.sql)
		if err != nil {
			t.Fatalf("%s: %v", s.sql, err)
		}
		if res.RowsAffected != s.want {
			t.Errorf("%s\n  RowsAffected = %d, want %d", s.sql, res.RowsAffected, s.want)
		}
	}
	if got := rowsOf(d, ctx, `SELECT sku, price FROM p ORDER BY sku`); got != "[[a 11] [b 7]]" {
		t.Fatalf("rows = %s", got)
	}
}

// INSERT OR REPLACE deletes the rows that collide with the new one. A partial
// unique index only constrains rows inside its WHERE, so two rows outside it
// share a code without colliding, and replacing one must leave the other alone.
// It used to delete both.
func TestReplaceRespectsPartialUniqueIndexes(t *testing.T) {
	d, ctx := uniqDB(t,
		`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT, active INTEGER)`,
		`CREATE UNIQUE INDEX one_active_per_code ON u(code) WHERE active = 1`)
	for _, q := range []string{
		`INSERT INTO u VALUES (1, 'a', 0), (2, 'a', 0), (3, 'a', 1)`, // many inactive 'a', one active
	} {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	// A new inactive 'a': collides with nothing (and replaces only id 1 by key).
	if _, err := d.Exec(ctx, `INSERT OR REPLACE INTO u VALUES (1, 'a', 0)`); err != nil {
		t.Fatal(err)
	}
	if got := rowsOf(d, ctx, `SELECT id, active FROM u ORDER BY id`); got != "[[1 0] [2 0] [3 1]]" {
		t.Fatalf("an inactive replace removed other rows: %s", got)
	}
	// A new active 'a' collides with the active one (id 3) and only that one.
	if _, err := d.Exec(ctx, `INSERT OR REPLACE INTO u VALUES (4, 'a', 1)`); err != nil {
		t.Fatal(err)
	}
	if got := rowsOf(d, ctx, `SELECT id, active FROM u ORDER BY id`); got != "[[1 0] [2 0] [4 1]]" {
		t.Fatalf("after replacing the active row: %s", got)
	}
	// A plain insert of a second active 'a' is refused.
	if _, err := d.Exec(ctx, `INSERT INTO u VALUES (5, 'a', 1)`); !isUnique(err) {
		t.Fatalf("second active row: %v", err)
	}
}
