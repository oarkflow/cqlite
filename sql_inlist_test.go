package cqlite

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// Equivalence of the pk IN (...) probe path against the general scan
// (inListProbeDisabled). Every query must return identical rows in
// identical order, or identical errors, in both modes.

func inListTestDB(t *testing.T) (*DB, context.Context) {
	t.Helper()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	ctx := context.Background()
	stmts := []string{
		`CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, name TEXT)`,
		`CREATE TABLE txt (k TEXT PRIMARY KEY, v INTEGER)`,
		`CREATE TABLE nocase (k TEXT PRIMARY KEY COLLATE NOCASE, v INTEGER)`,
		`CREATE TABLE comp (a INTEGER, b INTEGER, v INTEGER, PRIMARY KEY (a, b))`,
		`CREATE TABLE nopk (id INTEGER, v INTEGER)`,
		`CREATE INDEX nopk_id ON nopk(id)`,
		`CREATE TABLE empty_t (id INTEGER PRIMARY KEY, v INTEGER)`,
		`CREATE TABLE u (uid INTEGER PRIMARY KEY, t_id INTEGER)`,
	}
	for _, q := range stmts {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 20; i++ {
		var v any = int64(i * 10)
		if i%7 == 0 {
			v = nil
		}
		if _, err := tx.Exec(ctx, `INSERT INTO t VALUES (?, ?, ?)`, int64(i), v, fmt.Sprint("n", i)); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO nopk VALUES (?, ?)`, int64(i), int64(i)); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO u VALUES (?, ?)`, int64(i), int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	for _, k := range []string{"a", "B", "1", "x y", ""} {
		if _, err := tx.Exec(ctx, `INSERT INTO txt VALUES (?, ?)`, k, int64(len(k))); err != nil {
			t.Fatal(err)
		}
	}
	for _, k := range []string{"Alpha", "beta", "GAMMA"} {
		if _, err := tx.Exec(ctx, `INSERT INTO nocase VALUES (?, 1)`, k); err != nil {
			t.Fatal(err)
		}
	}
	for _, ab := range [][2]int64{{1, 1}, {1, 2}, {2, 1}, {3, 3}} {
		if _, err := tx.Exec(ctx, `INSERT INTO comp VALUES (?, ?, ?)`, ab[0], ab[1], ab[0]*10+ab[1]); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	return d, ctx
}

func queryAllString(t *testing.T, d *DB, ctx context.Context, q string, args ...any) (string, error) {
	t.Helper()
	rows, err := d.Query(ctx, q, args...)
	if err != nil {
		return "", err
	}
	var b strings.Builder
	b.WriteString(strings.Join(rows.Columns, ","))
	for row, ok := rows.Next(); ok; row, ok = rows.Next() {
		b.WriteByte('\n')
		for i, v := range row {
			if i > 0 {
				b.WriteByte('|')
			}
			fmt.Fprintf(&b, "%T:%v", v, v)
		}
	}
	return b.String(), nil
}

func TestInListProbeEquivalence(t *testing.T) {
	d, ctx := inListTestDB(t)
	huge := make([]string, 0, 5000)
	for i := 0; i < 5000; i++ {
		huge = append(huge, fmt.Sprint(i%25+1))
	}
	cases := []struct {
		q    string
		args []any
	}{
		{`SELECT id, v FROM t WHERE id IN (5, 3, 9, 3, 100)`, nil},
		{`SELECT id FROM t WHERE id IN (5, 3, 9) LIMIT 2`, nil},
		{`SELECT id FROM t WHERE id IN (5, 3, 9) ORDER BY id DESC LIMIT 2`, nil},
		{`SELECT id, v FROM t WHERE id IN (5, 3, 9, 14) ORDER BY v DESC`, nil},
		{`SELECT id FROM t WHERE id IN (3, NULL, 5)`, nil},
		{`SELECT id FROM t WHERE id IN (NULL)`, nil},
		{`SELECT id FROM t WHERE id NOT IN (3, NULL, 5)`, nil},
		{`SELECT id FROM t WHERE id NOT IN (3, 5)`, nil},
		{`SELECT id FROM t WHERE id IN ()`, nil},
		{`SELECT id FROM t WHERE id IN (1.0, '2', '3.0', ' 4 ', '04', 5.5, 'x', x'36')`, nil},
		{`SELECT id FROM t WHERE rowid IN (2, 4, 100)`, nil},
		{`SELECT id FROM t WHERE t.id IN (2, 4)`, nil},
		{`SELECT id FROM t WHERE id IN (?, ?, ?, ?)`, []any{int64(7), nil, "8", 9.0}},
		{`SELECT id FROM t WHERE id IN (?, ?) AND v > ?`, []any{int64(1), int64(2), int64(15)}},
		{`SELECT id FROM t WHERE v > 50 AND id IN (1, 6, 11, 16)`, nil},
		{`SELECT id FROM t WHERE id IN (1, 2) OR v = 100`, nil},
		{`SELECT count(*) FROM t WHERE id IN (1, 2, 100, NULL)`, nil},
		{`SELECT v, count(*) FROM t WHERE id IN (1, 2, 3, 7, 14) GROUP BY v ORDER BY v`, nil},
		{`SELECT id FROM t WHERE id IN (SELECT t_id FROM u WHERE uid < 4)`, nil},
		{`SELECT id FROM t WHERE id IN (SELECT t_id FROM u WHERE uid < 4 UNION ALL SELECT NULL)`, nil},
		{`SELECT id FROM t WHERE id IN (SELECT uid % 5 + 1 FROM u)`, nil},
		{`SELECT id FROM t WHERE id IN (SELECT CAST(uid AS TEXT) FROM u WHERE uid < 4)`, nil},
		{`SELECT id FROM t WHERE id NOT IN (SELECT t_id FROM u WHERE uid < 4)`, nil},
		{`SELECT id FROM t WHERE id IN (SELECT t_id FROM u WHERE uid < ?) ORDER BY id DESC LIMIT 2`, []any{int64(6)}},
		{`SELECT id FROM t WHERE id IN (SELECT t_id FROM u WHERE u.t_id = t.id)`, nil},
		{`SELECT id FROM empty_t WHERE id IN (SELECT * FROM no_such_table)`, nil},
		{`SELECT id FROM t WHERE id IN (SELECT uid, t_id FROM u)`, nil},
		{`SELECT k FROM txt WHERE k IN (SELECT k FROM txt WHERE v > 0)`, nil},
		{`SELECT id FROM nopk WHERE id IN (SELECT t_id FROM u WHERE uid < 4)`, nil},
		{`SELECT id, name FROM t WHERE name IN (SELECT name FROM t WHERE id < 4)`, nil},
		{`SELECT id FROM t WHERE id IN (abs(-3), 4)`, nil},
		{`SELECT id FROM t WHERE id IN (-1, +2, 3+4, CAST('5' AS INTEGER))`, nil},
		{`SELECT id FROM empty_t WHERE id IN (1, 2)`, nil},
		{`SELECT k, v FROM txt WHERE k IN ('a', 'B', 'b', 'zz')`, nil},
		{`SELECT k FROM txt WHERE k IN (1, 1.0, '1', '01', '')`, nil},
		{`SELECT k FROM txt WHERE k IN (?, ?, ?)`, []any{"a", int64(1), nil}},
		{`SELECT k FROM nocase WHERE k IN ('alpha', 'BETA', 'gamma', 'delta')`, nil},
		{`SELECT a, b, v FROM comp WHERE a IN (1, 3)`, nil},
		{`SELECT a, b, v FROM comp WHERE (a, b) IN ((1, 2), (3, 3), (9, 9))`, nil},
		{`SELECT id, v FROM nopk WHERE id IN (2, 4, 100)`, nil},
		{`SELECT t.id, u.uid FROM t JOIN u ON u.t_id = t.id WHERE t.id IN (2, 4, 100) ORDER BY t.id`, nil},
		{`SELECT id FROM t WHERE id IN (` + strings.Join(huge, ",") + `)`, nil},
		{`SELECT id FROM t WHERE id IN (?, ?)`, []any{int64(1)}}, // missing param: same error
		{`SELECT id FROM t WHERE id COLLATE BINARY IN (1, 2)`, nil},
		{`SELECT DISTINCT v FROM t WHERE id IN (1, 2, 3)`, nil},
		{`SELECT id FROM t WHERE id IN (20, 19, 18) LIMIT ? OFFSET ?`, []any{int64(2), int64(1)}},
	}
	for _, c := range cases {
		inListProbeDisabled = false
		gotProbe, errProbe := queryAllString(t, d, ctx, c.q, c.args...)
		inListProbeDisabled = true
		gotGeneral, errGeneral := queryAllString(t, d, ctx, c.q, c.args...)
		inListProbeDisabled = false
		if (errProbe == nil) != (errGeneral == nil) {
			t.Errorf("%s args=%v: probe err=%v general err=%v", c.q, c.args, errProbe, errGeneral)
			continue
		}
		if errProbe == nil && gotProbe != gotGeneral {
			t.Errorf("%s args=%v:\nprobe:\n%s\ngeneral:\n%s", c.q, c.args, gotProbe, gotGeneral)
		}
	}
}

func TestInListProbeMutations(t *testing.T) {
	for _, disabled := range []bool{false, true} {
		d, ctx := inListTestDB(t)
		inListProbeDisabled = disabled
		res, err := d.Exec(ctx, `DELETE FROM t WHERE id IN (?, ?, ?, NULL)`, int64(2), int64(4), int64(100))
		if err != nil {
			t.Fatalf("disabled=%v delete: %v", disabled, err)
		}
		if res.RowsAffected != 2 {
			t.Errorf("disabled=%v delete affected %d, want 2", disabled, res.RowsAffected)
		}
		res, err = d.Exec(ctx, `UPDATE t SET v = -1 WHERE id IN (1, 3, 100) AND v IS NOT NULL`)
		if err != nil {
			t.Fatalf("disabled=%v update: %v", disabled, err)
		}
		if res.RowsAffected != 2 {
			t.Errorf("disabled=%v update affected %d, want 2", disabled, res.RowsAffected)
		}
		res, err = d.Exec(ctx, `DELETE FROM txt WHERE k IN ('a', 1, 'zz')`)
		if err != nil {
			t.Fatalf("disabled=%v txt delete: %v", disabled, err)
		}
		if res.RowsAffected != 2 { // 'a' and '1': TEXT affinity, as SQLite and SELECT do
			t.Errorf("disabled=%v txt delete affected %d, want 2", disabled, res.RowsAffected)
		}
		inListProbeDisabled = false
		got, err := queryAllString(t, d, ctx, `SELECT count(*) FROM t WHERE v = -1`)
		if err != nil || !strings.Contains(got, "2") {
			t.Errorf("disabled=%v post state %q err=%v", disabled, got, err)
		}
	}
}

func TestInListProbeInTx(t *testing.T) {
	d, ctx := inListTestDB(t)
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO t VALUES (100, 1, 'new')`); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(ctx, `SELECT id FROM t WHERE id IN (100, 1, 999)`)
	if err != nil {
		t.Fatal(err)
	}
	if n := drain(rows); n != 2 {
		t.Errorf("tx IN rows %d, want 2", n)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	got, err := queryAllString(t, d, ctx, `SELECT id FROM t WHERE id IN (100, 1)`)
	if err != nil || strings.Count(got, "\n") != 1 {
		t.Errorf("after rollback %q err=%v", got, err)
	}
}
