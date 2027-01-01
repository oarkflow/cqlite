package cqlite

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"testing"
)

func queryAll(t *testing.T, d *DB, q string, args ...any) string {
	t.Helper()
	rows, err := d.Query(context.Background(), q, args...)
	if err != nil {
		t.Fatalf("%s %v: %v", q, args, err)
	}
	var b strings.Builder
	for {
		r, ok := rows.Next()
		if !ok {
			return b.String()
		}
		fmt.Fprintf(&b, "%#v;", r)
	}
}

// A primary key or unique column is indexed automatically; every query on it
// must answer exactly what a scan of an unconstrained copy answers.
func TestAutomaticIndexMatchesScan(t *testing.T) {
	ctx := context.Background()
	schemas := []struct{ typ, constraint, suffix string }{
		{"TEXT", "PRIMARY KEY", ""},
		{"TEXT", "PRIMARY KEY", " WITHOUT ROWID"},
		{"TEXT", "UNIQUE", ""},
		{"BLOB", "PRIMARY KEY", ""},
		{"BLOB", "PRIMARY KEY", " WITHOUT ROWID"},
		{"REAL", "PRIMARY KEY", ""},
		{"INTEGER", "UNIQUE", ""},
		{"NUMERIC", "UNIQUE", ""},
		{"", "PRIMARY KEY", ""},
		{"TEXT COLLATE NOCASE", "PRIMARY KEY", ""},
		{"TEXT COLLATE RTRIM", "UNIQUE", ""},
		{"BOOLEAN", "UNIQUE", ""},
		{"INTEGER", "PRIMARY KEY", ""},
	}
	value := func(r *rand.Rand, typ string) any {
		n := r.Intn(400)
		words := fmt.Sprintf("k%03d", n)
		switch r.Intn(8) {
		case 0:
			if typ == "INTEGER" {
				return int64(n)
			}
			return []byte(words)
		case 1:
			if typ == "INTEGER" {
				return int64(-n)
			}
			return int64(n)
		case 2:
			if typ == "INTEGER" {
				return int64(n + 1000)
			}
			return float64(n) + 0.5
		case 3:
			if typ == "INTEGER" {
				return int64(n)
			}
			return strings.ToUpper(words)
		case 4:
			return nil
		}
		switch typ {
		case "BLOB":
			return []byte(words)
		case "INTEGER", "REAL", "NUMERIC", "BOOLEAN":
			return int64(n)
		}
		return words
	}
	for _, sc := range schemas {
		t.Run(sc.typ+" "+sc.constraint+sc.suffix, func(t *testing.T) {
			dir := t.TempDir()
			d, err := Open(dir, Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { d.Close() }()
			run := func(q string, args ...any) error {
				_, err := d.Exec(ctx, q, args...)
				return err
			}
			if err := run("CREATE TABLE a (k " + sc.typ + " " + sc.constraint + ", v INTEGER)" + sc.suffix); err != nil {
				t.Fatal(err)
			}
			if err := run("CREATE TABLE b (k " + sc.typ + ", v INTEGER)"); err != nil {
				t.Fatal(err)
			}
			r := rand.New(rand.NewSource(1))
			insert := func(n int) {
				for i := range n {
					k := value(r, strings.Fields(sc.typ + " x")[0])
					if k == nil && sc.constraint == "PRIMARY KEY" {
						continue
					}
					if run("INSERT INTO a VALUES (?, ?)", k, i%7) == nil {
						if err := run("INSERT INTO b VALUES (?, ?)", k, i%7); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
			check := func(stage string) {
				for range 150 {
					k, k2 := value(r, "x"), value(r, "x")
					if strings.HasPrefix(sc.typ, "INTEGER") {
						k, k2 = value(r, "INTEGER"), value(r, "INTEGER")
					}
					lim, off := r.Intn(12), r.Intn(4)
					for _, q := range []struct {
						sql  string
						args []any
					}{
						{"SELECT k, v FROM %s WHERE k = ? ORDER BY k, v", []any{k}},
						{"SELECT k FROM %s WHERE k > ? ORDER BY k LIMIT ?", []any{k, lim}},
						{"SELECT k FROM %s WHERE k >= ? ORDER BY k LIMIT ? OFFSET ?", []any{k, lim, off}},
						{"SELECT k FROM %s WHERE k < ? ORDER BY k DESC LIMIT ?", []any{k, lim}},
						{"SELECT k, v FROM %s WHERE k <= ? AND v > 2 ORDER BY k DESC LIMIT ?", []any{k, lim}},
						{"SELECT k FROM %s WHERE k >= ? AND k < ? ORDER BY k", []any{k, k2}},
						{"SELECT k AS x, v FROM %s WHERE v < 4 ORDER BY k LIMIT ?", []any{lim}},
						{"SELECT k FROM %s ORDER BY k LIMIT ?", []any{lim}},
						{"SELECT k FROM %s ORDER BY k DESC LIMIT ?", []any{lim}},
						{"SELECT v AS k FROM %s ORDER BY k LIMIT ?", []any{lim}},
						{"SELECT k FROM %s ORDER BY k NULLS LAST LIMIT ?", []any{lim}},
						{"SELECT count(*) FROM %s WHERE k >= ?", []any{k}},
					} {
						// Ties in ORDER BY come out in index or table order;
						// only the all-NULL ties are interchangeable here.
						got := queryAll(t, d, fmt.Sprintf(q.sql, "a"), q.args...)
						want := queryAll(t, d, fmt.Sprintf(q.sql, "b"), q.args...)
						if got != want && !strings.HasPrefix(q.sql, "SELECT v AS k") {
							t.Fatalf("%s: %s %#v\n indexed %s\n scanned %s", stage, q.sql, q.args, got, want)
						}
					}
				}
			}
			insert(500)
			check("loaded")
			for i := range 60 {
				k := value(r, strings.Fields(sc.typ + " x")[0])
				q := "DELETE FROM %s WHERE k = ?"
				if i%3 == 0 {
					q = "DELETE FROM %s WHERE k > ? AND v = 3"
				}
				for _, table := range []string{"a", "b"} {
					if err := run(fmt.Sprintf(q, table), k); err != nil {
						t.Fatal(err)
					}
				}
			}
			check("after delete")
			insert(200)
			check("after reinsert")
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
			if d, err = Open(dir, Options{}); err != nil {
				t.Fatal(err)
			}
			check("after reopen")
		})
	}
}

// The prepared UPDATE and DELETE shapes must probe an index the way every
// other equality does.
func TestFastPathIndexProbes(t *testing.T) {
	ctx := context.Background()
	for _, ddl := range []string{"k REAL UNIQUE", "k REAL", "k TEXT COLLATE NOCASE PRIMARY KEY", "k BLOB PRIMARY KEY"} {
		d, err := Open(t.TempDir(), Options{})
		if err != nil {
			t.Fatal(err)
		}
		exec := func(q string, args ...any) int64 {
			res, err := d.Exec(ctx, q, args...)
			if err != nil {
				t.Fatal(ddl, ": ", q, ": ", err)
			}
			return res.RowsAffected
		}
		exec("CREATE TABLE t (" + ddl + ", v INTEGER)")
		var key, probe any = float64(29), int64(29)
		switch {
		case strings.Contains(ddl, "TEXT"):
			key, probe = "Ada", "ADA"
		case strings.Contains(ddl, "BLOB"):
			key, probe = []byte("ada"), []byte("ada")
		default:
			if ddl == "k REAL" {
				exec("CREATE INDEX t_k ON t(k)")
			}
		}
		exec("INSERT INTO t VALUES (?, 1)", key)
		if !strings.Contains(ddl, "PRIMARY") {
			exec("INSERT INTO t VALUES (NULL, 2)")
			if n := exec("UPDATE t SET v = ? WHERE k = ?", 7, nil); n != 0 {
				t.Fatalf("%s: UPDATE ... = NULL changed %d rows", ddl, n)
			}
			if n := exec("DELETE FROM t WHERE k = ?", nil); n != 0 {
				t.Fatalf("%s: DELETE ... = NULL removed %d rows", ddl, n)
			}
		}
		if n := exec("UPDATE t SET v = ? WHERE k = ?", 5, probe); n != 1 {
			t.Fatalf("%s: UPDATE changed %d rows", ddl, n)
		}
		if n := exec("DELETE FROM t WHERE k = ?", probe); n != 1 {
			t.Fatalf("%s: DELETE removed %d rows", ddl, n)
		}
		d.Close()
	}
}
