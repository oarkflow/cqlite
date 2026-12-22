package cqlite

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
)

// A differential test: random joins, subqueries, aggregates and DML run on
// cqlite and on the reference sqlite3 binary (skipped when it is absent). It
// exists to catch semantic regressions in the join, subquery-cache and
// mutation-lookup optimisations, which must never change results.

const diffSchema = `
CREATE TABLE t1 (id INTEGER PRIMARY KEY, a INTEGER, b TEXT);
CREATE TABLE t2 (id INTEGER PRIMARY KEY, a INTEGER, c TEXT COLLATE NOCASE);
CREATE TABLE t3 (id INTEGER PRIMARY KEY, a INTEGER, d INTEGER);
CREATE INDEX t2_a ON t2(a);
CREATE TABLE t4 (id INTEGER PRIMARY KEY, r REAL, n INTEGER, u TEXT UNIQUE, p INTEGER);
CREATE INDEX t4_r ON t4(r);
CREATE INDEX t4_n ON t4(n);
CREATE INDEX t4_p ON t4(p) WHERE p > 2;
`

func diffData(r *rand.Rand) []string {
	var out []string
	txt := []string{"'x'", "'X'", "'y'", "'Y'", "'z'", "NULL", "'xx'"}
	num := func() string {
		if r.Intn(8) == 0 {
			return "NULL"
		}
		return fmt.Sprint(r.Intn(6))
	}
	for i := 1; i <= 12+r.Intn(20); i++ {
		out = append(out, fmt.Sprintf("INSERT INTO t1 VALUES (%d, %s, %s)", i, num(), txt[r.Intn(len(txt))]))
	}
	for i := 1; i <= 10+r.Intn(20); i++ {
		out = append(out, fmt.Sprintf("INSERT INTO t2 VALUES (%d, %s, %s)", i, num(), txt[r.Intn(len(txt))]))
	}
	for i := 1; i <= 8+r.Intn(12); i++ {
		out = append(out, fmt.Sprintf("INSERT INTO t3 VALUES (%d, %s, %s)", i, num(), num()))
	}
	for i := 1; i <= 15+r.Intn(15); i++ {
		rv := []string{"NULL", fmt.Sprint(r.Intn(40)), fmt.Sprintf("%.2f", r.Float64()*40-5), "9.5", "10", "100.25", "-1.5"}[r.Intn(7)]
		nv := []string{"NULL", fmt.Sprint(r.Intn(10) - 3), "1.5", "2", "'7'", "'abc'"}[r.Intn(6)]
		out = append(out, fmt.Sprintf("INSERT INTO t4 VALUES (%d, %s, %s, %s, %s)", i, rv, nv, "'u"+fmt.Sprint(i)+"'", num()))
	}
	return out
}

func pick(r *rand.Rand, xs ...string) string { return xs[r.Intn(len(xs))] }

func diffCond(r *rand.Rand, tabs ...string) string {
	t := tabs[r.Intn(len(tabs))]
	switch r.Intn(6) {
	case 0:
		return fmt.Sprintf("%s.a > %d", t, r.Intn(5))
	case 1:
		return fmt.Sprintf("%s.a IS NOT NULL", t)
	case 2:
		return fmt.Sprintf("%s.id %% 2 = %d", t, r.Intn(2))
	case 3:
		return fmt.Sprintf("%s.a IN (%d, %d)", t, r.Intn(6), r.Intn(6))
	case 4:
		return fmt.Sprintf("%s.id <= %d", t, 3+r.Intn(15))
	default:
		return fmt.Sprintf("%s.a <> %d", t, r.Intn(6))
	}
}

func diffSelectIdx(r *rand.Rand) string {
	col := pick(r, "r", "n", "p")
	val := pick(r, "9.5", "10", "0", "1", "1.5", "2", "3", "-1", "'a'", "'7'", "100.25", "5.5", fmt.Sprint(r.Intn(20)))
	op := pick(r, "<", "<=", ">", ">=", "=", "<>")
	switch r.Intn(9) {
	case 0:
		return fmt.Sprintf("SELECT id FROM t4 WHERE %s %s %s ORDER BY 1", col, op, val)
	case 1:
		return fmt.Sprintf("SELECT id FROM t4 WHERE %s %s %s AND %s %s %s ORDER BY 1", col, pick(r, ">", ">="), val, col, pick(r, "<", "<="), pick(r, "20", "10", "100.25", "'z'", "3"))
	case 2:
		return fmt.Sprintf("SELECT id, %s FROM t4 WHERE %s %s %s ORDER BY %s, 1", col, col, op, val, col)
	case 3:
		return fmt.Sprintf("SELECT id, %s FROM t4 ORDER BY %s %s, id LIMIT %d", col, col, pick(r, "ASC", "DESC"), 1+r.Intn(8))
	case 4:
		return fmt.Sprintf("SELECT id FROM t4 WHERE %s BETWEEN %s AND %s ORDER BY 1", col, pick(r, "0", "1", "2.5", "-3"), pick(r, "5", "9.5", "10", "50"))
	case 5:
		return fmt.Sprintf("SELECT id FROM t4 WHERE %s %s ? ORDER BY 1", col, op)
	case 6:
		return fmt.Sprintf("SELECT id FROM t4 WHERE id %s %s ORDER BY 1", pick(r, "<", "<=", ">", ">=", "="), pick(r, "3", "2.5", "1.5", "'x'", "10", "0"))
	case 7:
		return fmt.Sprintf("SELECT u FROM t4 WHERE u %s %s ORDER BY u", pick(r, "<", ">", "=", ">="), pick(r, "'u1'", "'u5'", "'u9'", "'a'"))
	default:
		return fmt.Sprintf("SELECT id FROM t4 WHERE %s IN (%s, %s) ORDER BY 1", col, val, pick(r, "1", "2.0", "10", "'7'"))
	}
}

// diffSelectJoinFilter targets filters pushed into join inputs and key lookups
// into the right table, over inner and outer joins.
func diffSelectJoinFilter(r *rand.Rand) string {
	k := r.Intn(30)
	switch r.Intn(12) {
	case 10:
		return fmt.Sprintf("SELECT id, a FROM t2 WHERE a = %d AND c IN ('x', 'Y') ORDER BY 1", r.Intn(6))
	case 11:
		return fmt.Sprintf("SELECT count(*) FROM t2 WHERE a > %d AND id %% 2 = 0 AND c IN ('x', 'y', 'z')", r.Intn(5))
	case 0:
		return fmt.Sprintf("SELECT t1.id, t2.id FROM t1 LEFT JOIN t2 ON t2.a = t1.a WHERE t1.id = %d ORDER BY 1, 2", k)
	case 1:
		return fmt.Sprintf("SELECT t1.id, t2.id FROM t1 JOIN t2 ON t2.a = t1.a WHERE t2.a IN (%d, %d) AND t1.id < %d ORDER BY 1, 2", r.Intn(6), r.Intn(6), k)
	case 2:
		return fmt.Sprintf("SELECT t1.id, t2.id FROM t1 LEFT JOIN t2 ON t2.a = t1.a WHERE t2.id BETWEEN %d AND %d ORDER BY 1, 2", r.Intn(10), 5+r.Intn(20))
	case 3:
		return fmt.Sprintf("SELECT t1.id, t2.id FROM t1 LEFT JOIN t2 ON t2.a = t1.a AND t2.id > %d WHERE t1.a >= %d ORDER BY 1, 2", r.Intn(15), r.Intn(5))
	case 4:
		return fmt.Sprintf("SELECT t1.id, t2.id FROM t1 JOIN t2 ON t1.b = t2.c WHERE t2.c = '%s' ORDER BY 1, 2", pick(r, "x", "X", "y"))
	case 5:
		return fmt.Sprintf("SELECT t4.id, t1.id FROM t4 JOIN t1 ON t4.n = t1.a WHERE t4.n > %d ORDER BY 1, 2", r.Intn(4))
	case 6:
		return fmt.Sprintf("SELECT t1.id, t3.id FROM t1 RIGHT JOIN t3 ON t3.a = t1.a WHERE t1.id < %d ORDER BY 1, 2", k)
	case 7:
		return fmt.Sprintf("SELECT t1.id, t2.id, t3.id FROM t1 LEFT JOIN t2 ON t2.a = t1.a LEFT JOIN t3 ON t3.a = t2.a WHERE t1.id <= %d AND t3.d IS NULL ORDER BY 1, 2, 3", k)
	case 8:
		return fmt.Sprintf("SELECT t1.id, t2.id FROM t1, t2 WHERE t2.a = t1.a AND t1.id = %d ORDER BY 1, 2", k)
	default:
		return fmt.Sprintf("SELECT t1.id, t4.id FROM t1 LEFT JOIN t4 ON t4.r = t1.a WHERE t4.r > %d OR t1.id = 1 ORDER BY 1, 2", r.Intn(5))
	}
}

func diffSelect(r *rand.Rand) string {
	if r.Intn(5) == 0 {
		return diffSelectJoinFilter(r)
	}
	if r.Intn(3) == 0 {
		return diffSelectIdx(r)
	}
	switch r.Intn(16) {
	case 0:
		return fmt.Sprintf("SELECT t1.id, t2.id FROM t1 JOIN t2 ON t1.a = t2.a AND %s ORDER BY 1, 2", diffCond(r, "t1", "t2"))
	case 1:
		return fmt.Sprintf("SELECT t1.id, t2.id FROM t1 LEFT JOIN t2 ON t1.a = t2.a AND %s ORDER BY 1, 2", diffCond(r, "t2"))
	case 2:
		return fmt.Sprintf("SELECT t1.id, t2.id FROM t1, t2 WHERE t1.a = t2.a AND %s ORDER BY 1, 2", diffCond(r, "t1", "t2"))
	case 3:
		return "SELECT t1.id, t2.id FROM t1 JOIN t2 ON t1.b = t2.c ORDER BY 1, 2"
	case 4:
		return "SELECT t1.id, t2.id FROM t1 JOIN t2 ON t2.c = t1.b ORDER BY 1, 2"
	case 5:
		return fmt.Sprintf("SELECT t1.id, t2.id, t3.id FROM t1 JOIN t2 ON t1.a = t2.a JOIN t3 ON t3.a = t2.a WHERE %s ORDER BY 1, 2, 3", diffCond(r, "t1", "t3"))
	case 6:
		return fmt.Sprintf("SELECT t1.id, t2.id FROM t1 LEFT JOIN t2 ON t1.a = t2.a WHERE %s ORDER BY 1, 2", diffCond(r, "t1", "t2"))
	case 7:
		return fmt.Sprintf("SELECT id, a FROM t1 WHERE a %s (SELECT a FROM t2 WHERE %s) ORDER BY 1, 2", pick(r, "IN", "NOT IN"), diffCond(r, "t2"))
	case 8:
		return fmt.Sprintf("SELECT id FROM t1 WHERE %sEXISTS (SELECT 1 FROM t2 WHERE t2.a = t1.a AND %s) ORDER BY 1", pick(r, "", "NOT "), diffCond(r, "t2"))
	case 9:
		return "SELECT id, (SELECT count(*) FROM t2 WHERE t2.a = t1.a) FROM t1 ORDER BY 1, 2"
	case 10:
		return fmt.Sprintf("SELECT id, a FROM t1 WHERE a = (SELECT %s(a) FROM t2) ORDER BY 1, 2", pick(r, "max", "min"))
	case 11:
		return fmt.Sprintf("SELECT t1.a, count(*), sum(t2.id), min(t2.id), max(t3.id) FROM t1 JOIN t2 ON t1.a = t2.a LEFT JOIN t3 ON t3.d = t1.a WHERE %s GROUP BY t1.a HAVING count(*) %s %d ORDER BY 1, 2, 3, 4, 5", diffCond(r, "t1"), pick(r, ">", "<", ">="), r.Intn(6))
	case 12:
		return fmt.Sprintf("SELECT t1.id, t2.id FROM t1 JOIN t2 USING (a) WHERE %s ORDER BY 1, 2", diffCond(r, "t2"))
	case 13:
		return fmt.Sprintf("SELECT id FROM t1 WHERE a IN (SELECT t2.a FROM t2 JOIN t3 ON t2.a = t3.a WHERE %s) ORDER BY 1", diffCond(r, "t3"))
	case 14:
		return fmt.Sprintf("SELECT x.id, y.id FROM t1 x, t1 y WHERE x.a = y.a AND x.id < y.id AND %s ORDER BY 1, 2", diffCond(r, "x"))
	default:
		return fmt.Sprintf("SELECT t1.id, (SELECT max(t3.id) FROM t3 WHERE t3.a = t1.a) FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.a = t1.a) AND %s ORDER BY 1, 2", diffCond(r, "t1"))
	}
}

func diffDML(r *rand.Rand) string {
	switch r.Intn(13) {
	case 7:
		return fmt.Sprintf("UPDATE t4 SET n = CASE WHEN typeof(n) IN ('integer', 'real') THEN n + 1 ELSE n END WHERE r > %d", r.Intn(30))
	case 8:
		return fmt.Sprintf("DELETE FROM t4 WHERE n BETWEEN %d AND %d", r.Intn(4), 3+r.Intn(5))
	case 9:
		return fmt.Sprintf("UPDATE t4 SET r = NULL WHERE p > %d", r.Intn(4))
	case 10:
		return fmt.Sprintf("INSERT OR REPLACE INTO t4 VALUES (%d, %d.5, %d, 'u%d', %d)", 1+r.Intn(30), r.Intn(20), r.Intn(9), 40+r.Intn(5), r.Intn(6))
	case 11:
		return fmt.Sprintf("UPDATE t4 SET r = r * 2 WHERE n IN (%d, %d)", r.Intn(9), r.Intn(9))
	case 12:
		return fmt.Sprintf("UPDATE t4 SET p = id %% 5 WHERE id <= %d", r.Intn(30))
	case 0:
		return fmt.Sprintf("UPDATE t1 SET a = (SELECT max(a) FROM t2 WHERE t2.id <= %d) WHERE id = %d", r.Intn(20), 1+r.Intn(12))
	case 1:
		return fmt.Sprintf("UPDATE t1 SET a = a + 1 WHERE id = %d AND a IS NOT NULL", 1+r.Intn(12))
	case 2:
		return fmt.Sprintf("DELETE FROM t1 WHERE a IN (SELECT a FROM t2 WHERE id %% 5 = %d)", r.Intn(5))
	case 3:
		return fmt.Sprintf("UPDATE t2 SET a = (SELECT count(*) FROM t1 WHERE t1.a = t2.a) WHERE id <= %d", r.Intn(25))
	case 4:
		return fmt.Sprintf("UPDATE t1 SET b = 'k' WHERE EXISTS (SELECT 1 FROM t3 WHERE t3.a = t1.a AND t3.id > %d)", r.Intn(10))
	case 5:
		return fmt.Sprintf("INSERT INTO t3 SELECT id + 100, a, id FROM t1 WHERE id <= %d", r.Intn(12))
	default:
		return fmt.Sprintf("UPDATE t1 SET id = id + 1000 WHERE id = %d", 1+r.Intn(12))
	}
}

func cqRun(d *DB, ctx context.Context, q string) (string, bool) {
	var args []any
	if strings.Contains(q, "?") {
		args = []any{int64(5)} // the sqlite3 script has the literal 5 in its place
	}
	trim := strings.TrimSpace(q)
	if strings.HasPrefix(strings.ToUpper(trim), "SELECT") {
		rows, err := d.Query(ctx, q, args...)
		if err != nil {
			return "", false
		}
		var sb strings.Builder
		for r, ok := rows.Next(); ok; r, ok = rows.Next() {
			for i, v := range r {
				if i > 0 {
					sb.WriteByte('|')
				}
				if v == nil {
					sb.WriteString("NULL")
				} else if f, ok := v.(float64); ok && f == math.Trunc(f) && math.Abs(f) < 1e15 {
					fmt.Fprintf(&sb, "%.1f", f) // sqlite3 prints REAL 2 as 2.0
				} else {
					fmt.Fprint(&sb, v)
				}
			}
			sb.WriteByte('\n')
		}
		return sb.String(), true
	}
	if _, err := d.Exec(ctx, q, args...); err != nil {
		return "", false
	}
	return "", true
}

func TestDifferentialAgainstSQLite(t *testing.T) {
	bin, err := exec.LookPath("sqlite3")
	if err != nil {
		t.Skip("sqlite3 not installed")
	}
	seeds := 25
	if testing.Short() {
		seeds = 5
	}
	if v, err := strconv.Atoi(os.Getenv("CQ_DIFF_SEEDS")); err == nil && v > 0 {
		seeds = v // e.g. CQ_DIFF_SEEDS=1000 for a long soak
	}
	for seed := 1; seed <= seeds; seed++ {
		r := rand.New(rand.NewSource(int64(seed)))
		setup := append([]string{}, strings.Split(strings.TrimSpace(diffSchema), "\n")...)
		setup = append(setup, diffData(r)...)
		var script []string // statements run on both engines, in order
		for i := 0; i < 40; i++ {
			script = append(script, diffSelect(r))
		}
		for i := 0; i < 12; i++ {
			script = append(script, diffDML(r), "SELECT id, a, b FROM t1 ORDER BY 1, 2, 3", "SELECT id, a, c FROM t2 ORDER BY 1, 2, 3", "SELECT id, a, d FROM t3 ORDER BY 1, 2, 3",
				"SELECT id, r, n, u, p FROM t4 ORDER BY 1", diffSelectIdx(r), diffSelectIdx(r))
		}

		var in bytes.Buffer
		in.WriteString(".nullvalue NULL\n")
		for _, s := range setup {
			in.WriteString(s + ";\n")
		}
		for i, s := range script {
			fmt.Fprintf(&in, ".print @@%d\n%s;\n", i, strings.ReplaceAll(s, "?", "5"))
		}
		cmd := exec.Command(bin, "-batch", "-separator", "|", ":memory:")
		cmd.Stdin = &in
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		raw, _ := cmd.Output()
		refs := map[int]string{}
		cur := -1
		for _, line := range strings.SplitAfter(string(raw), "\n") {
			if strings.HasPrefix(line, "@@") {
				fmt.Sscanf(line, "@@%d", &cur)
				refs[cur] = ""
				continue
			}
			if cur >= 0 {
				refs[cur] += line
			}
		}
		refErr := strings.Count(stderr.String(), "Error") + strings.Count(stderr.String(), "Runtime error")

		d, err := Open(":memory:", Options{})
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		for _, s := range setup {
			if _, err := d.Exec(ctx, s); err != nil {
				t.Fatalf("seed %d setup %q: %v", seed, s, err)
			}
		}
		ourErr, mismatch := 0, false
		for i, s := range script {
			got, ok := cqRun(d, ctx, s)
			if !ok {
				ourErr++
				continue
			}
			if got != refs[i] {
				t.Errorf("seed %d: %s\n--- cqlite\n%s--- sqlite3\n%s", seed, s, got, refs[i])
				mismatch = true
				break
			}
		}
		if !mismatch && ourErr != refErr {
			t.Errorf("seed %d: statement errors differ: cqlite %d, sqlite3 %d\n%s", seed, ourErr, refErr, stderr.String())
		}
		d.Close()
	}
}

// TestHashJoinMatchesNestedLoop runs the same random joins with hash joins on
// and off and requires identical results.
func TestHashJoinMatchesNestedLoop(t *testing.T) {
	for seed := 1; seed <= 20; seed++ {
		r := rand.New(rand.NewSource(int64(seed) * 77))
		d, err := Open(":memory:", Options{})
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		for _, s := range strings.Split(strings.TrimSpace(diffSchema), "\n") {
			d.Exec(ctx, s)
		}
		// Larger tables so the hash path (more than 8 right rows) is exercised.
		for i := 1; i <= 60; i++ {
			d.Exec(ctx, fmt.Sprintf("INSERT INTO t1 VALUES (%d, %d, '%s')", i, r.Intn(7), pick(r, "x", "X", "y", "Y")))
			d.Exec(ctx, fmt.Sprintf("INSERT INTO t2 VALUES (%d, %d, '%s')", i, r.Intn(7), pick(r, "x", "X", "y", "Y")))
			d.Exec(ctx, fmt.Sprintf("INSERT INTO t3 VALUES (%d, %d, %d)", i, r.Intn(7), r.Intn(7)))
		}
		for i := 0; i < 40; i++ {
			q := diffSelect(r)
			hashJoinsDisabled = false
			a, aok := cqRun(d, ctx, q)
			hashJoinsDisabled = true
			b, bok := cqRun(d, ctx, q)
			hashJoinsDisabled = false
			if aok != bok || a != b {
				t.Fatalf("seed %d: hash and nested-loop differ for %s\nhash:\n%s\nnested:\n%s", seed, q, a, b)
			}
		}
		d.Close()
	}
}
