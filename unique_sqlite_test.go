package cqlite

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
)

// Differential test against the real sqlite3 binary: random statements on
// tables with unique constraints must succeed or fail identically and leave the
// same rows. Values avoid the places where this engine deliberately compares
// differently (numeric-looking text) so any difference is a real bug.
func TestUniqueConstraintsMatchSQLite(t *testing.T) {
	if _, err := exec.LookPath("sqlite3"); err != nil {
		t.Skip("sqlite3 binary not available")
	}
	schemas := map[string][]string{
		"unique column":         {`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT UNIQUE, n INTEGER)`},
		"nocase column":         {`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT UNIQUE COLLATE NOCASE, n INTEGER)`},
		"text primary key":      {`CREATE TABLE u (code TEXT PRIMARY KEY, id INTEGER, n INTEGER)`},
		"composite unique":      {`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT, n INTEGER, UNIQUE(code, n))`},
		"two unique":            {`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT UNIQUE, n INTEGER UNIQUE)`},
		"unique index nocase":   {`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT COLLATE NOCASE, n INTEGER)`, `CREATE UNIQUE INDEX u_code ON u(code)`},
		"partial unique index":  {`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT, n INTEGER)`, `CREATE UNIQUE INDEX u_code ON u(code) WHERE n > 2`},
		"nullable composite":    {`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT, n INTEGER)`, `CREATE UNIQUE INDEX u_code_n ON u(code, n)`},
		"composite primary key": {`CREATE TABLE u (id INTEGER, code TEXT, n INTEGER, PRIMARY KEY (code, n))`},
	}
	codes := []string{"a", "b", "c", "A", "B", "d", "e", "ab", "zz"}
	seeds := uint64(3) // CQLITE_DIFF_SEEDS=50 for a longer soak
	if v, err := strconv.Atoi(os.Getenv("CQLITE_DIFF_SEEDS")); err == nil && v > 0 {
		seeds = uint64(v)
	}
	for name, ddl := range schemas {
		for seed := uint64(1); seed <= seeds; seed++ {
			t.Run(fmt.Sprintf("%s/seed%d", name, seed), func(t *testing.T) {
				ctx := context.Background()
				d, err := Open(t.TempDir(), Options{})
				if err != nil {
					t.Fatal(err)
				}
				defer d.Close()
				path := t.TempDir() + "/ref.db"
				for _, q := range ddl {
					if _, err := d.Exec(ctx, q); err != nil {
						t.Fatal(err)
					}
					runSQLiteScript(t, path, []string{q})
				}
				textPK := name == "text primary key"
				rng := seed * 7919
				rnd := func(n int) int {
					rng = rng*6364136223846793005 + 1442695040888963407
					return int((rng >> 33) % uint64(n))
				}
				var history []string
				indexOnly := strings.Contains(name, "index") || name == "nullable composite"
				for step := 0; step < 120; step++ {
					id, code, n := rnd(8), codes[rnd(len(codes))], rnd(5)
					nLit := fmt.Sprint(n)
					if name == "nullable composite" && rnd(4) == 0 {
						nLit = "NULL" // NULLs never collide in a unique index
					}
					var q string
					op := rnd(8)
					if indexOnly && (op == 4 || op == 5) {
						op = 0 // ON CONFLICT targets are covered by the other schemas
					}
					switch op {
					case 0, 1:
						q = fmt.Sprintf(`INSERT INTO u(id, code, n) VALUES (%d, '%s', %s)`, id, code, nLit)
					case 2:
						q = fmt.Sprintf(`INSERT OR REPLACE INTO u(id, code, n) VALUES (%d, '%s', %s)`, id, code, nLit)
					case 3:
						q = fmt.Sprintf(`INSERT OR IGNORE INTO u(id, code, n) VALUES (%d, '%s', %s)`, id, code, nLit)
					case 4:
						if step%2 == 0 {
							q = fmt.Sprintf(`INSERT INTO u(id, code, n) VALUES (%d, '%s', %d) ON CONFLICT DO NOTHING`, id, code, n)
						} else if name == "composite primary key" {
							q = fmt.Sprintf(`INSERT INTO u(id, code, n) VALUES (%d, '%s', %d) ON CONFLICT(code, n) DO NOTHING`, id, code, n)
						} else if textPK {
							q = fmt.Sprintf(`INSERT INTO u(id, code, n) VALUES (%d, '%s', %d) ON CONFLICT(code) DO NOTHING`, id, code, n)
						} else {
							q = fmt.Sprintf(`INSERT INTO u(id, code, n) VALUES (%d, '%s', %d) ON CONFLICT(id) DO NOTHING`, id, code, n)
						}
					case 5:
						if name == "composite primary key" {
							q = fmt.Sprintf(`INSERT INTO u(id, code, n) VALUES (%d, '%s', %d) ON CONFLICT(code, n) DO UPDATE SET id = excluded.id + 100`, id, code, n)
						} else if textPK || name == "two unique" || name == "composite unique" {
							q = fmt.Sprintf(`UPDATE u SET code = '%s' WHERE id = %d`, code, id)
						} else {
							q = fmt.Sprintf(`INSERT INTO u(id, code, n) VALUES (%d, '%s', %d) ON CONFLICT(code) DO UPDATE SET n = n + 1`, id, code, n)
						}
					case 6:
						q = fmt.Sprintf(`UPDATE u SET code = '%s', n = %s WHERE id = %d`, code, nLit, id)
					default:
						q = fmt.Sprintf(`DELETE FROM u WHERE id = %d`, id)
					}
					_, mine := d.Exec(ctx, q)
					_, theirs := trySQLiteScriptQuery(path, []string{q})
					history = append(history, q)
					if (mine == nil) != (theirs == nil) {
						from := len(history) - 12
						if from < 0 {
							from = 0
						}
						t.Fatalf("step %d: %s\n  cqlite error: %v\n  sqlite error: %v\n  preceding statements:\n    %s", step, q, mine, theirs, strings.Join(history[from:], "\n    "))
					}
				}
				queries := []string{`SELECT id, code, n FROM u ORDER BY id, code`}
				got := runCustomDBFrom(t, d, queries)
				want := runSQLiteQueries(t, path, queries)
				if fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("final rows differ\n  cqlite: %v\n  sqlite: %v", got, want)
				}
			})
		}
	}
}

func runCustomDBFrom(t *testing.T, d *DB, queries []string) [][][]string {
	t.Helper()
	var out [][][]string
	for _, q := range queries {
		rows, err := d.Query(context.Background(), q)
		if err != nil {
			t.Fatal(err)
		}
		var res [][]string
		for r, ok := rows.Next(); ok; r, ok = rows.Next() {
			res = append(res, normalizeRow(r))
		}
		out = append(out, res)
	}
	return out
}

func runSQLiteQueries(t *testing.T, path string, queries []string) [][][]string {
	t.Helper()
	var out [][][]string
	for _, q := range queries {
		raw := runSQLiteQuery(t, path, q)
		if raw == "" {
			out = append(out, nil)
			continue
		}
		var res [][]string
		for _, line := range strings.Split(strings.TrimSuffix(raw, "\n"), "\n") {
			res = append(res, canonSQLiteCells(strings.Split(line, "\t")))
		}
		out = append(out, res)
	}
	return out
}
