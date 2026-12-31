package cqlite

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const sidecarTestRows = 6000 // above sidecarMinRows

func copyDir(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(p string, e os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, p)
		if e.IsDir() {
			return os.MkdirAll(filepath.Join(dst, rel), 0o755)
		}
		in, err := os.Open(p)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.Create(filepath.Join(dst, rel))
		if err != nil {
			return err
		}
		defer out.Close()
		_, err = io.Copy(out, in)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func sidecarFiles(t *testing.T, dir string) []string {
	t.Helper()
	m, _ := filepath.Glob(filepath.Join(dir, "itree_*.cqx"))
	return m
}

func scExec(t *testing.T, d *DB, q string, args ...any) {
	t.Helper()
	if _, err := d.Exec(context.Background(), q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

// openWithSidecar opens dir with sidecars on or off (the switch is read while
// the tables load) under the given row memory limit.
func openWithSidecar(t *testing.T, dir string, on bool, limit int64) *DB {
	t.Helper()
	if on {
		t.Setenv("CQLITE_DISABLE_INDEX_SIDECAR", "")
	} else {
		t.Setenv("CQLITE_DISABLE_INDEX_SIDECAR", "1")
	}
	d, err := Open(dir, Options{MemoryLimit: limit})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("CQLITE_DISABLE_INDEX_SIDECAR", "")
	return d
}

// buildSidecarFixture creates a table with every kind of index, NULLs,
// duplicates, deleted rows and (deltaRounds > 0) delta checkpoint segments.
func buildSidecarFixture(t *testing.T, dir string, deltaRounds int) {
	t.Helper()
	ctx := context.Background()
	d, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	scExec(t, d, `CREATE TABLE s (id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL, u TEXT UNIQUE, pad TEXT)`)
	scExec(t, d, `CREATE INDEX s_a ON s(a)`)
	scExec(t, d, `CREATE INDEX s_ab ON s(a, b DESC)`)
	scExec(t, d, `CREATE UNIQUE INDEX s_c ON s(c)`)
	scExec(t, d, `CREATE INDEX s_p ON s(b) WHERE a > 50`)
	scExec(t, d, `CREATE INDEX s_e ON s(lower(b))`)
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < sidecarTestRows; i++ {
		var a any = int64(i % 97)
		if i%17 == 0 {
			a = nil
		}
		if _, err := tx.Exec(ctx, `INSERT INTO s VALUES (?,?,?,?,?,?)`, int64(i), a,
			fmt.Sprintf("N%d", i%503), float64(i)/2, fmt.Sprintf("u%d", i), strings.Repeat("x", 40)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	scExec(t, d, `DELETE FROM s WHERE id % 11 = 3`) // deleted rows, so positions are non-trivial
	scExec(t, d, `UPDATE s SET a = a + 1000 WHERE id % 29 = 5`)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	for r := 0; r < deltaRounds; r++ {
		d, err = Open(dir, Options{})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 40; i++ {
			id := sidecarTestRows + r*100 + i
			scExec(t, d, `INSERT INTO s VALUES (?,?,?,?,?,?)`, int64(id), int64(id%97), fmt.Sprintf("N%d", id%503), float64(id)/2, fmt.Sprintf("u%d", id), "d")
		}
		scExec(t, d, `UPDATE s SET b = 'Z' || id WHERE id % 500 = ?`, int64(r))
		scExec(t, d, `DELETE FROM s WHERE id = ?`, int64(100+r))
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

var sidecarQueries = []string{
	`SELECT id FROM s WHERE a = 5 ORDER BY id`,
	`SELECT id FROM s WHERE a = 1005 ORDER BY id`,
	`SELECT id, a FROM s WHERE a BETWEEN 10 AND 12 ORDER BY id`,
	`SELECT id FROM s WHERE a = 7 AND b = 'N7' ORDER BY id`,
	`SELECT id FROM s WHERE a IS NULL ORDER BY id`,
	`SELECT id FROM s WHERE c = 1500.5`,
	`SELECT id FROM s WHERE c > 2990 ORDER BY c`,
	`SELECT id FROM s WHERE u = 'u77'`,
	`SELECT id FROM s WHERE u IN ('u1','u2','u3','u4','u6001')`,
	`SELECT id FROM s WHERE b = 'N9' AND a > 50 ORDER BY id`,
	`SELECT id FROM s WHERE lower(b) = 'n9' ORDER BY id`,
	`SELECT id, a, b FROM s ORDER BY a, b DESC, id LIMIT 40`,
	`SELECT a, count(*) FROM s GROUP BY a ORDER BY a`,
	`SELECT count(*), sum(c), min(id), max(id) FROM s`,
	`SELECT x.id, y.id FROM s x JOIN s y ON y.a = x.a WHERE x.id < 20 AND y.id < 300 ORDER BY x.id, y.id`,
}

// sidecarProbeAll looks up every key of every index and folds the answers into
// a digest, so a single missing or misplaced index entry changes the snapshot.
func sidecarProbeAll(t *testing.T, d *DB) string {
	t.Helper()
	if testing.Short() {
		return "short"
	}
	ctx := context.Background()
	h := sha256.New()
	one := func(q string, args ...any) {
		got, err := queryAllString(t, d, ctx, q, args...)
		fmt.Fprintf(h, "%s|%v|%s\n", q, args, got)
		if err != nil {
			fmt.Fprintf(h, "err=%v\n", err)
		}
	}
	// A leaf holds a few dozen keys, so a stride of 4 still touches every leaf.
	for i := 0; i < sidecarTestRows+400; i += 4 {
		one(`SELECT id FROM s WHERE u = ?`, fmt.Sprintf("u%d", i))
		one(`SELECT id FROM s WHERE c = ?`, float64(i)/2)
	}
	for a := -1; a < 1100; a++ {
		one(`SELECT id FROM s WHERE a = ? ORDER BY id`, int64(a))
	}
	for n := 0; n < 520; n += 2 {
		b := fmt.Sprintf("N%d", n)
		one(`SELECT id FROM s WHERE a = 7 AND b = ? ORDER BY id`, b)
		one(`SELECT id FROM s WHERE a > 50 AND b = ? ORDER BY id`, b)
		one(`SELECT id FROM s WHERE lower(b) = ? ORDER BY id`, strings.ToLower(b))
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

// sidecarSnapshotFull adds the exhaustive probe to the quick snapshot.
func sidecarSnapshotFull(t *testing.T, d *DB) string {
	t.Helper()
	return sidecarProbeAll(t, d) + "\n" + sidecarSnapshot(t, d)
}

// sidecarTreeDump returns every entry of every runtime index tree of table
// "s", byte for byte, in key order. Querying first makes sure the runtime
// (and so the trees) exists.
func sidecarTreeDump(t *testing.T, d *DB) map[string][]string {
	t.Helper()
	sidecarSnapshot(t, d)
	d.mu.Lock()
	defer d.mu.Unlock()
	data := d.state.Tables["s"]
	if data == nil || data.indexes == nil {
		t.Fatal("table s has no runtime indexes")
	}
	out := map[string][]string{}
	for name, tr := range data.indexes {
		var entries []string
		tr.ViewScan(nil, nil, func(k, v []byte) bool {
			entries = append(entries, fmt.Sprintf("%x=%x", k, v))
			return true
		})
		out[name] = entries
	}
	return out
}

func compareTreeDumps(t *testing.T, got, want map[string][]string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("index count %d vs %d", len(got), len(want))
	}
	for name, w := range want {
		g := got[name]
		if len(g) != len(w) {
			t.Fatalf("index %s: %d entries from the sidecar, %d rebuilt", name, len(g), len(w))
		}
		for i := range w {
			if g[i] != w[i] {
				t.Fatalf("index %s entry %d: sidecar %s, rebuilt %s", name, i, g[i], w[i])
			}
		}
	}
}

func sidecarSnapshot(t *testing.T, d *DB) string {
	t.Helper()
	var b strings.Builder
	for _, q := range sidecarQueries {
		got, err := queryAllString(t, d, context.Background(), q)
		fmt.Fprintf(&b, "## %s\n%s err=%v\n", q, got, err)
	}
	got, err := queryAllString(t, d, context.Background(), `SELECT * FROM s ORDER BY id`)
	fmt.Fprintf(&b, "## dump\n%s err=%v\n", got, err)
	return b.String()
}

func firstDiff(a, b string) string {
	la, lb := strings.Split(a, "\n"), strings.Split(b, "\n")
	q := ""
	for i := 0; i < len(la) && i < len(lb); i++ {
		if strings.HasPrefix(la[i], "## ") {
			q = la[i]
		}
		if la[i] != lb[i] {
			return fmt.Sprintf("%s\n  with sidecar: %.200s\n  rebuilt:      %.200s", q, la[i], lb[i])
		}
	}
	return fmt.Sprintf("length differs: %d vs %d lines", len(la), len(lb))
}

// The same database opened with and without sidecars must answer every
// query, and every write, identically.
func TestIndexSidecarMatchesRebuild(t *testing.T) {
	for _, tc := range []struct {
		name   string
		deltas int
		limit  int64
	}{
		{"single-segment", 0, 0},
		{"single-segment-limited", 0, 1 << 20},
		{"delta-segments", 2, 0},
		{"delta-segments-limited", 2, 1 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := filepath.Join(t.TempDir(), "base")
			buildSidecarFixture(t, base, tc.deltas)

			// Building the fixture may itself have left sidecars for earlier
			// segment lists; start from a directory with none.
			for _, f := range sidecarFiles(t, base) {
				os.Remove(f)
			}
			dirA, dirB := filepath.Join(t.TempDir(), "a"), filepath.Join(t.TempDir(), "b")
			copyDir(t, base, dirA)
			copyDir(t, base, dirB)

			// First open: no file yet, so the trees are built and the file is
			// written behind.
			d := openWithSidecar(t, dirA, true, tc.limit)
			first := sidecarSnapshotFull(t, d)
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
			if got := len(sidecarFiles(t, dirA)); got != 1 {
				t.Fatalf("after first open there are %d sidecar files, want 1", got)
			}

			// Second open must use it.
			loads := sidecarLoads.Load()
			a := openWithSidecar(t, dirA, true, tc.limit)
			b := openWithSidecar(t, dirB, false, tc.limit)
			// a and b are reopened below, so close whatever they hold last.
			defer func() { a.Close(); b.Close() }()
			sa := sidecarSnapshotFull(t, a)
			if sidecarLoads.Load() != loads+1 {
				t.Fatalf("second open did not load the sidecar (loads %d -> %d)", loads, sidecarLoads.Load())
			}
			compareTreeDumps(t, sidecarTreeDump(t, a), sidecarTreeDump(t, b))
			sb := sidecarSnapshotFull(t, b)
			if sa != sb {
				t.Fatalf("results differ:\n%s", firstDiff(sa, sb))
			}
			if first != sb {
				t.Fatalf("first open differs from rebuild:\n%s", firstDiff(first, sb))
			}

			// Writes on top of loaded trees: same statements, same outcomes.
			stmts := []string{
				`INSERT INTO s VALUES (90001, 5, 'N5', 77777.5, 'u90001', 'p')`,
				`INSERT INTO s VALUES (90002, 5, 'N5', 1500.5, 'u90002', 'p')`, // duplicate c
				`INSERT INTO s VALUES (90003, 6, 'N6', 77778.5, 'u77', 'p')`,   // duplicate u
				`UPDATE s SET a = 5 WHERE id = 1`,
				`UPDATE s SET c = c + 100000 WHERE id < 40`,
				`UPDATE s SET b = 'N9' WHERE id BETWEEN 100 AND 130`,
				`DELETE FROM s WHERE a = 7`,
				`DELETE FROM s WHERE id > 5900`,
				`INSERT INTO s VALUES (90010, NULL, 'N9', 88888.5, 'u90010', 'p') ON CONFLICT(id) DO NOTHING`,
				`INSERT INTO s SELECT id + 200000, a, b, c + 1000000, 'x' || id, pad FROM s WHERE id < 300`,
			}
			for _, q := range stmts {
				_, ea := a.Exec(context.Background(), q)
				_, eb := b.Exec(context.Background(), q)
				if (ea == nil) != (eb == nil) {
					t.Fatalf("%s: sidecar err=%v, rebuilt err=%v", q, ea, eb)
				}
				if ea != nil && ea.Error() != eb.Error() {
					t.Fatalf("%s: errors differ: %v vs %v", q, ea, eb)
				}
				if sa, sb := sidecarSnapshot(t, a), sidecarSnapshot(t, b); sa != sb {
					t.Fatalf("after %q results differ:\n%s", q, firstDiff(sa, sb))
				}
			}

			// And across another close and reopen of both.
			if err := a.Close(); err != nil {
				t.Fatal(err)
			}
			if err := b.Close(); err != nil {
				t.Fatal(err)
			}
			a = openWithSidecar(t, dirA, true, tc.limit)
			b = openWithSidecar(t, dirB, false, tc.limit)
			if sa, sb := sidecarSnapshotFull(t, a), sidecarSnapshotFull(t, b); sa != sb {
				t.Fatalf("after reopen results differ:\n%s", firstDiff(sa, sb))
			}
		})
	}
}

// Damaged, truncated, stale or foreign sidecars are ignored, never trusted,
// and the next open repairs them.
func TestIndexSidecarRejectsBadFiles(t *testing.T) {
	base := filepath.Join(t.TempDir(), "base")
	buildSidecarFixture(t, base, 0)
	ref := filepath.Join(t.TempDir(), "ref")
	copyDir(t, base, ref)
	d := openWithSidecar(t, ref, false, 0)
	want := sidecarSnapshot(t, d)
	d.Close()

	// Produce a good sidecar once.
	good := filepath.Join(t.TempDir(), "good")
	copyDir(t, base, good)
	for _, f := range sidecarFiles(t, good) {
		os.Remove(f)
	}
	d = openWithSidecar(t, good, true, 0)
	sidecarSnapshot(t, d) // the trees (and so the file) are built by the first query
	d.Close()
	files := sidecarFiles(t, good)
	if len(files) != 1 {
		t.Fatalf("sidecar files = %v", files)
	}
	goodBytes, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.Base(files[0])

	corrupt := map[string]func([]byte) []byte{
		"flip-header":    func(b []byte) []byte { b[20] ^= 0xff; return b },
		"flip-body":      func(b []byte) []byte { b[len(b)/2] ^= 0x01; return b },
		"flip-directory": func(b []byte) []byte { b[len(b)-60] ^= 0x01; return b },
		"flip-footer":    func(b []byte) []byte { b[len(b)-30] ^= 0x01; return b },
		"truncate":       func(b []byte) []byte { return b[:len(b)/2] },
		"empty":          func(b []byte) []byte { return nil },
		"garbage": func(b []byte) []byte {
			return []byte("not a sidecar at all, but long enough to pass a size check ........................")
		},
	}
	for label, mutate := range corrupt {
		t.Run(label, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "db")
			copyDir(t, base, dir)
			if err := os.WriteFile(filepath.Join(dir, name), mutate(append([]byte(nil), goodBytes...)), 0o600); err != nil {
				t.Fatal(err)
			}
			fb := sidecarFallbacks.Load()
			d := openWithSidecar(t, dir, true, 1<<20)
			if got := sidecarSnapshot(t, d); got != want {
				t.Fatalf("results differ with a %s sidecar:\n%s", label, firstDiff(got, want))
			}
			d.Close()
			if sidecarFallbacks.Load() != fb+1 {
				t.Fatalf("fallbacks %d -> %d, want one more", fb, sidecarFallbacks.Load())
			}
			// Self-healing: the rebuild wrote a valid file, so the next open loads it.
			loads := sidecarLoads.Load()
			d = openWithSidecar(t, dir, true, 1<<20)
			defer d.Close()
			if got := sidecarSnapshot(t, d); got != want {
				t.Fatalf("results differ after repair:\n%s", firstDiff(got, want))
			}
			if sidecarLoads.Load() != loads+1 {
				t.Fatalf("repaired sidecar was not used (loads %d -> %d)", loads, sidecarLoads.Load())
			}
		})
	}

	t.Run("schema-changed", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "db")
		copyDir(t, good, dir) // has a valid sidecar
		d := openWithSidecar(t, dir, true, 0)
		scExec(t, d, `CREATE INDEX s_new ON s(b, c)`) // fingerprint no longer matches
		scExec(t, d, `DROP INDEX s_e`)
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		d = openWithSidecar(t, dir, true, 0)
		defer d.Close()
		if got, err := queryAllString(t, d, context.Background(), `SELECT id FROM s WHERE b = 'N5' AND c > 1000 ORDER BY id`); err != nil || got == "" {
			t.Fatalf("query on new index: %q, %v", got, err)
		}
		ref2 := filepath.Join(t.TempDir(), "ref2")
		copyDir(t, dir, ref2)
		r := openWithSidecar(t, ref2, false, 0)
		defer r.Close()
		if a, b := sidecarSnapshot(t, d), sidecarSnapshot(t, r); a != b {
			t.Fatalf("results differ after schema change:\n%s", firstDiff(a, b))
		}
	})
}

// Changes replayed from the WAL before the first query make the table differ
// from its segments, so the sidecar must not be used.
func TestIndexSidecarSkippedAfterWALReplay(t *testing.T) {
	base := filepath.Join(t.TempDir(), "base")
	buildSidecarFixture(t, base, 0)
	live := filepath.Join(t.TempDir(), "live")
	copyDir(t, base, live)
	d := openWithSidecar(t, live, true, 0)
	sidecarSnapshot(t, d)
	d.Close() // sidecar now exists

	d = openWithSidecar(t, live, true, 0)
	defer d.Close()
	scExec(t, d, `INSERT INTO s VALUES (95000, 3, 'N3', 95000.5, 'u95000', 'wal')`)
	scExec(t, d, `UPDATE s SET a = 3, b = 'N3' WHERE id = 5000`)
	scExec(t, d, `DELETE FROM s WHERE id = 4000`)
	crashed := filepath.Join(t.TempDir(), "crashed")
	copyDir(t, live, crashed) // files as a killed process would leave them: WAL not checkpointed

	loads := sidecarLoads.Load()
	c := openWithSidecar(t, crashed, true, 0)
	defer c.Close()
	got := sidecarSnapshot(t, c)
	want := sidecarSnapshot(t, d)
	if got != want {
		t.Fatalf("recovered database differs:\n%s", firstDiff(got, want))
	}
	if sidecarLoads.Load() != loads {
		t.Fatal("sidecar was used although the WAL had changed the table")
	}
}

// Sidecars of dropped tables and stale temp files are swept at checkpoint.
func TestIndexSidecarSweep(t *testing.T) {
	base := filepath.Join(t.TempDir(), "base")
	buildSidecarFixture(t, base, 0)
	d := openWithSidecar(t, base, true, 0)
	sidecarSnapshot(t, d)
	if len(sidecarFiles(t, base)) == 0 {
		t.Fatal("no sidecar written")
	}
	// Orphans: a dropped table's file, a fresh and a stale temp file.
	orphan := filepath.Join(base, "itree_gone_123_abcdef.cqx")
	fresh := filepath.Join(base, ".itree-fresh.tmp")
	stale := filepath.Join(base, ".itree-stale.tmp")
	for _, p := range []string{orphan, fresh, stale} {
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(stale, old, old); err != nil {
		t.Fatal(err)
	}
	scExec(t, d, `INSERT INTO s VALUES (99999, 1, 'N1', 99999.5, 'u99999', 'p')`)
	if err := d.Close(); err != nil { // checkpoints
		t.Fatal(err)
	}
	if fileExists(orphan) {
		t.Error("sidecar of a dropped table survived the checkpoint")
	}
	if fileExists(stale) {
		t.Error("stale temp file survived")
	}
	if !fileExists(fresh) {
		t.Error("a fresh temp file (maybe another process's) was removed")
	}
	if len(sidecarFiles(t, base)) == 0 {
		t.Error("the live table's sidecar was swept")
	}
}
