package cqlite

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBranchDiffAndMerge(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE products (id INTEGER PRIMARY KEY, name TEXT, price INTEGER)`)
	d.Exec(ctx, `INSERT INTO products VALUES (1,'a',10),(2,'b',20),(3,'c',30),(4,'d',40)`)

	br, err := d.CreateBranch(ctx, "dev")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.CreateBranch(ctx, "dev"); err == nil {
		t.Fatal("duplicate branch")
	}
	if names, _ := d.Branches(ctx); fmt.Sprint(names) != "[dev]" {
		t.Fatalf("branches %v", names)
	}
	// The branch changes: update 1, delete 2, insert 5, update 4 (conflict later), new table.
	br.DB.Exec(ctx, `UPDATE products SET price = 11 WHERE id = 1`)
	br.DB.Exec(ctx, `DELETE FROM products WHERE id = 2`)
	br.DB.Exec(ctx, `INSERT INTO products VALUES (5,'e',50)`)
	br.DB.Exec(ctx, `UPDATE products SET price = 41 WHERE id = 4`)
	br.DB.Exec(ctx, `CREATE TABLE tags (id INTEGER PRIMARY KEY, t TEXT)`)
	br.DB.Exec(ctx, `INSERT INTO tags VALUES (1,'new')`)
	// Main moves on independently.
	d.Exec(ctx, `UPDATE products SET price = 31 WHERE id = 3`)
	d.Exec(ctx, `UPDATE products SET price = 42 WHERE id = 4`)

	// Branch isolation.
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM products`); v != int64(4) {
		t.Fatalf("branch leaked into main: %v", v)
	}
	diff, err := br.Diff(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if i, u, dl := diff.Counts(); i != 2 || u != 2 || dl != 1 {
		t.Fatalf("diff counts %d %d %d: %+v", i, u, dl, diff.Changes)
	}
	if len(diff.SchemaChanges) != 1 {
		t.Fatalf("schema %v", diff.SchemaChanges)
	}
	// Manual: conflict on row 4 aborts everything.
	res, err := br.Merge(ctx, d, ConflictManual)
	if err != nil || len(res.Conflicts) != 1 || res.Applied != 0 || res.Conflicts[0].Table != "products" {
		t.Fatalf("manual merge: %v %+v", err, res)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT price FROM products WHERE id = 1`); v != int64(10) {
		t.Fatal("manual merge applied changes")
	}
	// Ours: non-conflicting changes land, row 4 keeps main's value.
	res, err = br.Merge(ctx, d, ConflictOurs)
	if err != nil || res.Applied == 0 {
		t.Fatalf("ours merge: %v %+v", err, res)
	}
	got := mustRows(t, d, ctx, `SELECT id, price FROM products ORDER BY id`)
	if fmt.Sprint(got) != "[[1 11] [3 31] [4 42] [5 50]]" {
		t.Fatalf("after merge: %v", got)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT t FROM tags WHERE id = 1`); v != "new" {
		t.Fatalf("new table: %v", v)
	}
	// A second merge has nothing left to carry.
	res, err = br.Merge(ctx, d, ConflictManual)
	if err != nil || res.Applied != 0 || len(res.Conflicts) != 0 {
		t.Fatalf("second merge: %v %+v", err, res)
	}
	// Theirs resolves conflicts for new changes.
	br.DB.Exec(ctx, `UPDATE products SET price = 100 WHERE id = 3`)
	d.Exec(ctx, `UPDATE products SET price = 200 WHERE id = 3`)
	res, _ = br.Merge(ctx, d, ConflictTheirs)
	if len(res.Conflicts) != 1 {
		t.Fatalf("expected a reported conflict: %+v", res)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT price FROM products WHERE id = 3`); v != int64(100) {
		t.Fatalf("theirs: %v", v)
	}
	// Reopen and drop.
	br.DB.Close()
	br2, err := d.OpenBranch(ctx, "dev")
	if err != nil {
		t.Fatal(err)
	}
	if v, _, _ := br2.DB.queryOne(ctx, `SELECT count(*) FROM products`); v != int64(4) {
		t.Fatalf("reopened branch: %v", v)
	}
	if err := d.DropBranch(ctx, br2); err != nil {
		t.Fatal(err)
	}
	if names, _ := d.Branches(ctx); len(names) != 0 {
		t.Fatalf("branches after drop: %v", names)
	}
}

func TestBranchSharesUnchangedFilesAndStaysIsolated(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	d, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	d.Exec(ctx, `CREATE TABLE big (id INTEGER PRIMARY KEY, v TEXT)`)
	d.Exec(ctx, `CREATE TABLE small (id INTEGER PRIMARY KEY, v TEXT)`)
	tx, _ := d.Begin(ctx, TxOptions{})
	for i := 1; i <= 3000; i++ {
		tx.Exec(ctx, `INSERT INTO big VALUES (?, ?)`, int64(i), strings.Repeat("x", 200))
	}
	tx.Commit()
	d.Exec(ctx, `INSERT INTO small VALUES (1, 'one')`)
	if err := d.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}

	br, err := d.CreateBranch(ctx, "cow")
	if err != nil {
		t.Fatal(err)
	}
	defer br.DB.Close()

	// The big table's segment is one inode in both directories.
	shared, copied := 0, 0
	branchData := filepath.Join(d.branchRoot(), "cow", "data")
	entries, _ := os.ReadDir(branchData)
	for _, e := range entries {
		a, errA := os.Stat(filepath.Join(dir, e.Name()))
		b, errB := os.Stat(filepath.Join(branchData, e.Name()))
		if errA == nil && errB == nil && os.SameFile(a, b) {
			shared++
		} else {
			copied++
		}
	}
	if shared == 0 {
		t.Fatalf("no files are shared between the database and its branch (copied %d)", copied)
	}
	hashShared := func() map[string]string {
		out := map[string]string{}
		for _, e := range entries {
			a, _ := os.Stat(filepath.Join(dir, e.Name()))
			b, _ := os.Stat(filepath.Join(branchData, e.Name()))
			if a != nil && b != nil && os.SameFile(a, b) {
				data, _ := os.ReadFile(filepath.Join(dir, e.Name()))
				out[e.Name()] = fmt.Sprintf("%x", sha256.Sum256(data))
			}
		}
		return out
	}
	before := hashShared()

	// Diverge heavily on both sides, with enough checkpoints to force segment compaction.
	for round := 0; round < 12; round++ {
		d.Exec(ctx, `UPDATE big SET v = ? WHERE id = ?`, fmt.Sprint("main", round), int64(round+1))
		d.Exec(ctx, `INSERT INTO small VALUES (?, 'm')`, int64(100+round))
		br.DB.Exec(ctx, `UPDATE big SET v = ? WHERE id = ?`, fmt.Sprint("branch", round), int64(round+500))
		br.DB.Exec(ctx, `DELETE FROM small WHERE id = 1`)
		br.DB.Exec(ctx, `INSERT INTO small VALUES (?, 'b')`, int64(200+round))
		d.Checkpoint(ctx)
		br.DB.Checkpoint(ctx)
	}
	// Segment files that existed at the fork were never modified.
	for name, sum := range before {
		for _, root := range []string{dir, branchData} {
			if data, err := os.ReadFile(filepath.Join(root, name)); err == nil {
				if got := fmt.Sprintf("%x", sha256.Sum256(data)); got != sum {
					t.Fatalf("shared file %s was modified in %s", name, root)
				}
			}
		}
	}
	check := func(label string, db *DB, wantBig, wantSmall string) {
		t.Helper()
		got := fmt.Sprint(mustRows(t, db, ctx, `SELECT v FROM big WHERE id IN (1, 500) ORDER BY id`))
		if got != wantBig {
			t.Errorf("%s big: %s want %s", label, got, wantBig)
		}
		if got := fmt.Sprint(mustRows(t, db, ctx, `SELECT count(*), min(id) FROM small`)); got != wantSmall {
			t.Errorf("%s small: %s want %s", label, got, wantSmall)
		}
	}
	xs := strings.Repeat("x", 200)
	check("main", d, fmt.Sprintf("[[main0] [%s]]", xs), "[[13 1]]")
	check("branch", br.DB, fmt.Sprintf("[[%s] [branch0]]", xs), "[[12 200]]")

	// Both survive a restart.
	br.DB.Close()
	d.Close()
	d2, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	check("main reopened", d2, fmt.Sprintf("[[main0] [%s]]", xs), "[[13 1]]")
	b2, err := d2.OpenBranch(ctx, "cow")
	if err != nil {
		t.Fatal(err)
	}
	defer b2.DB.Close()
	check("branch reopened", b2.DB, fmt.Sprintf("[[%s] [branch0]]", xs), "[[12 200]]")
	// And the merge still works on top of shared storage.
	res, err := b2.Merge(ctx, d2, ConflictManual)
	if err != nil || len(res.Conflicts) != 0 {
		t.Fatalf("merge: %v %+v", err, res)
	}
	check("merged", d2, fmt.Sprintf("[[main0] [branch0]]"), "[[24 100]]")
}

// ALTER TABLE does not rewrite the stored CREATE text, so a branch that only
// adds a column must still be reported as a schema change.
func TestBranchDiffSeesAlterTableColumn(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE products (id INTEGER PRIMARY KEY, name TEXT)`)
	d.Exec(ctx, `INSERT INTO products VALUES (1,'a')`)
	br, err := d.CreateBranch(ctx, "migrate")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := br.DB.Exec(ctx, `ALTER TABLE products ADD COLUMN slug TEXT`); err != nil {
		t.Fatal(err)
	}
	diff, err := br.Diff(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(diff.SchemaChanges) != 1 || diff.SchemaChanges[0] != "table changed: products" {
		t.Fatalf("schema changes = %v, want the added column reported", diff.SchemaChanges)
	}
}

func TestDropBranchRemovesEmptyRoot(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY)`)
	a, err := d.CreateBranch(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	b, err := d.CreateBranch(ctx, "b")
	if err != nil {
		t.Fatal(err)
	}
	if err := d.DropBranch(ctx, a); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(d.branchRoot()); err != nil {
		t.Fatalf("root removed while branch b still lives in it: %v", err)
	}
	if err := d.DropBranch(ctx, b); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(d.branchRoot()); !os.IsNotExist(err) {
		t.Fatalf("empty branches root left behind: %v", err)
	}
}

func TestBranchMergeCombinesDifferentColumns(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE products (sku TEXT PRIMARY KEY, price INTEGER, stock INTEGER)`)
	d.Exec(ctx, `INSERT INTO products VALUES ('a', 100, 10), ('b', 200, 20)`)
	br, err := d.CreateBranch(ctx, "sale")
	if err != nil {
		t.Fatal(err)
	}
	br.DB.Exec(ctx, `UPDATE products SET price = 80 WHERE sku = 'a'`)  // branch: price
	br.DB.Exec(ctx, `UPDATE products SET price = 150 WHERE sku = 'b'`) // branch: price
	d.Exec(ctx, `UPDATE products SET stock = 7 WHERE sku = 'a'`)       // main: a different column
	d.Exec(ctx, `UPDATE products SET price = 210 WHERE sku = 'b'`)     // main: the same column, different value

	// Whole-row detection reports both rows.
	res, err := br.MergeRows(ctx, d, ConflictManual)
	if err != nil || len(res.Conflicts) != 2 {
		t.Fatalf("row-level: err=%v conflicts=%d, want 2", err, len(res.Conflicts))
	}
	// Column-level detection only reports the column both sides changed.
	res, err = br.Merge(ctx, d, ConflictManual)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Conflicts) != 1 || res.Conflicts[0].Key != `["b"]` {
		t.Fatalf("column-level conflicts = %+v, want only b", res.Conflicts)
	}
	res, err = br.Merge(ctx, d, ConflictOurs)
	if err != nil {
		t.Fatal(err)
	}
	rows, _ := d.Query(ctx, `SELECT sku, price, stock FROM products ORDER BY sku`)
	var got [][]any
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		got = append(got, append([]any(nil), r...))
	}
	want := [][]any{{"a", int64(80), int64(7)}, {"b", int64(210), int64(20)}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("merged = %v, want %v (a: branch price + main stock; b: main kept)", got, want)
	}
}

func TestBranchExpiry(t *testing.T) {
	d, ctx := memDB(t)
	now := time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)
	SetClock(func() time.Time { return now })
	defer SetClock(nil)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`)
	d.Exec(ctx, `INSERT INTO t VALUES (1, 'live')`)

	keep, err := d.CreateBranch(ctx, "keep") // never expires
	if err != nil {
		t.Fatal(err)
	}
	demo, err := d.CreateBranchWithOptions(ctx, "demo", BranchOptions{TTL: 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	fixed, err := d.CreateBranchWithOptions(ctx, "fixed", BranchOptions{ExpiresAt: now.Add(72 * time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	demoDir := demo.dir
	keep.DB.Close()
	demo.DB.Close()
	fixed.DB.Close()

	infos, _ := d.BranchInfos(ctx)
	if len(infos) != 3 || infos[0].Name != "demo" || !infos[0].Expires.Equal(now.Add(24*time.Hour)) || infos[0].Expired || !infos[2].Expires.IsZero() {
		t.Fatalf("infos = %+v", infos)
	}

	// Within the TTL everything opens.
	now = now.Add(23 * time.Hour)
	if names, _ := d.Branches(ctx); len(names) != 3 {
		t.Fatalf("branches = %v", names)
	}
	// Extending moves the deadline from now.
	if err := d.ExtendBranch(ctx, "demo", 2*time.Hour); err != nil {
		t.Fatal(err)
	}
	now = now.Add(90 * time.Minute) // past the original deadline, inside the extension
	if b, err := d.OpenBranch(ctx, "demo"); err != nil {
		t.Fatalf("extended branch should open: %v", err)
	} else {
		b.DB.Close()
	}

	// Past the deadline: hidden from listings and gone when opened.
	now = now.Add(2 * time.Hour)
	if names, _ := d.Branches(ctx); fmt.Sprint(names) != "[fixed keep]" {
		t.Fatalf("branches = %v, want the expired one hidden", names)
	}
	if _, err := d.OpenBranch(ctx, "demo"); !errors.Is(err, ErrBranchExpired) {
		t.Fatalf("open expired = %v, want ErrBranchExpired", err)
	}
	if _, err := os.Stat(demoDir); !os.IsNotExist(err) {
		t.Fatalf("expired branch files left behind: %v", err)
	}
	// Its name is free again.
	if b, err := d.CreateBranchWithOptions(ctx, "demo", BranchOptions{TTL: time.Hour}); err != nil {
		t.Fatal(err)
	} else {
		b.DB.Close()
	}

	// Sweep and clear.
	now = now.Add(100 * time.Hour)
	if err := d.SetBranchExpiry(ctx, "keep", time.Time{}); err != nil { // clearing an unexpiring branch is fine
		t.Fatal(err)
	}
	removed, err := d.ExpireBranches(ctx)
	if err != nil || fmt.Sprint(removed) != "[demo fixed]" {
		t.Fatalf("removed = %v err=%v", removed, err)
	}
	if names, _ := d.Branches(ctx); fmt.Sprint(names) != "[keep]" {
		t.Fatalf("branches = %v", names)
	}
	// The source database is untouched.
	rows, _ := d.Query(ctx, `SELECT v FROM t`)
	if r, _ := rows.Next(); r[0] != "live" {
		t.Fatalf("live data = %v", r)
	}
	if err := d.SetBranchExpiry(ctx, "nope", now); err == nil {
		t.Fatal("expected an error for an unknown branch")
	}
}

func TestBranchJanitor(t *testing.T) {
	d, ctx := memDB(t)
	now := time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)
	SetClock(func() time.Time { return now })
	defer SetClock(nil)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY)`)
	b, err := d.CreateBranchWithOptions(ctx, "tmp", BranchOptions{TTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	b.DB.Close()
	now = now.Add(2 * time.Hour)
	jctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- d.RunBranchJanitor(jctx, 5*time.Millisecond) }()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if infos, _ := d.BranchInfos(ctx); len(infos) == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if infos, _ := d.BranchInfos(ctx); len(infos) != 0 {
		t.Fatalf("janitor left %+v", infos)
	}
}

// A registry written before branches could expire has no expires column.
func TestBranchRegistryUpgrade(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY)`)
	d.Exec(ctx, `CREATE TABLE _cq_branches (name TEXT PRIMARY KEY, dir TEXT NOT NULL, created INTEGER)`)
	b, err := d.CreateBranch(ctx, "after_upgrade")
	if err != nil {
		t.Fatal(err)
	}
	b.DB.Close()
	if err := d.SetBranchExpiry(ctx, "after_upgrade", time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
}

func mergeFixture(t *testing.T) (*DB, context.Context, *Branch) {
	t.Helper()
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE p (id INTEGER PRIMARY KEY, name TEXT, price INTEGER)`)
	d.Exec(ctx, `INSERT INTO p VALUES (1,'a',10),(2,'b',20)`)
	br, err := d.CreateBranch(ctx, "b")
	if err != nil {
		t.Fatal(err)
	}
	return d, ctx, br
}

func rowsOf(d *DB, ctx context.Context, q string) string {
	rows, _ := d.Query(ctx, q)
	var out [][]any
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		out = append(out, append([]any(nil), r...))
	}
	return fmt.Sprint(out)
}

// A branch that rebuilt a table with a different primary key used to "merge"
// by deleting the target's rows under one key and failing to re-insert them
// under the other, leaving the table empty.
func TestBranchMergeRefusesPrimaryKeyChange(t *testing.T) {
	d, ctx, br := mergeFixture(t)
	for _, q := range []string{
		`CREATE TABLE p2 (name TEXT PRIMARY KEY, id INTEGER, price INTEGER)`,
		`INSERT INTO p2 SELECT name, id, price FROM p`, `DROP TABLE p`, `ALTER TABLE p2 RENAME TO p`,
	} {
		if _, err := br.DB.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	res, err := br.Merge(ctx, d, ConflictTheirs)
	if err == nil || !strings.Contains(err.Error(), "primary key") {
		t.Fatalf("merge = %+v, %v; want a primary key error", res, err)
	}
	if got := rowsOf(d, ctx, `SELECT * FROM p ORDER BY id`); got != "[[1 a 10] [2 b 20]]" {
		t.Fatalf("target data changed by a refused merge: %s", got)
	}
}

func TestBranchMergeRefusesColumnChangesUntilTargetMigrated(t *testing.T) {
	for name, ddl := range map[string]string{
		"add":    `ALTER TABLE p ADD COLUMN slug TEXT`,
		"drop":   `ALTER TABLE p DROP COLUMN price`,
		"rename": `ALTER TABLE p RENAME COLUMN price TO cost`,
	} {
		d, ctx, br := mergeFixture(t)
		br.DB.Exec(ctx, ddl)
		br.DB.Exec(ctx, `UPDATE p SET name = 'changed' WHERE id = 1`)
		res, err := br.Merge(ctx, d, ConflictManual)
		if err == nil || !strings.Contains(err.Error(), "columns differ") {
			t.Fatalf("%s: err = %v, want a columns differ error", name, err)
		}
		if len(res.Schema) == 0 {
			t.Errorf("%s: schema change not reported: %+v", name, res)
		}
		if got := rowsOf(d, ctx, `SELECT * FROM p ORDER BY id`); got != "[[1 a 10] [2 b 20]]" {
			t.Fatalf("%s: target changed by a refused merge: %s", name, got)
		}
		// After the same migration is applied to the target, the row changes merge.
		if _, err := d.Exec(ctx, ddl); err != nil {
			t.Fatal(err)
		}
		res, err = br.Merge(ctx, d, ConflictManual)
		if err != nil || res.Applied == 0 {
			t.Fatalf("%s: merge after migrating the target = %+v, %v", name, res, err)
		}
		if got := rowsOf(d, ctx, `SELECT name FROM p WHERE id = 1`); got != "[[changed]]" {
			t.Fatalf("%s: row change not merged: %s", name, got)
		}
	}
}

func TestBranchIndexChangesAreReportedNotApplied(t *testing.T) {
	d, ctx, br := mergeFixture(t)
	br.DB.Exec(ctx, `CREATE INDEX p_name ON p(name)`)
	br.DB.Exec(ctx, `UPDATE p SET price = 11 WHERE id = 1`)
	diff, _ := br.Diff(ctx, nil)
	if fmt.Sprint(diff.SchemaChanges) != "[indexes changed: p]" {
		t.Fatalf("diff schema changes = %v", diff.SchemaChanges)
	}
	res, err := br.Merge(ctx, d, ConflictManual)
	if err != nil || res.Applied != 1 || len(res.Schema) != 1 || !strings.Contains(res.Schema[0], "indexes changed") {
		t.Fatalf("merge = %+v, %v", res, err)
	}
	if n := rowsOf(d, ctx, `SELECT count(*) FROM sqlite_schema WHERE name = 'p_name'`); n != "[[0]]" {
		t.Fatalf("index was applied to the target: %s", n)
	}
}

func TestBranchMergeNewTableAndDML(t *testing.T) {
	d, ctx, br := mergeFixture(t)
	br.DB.Exec(ctx, `CREATE TABLE q (id INTEGER PRIMARY KEY, v TEXT)`)
	br.DB.Exec(ctx, `INSERT INTO q VALUES (1, 'x')`)
	br.DB.Exec(ctx, `UPDATE p SET price = 1 WHERE id = 1`)
	br.DB.Exec(ctx, `DELETE FROM p WHERE id = 2`)
	br.DB.Exec(ctx, `INSERT INTO p VALUES (3, 'c', 30)`)
	res, err := br.Merge(ctx, d, ConflictManual)
	if err != nil || res.Applied != 4 {
		t.Fatalf("merge = %+v, %v", res, err)
	}
	if rowsOf(d, ctx, `SELECT * FROM p ORDER BY id`) != "[[1 a 1] [3 c 30]]" || rowsOf(d, ctx, `SELECT * FROM q`) != "[[1 x]]" {
		t.Fatalf("p=%s q=%s", rowsOf(d, ctx, `SELECT * FROM p ORDER BY id`), rowsOf(d, ctx, `SELECT * FROM q`))
	}
}

func applyOpts() MergeOptions { return MergeOptions{Policy: ConflictManual, ApplySchema: true} }

func TestMergeApplySchemaAddColumnAndIndex(t *testing.T) {
	d, ctx, br := mergeFixture(t)
	for _, q := range []string{
		`ALTER TABLE p ADD COLUMN slug TEXT DEFAULT 'none'`,
		`UPDATE p SET slug = 's' || id`,
		`CREATE INDEX p_name ON p(name)`,
		`CREATE UNIQUE INDEX p_slug ON p(slug)`,
		`INSERT INTO p VALUES (3, 'c', 30, 's3')`,
	} {
		if _, err := br.DB.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	d.Exec(ctx, `INSERT INTO p VALUES (9, 'main', 90)`) // the target keeps moving
	res, err := br.MergeWith(ctx, d, applyOpts())
	if err != nil {
		t.Fatalf("merge: %v", err)
	}
	if len(res.SchemaApplied) != 3 {
		t.Fatalf("applied = %v", res.SchemaApplied)
	}
	if got := rowsOf(d, ctx, `SELECT id, slug FROM p ORDER BY id`); got != "[[1 s1] [2 s2] [3 s3] [9 none]]" {
		t.Fatalf("rows = %s", got)
	}
	if got := rowsOf(d, ctx, `SELECT count(*) FROM sqlite_schema WHERE name IN ('p_name','p_slug')`); got != "[[2]]" {
		t.Fatalf("indexes on target = %s", got)
	}
	// The unique index is enforced on the target now.
	if _, err := d.Exec(ctx, `INSERT INTO p VALUES (10, 'x', 1, 's1')`); !isUnique(err) {
		t.Fatalf("unique index not enforced after the merge: %v", err)
	}
}

func TestMergeApplySchemaDropColumnIndexAndTable(t *testing.T) {
	d, ctx, br := mergeFixture(t)
	d.Exec(ctx, `CREATE TABLE gone (id INTEGER PRIMARY KEY, v TEXT)`)
	d.Exec(ctx, `INSERT INTO gone VALUES (1, 'x')`)
	d.Exec(ctx, `CREATE INDEX p_price ON p(price)`)
	br.DB.Close()
	d.DropBranch(ctx, br)
	br, err := d.CreateBranch(ctx, "b2") // fork after the setup so base has them
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`DROP INDEX p_price`, `ALTER TABLE p DROP COLUMN price`, `DROP TABLE gone`, `UPDATE p SET name = 'changed' WHERE id = 1`} {
		if _, err := br.DB.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	res, err := br.MergeWith(ctx, d, applyOpts())
	if err != nil {
		t.Fatalf("merge: %v", err)
	}
	if len(res.SchemaApplied) != 3 {
		t.Fatalf("applied = %v", res.SchemaApplied)
	}
	if got := rowsOf(d, ctx, `SELECT * FROM p WHERE id = 1`); got != "[[1 changed]]" {
		t.Fatalf("p = %s", got)
	}
	if got := rowsOf(d, ctx, `SELECT count(*) FROM sqlite_schema WHERE name IN ('gone','p_price')`); got != "[[0]]" {
		t.Fatalf("dropped objects remain: %s", got)
	}
}

func TestMergeApplySchemaRefusals(t *testing.T) {
	cases := map[string]struct {
		branch []string
		target []string
		want   string
	}{
		"rename looks like drop + add": {[]string{`ALTER TABLE p RENAME COLUMN price TO cost`}, nil, "rename"},
		"primary key rebuilt": {[]string{`CREATE TABLE p2 (name TEXT PRIMARY KEY, id INTEGER, price INTEGER)`,
			`INSERT INTO p2 SELECT name, id, price FROM p`, `DROP TABLE p`, `ALTER TABLE p2 RENAME TO p`}, nil, "primary key"},
		"dropped table changed on target": {[]string{`DROP TABLE p`}, []string{`UPDATE p SET price = 99 WHERE id = 1`}, "changed on the target"},
		"target dropped what branch kept": {[]string{`UPDATE p SET name = 'x' WHERE id = 1`}, []string{`ALTER TABLE p DROP COLUMN price`}, "columns"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			d, ctx, br := mergeFixture(t)
			for _, q := range c.branch {
				if _, err := br.DB.Exec(ctx, q); err != nil {
					t.Fatal(err)
				}
			}
			for _, q := range c.target {
				if _, err := d.Exec(ctx, q); err != nil {
					t.Fatal(err)
				}
			}
			before := rowsOf(d, ctx, `SELECT * FROM p ORDER BY id`)
			res, err := br.MergeWith(ctx, d, applyOpts())
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want one mentioning %q", err, c.want)
			}
			if len(res.SchemaApplied) != 0 {
				t.Fatalf("a refused merge reported applied changes: %v", res.SchemaApplied)
			}
			if after := rowsOf(d, ctx, `SELECT * FROM p ORDER BY id`); after != before {
				t.Fatalf("target changed by a refused merge: %s -> %s", before, after)
			}
		})
	}
}

// Schema changes and rows land together or not at all.
func TestMergeApplySchemaIsAtomic(t *testing.T) {
	d, ctx, br := mergeFixture(t)
	br.DB.Exec(ctx, `ALTER TABLE p ADD COLUMN slug TEXT`)
	br.DB.Exec(ctx, `CREATE TABLE q (id INTEGER PRIMARY KEY)`)
	br.DB.Exec(ctx, `UPDATE p SET name = 'changed' WHERE id = 1`)
	br.DB.Exec(ctx, `CREATE UNIQUE INDEX p_name ON p(name)`) // fine on the branch ('changed', 'b')
	// The target has a row the unique index cannot accommodate: 'b' twice. That
	// only surfaces when the index is built, after the column, table and rows.
	d.Exec(ctx, `INSERT INTO p VALUES (9, 'b', 90)`)
	_, err := br.MergeWith(ctx, d, applyOpts())
	if err == nil {
		t.Fatal("expected the merge to fail")
	}
	if got := rowsOf(d, ctx, `SELECT name FROM p ORDER BY id`); got != "[[a] [b] [b]]" {
		t.Fatalf("rows changed although the merge failed: %s", got)
	}
	if got := rowsOf(d, ctx, `SELECT count(*) FROM pragma_table_info('p') WHERE name = 'slug'`); got != "[[0]]" {
		t.Fatalf("the column was added although the merge failed: %s", got)
	}
	if got := rowsOf(d, ctx, `SELECT count(*) FROM sqlite_schema WHERE name IN ('q', 'p_name')`); got != "[[0]]" {
		t.Fatalf("the new table or index exists although the merge failed: %s", got)
	}
}

func TestMergeApplySchemaNewTableKeepsItsIndexes(t *testing.T) {
	d, ctx, br := mergeFixture(t)
	br.DB.Exec(ctx, `CREATE TABLE q (id INTEGER PRIMARY KEY, v TEXT)`)
	br.DB.Exec(ctx, `CREATE UNIQUE INDEX q_v ON q(v)`)
	br.DB.Exec(ctx, `INSERT INTO q VALUES (1, 'x')`)
	if _, err := br.MergeWith(ctx, d, applyOpts()); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `INSERT INTO q VALUES (2, 'x')`); !isUnique(err) {
		t.Fatalf("the new table's unique index did not come along: %v", err)
	}
}

func TestMergeWithoutApplySchemaReportsDroppedTables(t *testing.T) {
	d, ctx, br := mergeFixture(t)
	br.DB.Exec(ctx, `CREATE TABLE extra (id INTEGER PRIMARY KEY)`)
	br.DB.Exec(ctx, `DROP TABLE p`)
	res, err := br.MergeWith(ctx, d, MergeOptions{Policy: ConflictManual})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Schema) != 1 || !strings.Contains(res.Schema[0], "table dropped on branch (not merged): p") {
		t.Fatalf("schema = %v", res.Schema)
	}
	if got := rowsOf(d, ctx, `SELECT count(*) FROM p`); got != "[[2]]" {
		t.Fatalf("p was dropped without ApplySchema: %s", got)
	}
}
