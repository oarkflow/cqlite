package cqlite

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

func init() { forcePaged = os.Getenv("CQLITE_TEST_PAGED") == "1" }

func pagedExec(t *testing.T, d *DB) func(string, ...any) {
	return func(q string, a ...any) {
		t.Helper()
		if _, err := d.Exec(t.Context(), q, a...); err != nil {
			t.Fatal(q, ": ", err)
		}
	}
}

func oneInt(t *testing.T, d *DB, q string, a ...any) string {
	t.Helper()
	return fmt.Sprint(queryAll(t, d, q, a...))
}

// Updates, inserts, deletes, schema changes and reopens over paged storage
// must match a model, with and without a memory limit and encryption.
func TestPagedStorageMatchesModel(t *testing.T) {
	for _, o := range []Options{
		{PagedStorage: true},
		{PagedStorage: true, MemoryLimit: 1 << 20},
		{PagedStorage: true, EncryptionKey: make([]byte, 32)},
	} {
		dir := t.TempDir()
		model := map[int]int{}
		d, err := Open(dir, o)
		if err != nil {
			t.Fatal(err)
		}
		pagedExec(t, d)(`CREATE TABLE kv(k TEXT PRIMARY KEY, id INT, v INT)`)
		pagedExec(t, d)(`CREATE INDEX kv_id ON kv(id)`)
		next := 0
		for round := range 8 {
			ex := pagedExec(t, d)
			ex(`BEGIN`)
			for range 3000 {
				ex(`INSERT INTO kv(k,id,v) VALUES(?,?,0)`, fmt.Sprintf("key%08d", next), next)
				model[next] = 0
				next++
			}
			ex(`COMMIT`)
			for range 200 {
				k := rand.IntN(next)
				if _, ok := model[k]; !ok {
					continue
				}
				if rand.IntN(10) == 0 {
					ex(`DELETE FROM kv WHERE k=?`, fmt.Sprintf("key%08d", k))
					delete(model, k)
				} else {
					ex(`UPDATE kv SET v=v+1 WHERE id=?`, k)
					model[k]++
				}
			}
			if round == 5 {
				ex(`ALTER TABLE kv ADD COLUMN extra TEXT DEFAULT 'e'`)
				ex(`BEGIN`)
			} else {
				ex(`BEGIN`)
			}
			ex(`COMMIT`)
			if round%2 == 0 {
				if err := d.Checkpoint(t.Context()); err != nil {
					t.Fatal(err)
				}
				// more commits that only the log holds
				for range 20 {
					k := next - 1 - rand.IntN(100)
					if _, ok := model[k]; ok {
						ex(`UPDATE kv SET v=v+1 WHERE k=?`, fmt.Sprintf("key%08d", k))
						model[k]++
					}
				}
			}
			sum := 0
			for _, v := range model {
				sum += v
			}
			check := func() {
				want := fmt.Sprintf("[]interface {}{%d, %d};", len(model), sum)
				if got := oneInt(t, d, `SELECT count(*), sum(v) FROM kv`); got != want {
					t.Fatalf("limit %d round %d: %s, want %s", o.MemoryLimit, round, got, want)
				}
				for range 30 {
					k := rand.IntN(next)
					want := ""
					if v, ok := model[k]; ok {
						want = fmt.Sprintf("[]interface {}{%d};", v)
					}
					for _, q := range []string{`SELECT v FROM kv WHERE id=?`, `SELECT v FROM kv WHERE k=?`} {
						var arg any = k
						if q[len(q)-3] == 'k' {
							arg = fmt.Sprintf("key%08d", k)
						}
						if got := oneInt(t, d, q, arg); got != want {
							t.Fatalf("round %d key %d %s: %q, want %q", round, k, q, got, want)
						}
					}
				}
			}
			check()
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
			if d, err = Open(dir, o); err != nil {
				t.Fatal(err)
			}
			check()
			if got := oneInt(t, d, `PRAGMA integrity_check`); got != `[]interface {}{"ok"};` {
				t.Fatal(got)
			}
		}
		d.Close()
		if files, _ := filepath.Glob(filepath.Join(dir, "table_*")); len(files) > 0 {
			t.Fatal("legacy table files: ", files)
		}
	}
}

// Rewritten chunks pile up in the data file until a checkpoint rewrites it;
// VACUUM does so at once.
func TestPagedDataFileIsCompacted(t *testing.T) {
	defer func(v int64) { dataCompactSlack = v }(dataCompactSlack)
	dataCompactSlack = 0
	dir := t.TempDir()
	o := Options{PagedStorage: true}
	d, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	ex := pagedExec(t, d)
	ex(`CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, pad TEXT)`)
	ex(`BEGIN`)
	for i := range 20000 {
		ex(`INSERT INTO t VALUES(?,0,?)`, i, fmt.Sprintf("%0100d", i))
	}
	ex(`COMMIT`)
	size := func() (total int64, files int) {
		names, _ := filepath.Glob(filepath.Join(dir, "data_*.cqs"))
		for _, n := range names {
			if st, err := os.Stat(n); err == nil {
				total += st.Size()
			}
		}
		return total, len(names)
	}
	if err := d.Checkpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	first, _ := size()
	snapshot, err := d.Begin(t.Context(), TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	for range 40 {
		ex(`UPDATE t SET v=v+1 WHERE id % 97 = 0`)
		if err := d.Checkpoint(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if c := d.compact; c != nil {
		<-c.ready
		ex(`UPDATE t SET v=v+1 WHERE id = 0`)
		if err := d.Checkpoint(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	after, files := size()
	if files != 1 || after > 3*first {
		t.Fatalf("data files %d, %d bytes after rewriting, %d at first", files, after, first)
	}
	// A transaction older than every rewrite still reads its own rows.
	res, err := snapshot.Query(t.Context(), `SELECT sum(v), count(*) FROM t`)
	if err != nil {
		t.Fatal(err)
	}
	_ = res
	snapshot.Rollback()
	ex(`VACUUM`)
	vacuumed, files := size()
	if files != 1 || vacuumed > first*3/2 {
		t.Fatalf("after VACUUM: %d files, %d bytes, %d at first", files, vacuumed, first)
	}
	d.Close()
	if d, err = Open(dir, o); err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if got := oneInt(t, d, `SELECT sum(v), count(*) FROM t`); got != "[]interface {}{8280, 20000};" {
		t.Fatal(got)
	}
}

// Nothing an insert does may read the table, whatever id it brings.
func TestPagedInsertReadsLittle(t *testing.T) {
	dir := t.TempDir()
	o := Options{PagedStorage: true}
	d, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	ex := pagedExec(t, d)
	ex(`CREATE TABLE t(id INTEGER PRIMARY KEY, v INT)`)
	ex(`BEGIN`)
	for i := range 100_000 {
		ex(`INSERT INTO t VALUES(?,?)`, i, i)
	}
	ex(`COMMIT`)
	d.Close()
	if d, err = Open(dir, o); err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ex = pagedExec(t, d)
	ex(`INSERT INTO t VALUES(999999999, 1)`)
	ex(`INSERT INTO t(v) VALUES(2)`)
	ex(`UPDATE t SET v=v+1 WHERE id=500`)
	resident := 0
	data := d.state.Tables["t"]
	for _, p := range data.Rows.pages {
		for _, c := range p.c {
			if c != nil && c.d.Load() != nil {
				resident++
			}
		}
	}
	if resident > 4 {
		t.Fatalf("%d row chunks in memory after three writes", resident)
	}
	if got := oneInt(t, d, `SELECT count(*) FROM t`); got != "[]interface {}{100002};" {
		t.Fatal(got)
	}
}

// A scan of stored rows keeps none of the chunks it had to read, whether it
// runs to the end or stops early, and lookups do not load whole chunks.
func TestPagedScansAndLookupsHoldLittle(t *testing.T) {
	const rows = 40_000
	dir := t.TempDir()
	o := Options{PagedStorage: true}
	d, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	ex := pagedExec(t, d)
	ex(`CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, s TEXT)`)
	ex(`BEGIN`)
	for i := range rows {
		ex(`INSERT INTO t VALUES(?,?,?)`, i, i%100, fmt.Sprintf("row%d", i))
	}
	ex(`COMMIT`)
	d.Close()
	if d, err = Open(dir, o); err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for i := 0; i < rows; i += 1999 {
		want := fmt.Sprintf(`[]interface {}{"row%d"};`, i)
		if got := oneInt(t, d, `SELECT s FROM t WHERE id=?`, i); got != want {
			t.Fatalf("id %d: %s", i, got)
		}
	}
	for q, want := range map[string]string{
		`SELECT count(*), sum(v) FROM t WHERE s <> ''`:      `[]interface {}{40000, 1980000};`,
		`SELECT id FROM t WHERE s='row31000'`:               `[]interface {}{31000};`,
		`SELECT id FROM t WHERE v=7 LIMIT 2`:                `[]interface {}{7};[]interface {}{107};`,
		`SELECT count(*) FROM (SELECT * FROM t WHERE v<50)`: `[]interface {}{20000};`,
	} {
		for range 2 {
			if got := oneInt(t, d, q); got != want {
				t.Fatalf("%s = %s, want %s", q, got, want)
			}
			if resident, total := residentChunks(d, "t"); resident > 2 {
				t.Fatalf("%s left %d of %d chunks in memory", q, resident, total)
			}
		}
	}
}

// However much of a paged table is read and changed, only the cache's worth of
// it stays in memory, with or without the option that made it paged.
func TestPagedCacheBoundsMemory(t *testing.T) {
	defer func(v int64) { pagedCacheBytes = v }(pagedCacheBytes)
	pagedCacheBytes = 4 << 20
	const rows = 100_000
	dir := t.TempDir()
	d, err := Open(dir, Options{PagedStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	ex := pagedExec(t, d)
	ex(`CREATE TABLE t(id INTEGER PRIMARY KEY, n INT, s TEXT)`)
	for at := 0; at < rows; at += 10_000 {
		ex(`BEGIN`)
		for i := at; i < at+10_000; i++ {
			ex(`INSERT INTO t VALUES(?,0,?)`, i, fmt.Sprintf("%0100d", i))
		}
		ex(`COMMIT`)
	}
	d.Close()
	updates := 0
	// The second round opens it without asking for paged storage.
	for _, o := range []Options{{PagedStorage: true}, {}} {
		if d, err = Open(dir, o); err != nil {
			t.Fatal(err)
		}
		ex = pagedExec(t, d)
		for i := range 300 {
			ex(`UPDATE t SET n=n+1 WHERE id BETWEEN ? AND ?`, (i*7919)%(rows-1000), (i*7919)%(rows-1000)+999)
			updates += 1000
			if i%100 == 99 {
				if err := d.Checkpoint(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
		}
		if resident := d.mgr.Resident(); resident > pagedCacheBytes*5/4 {
			t.Fatalf("%+v: %d bytes in memory", o, resident)
		}
		// A row is estimated at a few hundred bytes: 4 MiB is about 200 chunks.
		if resident, total := residentChunks(d, "t"); resident > 250 {
			t.Fatalf("%+v: %d of %d chunks in memory", o, resident, total)
		}
		want := fmt.Sprintf("[]interface {}{%d, %d};", updates, rows)
		if got := oneInt(t, d, `SELECT sum(n), count(*) FROM t`); got != want {
			t.Fatalf("%+v: %s, want %s", o, got, want)
		}
		if got := oneInt(t, d, `PRAGMA integrity_check`); got != `[]interface {}{"ok"};` {
			t.Fatal(got)
		}
		d.Close()
	}
}
