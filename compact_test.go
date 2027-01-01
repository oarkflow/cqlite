package cqlite

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

// The data file is rewritten beside the statements that keep changing it. What
// they wrote meanwhile must be in the file the database moves to.
func TestPagedRewriteRunsBesideWrites(t *testing.T) {
	defer func(v int64) { dataCompactSlack = v }(dataCompactSlack)
	dataCompactSlack = 0
	for _, o := range []Options{
		{PagedStorage: true},
		{PagedStorage: true, MemoryLimit: 256 << 10},
		{PagedStorage: true, EncryptionKey: bytes.Repeat([]byte{7}, 32)},
	} {
		dir := t.TempDir()
		d, err := Open(dir, o)
		if err != nil {
			t.Fatal(err)
		}
		ex := pagedExec(t, d)
		ex(`CREATE TABLE t(id INTEGER PRIMARY KEY, code INT, n INT, pad TEXT)`)
		ex(`CREATE INDEX tc ON t(code)`)
		model := map[int]int{}
		next := 0
		add := func(k int) {
			ex(`BEGIN`)
			for range k {
				ex(`INSERT INTO t VALUES(?,?,0,?)`, next, next, fmt.Sprintf("%0100d", next))
				model[next] = 0
				next++
			}
			ex(`COMMIT`)
		}
		check := func(when string) {
			t.Helper()
			sum := 0
			for _, n := range model {
				sum += n
			}
			want := fmt.Sprintf("[]interface {}{%d, %d};", len(model), sum)
			for _, q := range []string{`SELECT count(*), sum(n) FROM t`, `SELECT count(*), sum(n) FROM t WHERE code >= 0`} {
				if got := oneInt(t, d, q); got != want {
					t.Fatalf("%s: %s: %s, want %s", when, q, got, want)
				}
			}
			if got := oneInt(t, d, `PRAGMA integrity_check`); got != `[]interface {}{"ok"};` {
				t.Fatal(when, got)
			}
		}
		reopen := func() {
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
			if d, err = Open(dir, o); err != nil {
				t.Fatal(err)
			}
			ex = pagedExec(t, d)
		}
		add(20000)
		started, moves := 0, 0
		file := ""
		for i := range 600 {
			id := rand.IntN(next)
			if _, ok := model[id]; ok {
				if i%13 == 0 {
					ex(`DELETE FROM t WHERE id=?`, id)
					delete(model, id)
				} else {
					ex(`UPDATE t SET n=n+1, code=code+1 WHERE id=?`, id)
					model[id]++
				}
			}
			if i%50 == 0 {
				add(100)
			}
			if i%5 == 0 {
				if err := d.Checkpoint(t.Context()); err != nil {
					t.Fatal(err)
				}
				if d.compact != nil {
					started++
					if i%40 == 0 {
						<-d.compact.ready // let some rewrites finish
					}
				}
				if d.data.name != file {
					moves, file = moves+1, d.data.name
				}
			}
			if i == 301 {
				check("while rewriting")
			}
		}
		if started == 0 || moves < 2 {
			t.Fatalf("%d checkpoints saw a rewrite, %d files used", started, moves)
		}
		check("after")
		reopen()
		check("reopened")
		for range 200 {
			ex(`UPDATE t SET n=n+1 WHERE id=?`, 5)
			model[5]++
			if err := d.Checkpoint(t.Context()); err != nil {
				t.Fatal(err)
			}
			if d.compact != nil {
				break
			}
		}
		ex(`VACUUM`)
		check("vacuumed during a rewrite")
		reopen()
		check("closed")
		d.Close()
		if names, _ := filepath.Glob(filepath.Join(dir, "data_*.cqs")); len(names) != 1 {
			var sizes []int64
			for _, n := range names {
				st, _ := os.Stat(n)
				sizes = append(sizes, st.Size())
			}
			t.Fatalf("data files left: %v %v", names, sizes)
		}
	}
}

// A checkpoint is left with only the newest changed chunks, the others having
// been written as statements committed.
func TestPagedChunksAreWrittenBeforeCheckpoint(t *testing.T) {
	dir := t.TempDir()
	o := Options{PagedStorage: true}
	d, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	ex := pagedExec(t, d)
	ex(`CREATE TABLE t(id INTEGER PRIMARY KEY, n INT)`)
	const chunks = 4 * writeBackAfter
	ex(`BEGIN`)
	for i := range chunks * rowChunkSize {
		ex(`INSERT INTO t VALUES(?,0)`, i)
	}
	ex(`COMMIT`)
	if err := d.Checkpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	unwritten := func() (n int) {
		rows := &d.state.Tables["t"].Rows
		for ci := range rows.nchunks {
			if rows.at(ci).disk.Load() == nil {
				n++
			}
		}
		return n
	}
	// One row in every chunk, then one row over and over.
	for i := range chunks {
		ex(`UPDATE t SET n=n+1 WHERE id=?`, i*rowChunkSize)
	}
	if got := unwritten(); got > 2*writeBackAfter {
		t.Fatalf("%d of %d changed chunks left for the checkpoint", got, chunks)
	}
	if err := d.Checkpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	before := d.data.blobs.Size()
	for range 4 * writeBackAfter {
		ex(`UPDATE t SET n=n+1 WHERE id=0`)
	}
	if grew := d.data.blobs.Size() - before; grew > 64<<10 {
		t.Fatalf("updating one row over and over wrote %d bytes", grew)
	}
	d.Close()
	if d, err = Open(dir, o); err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	want := fmt.Sprintf("[]interface {}{%d, %d};", chunks+4*writeBackAfter, chunks*rowChunkSize)
	if got := oneInt(t, d, `SELECT sum(n), count(*) FROM t`); got != want {
		t.Fatalf("%s, want %s", got, want)
	}
}
