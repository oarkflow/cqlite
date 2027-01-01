package cqlite

import (
	"fmt"
	"math/rand/v2"
	"runtime"
	"testing"
)

// Rewriting rows under a memory limit must reuse spill space, not grow the
// file by every version ever evicted.
func TestSpillFileSpaceIsReused(t *testing.T) {
	d, err := Open(t.TempDir(), Options{MemoryLimit: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ex := func(q string, a ...any) {
		if _, err := d.Exec(t.Context(), q, a...); err != nil {
			t.Fatal(q, err)
		}
	}
	const rows = 20000
	ex(`CREATE TABLE kv(k TEXT PRIMARY KEY, n INT, v TEXT)`)
	ex(`BEGIN`)
	for i := range rows {
		ex(`INSERT INTO kv VALUES(?, 0, ?)`, fmt.Sprintf("key%08d", i), fmt.Sprintf("%0100d", i))
	}
	ex(`COMMIT`)
	want := map[int]int{}
	update := func(count int) {
		for range count {
			k := rand.IntN(rows)
			want[k]++
			ex(`INSERT INTO kv VALUES(?, 1, 'x') ON CONFLICT(k) DO UPDATE SET n = n + 1`, fmt.Sprintf("key%08d", k))
		}
		runtime.GC()
	}
	update(1500)
	early := d.mgr.SpillBytes()
	for range 6 {
		update(1500)
	}
	late := d.mgr.SpillBytes()
	t.Logf("spill bytes: %d after 1500 updates, %d after 10500", early, late)
	if late > early*2 {
		t.Fatalf("spill file kept growing: %d -> %d", early, late)
	}
	sum := 0
	for _, n := range want {
		sum += n
	}
	if got := fmt.Sprint(queryAll(t, d, `SELECT count(*), sum(n) FROM kv`)); got != fmt.Sprintf("[]interface {}{%d, %d};", rows, sum) {
		t.Fatal(got, sum)
	}
	if got := fmt.Sprint(queryAll(t, d, `PRAGMA integrity_check`)); got != `[]interface {}{"ok"};` {
		t.Fatal(got)
	}
}
