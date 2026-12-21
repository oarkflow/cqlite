// Two storage engines beside the SQL database: an LSM key-value store for
// write-heavy keyed data and a column store for analytics.
//
// Scenario: a metrics pipeline takes a flood of small writes (the latest
// reading per device, overwritten constantly) and also keeps every reading to
// answer questions like "average temperature per region this hour". Updating a
// B-tree in place is slow for the first and scanning rows is slow for the second.
// The LSM store absorbs the writes sequentially (log, memtable, sorted files,
// background merging) and the column store keeps readings by column with
// per-group min/max so queries skip what they cannot match.
//
// Shows:    lsm.Open/Put/Get/Delete/Batch, iterators, snapshots, crash-safe
//
//	recovery, compaction; columnar.New, Append, SQL queries with named
//	parameters, zone-map pruning, persistence, loading a column store from
//	a SQL query, and the column store as a SQL table (CREATE VIRTUAL
//	TABLE ... USING columnar).
//
// Run:      go run ./examples/lsm_columnar
// Expect:   latest readings read back (and still there after reopening), a
//
//	snapshot that ignores later writes, per-region averages computed by the
//	column store equal to the SQL database's, and most row groups skipped
//	by a time-range filter.
package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strings"

	db "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/columnar"
	"github.com/oarkflow/cqlite/lsm"
)

func check(ok bool, format string, args ...any) {
	if !ok {
		fmt.Fprintf(os.Stderr, "CHECK FAILED: "+format+"\n", args...)
		os.Exit(1)
	}
}

func must[T any](v T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return v
}

func main() {
	ctx := context.Background()
	dir := must(os.MkdirTemp("", "lsm-columnar-"))
	defer os.RemoveAll(dir)

	// --- LSM: the latest reading per device -------------------------------
	store := must(lsm.Open(dir+"/latest", lsm.Options{MemtableBytes: 256 << 10}))
	rnd := rand.New(rand.NewSource(1))
	var batch lsm.Batch
	for round := 0; round < 40; round++ {
		for dev := 0; dev < 2000; dev++ {
			batch.Put([]byte(fmt.Sprintf("device/%05d", dev)), []byte(fmt.Sprintf("round=%d temp=%.1f", round, 15+rnd.Float64()*10)))
		}
		must0(store.Write(&batch))
		batch = lsm.Batch{}
		if round == 19 {
			snap := store.Snapshot() // a consistent view of round 19
			defer snap.Release()
			v, _, _ := snap.Get([]byte("device/00007"))
			fmt.Println("the snapshot keeps device 7 at:", string(v)[:8], "(later rounds overwrite it)")
			check(strings.HasPrefix(string(v), "round=19"), "snapshot read %q", v)
		}
	}
	v, ok := must2(store.Get([]byte("device/00042")))
	fmt.Printf("latest reading of device 42: %s\n", v)
	check(ok && strings.HasPrefix(string(v), "round=39"), "device 42 = %q", v)
	cur, _ := must2(store.Get([]byte("device/00007")))
	check(strings.HasPrefix(string(cur), "round=39"), "device 7 now %q", cur)
	must0(store.Delete([]byte("device/00007")))
	_, ok = must2(store.Get([]byte("device/00007")))
	check(!ok, "a deleted device is still readable")
	n := 0
	it := store.NewIterator([]byte("device/00100"), []byte("device/00200"))
	for it.Next() {
		n++
	}
	it.Close()
	fmt.Println("devices 100..199 by range scan:", n)
	check(n == 100, "range scan found %d", n)
	must0(store.Compact()) // background merging normally happens as you write; wait for it here
	st := store.Stats()
	fmt.Printf("tree after 80,000 writes: %s (flushes %d, compactions %d)\n", st, st.Flushes, st.Compactions)
	check(st.Compactions > 0, "no compaction ran")
	must0(store.Close())
	store = must(lsm.Open(dir+"/latest", lsm.Options{}))
	v, ok = must2(store.Get([]byte("device/01999")))
	check(ok && strings.HasPrefix(string(v), "round=39"), "after reopen device 1999 = %q", v)
	fmt.Println("reopened: device 1999 still reads", string(v))
	must0(store.Close())

	// --- Column store: every reading --------------------------------------
	cols := []columnar.Column{{Name: "ts", Type: columnar.Int}, {Name: "device", Type: columnar.Int}, {Name: "region", Type: columnar.Text}, {Name: "temp", Type: columnar.Float}}
	facts := must(columnar.New(cols, columnar.Options{RowGroupSize: 8192, Dir: dir + "/facts"}))
	regions := []string{"north", "south", "east", "west"}
	sql := must(db.Open(":memory:", db.Options{}))
	defer sql.Close()
	must(sql.Exec(ctx, `CREATE TABLE readings (ts INTEGER, device INTEGER, region TEXT, temp REAL)`))
	tx := must(sql.Begin(ctx, db.TxOptions{}))
	var rows [][]any
	for ts := 0; ts < 200000; ts++ {
		r := []any{int64(ts), int64(rnd.Intn(2000)), regions[rnd.Intn(4)], float64(int(150+rnd.Float64()*100)) / 10}
		rows = append(rows, r)
		must(tx.Exec(ctx, `INSERT INTO readings VALUES (?, ?, ?, ?)`, r...))
	}
	must0(tx.Commit())
	must0(facts.Append(rows...))
	must0(facts.Flush())
	s := facts.Stats()
	fmt.Printf("\ncolumn store: %d rows in %d groups, %.1f bytes/row encoded (a row is ~%d bytes raw)\n", s.Rows, s.Groups, float64(s.EncodedBytes)/float64(s.Rows), 8+8+16+8)

	res := must(facts.QueryResult(`SELECT region, count(*) AS n, avg(temp) AS mean FROM readings WHERE ts >= :from AND ts < :to GROUP BY region ORDER BY region`,
		db.Named("from", 150000), db.Named("to", 160000)))
	fmt.Println("per-region mean temperature for ts 150000..159999:")
	for _, r := range res.Rows {
		fmt.Printf("  %-6s n=%d mean=%.3f\n", r[0], r[1], r[2])
	}
	fmt.Printf("row groups scanned %d, skipped by min/max: %d\n", res.GroupsScanned, res.GroupsSkipped)
	check(res.GroupsSkipped > res.GroupsScanned*5, "zone maps skipped only %d of %d groups", res.GroupsSkipped, res.GroupsSkipped+res.GroupsScanned)

	// The SQL database gives the same answer, only slower on big tables.
	want := must(sql.Query(ctx, `SELECT region, count(*), avg(temp) FROM readings WHERE ts >= 150000 AND ts < 160000 GROUP BY region ORDER BY region`))
	i := 0
	for r, ok := want.Next(); ok; r, ok = want.Next() {
		check(r[0] == res.Rows[i][0] && r[1] == res.Rows[i][1] && abs(r[2].(float64)-res.Rows[i][2].(float64)) < 1e-9, "row %d differs: %v vs %v", i, r, res.Rows[i])
		i++
	}
	check(i == len(res.Rows), "row counts differ")
	fmt.Println("matches the SQL database's answer")

	// The same engine as a SQL table: INSERT ... SELECT, then ordinary SELECTs.
	must(sql.Exec(ctx, `CREATE VIRTUAL TABLE readings_c USING columnar(ts INTEGER, device INTEGER, region TEXT, temp REAL)`))
	loaded := must(sql.Exec(ctx, `INSERT INTO readings_c SELECT ts, device, region, temp FROM readings`))
	check(loaded.RowsAffected == 200000, "loaded %d rows", loaded.RowsAffected)
	asSQL := must(sql.Query(ctx, `SELECT region, count(*), avg(temp) FROM readings_c WHERE ts >= :from AND ts < :to GROUP BY region ORDER BY region`,
		db.Named("from", 150000), db.Named("to", 160000)))
	j := 0
	for r, ok := asSQL.Next(); ok; r, ok = asSQL.Next() {
		check(r[0] == res.Rows[j][0] && r[1] == res.Rows[j][1] && abs(r[2].(float64)-res.Rows[j][2].(float64)) < 1e-9, "SQL columnar table row %d differs: %v", j, r)
		j++
	}
	check(j == len(res.Rows), "SQL columnar table returned %d rows", j)
	fmt.Println("CREATE VIRTUAL TABLE ... USING columnar gives the same answer through SQL")
	joined := must(sql.Query(ctx, `SELECT d.name, count(*) FROM readings_c r JOIN (SELECT 1 AS id, 'probe-1' AS name) d ON d.id = r.device WHERE r.ts < 1000 GROUP BY d.name`))
	fmt.Println("joins and expressions still work (they read the table row by row):", len(joined.Values) <= 1)

	// Reopen from disk, and load a column store from a SQL query.
	again := must(columnar.New(cols, columnar.Options{RowGroupSize: 8192, Dir: dir + "/facts"}))
	check(again.Stats().Rows == 200000, "reopened %d rows", again.Stats().Rows)
	copyOf := must(columnar.New(cols, columnar.Options{}))
	cnt := must(copyOf.Import(must(sql.Query(ctx, `SELECT ts, device, region, temp FROM readings WHERE region = 'north'`))))
	hot := must(copyOf.Query(`SELECT count(*) FROM readings WHERE temp > :t`, db.Named("t", 24.0)))
	r, _ := hot.Next()
	fmt.Printf("imported %d north readings from SQL; %v of them above 24.0\n", cnt, r[0])
	fmt.Println("\nok")
}

func must0(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func must2(v []byte, ok bool, err error) ([]byte, bool) {
	if err != nil {
		log.Fatal(err)
	}
	return v, ok
}

func abs(x float64) float64 {
	if x < 0 {
		return -x
	}
	return x
}
