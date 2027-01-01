package cqlite

import (
	"fmt"
	"math/rand/v2"
	"testing"
)

// A range on an indexed column must select what the same range on an
// unindexed twin of it selects, through SELECT, count, UPDATE and DELETE.
func TestRangePredicatesMatchFullScan(t *testing.T) {
	for _, paged := range []bool{false, true} {
		t.Run(fmt.Sprint("paged=", paged), func(t *testing.T) {
			dir := t.TempDir()
			o := Options{PagedStorage: paged}
			d, err := Open(dir, o)
			if err != nil {
				t.Fatal(err)
			}
			ex := pagedExec(t, d)
			// k and u mirror id and c, which are indexed.
			ex(`CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, c INT, u INT, n INT)`)
			ex(`CREATE INDEX tc ON t(c)`)
			ex(`BEGIN`)
			for _, i := range rand.Perm(3000) {
				id := i * 3
				var c any = i % 500
				if i%41 == 0 {
					c = nil
				}
				ex(`INSERT INTO t VALUES(?,?,?,?,0)`, id, id, c, c)
			}
			ex(`COMMIT`)
			reopen := func() {
				d.Close()
				if d, err = Open(dir, o); err != nil {
					t.Fatal(err)
				}
				ex = pagedExec(t, d)
			}
			reopen()
			defer func() { d.Close() }()
			bound := func() any {
				switch rand.IntN(12) {
				case 0:
					return nil
				case 1:
					return float64(rand.IntN(900)) + 0.5
				case 2:
					return fmt.Sprint(rand.IntN(900))
				case 3:
					return -5
				case 4:
					return 100000
				case 5:
					return []byte(fmt.Sprint(rand.IntN(900)))
				case 6:
					return fmt.Sprintf(" %d ", rand.IntN(900))
				case 7:
					return "12abc"
				case 8:
					return true
				}
				return rand.IntN(900)
			}
			// %[1]s is the column; the bounds are the arguments.
			shapes := []string{
				`%[1]s BETWEEN ? AND ?`,
				`%[1]s NOT BETWEEN ? AND ?`,
				`%[1]s >= ? AND %[1]s < ?`,
				`%[1]s > ? AND n >= 0 AND %[1]s <= ?`,
				`? < %[1]s AND %[1]s BETWEEN 10 AND ?`,
				`(%[1]s BETWEEN ? AND ?) AND n <> 1`,
				`%[1]s >= ? OR %[1]s < ?`,
			}
			for i := range 400 {
				shape := shapes[rand.IntN(len(shapes))]
				col, twin := "id", "k"
				if i%2 == 1 {
					col, twin = "c", "u"
				}
				a, b := bound(), bound()
				indexed, plain := fmt.Sprintf(shape, col), fmt.Sprintf(shape, twin)
				for _, q := range []string{
					`SELECT id, n FROM t WHERE %s ORDER BY id`,
					`SELECT count(*), sum(k), min(u), max(u) FROM t WHERE %s`,
					`SELECT count(*) FROM (SELECT * FROM t WHERE %s LIMIT 100000)`,
				} {
					got, want := oneInt(t, d, fmt.Sprintf(q, indexed), a, b), oneInt(t, d, fmt.Sprintf(q, plain), a, b)
					if got != want {
						t.Fatalf("%s with %#v, %#v:\n%.200s\nwant\n%.200s", indexed, a, b, got, want)
					}
				}
				if i%8 < 2 {
					count := oneInt(t, d, `SELECT count(*) FROM t WHERE `+plain, a, b)
					verb := `UPDATE t SET n=n+1 WHERE `
					if i%64 < 2 {
						verb = `DELETE FROM t WHERE `
					}
					res, err := d.Exec(t.Context(), verb+indexed, a, b)
					if err != nil {
						t.Fatal(err)
					}
					if got := fmt.Sprintf("[]interface {}{%d};", res.RowsAffected); got != count {
						t.Fatalf("%s%s with %#v, %#v changed %s rows, want %s", verb, indexed, a, b, got, count)
					}
				}
				if i%100 == 99 {
					reopen()
				}
			}
			if got := oneInt(t, d, `PRAGMA integrity_check`); got != `[]interface {}{"ok"};` {
				t.Fatal(got)
			}
		})
	}
}

// A statement over a range of ids reads the chunks of that range only, and one
// that only reads keeps none of them.
func TestRangeReadsOnlyItsRows(t *testing.T) {
	dir := t.TempDir()
	o := Options{PagedStorage: true}
	d, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	ex := pagedExec(t, d)
	ex(`CREATE TABLE t(id INTEGER PRIMARY KEY, n INT)`)
	ex(`BEGIN`)
	for i := range 100_000 {
		ex(`INSERT INTO t VALUES(?,0)`, i)
	}
	ex(`COMMIT`)
	d.Close()
	// 1000 rows are eight or nine chunks.
	for q, most := range map[string]int{
		`SELECT sum(n) FROM t WHERE id BETWEEN 5000 AND 5999`:                  0,
		`SELECT id, n FROM t WHERE id >= 5000 AND id < 6000`:                   0,
		`SELECT count(*) FROM t WHERE id BETWEEN 7 AND 3`:                      0,
		`SELECT count(*) FROM t WHERE id > 200000`:                             0,
		`UPDATE t SET n=1 WHERE id BETWEEN 5000 AND 5999`:                      9,
		`UPDATE t SET n=1 WHERE n < 0`:                                         0,
		`DELETE FROM t WHERE id >= 5000 AND id <= 5999`:                        9,
		`UPDATE t SET n=2 WHERE id >= 90000 AND id < 90100 AND n=0`:            2,
		`UPDATE t SET n=2 WHERE n=0 AND id BETWEEN 90200 AND 90300 AND id > 0`: 2,
	} {
		if d, err = Open(dir, o); err != nil {
			t.Fatal(err)
		}
		pagedExec(t, d)(q)
		if resident, total := residentChunks(d, "t"); resident > most {
			t.Errorf("%s: %d of %d chunks in memory, want at most %d", q, resident, total, most)
		}
		d.Close()
	}
}

// BETWEEN converts its bounds to the column's type and uses its collation, as
// the comparisons it stands for do.
func TestBetweenAppliesColumnAffinityAndCollation(t *testing.T) {
	d, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ex := pagedExec(t, d)
	ex(`CREATE TABLE t(n INT, w TEXT COLLATE NOCASE, s TEXT)`)
	ex(`INSERT INTO t VALUES(5,'apple','5'),(50,'Banana','50'),(500,'cherry','6')`)
	for where, want := range map[string]string{
		`n BETWEEN 1 AND '60'`:        "2",
		`n NOT BETWEEN '1' AND '60'`:  "1",
		`n BETWEEN '40' AND 600`:      "2",
		`w BETWEEN 'APPLE' AND 'ban'`: "1",
		`w BETWEEN 'b' AND 'D'`:       "2",
		`s BETWEEN 5 AND 6`:           "3",
		`n BETWEEN NULL AND 60`:       "0",
		`n NOT BETWEEN NULL AND 60`:   "1",
	} {
		// The comparisons it stands for are the reference.
		if got := oneInt(t, d, `SELECT count(*) FROM t WHERE `+where); got != "[]interface {}{"+want+"};" {
			t.Errorf("%s: %s, want %s", where, got, want)
		}
	}
}
