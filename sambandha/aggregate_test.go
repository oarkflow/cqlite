package sambandha

import (
	"fmt"
	"math/big"
	"math/rand"
	"sort"
	"strings"
	"testing"
)

func ratOf(v any) (*big.Rat, bool) {
	r, ok := toRat(v)
	return r, ok
}

// sameValue compares two result values: numerically (exactly) when both are
// numbers, otherwise by their printed form.
func sameValue(a, b any) bool {
	if ra, ok := ratOf(a); ok {
		if rb, ok := ratOf(b); ok {
			return ra.Cmp(rb) == 0
		}
	}
	return fmt.Sprint(a) == fmt.Sprint(b)
}

func rowsKey(rows []map[string]any) []string {
	var out []string
	for _, r := range rows {
		var keys []string
		for k := range r {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var b strings.Builder
		for _, k := range keys {
			fmt.Fprintf(&b, "%s=%v;", k, r[k])
		}
		out = append(out, b.String())
	}
	return out
}

func compareRows(t *testing.T, q string, fast, slow []map[string]any) {
	t.Helper()
	if len(fast) != len(slow) {
		t.Fatalf("%s: %d rows (columnar) vs %d (general)\ncolumnar: %v\ngeneral:  %v", q, len(fast), len(slow), rowsKey(fast), rowsKey(slow))
	}
	for i := range fast {
		for k, vs := range slow[i] {
			vf, ok := fast[i][k]
			if !ok || !sameValue(vf, vs) {
				t.Fatalf("%s: row %d column %q: columnar %v (%T), general %v (%T)\ncolumnar: %v\ngeneral:  %v",
					q, i, k, vf, vf, vs, vs, rowsKey(fast), rowsKey(slow))
			}
		}
		if len(fast[i]) != len(slow[i]) {
			t.Fatalf("%s: row %d columns differ: %v vs %v", q, i, fast[i], slow[i])
		}
	}
}

// The columnar GROUP BY must return exactly what the general path returns,
// on data with duplicate group labels, missing values, negatives, and values
// large enough to stress the scaled representation.
func TestColumnarGroupByEqualsGeneralPath(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for round := 0; round < 25; round++ {
		db, _ := Open(":memory:", Options{})
		mustExec(t, db, `thing Doc { name: text }
thing Rx { doctor: Doc, dose: decimal, qty: int }`)
		nDocs := 1 + rng.Intn(6)
		var docs []int64
		for i := 0; i < nDocs; i++ {
			mustExec(t, db, `INSERT INTO Doc { name: :name }`, map[string]any{"name": fmt.Sprintf("D%d", rng.Intn(3))}) // duplicate labels
		}
		for id := int64(1); id < db.st.NextID; id++ {
			if n := db.st.Nodes[id]; n != nil && n.Kind == "Doc" {
				docs = append(docs, id)
			}
		}
		for i := 0; i < 5+rng.Intn(60); i++ {
			n := &Node{ID: db.st.NextID, Kind: "Rx", Gen: 1, Fields: map[string]any{}, Links: map[string][]int64{"doctor": {docs[rng.Intn(len(docs))]}}}
			db.st.NextID++
			if rng.Intn(5) != 0 { // sometimes no dose
				switch rng.Intn(4) {
				case 0:
					n.Fields["dose"] = Decimal(fmt.Sprintf("%d.%02d", rng.Intn(1000)-300, rng.Intn(100)))
				case 1:
					n.Fields["dose"] = Decimal(fmt.Sprintf("%d", rng.Intn(100)))
				case 2:
					n.Fields["dose"] = Decimal(fmt.Sprintf("%d.%d", rng.Intn(9), rng.Intn(1000000)))
				case 3:
					n.Fields["dose"] = Decimal(fmt.Sprintf("0.%07d", rng.Intn(1000))) // 7 places: not scalable
				}
			}
			n.Fields["qty"] = int64(rng.Intn(50))
			db.st.Nodes[n.ID] = n
			db.markDirty(n.ID)
		}
		db.idx = nil
		for _, q := range []string{
			`SELECT doctor.name, SUM(dose), COUNT(*), COUNT(dose), MIN(dose), MAX(dose), AVG(dose) FROM Rx GROUP BY doctor.name`,
			`SELECT doctor.name, SUM(qty), AVG(qty), MIN(qty), MAX(qty), COUNT(*) FROM Rx GROUP BY doctor.name`,
			`SELECT SUM(dose), COUNT(*), COUNT(dose), MIN(dose), MAX(dose), AVG(dose) FROM Rx`,
			`SELECT SUM(qty), AVG(qty), MIN(qty), MAX(qty), COUNT(*) FROM Rx`,
			`SELECT COUNT(*) FROM Rx WHERE qty > 25`,
			`SELECT SUM(qty), MAX(qty) FROM Rx WHERE qty > 1000`,
		} {
			db.noColumnar = false
			fast, err1 := db.Query(q)
			db.noColumnar = true
			slow, err2 := db.Query(q)
			db.noColumnar = false
			if (err1 == nil) != (err2 == nil) {
				t.Fatalf("%s: errors differ: %v vs %v", q, err1, err2)
			}
			if err1 != nil {
				continue
			}
			compareRows(t, q, fast, slow)
		}
	}
}

func TestColumnarSumOverflowFallsBackToExactPath(t *testing.T) {
	db, _ := Open(":memory:", Options{})
	mustExec(t, db, `thing Doc { name: text }
thing Rx { doctor: Doc, dose: decimal }`)
	mustExec(t, db, `INSERT INTO Doc { name: :name }`, map[string]any{"name": "A"})
	for i := 0; i < 3; i++ {
		n := &Node{ID: db.st.NextID, Kind: "Rx", Gen: 1, Fields: map[string]any{"dose": Decimal("4000000000000")},
			Links: map[string][]int64{"doctor": {1}}} // 4e12 each: 1.2e13 in total overflows int64 at 1e6 scale
		db.st.NextID++
		db.st.Nodes[n.ID] = n
		db.markDirty(n.ID)
	}
	db.idx = nil
	rows, err := db.Query(`SELECT doctor.name, SUM(dose), AVG(dose) FROM Rx GROUP BY doctor.name`)
	if err != nil || len(rows) != 1 {
		t.Fatalf("%v %v", rows, err)
	}
	if r, _ := toRat(rows[0]["sum(dose)"]); r == nil || r.Cmp(big.NewRat(12000000000000, 1)) != 0 {
		t.Fatalf("sum overflowed or lost precision: %v", rows[0]["sum(dose)"])
	}
}

func TestColumnarAverageIsExact(t *testing.T) {
	db, _ := Open(":memory:", Options{})
	mustExec(t, db, `thing Doc { name: text }
thing Rx { doctor: Doc, dose: decimal }`)
	mustExec(t, db, `INSERT INTO Doc { name: :name }`, map[string]any{"name": "A"})
	for _, v := range []string{"1", "1", "2"} {
		n := &Node{ID: db.st.NextID, Kind: "Rx", Gen: 1, Fields: map[string]any{"dose": Decimal(v)}, Links: map[string][]int64{"doctor": {1}}}
		db.st.NextID++
		db.st.Nodes[n.ID] = n
		db.markDirty(n.ID)
	}
	db.idx = nil
	rows, _ := db.Query(`SELECT doctor.name, AVG(dose) FROM Rx GROUP BY doctor.name`)
	got, _ := toRat(rows[0]["avg(dose)"])
	want := big.NewRat(4, 3)
	diff := new(big.Rat).Sub(got, want)
	diff.Abs(diff)
	if diff.Cmp(big.NewRat(1, 1000000000000)) > 0 { // within 1e-12 of 4/3
		t.Fatalf("AVG(1,1,2) = %v, want 1.3333...", rows[0]["avg(dose)"])
	}
}

// the decimal parser replaces a cache: it must agree with big.Rat everywhere
func TestDecimalRatMatchesBigRat(t *testing.T) {
	for _, s := range []string{"0", "-0", "7", "-7", "10.50", "0.1", ".5", "5.", "-123456789.123456789",
		"999999999999999999", "9999999999999999999", "1e3", "1.5e-3", "0.0000000000000000001", "+4.25", "", "abc", "1.2.3", "-", "."} {
		want, ok1 := new(big.Rat).SetString(s)
		got, ok2 := decimalRat(s)
		if ok1 != ok2 || (ok1 && want.Cmp(got) != 0) {
			t.Errorf("%q: decimalRat=%v,%v big.Rat=%v,%v", s, got, ok2, want, ok1)
		}
	}
}
