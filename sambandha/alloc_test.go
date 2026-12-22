package sambandha

import (
	"fmt"
	"math/big"
	"math/rand"
	"testing"
)

func TestSprintValMatchesFmtSprint(t *testing.T) {
	for _, v := range []any{nil, "text", "", Decimal("12.30"), int64(-42), int(7), true, false, 1.5, []byte{1, 2}} {
		if got, want := sprintVal(v), fmt.Sprint(v); got != want {
			t.Errorf("sprintVal(%#v) = %q, fmt.Sprint = %q", v, got, want)
		}
	}
}

func TestValidDecimalMatchesBigRat(t *testing.T) {
	for _, s := range []string{"0", "250.0", "-1.25", "+3", ".5", "5.", "007", "1e3", "3/2", "abc", "", "-", ".", "1.2.3", " 1", "1 ", "1_000", "0x10"} {
		_, want := new(big.Rat).SetString(s)
		if got := validDecimal(s); got != want {
			t.Errorf("validDecimal(%q) = %v, big.Rat = %v", s, got, want)
		}
	}
}

// scaledAvgDecimal / scaledDecimal must render byte-identically to the
// big.Rat path they replace, including non-terminating expansions
// (FloatString(20) rounding), terminating ones, negatives and ties.
func TestScaledDecimalEquivalence(t *testing.T) {
	check := func(sum, count int64) {
		want := ratDecimal(big.NewRat(sum, count*1000000))
		if got := scaledAvgDecimal(sum, count); got != want {
			t.Errorf("scaledAvgDecimal(%d, %d) = %q, ratDecimal = %q", sum, count, got, want)
		}
	}
	for _, count := range []int64{1, 2, 3, 6, 7, 8, 11, 13, 16, 40, 49, 125, 200, 625, 1024, 15625, 99991, 1000000} {
		for _, sum := range []int64{0, 1, -1, 5, -5, 999999, 1000000, 123456789, -987654321, 500000000, 1 << 40, -(1 << 40)} {
			check(sum, count)
			check(sum*count+1, count)
			check(sum*count-1, count)
		}
	}
	rnd := rand.New(rand.NewSource(1))
	for i := 0; i < 20000; i++ {
		check(rnd.Int63n(1<<50)-1<<49, 1+rnd.Int63n(100000))
	}
	for _, v := range []int64{0, 1, -1, 999999, 1000000, 1500000, -1234567, 123000000, -1000000} {
		want := ratDecimal(big.NewRat(v, 1000000))
		if got := scaledDecimal(v); got != want {
			t.Errorf("scaledDecimal(%d) = %q, want %q", v, got, want)
		}
	}
}

// Light HAVING (representative+count) and the struct-of-arrays group
// accumulators must match the general path, including past the 512-group
// preallocation hint and for HAVING forms that need every member.
func TestGroupHavingModesEqualGeneralPath(t *testing.T) {
	db, _ := Open(":memory:", Options{})
	mustExec(t, db, "thing Doc { name: text }\nthing Rx { doctor: Doc, dose: decimal, qty: int }")
	const nDocs = 700
	for i := 0; i < nDocs; i++ {
		mustExec(t, db, `INSERT INTO Doc { name: :name }`, map[string]any{"name": fmt.Sprintf("D%04d", i)})
	}
	for i := 0; i < nDocs*3; i++ {
		n := &Node{ID: db.st.NextID, Kind: "Rx", Gen: 1,
			Fields: map[string]any{"dose": Decimal(fmt.Sprintf("%d.%02d", i%97, i%13)), "qty": int64(i % 7)},
			Links:  map[string][]int64{"doctor": {int64(i%nDocs) + 1}}}
		db.st.NextID++
		db.st.Nodes[n.ID] = n
		db.markDirty(n.ID)
	}
	db.idx = nil
	for _, q := range []string{
		`SELECT doctor.name, SUM(dose), COUNT(*) FROM Rx GROUP BY doctor.name`,
		`SELECT doctor.name, COUNT(*) FROM Rx GROUP BY doctor.name HAVING COUNT(*) > 2`,
		`SELECT doctor.name, COUNT(*) FROM Rx GROUP BY doctor.name HAVING COUNT(*) >= 3 AND doctor.name > 'D0600'`,
		`SELECT doctor.name, SUM(dose) FROM Rx GROUP BY doctor.name HAVING SUM(dose) > 100`,
		`SELECT doctor.name, COUNT(*) FROM Rx GROUP BY doctor.name HAVING COUNT(dose) > 2`,
		`SELECT doctor.name, AVG(dose), MIN(qty), MAX(qty) FROM Rx GROUP BY doctor.name HAVING COUNT(*) < 2 OR doctor.name < 'D0002'`,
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
		for _, r := range fast {
			for _, k := range []string{"__roots", "__rep", "__count"} {
				if _, ok := r[k]; ok {
					t.Fatalf("%s: internal key %s leaked: %v", q, k, r)
				}
			}
		}
	}
}
