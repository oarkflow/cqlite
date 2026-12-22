package sambandha

import (
	"fmt"
	"testing"
)

// A repeated reverse path switches to a cached per-segment index; answers must
// not change, and new links must be seen.
func TestReverseSegmentCacheSeesNewLinks(t *testing.T) {
	db := setupSambandha(t)
	const q = `SELECT DISTINCT prescriptions_as_doctor.patient.name FROM Person WHERE name = 'Person7'`
	run := func() string {
		rows, err := db.Query(q)
		if err != nil {
			t.Fatal(err)
		}
		return fmt.Sprint(rows)
	}
	first := run()
	for i := 0; i < 2*revNameAfter; i++ {
		if got := run(); got != first {
			t.Fatalf("run %d: %s != %s", i, got, first)
		}
	}
	if _, err := db.Exec(`INSERT INTO Prescription {
		doctor: MERGE Person { name: 'Person7', email: 'p7@x.com' },
		patient: MERGE Person { name: 'NewPatient', email: 'new@x.com' },
		drug: MERGE Drug { name: 'Drug1' },
		hospital: MERGE Hospital { name: 'Hospital1' },
		dose_mg: 5.0, on: DATE '2026-12-01' }`); err != nil {
		t.Fatal(err)
	}
	after := run()
	if after == first {
		t.Fatalf("new link not seen: %s", after)
	}
	for i := 0; i < 2*revNameAfter; i++ {
		if got := run(); got != after {
			t.Fatalf("run %d after insert: %s != %s", i, got, after)
		}
	}
}
