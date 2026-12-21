package sambandha

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
)

func TestDeltaLogAndSegment(t *testing.T) {
	path := filepath.Join(t.TempDir(), "d.sambandha")
	db, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	db.Exec(schema)
	db.Exec(`INSERT INTO Person { name: 'A', email: 'a@x.com' }`)
	size1, _ := os.Stat(path)
	for i := 0; i < 50; i++ {
		db.Exec(`UPDATE Person SET name = ? WHERE email = 'a@x.com'`, "A")
	}
	size2, _ := os.Stat(path)
	// delta records: 50 updates must not each carry whole state
	if size2.Size()-size1.Size() > 200_000 {
		t.Fatalf("log grew %d bytes for 50 small updates (snapshot-like)", size2.Size()-size1.Size())
	}
	segs, err := db.Compact()
	if err != nil {
		t.Fatal(err)
	}
	if segs["adjacency"] == 0 {
		t.Fatal("no adjacency segment")
	}
	neighbors, err := SegmentNeighbors(path+".segments/adjacency.seg", 1)
	if err != nil {
		t.Fatal(err)
	}
	_ = neighbors
	db.Close()
	db2, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := db2.Query(`SELECT name FROM Person WHERE email = 'a@x.com'`)
	if err != nil || len(rows) != 1 {
		t.Fatalf("replay %v %v", rows, err)
	}
}

func TestExactDecimalAggregate(t *testing.T) {
	db := openTest(t)
	db.Exec(`INSERT INTO Prescription {
		doctor: MERGE Person { name: 'D', email: 'd@x' },
		patient: MERGE Person { name: 'P', email: 'p@x' },
		drug: MERGE Drug { name: 'X' }, hospital: MERGE Hospital { name: 'H' },
		dose_mg: 0.1, on: DATE '2026-12-20' }`)
	db.Exec(`INSERT INTO Prescription {
		doctor: Person(email='d@x'), patient: Person(email='p@x'),
		drug: Drug(name='X'), hospital: Hospital(name='H'),
		dose_mg: 0.2, on: DATE '2026-12-21' }`)
	rows, err := db.Query(`SELECT SUM(dose_mg) FROM Prescription`)
	if err != nil {
		t.Fatal(err)
	}
	if rows[0]["sum(dose_mg)"] != Decimal("0.3") {
		t.Fatalf("exact sum = %v, want 0.3", rows[0]["sum(dose_mg)"])
	}
}

func TestExecSQLAdoptedWrites(t *testing.T) {
	src, err := cqlite.Open(filepath.Join(t.TempDir(), "src.db"), cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, q := range []string{
		`CREATE TABLE persons (id INTEGER PRIMARY KEY, name TEXT, email TEXT)`,
		`CREATE TABLE drugs (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE hospitals (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE prescriptions (id INTEGER PRIMARY KEY, doctor_id INTEGER,
			patient_id INTEGER, drug_id INTEGER, hospital_id INTEGER,
			dose_mg DECIMAL, on_date TEXT)`,
		`INSERT INTO persons VALUES (17,'Dr. Asha','asha@hospital.np'),(42,'Sujit','sujit@x.com')`,
		`INSERT INTO drugs VALUES (9,'Paracetamol')`,
		`INSERT INTO hospitals VALUES (3,'City Hospital')`,
	} {
		if _, err := src.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	db, _ := Open(":memory:", Options{})
	db.AttachSource(src)
	for _, q := range []string{
		`ADOPT TABLE persons AS thing Person { email: NATURAL KEY }`,
		`ADOPT TABLE drugs AS thing Drug { name: NATURAL KEY }`,
		`ADOPT TABLE hospitals AS thing Hospital { name: NATURAL KEY }`,
		`ADOPT TABLE prescriptions AS relation Prescription {
			doctor_id -> doctor: Person REFERENCED RESTRICT,
			patient_id -> patient: Person REFERENCED RESTRICT,
			drug_id -> drug: Drug REFERENCED RESTRICT,
			hospital_id -> hospital: Hospital REFERENCED, on_date -> on }`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(q, err)
		}
	}
	// plain SQL write through contract planner + mirrored to source
	if _, err := db.ExecSQL(`INSERT INTO prescriptions
		(id, doctor_id, patient_id, drug_id, hospital_id, dose_mg, on_date)
		VALUES (1, 17, 42, 9, 3, 500.0, '2026-12-20')`); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(`SELECT patient.name FROM Prescription WHERE doctor.name = 'Dr. Asha'`)
	if err != nil || len(rows) != 1 {
		t.Fatalf("contract side %v %v", rows, err)
	}
	srows, err := src.Query(ctx, `SELECT dose_mg FROM prescriptions`)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := srows.Next(); !ok {
		t.Fatal("source mirror missing")
	}
	// direct plain-SQL write bypassing contracts is refused
	if _, err := src.Exec(ctx, `INSERT INTO prescriptions VALUES (2,17,42,9,3,1,'2026-12-20')`); err == nil ||
		!strings.Contains(err.Error(), "adopted") {
		t.Fatalf("expected bypass refusal, got %v", err)
	}
	// contract-violating SQL write refused everywhere
	if _, err := db.ExecSQL(`INSERT INTO prescriptions
		(id, doctor_id, patient_id, drug_id, hospital_id, dose_mg, on_date)
		VALUES (3, 999, 42, 9, 3, 500.0, '2026-12-20')`); err == nil {
		t.Fatal("expected FK contract refusal")
	}
	if _, err := db.ExecSQL(`UPDATE prescriptions SET dose_mg = 250.0 WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	rows, _ = db.Query(`SELECT dose_mg FROM Prescription`)
	if rows[0]["dose_mg"] != Decimal("250") && rows[0]["dose_mg"] != Decimal("250.0") {
		t.Fatalf("update %v", rows)
	}
	if _, err := db.ExecSQL(`DELETE FROM persons WHERE id = 17`); err == nil {
		t.Fatal("expected restrict on SQL delete of doctor")
	}
}
