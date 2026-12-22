package sambandha

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
)

// Traditional relationship baseline: normalized tables + foreign keys
// + JOINs in cQlite SQL, same data, same machine, vs Sambandha paths.
// Dataset: 200 doctors, 2000 patients, 50 drugs, 10 hospitals,
// 10000 prescriptions.
const (
	benchDoctors  = 200
	benchPatients = 2000
	benchDrugs    = 50
	benchRx       = 10000
)

func setupTraditional(b *testing.B) *cqlite.DB {
	b.Helper()
	db, err := cqlite.Open(filepath.Join(b.TempDir(), "trad.db"), cqlite.Options{Synchronous: "OFF"})
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	for _, q := range []string{
		`CREATE TABLE persons (id INTEGER PRIMARY KEY, name TEXT, email TEXT)`,
		`CREATE TABLE drugs (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE hospitals (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE prescriptions (id INTEGER PRIMARY KEY, doctor_id INTEGER,
			patient_id INTEGER, drug_id INTEGER, hospital_id INTEGER,
			dose_mg DECIMAL, on_date TEXT)`,
		`CREATE INDEX idx_rx_doctor ON prescriptions(doctor_id)`,
		`CREATE INDEX idx_rx_drug ON prescriptions(drug_id)`,
		`CREATE INDEX idx_persons_name ON persons(name)`,
		`CREATE INDEX idx_drugs_name ON drugs(name)`,
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			b.Fatal(q, err)
		}
	}
	if _, err := db.Exec(ctx, `BEGIN`); err != nil {
		b.Fatal(err)
	}
	for i := 0; i < benchDoctors+benchPatients; i++ {
		if _, err := db.Exec(ctx, `INSERT INTO persons VALUES (?, ?, ?)`,
			i+1, fmt.Sprintf("Person%d", i), fmt.Sprintf("p%d@x.com", i)); err != nil {
			b.Fatal(err)
		}
	}
	for i := 0; i < benchDrugs; i++ {
		db.Exec(ctx, `INSERT INTO drugs VALUES (?, ?)`, i+1, fmt.Sprintf("Drug%d", i))
	}
	for i := 0; i < 10; i++ {
		db.Exec(ctx, `INSERT INTO hospitals VALUES (?, ?)`, i+1, fmt.Sprintf("Hospital%d", i))
	}
	for i := 0; i < benchRx; i++ {
		if _, err := db.Exec(ctx, `INSERT INTO prescriptions VALUES (?, ?, ?, ?, ?, 500.0, '2026-12-20')`,
			i+1, i%benchDoctors+1, benchDoctors+i%benchPatients+1, i%benchDrugs+1, i%10+1); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := db.Exec(ctx, `COMMIT`); err != nil {
		b.Fatal(err)
	}
	return db
}

func setupSambandha(b testing.TB) *DB {
	b.Helper()
	db, err := Open(":memory:", Options{SyncOff: true})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := db.Exec(schema); err != nil {
		b.Fatal(err)
	}
	// bulk load in one explicit transaction (one delta commit)
	if _, err := db.Exec(`BEGIN`); err != nil {
		b.Fatal(err)
	}
	for i := 0; i < benchRx; i++ {
		_, err := db.Exec(fmt.Sprintf(`INSERT INTO Prescription {
			doctor: MERGE Person { name: ?, email: ? },
			patient: MERGE Person { name: ?, email: ? },
			drug: MERGE Drug { name: ? },
			hospital: MERGE Hospital { name: ? },
			dose_mg: 500.0, on: DATE '2026-12-%02d' }`, 20+i/2000),
			fmt.Sprintf("Person%d", i%benchDoctors), fmt.Sprintf("p%d@x.com", i%benchDoctors),
			fmt.Sprintf("Person%d", benchDoctors+i%benchPatients), fmt.Sprintf("p%d@x.com", benchDoctors+i%benchPatients),
			fmt.Sprintf("Drug%d", i%benchDrugs), fmt.Sprintf("Hospital%d", i%10))
		if err != nil {
			b.Fatal(err)
		}
	}
	if _, err := db.Exec(`COMMIT`); err != nil {
		b.Fatal(err)
	}
	return db
}

func BenchmarkTraditionalJoinQuery(b *testing.B) {
	db := setupTraditional(b)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(ctx, `SELECT p.name, rx.dose_mg FROM prescriptions rx
			JOIN persons p ON p.id = rx.patient_id
			JOIN persons d ON d.id = rx.doctor_id
			JOIN drugs g ON g.id = rx.drug_id
			WHERE d.name = 'Person7' AND g.name = 'Drug7'`)
		if err != nil {
			b.Fatal(err)
		}
		n := 0
		for {
			_, ok := rows.Next()
			if !ok {
				break
			}
			n++
		}
		if n == 0 {
			b.Fatal("no rows")
		}
	}
}

func BenchmarkSambandhaPathQuery(b *testing.B) {
	db := setupSambandha(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT patient.name, dose_mg FROM Prescription
			WHERE doctor.name = 'Person7' AND drug.name = 'Drug7'`)
		if err != nil {
			b.Fatal(err)
		}
		if len(rows) == 0 {
			b.Fatal("no rows")
		}
	}
}

func BenchmarkTraditionalJoinAggregate(b *testing.B) {
	db := setupTraditional(b)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(ctx, `SELECT d.name, SUM(rx.dose_mg), COUNT(*)
			FROM prescriptions rx JOIN persons d ON d.id = rx.doctor_id
			GROUP BY d.name`)
		if err != nil {
			b.Fatal(err)
		}
		for {
			_, ok := rows.Next()
			if !ok {
				break
			}
		}
	}
}

func BenchmarkSambandhaAggregate(b *testing.B) {
	db := setupSambandha(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT doctor.name, SUM(dose_mg), COUNT(*) FROM Prescription GROUP BY doctor.name`)
		if err != nil {
			b.Fatal(err)
		}
		if len(rows) == 0 {
			b.Fatal("no rows")
		}
	}
}

func BenchmarkTraditionalMultiHopJoin(b *testing.B) {
	db := setupTraditional(b)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(ctx, `SELECT DISTINCT g2.name
			FROM prescriptions rx1
			JOIN persons d ON d.id = rx1.doctor_id
			JOIN prescriptions rx2 ON rx2.patient_id = rx1.patient_id
			JOIN drugs g2 ON g2.id = rx2.drug_id
			WHERE d.name = 'Person7'`)
		if err != nil {
			b.Fatal(err)
		}
		for {
			_, ok := rows.Next()
			if !ok {
				break
			}
		}
	}
}

func BenchmarkSambandhaMultiHop(b *testing.B) {
	db := setupSambandha(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT DISTINCT prescriptions_as_doctor.patient.prescriptions_as_patient.drug.name
			FROM Person WHERE name = 'Person7'`)
		if err != nil {
			b.Fatal(err)
		}
		if len(rows) == 0 {
			b.Fatal("no rows")
		}
	}
}

func BenchmarkTraditionalInsertRelationship(b *testing.B) {
	db := setupTraditional(b)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// application plumbing: resolve IDs, then insert FK row
		rows, err := db.Query(ctx, `SELECT id FROM persons WHERE email = 'p7@x.com'`)
		if err != nil {
			b.Fatal(err)
		}
		rows.Next()
		if _, err := db.Exec(ctx, `INSERT INTO prescriptions
			(doctor_id, patient_id, drug_id, hospital_id, dose_mg, on_date)
			VALUES (8, 300, 8, 1, 250.0, '2026-12-21')`); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSambandhaInsertRelationship(b *testing.B) {
	db := setupSambandha(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i > 0 && i%2000 == 0 { // the 2,000 patients are used up: start from a fresh database
			b.StopTimer()
			db = setupSambandha(b)
			b.StartTimer()
		}
		_, err := db.Exec(`INSERT INTO Prescription {
			doctor: Person(email = 'p7@x.com'),
			patient: Person(email = ?),
			drug: Drug(name = 'Drug7'),
			hospital: Hospital(name = 'Hospital0'),
			dose_mg: 250.0, on: DATE '2027-01-01' }`, fmt.Sprintf("p%d@x.com", 200+i%2000))
		if err != nil {
			b.Fatal(err)
		}
	}
}
