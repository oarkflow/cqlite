package benchmark

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"

	_ "github.com/mattn/go-sqlite3"
	"github.com/oarkflow/cqlite/sambandha"
)

// Traditional relationship baseline in real SQLite (normalized tables,
// FKs, indexes, JOINs) vs Sambandha path queries, same dataset:
// 200 doctors, 2000 patients, 50 drugs, 10 hospitals, 10000 prescriptions.

func setupSQLite(b *testing.B) *sql.DB {
	b.Helper()
	db, err := sql.Open("sqlite3", filepath.Join(b.TempDir(), "trad.db")+"?_synchronous=OFF")
	if err != nil {
		b.Fatal(err)
	}
	for _, q := range []string{
		`CREATE TABLE persons (id INTEGER PRIMARY KEY, name TEXT, email TEXT)`,
		`CREATE TABLE drugs (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE hospitals (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE prescriptions (id INTEGER PRIMARY KEY, doctor_id INTEGER,
			patient_id INTEGER, drug_id INTEGER, hospital_id INTEGER,
			dose_mg DECIMAL, on_date TEXT)`,
		`CREATE INDEX idx_rx_doctor ON prescriptions(doctor_id)`,
		`CREATE INDEX idx_rx_drug ON prescriptions(drug_id)`,
		`CREATE INDEX idx_rx_patient ON prescriptions(patient_id)`,
		`CREATE INDEX idx_persons_name ON persons(name)`,
		`CREATE INDEX idx_drugs_name ON drugs(name)`,
	} {
		if _, err := db.Exec(q); err != nil {
			b.Fatal(q, err)
		}
	}
	tx, _ := db.Begin()
	for i := 0; i < 2200; i++ {
		tx.Exec(`INSERT INTO persons VALUES (?, ?, ?)`, i+1, fmt.Sprintf("Person%d", i), fmt.Sprintf("p%d@x.com", i))
	}
	for i := 0; i < 50; i++ {
		tx.Exec(`INSERT INTO drugs VALUES (?, ?)`, i+1, fmt.Sprintf("Drug%d", i))
	}
	for i := 0; i < 10; i++ {
		tx.Exec(`INSERT INTO hospitals VALUES (?, ?)`, i+1, fmt.Sprintf("Hospital%d", i))
	}
	for i := 0; i < 10000; i++ {
		tx.Exec(`INSERT INTO prescriptions VALUES (?, ?, ?, ?, ?, 500.0, '2026-12-20')`,
			i+1, i%200+1, 200+i%2000+1, i%50+1, i%10+1)
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
	return db
}

const sambSchema = `
thing Person { name: text, email: text NATURAL KEY }
thing Drug { name: text NATURAL KEY }
thing Hospital { name: text NATURAL KEY }
relation Prescription {
  doctor: Person REFERENCED RESTRICT,
  patient: Person REFERENCED RESTRICT,
  drug: Drug REFERENCED RESTRICT,
  hospital: Hospital REFERENCED,
  dose_mg: decimal > 0, on: date,
  unique (doctor, patient, drug, on)
}`

func setupSambandhaBench(b *testing.B) *sambandha.DB {
	b.Helper()
	db, err := sambandha.Open(":memory:", sambandha.Options{SyncOff: true})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := db.Exec(sambSchema); err != nil {
		b.Fatal(err)
	}
	db.Exec(`BEGIN`)
	for i := 0; i < 10000; i++ {
		_, err := db.Exec(fmt.Sprintf(`INSERT INTO Prescription {
			doctor: MERGE Person { name: ?, email: ? },
			patient: MERGE Person { name: ?, email: ? },
			drug: MERGE Drug { name: ? },
			hospital: MERGE Hospital { name: ? },
			dose_mg: 500.0, on: DATE '2026-12-%02d' }`, 20+i/2000),
			fmt.Sprintf("Person%d", i%200), fmt.Sprintf("p%d@x.com", i%200),
			fmt.Sprintf("Person%d", 200+i%2000), fmt.Sprintf("p%d@x.com", 200+i%2000),
			fmt.Sprintf("Drug%d", i%50), fmt.Sprintf("Hospital%d", i%10))
		if err != nil {
			b.Fatal(err)
		}
	}
	if _, err := db.Exec(`COMMIT`); err != nil {
		b.Fatal(err)
	}
	return db
}

func BenchmarkSQLiteTraditionalJoinQuery(b *testing.B) {
	db := setupSQLite(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT p.name, rx.dose_mg FROM prescriptions rx
			JOIN persons p ON p.id = rx.patient_id
			JOIN persons d ON d.id = rx.doctor_id
			JOIN drugs g ON g.id = rx.drug_id
			WHERE d.name = 'Person7' AND g.name = 'Drug7'`)
		if err != nil {
			b.Fatal(err)
		}
		n := 0
		for rows.Next() {
			n++
		}
		rows.Close()
		if n == 0 {
			b.Fatal("no rows")
		}
	}
}

func BenchmarkSambandhaPathQueryVsSQLite(b *testing.B) {
	db := setupSambandhaBench(b)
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

func BenchmarkSQLiteTraditionalJoinAggregate(b *testing.B) {
	db := setupSQLite(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT d.name, SUM(rx.dose_mg), COUNT(*)
			FROM prescriptions rx JOIN persons d ON d.id = rx.doctor_id
			GROUP BY d.name`)
		if err != nil {
			b.Fatal(err)
		}
		for rows.Next() {
		}
		rows.Close()
	}
}

func BenchmarkSambandhaAggregateVsSQLite(b *testing.B) {
	db := setupSambandhaBench(b)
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

func BenchmarkSQLiteTraditionalMultiHopJoin(b *testing.B) {
	db := setupSQLite(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT DISTINCT g2.name
			FROM prescriptions rx1
			JOIN persons d ON d.id = rx1.doctor_id
			JOIN prescriptions rx2 ON rx2.patient_id = rx1.patient_id
			JOIN drugs g2 ON g2.id = rx2.drug_id
			WHERE d.name = 'Person7'`)
		if err != nil {
			b.Fatal(err)
		}
		for rows.Next() {
		}
		rows.Close()
	}
}

func BenchmarkSambandhaMultiHopVsSQLite(b *testing.B) {
	db := setupSambandhaBench(b)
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

func BenchmarkSQLiteTraditionalInsertRelationship(b *testing.B) {
	db := setupSQLite(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var doctorID int
		err := db.QueryRow(`SELECT id FROM persons WHERE email = 'p7@x.com'`).Scan(&doctorID)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO prescriptions
			(doctor_id, patient_id, drug_id, hospital_id, dose_mg, on_date)
			VALUES (?, ?, 8, 1, 250.0, '2027-01-01')`, doctorID, 201+i%2000); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSambandhaInsertRelationshipVsSQLite(b *testing.B) {
	db := setupSambandhaBench(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i > 0 && i%2000 == 0 { // the 2,000 patients are used up: start from a fresh database
			b.StopTimer()
			db = setupSambandhaBench(b)
			b.StartTimer()
		}
		_, err := db.Exec(`INSERT INTO Prescription {
			doctor: Person(email = 'p7@x.com'),
			patient: Person(email = ?),
			drug: Drug(name = 'Drug7'),
			hospital: Hospital(name = 'Hospital0'),
			dose_mg: 250.0, on: DATE '2027-01-01' }`,
			fmt.Sprintf("p%d@x.com", 200+i%2000))
		if err != nil {
			b.Fatal(err)
		}
	}
}
