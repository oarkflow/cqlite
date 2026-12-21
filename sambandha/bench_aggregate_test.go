package sambandha

import (
	"context"
	"testing"
)

// Aggregate shapes beyond the single GROUP BY in bench_compare_test.go, each
// with the equivalent join/aggregate in the traditional engine.

func benchSambandhaQuery(b *testing.B, q string) {
	db := setupSambandha(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(q)
		if err != nil {
			b.Fatal(err)
		}
		if len(rows) == 0 {
			b.Fatal("no rows")
		}
	}
}

func benchTraditionalQuery(b *testing.B, q string) {
	db := setupTraditional(b)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(ctx, q)
		if err != nil {
			b.Fatal(err)
		}
		n := 0
		for {
			if _, ok := rows.Next(); !ok {
				break
			}
			n++
		}
		if n == 0 {
			b.Fatal("no rows")
		}
	}
}

func BenchmarkSambandhaSumAll(b *testing.B) {
	benchSambandhaQuery(b, `SELECT SUM(dose_mg), COUNT(*), AVG(dose_mg), MIN(dose_mg), MAX(dose_mg) FROM Prescription`)
}
func BenchmarkTraditionalSumAll(b *testing.B) {
	benchTraditionalQuery(b, `SELECT SUM(dose_mg), COUNT(*), AVG(dose_mg), MIN(dose_mg), MAX(dose_mg) FROM prescriptions`)
}

func BenchmarkSambandhaGroupWhere(b *testing.B) {
	benchSambandhaQuery(b, `SELECT doctor.name, SUM(dose_mg), COUNT(*) FROM Prescription WHERE hospital.name = 'Hospital3' GROUP BY doctor.name`)
}
func BenchmarkTraditionalGroupWhere(b *testing.B) {
	benchTraditionalQuery(b, `SELECT d.name, SUM(rx.dose_mg), COUNT(*) FROM prescriptions rx
		JOIN persons d ON d.id = rx.doctor_id JOIN hospitals h ON h.id = rx.hospital_id
		WHERE h.name = 'Hospital3' GROUP BY d.name`)
}

func BenchmarkSambandhaGroupDrug(b *testing.B) {
	benchSambandhaQuery(b, `SELECT drug.name, SUM(dose_mg), COUNT(*), AVG(dose_mg) FROM Prescription GROUP BY drug.name`)
}
func BenchmarkTraditionalGroupDrug(b *testing.B) {
	benchTraditionalQuery(b, `SELECT g.name, SUM(rx.dose_mg), COUNT(*), AVG(rx.dose_mg) FROM prescriptions rx
		JOIN drugs g ON g.id = rx.drug_id GROUP BY g.name`)
}

func BenchmarkSambandhaGroupHaving(b *testing.B) {
	benchSambandhaQuery(b, `SELECT doctor.name, COUNT(*) FROM Prescription GROUP BY doctor.name HAVING COUNT(*) > 10`)
}
func BenchmarkTraditionalGroupHaving(b *testing.B) {
	benchTraditionalQuery(b, `SELECT d.name, COUNT(*) FROM prescriptions rx
		JOIN persons d ON d.id = rx.doctor_id GROUP BY d.name HAVING COUNT(*) > 10`)
}
