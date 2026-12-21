package benchmark

// Scale comparison: the same prescriptions dataset, the same questions, in
//
//   sqlite     real SQLite (mattn/go-sqlite3, in-memory, normalized tables, indexes)
//   cqlite     cQlite's SQL engine (same schema and SQL as SQLite)
//   sambandha  the relationship engine (path queries, no joins)
//
// at several sizes. Every engine is first checked against SQLite for the same
// answers, then timed. Run with:
//
//	BENCH_SCALES=10000,100000,1000000 go test -run xxx -bench Scale -benchtime=2s -timeout 60m -v
//
// Dimensions: 200 doctors, patients = rows/5 (at least 2000), 50 drugs, 10 hospitals.

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/sambandha"
)

const (
	scDoctors   = 200
	scDrugs     = 50
	scHospitals = 10
)

func scalesFromEnv() []int {
	spec := os.Getenv("BENCH_SCALES")
	if spec == "" {
		spec = "10000,100000"
	}
	var out []int
	for _, f := range strings.Split(spec, ",") {
		if n, err := strconv.Atoi(strings.TrimSpace(f)); err == nil && n > 0 {
			out = append(out, n)
		}
	}
	return out
}

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return def
}

func patientsFor(n int) int {
	p := n / 5
	if p < 2000 {
		p = 2000
	}
	return p
}

// row i of the dataset (identical for every engine)
type rx struct {
	id, doctor, patient, drug, hosp int
	dose                            float64
	date                            string
}

func rxRow(i, patients int) rx {
	day := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, i/2000)
	return rx{
		id: i + 1, doctor: i % scDoctors, patient: scDoctors + i%patients,
		drug: i % scDrugs, hosp: i % scHospitals,
		dose: 100 + float64(i%97)*2.5, // exact binary fractions: sums compare exactly
		date: day.Format("2006-01-02"),
	}
}

// ---------- the question set ----------

type question struct {
	name    string
	sqlText string // SQLite / cQlite
	path    string // Sambandha
	checked bool   // compared across engines before timing
}

var questions = []question{
	{"path_lookup",
		`SELECT p.name, rx.dose_mg FROM prescriptions rx JOIN persons p ON p.id = rx.patient_id
		 JOIN persons d ON d.id = rx.doctor_id JOIN drugs g ON g.id = rx.drug_id
		 WHERE d.name = :doctor AND g.name = :drug`,
		`SELECT patient.name, dose_mg FROM Prescription WHERE doctor.name = :doctor AND drug.name = :drug`, true},
	{"group_doctor",
		`SELECT d.name, SUM(rx.dose_mg), COUNT(*) FROM prescriptions rx JOIN persons d ON d.id = rx.doctor_id GROUP BY d.name`,
		`SELECT doctor.name, SUM(dose_mg), COUNT(*) FROM Prescription GROUP BY doctor.name`, true},
	{"group_drug_avg",
		`SELECT g.name, SUM(rx.dose_mg), COUNT(*), AVG(rx.dose_mg) FROM prescriptions rx JOIN drugs g ON g.id = rx.drug_id GROUP BY g.name`,
		`SELECT drug.name, SUM(dose_mg), COUNT(*), AVG(dose_mg) FROM Prescription GROUP BY drug.name`, true},
	{"group_where",
		`SELECT d.name, SUM(rx.dose_mg), COUNT(*) FROM prescriptions rx JOIN persons d ON d.id = rx.doctor_id
		 JOIN hospitals h ON h.id = rx.hospital_id WHERE h.name = :hospital GROUP BY d.name`,
		`SELECT doctor.name, SUM(dose_mg), COUNT(*) FROM Prescription WHERE hospital.name = :hospital GROUP BY doctor.name`, true},
	{"sum_all",
		`SELECT SUM(dose_mg), COUNT(*), AVG(dose_mg), MIN(dose_mg), MAX(dose_mg) FROM prescriptions`,
		`SELECT SUM(dose_mg), COUNT(*), AVG(dose_mg), MIN(dose_mg), MAX(dose_mg) FROM Prescription`, true},
	{"having",
		`SELECT d.name, COUNT(*) FROM prescriptions rx JOIN persons d ON d.id = rx.doctor_id GROUP BY d.name HAVING COUNT(*) > :min_rx`,
		`SELECT doctor.name, COUNT(*) FROM Prescription GROUP BY doctor.name HAVING COUNT(*) > :min_rx`, true},
	{"multi_hop",
		`SELECT DISTINCT g2.name FROM prescriptions rx1 JOIN persons d ON d.id = rx1.doctor_id
		 JOIN prescriptions rx2 ON rx2.patient_id = rx1.patient_id JOIN drugs g2 ON g2.id = rx2.drug_id
		 WHERE d.name = :doctor`,
		`SELECT DISTINCT prescriptions_as_doctor.patient.prescriptions_as_patient.drug.name FROM Person WHERE name = :doctor`, true},
}

// questionArgs are the named parameters each question binds, shared by every engine.
var questionArgs = map[string]map[string]any{
	"path_lookup": {"doctor": "Person7", "drug": "Drug7"},
	"group_where": {"hospital": "Hospital3"},
	"having":      {"min_rx": 10},
	"multi_hop":   {"doctor": "Person7"},
}

func (q question) sqliteArgs() []any {
	var out []any
	for k, v := range questionArgs[q.name] {
		out = append(out, sql.Named(k, v))
	}
	return out
}

func (q question) cqliteArgs() []any {
	var out []any
	for k, v := range questionArgs[q.name] {
		out = append(out, cqlite.Named(k, v))
	}
	return out
}

// ---------- engines ----------

type engine interface {
	name() string
	// run executes one question and returns its rows as comparable text.
	run(q question) ([][]string, error)
	insertOne(i int) error
}

// SQLite ----------------------------------------------------------------

type sqliteEngine struct {
	db       *sql.DB
	patients int
	next     int
}

func (e *sqliteEngine) name() string { return "sqlite" }

func newSQLite(b *testing.B, n int) *sqliteEngine {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		b.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	patients := patientsFor(n)
	for _, q := range []string{
		`CREATE TABLE persons (id INTEGER PRIMARY KEY, name TEXT, email TEXT)`,
		`CREATE TABLE drugs (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE hospitals (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE prescriptions (id INTEGER PRIMARY KEY, doctor_id INTEGER, patient_id INTEGER,
			drug_id INTEGER, hospital_id INTEGER, dose_mg DECIMAL, on_date TEXT)`,
	} {
		if _, err := db.Exec(q); err != nil {
			b.Fatal(err)
		}
	}
	tx, _ := db.Begin()
	ins, _ := tx.Prepare(`INSERT INTO persons VALUES (?,?,?)`)
	for i := 0; i < scDoctors+patients; i++ {
		ins.Exec(i+1, fmt.Sprintf("Person%d", i), fmt.Sprintf("p%d@x.com", i))
	}
	for i := 0; i < scDrugs; i++ {
		tx.Exec(`INSERT INTO drugs VALUES (?,?)`, i+1, fmt.Sprintf("Drug%d", i))
	}
	for i := 0; i < scHospitals; i++ {
		tx.Exec(`INSERT INTO hospitals VALUES (?,?)`, i+1, fmt.Sprintf("Hospital%d", i))
	}
	rxIns, _ := tx.Prepare(`INSERT INTO prescriptions VALUES (?,?,?,?,?,?,?)`)
	for i := 0; i < n; i++ {
		r := rxRow(i, patients)
		if _, err := rxIns.Exec(r.id, r.doctor+1, r.patient+1, r.drug+1, r.hosp+1, r.dose, r.date); err != nil {
			b.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
	// generous indexing, including covering indexes for the aggregates, so
	// SQLite is not handicapped
	for _, q := range []string{
		`CREATE INDEX rx_doctor ON prescriptions(doctor_id, dose_mg)`,
		`CREATE INDEX rx_drug ON prescriptions(drug_id, dose_mg)`,
		`CREATE INDEX rx_patient ON prescriptions(patient_id, drug_id)`,
		`CREATE INDEX rx_hosp ON prescriptions(hospital_id, doctor_id, dose_mg)`,
		`CREATE INDEX persons_name ON persons(name)`,
		`CREATE INDEX drugs_name ON drugs(name)`,
		`CREATE INDEX hosp_name ON hospitals(name)`,
		`ANALYZE`,
	} {
		if _, err := db.Exec(q); err != nil {
			b.Fatal(q, err)
		}
	}
	return &sqliteEngine{db: db, patients: patients, next: n}
}

func (e *sqliteEngine) run(q question) ([][]string, error) {
	rows, err := e.db.Query(q.sqlText, q.sqliteArgs()...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	var out [][]string
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		row := make([]string, len(cols))
		for i, v := range vals {
			row[i] = fmt.Sprint(v)
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func (e *sqliteEngine) insertOne(i int) error {
	r := rxRow(i, e.patients)
	_, err := e.db.Exec(`INSERT INTO prescriptions VALUES (?,?,?,?,?,?,?)`, e.next+1, r.doctor+1, r.patient+1, r.drug+1, r.hosp+1, r.dose, "2099-01-01")
	e.next++
	return err
}

// cQlite ----------------------------------------------------------------

type cqliteEngine struct {
	db       *cqlite.DB
	patients int
	next     int
}

func (e *cqliteEngine) name() string { return "cqlite" }

func newCQlite(b *testing.B, n int) *cqliteEngine {
	db, err := cqlite.Open(b.TempDir()+"/c.db", cqlite.Options{Synchronous: "OFF"})
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	patients := patientsFor(n)
	must := func(q string, args ...any) {
		if _, err := db.Exec(ctx, q, args...); err != nil {
			b.Fatal(q, err)
		}
	}
	for _, q := range []string{
		`CREATE TABLE persons (id INTEGER PRIMARY KEY, name TEXT, email TEXT)`,
		`CREATE TABLE drugs (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE hospitals (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE prescriptions (id INTEGER PRIMARY KEY, doctor_id INTEGER, patient_id INTEGER,
			drug_id INTEGER, hospital_id INTEGER, dose_mg DECIMAL, on_date TEXT)`,
		`CREATE INDEX rx_doctor ON prescriptions(doctor_id, dose_mg)`,
		`CREATE INDEX rx_drug ON prescriptions(drug_id, dose_mg)`,
		`CREATE INDEX rx_patient ON prescriptions(patient_id, drug_id)`,
		`CREATE INDEX rx_hosp ON prescriptions(hospital_id, doctor_id, dose_mg)`,
		`CREATE INDEX persons_name ON persons(name)`,
		`CREATE INDEX drugs_name ON drugs(name)`,
		`CREATE INDEX hosp_name ON hospitals(name)`,
		`BEGIN`,
	} {
		must(q)
	}
	for i := 0; i < scDoctors+patients; i++ {
		must(`INSERT INTO persons VALUES (?,?,?)`, i+1, fmt.Sprintf("Person%d", i), fmt.Sprintf("p%d@x.com", i))
	}
	for i := 0; i < scDrugs; i++ {
		must(`INSERT INTO drugs VALUES (?,?)`, i+1, fmt.Sprintf("Drug%d", i))
	}
	for i := 0; i < scHospitals; i++ {
		must(`INSERT INTO hospitals VALUES (?,?)`, i+1, fmt.Sprintf("Hospital%d", i))
	}
	for i := 0; i < n; i++ {
		r := rxRow(i, patients)
		must(`INSERT INTO prescriptions VALUES (?,?,?,?,?,?,?)`, r.id, r.doctor+1, r.patient+1, r.drug+1, r.hosp+1, r.dose, r.date)
	}
	must(`COMMIT`)
	return &cqliteEngine{db: db, patients: patients, next: n}
}

func (e *cqliteEngine) run(q question) ([][]string, error) {
	rows, err := e.db.Query(context.Background(), q.sqlText, q.cqliteArgs()...)
	if err != nil {
		return nil, err
	}
	var out [][]string
	for {
		r, ok := rows.Next()
		if !ok {
			return out, nil
		}
		row := make([]string, len(r))
		for i, v := range r {
			row[i] = fmt.Sprint(v)
		}
		out = append(out, row)
	}
}

func (e *cqliteEngine) insertOne(i int) error {
	r := rxRow(i, e.patients)
	_, err := e.db.Exec(context.Background(), `INSERT INTO prescriptions VALUES (?,?,?,?,?,?,?)`, e.next+1, r.doctor+1, r.patient+1, r.drug+1, r.hosp+1, r.dose, "2099-01-01")
	e.next++
	return err
}

// Sambandha --------------------------------------------------------------

type sambEngine struct {
	db       *sambandha.DB
	patients int
	counter  int
}

func (e *sambEngine) name() string { return "sambandha" }

const scSchema = `
thing Person { name: text, email: text NATURAL KEY }
thing Drug { name: text NATURAL KEY }
thing Hospital { name: text NATURAL KEY }
relation Prescription {
  doctor: Person REFERENCED RESTRICT, patient: Person REFERENCED RESTRICT,
  drug: Drug REFERENCED RESTRICT, hospital: Hospital REFERENCED,
  dose_mg: decimal > 0, on: date,
  unique (doctor, patient, drug, on)
}`

const scInsert = `INSERT INTO Prescription {
	doctor: MERGE Person { name: :doctor_name, email: :doctor_email },
	patient: MERGE Person { name: :patient_name, email: :patient_email },
	drug: MERGE Drug { name: :drug_name }, hospital: MERGE Hospital { name: :hospital_name },
	dose_mg: :dose, on: :on }`

func (e *sambEngine) insertRow(r rx) error {
	_, err := e.db.Exec(scInsert, map[string]any{
		"doctor_name": fmt.Sprintf("Person%d", r.doctor), "doctor_email": fmt.Sprintf("p%d@x.com", r.doctor),
		"patient_name": fmt.Sprintf("Person%d", r.patient), "patient_email": fmt.Sprintf("p%d@x.com", r.patient),
		"drug_name": fmt.Sprintf("Drug%d", r.drug), "hospital_name": fmt.Sprintf("Hospital%d", r.hosp),
		"dose": sambandha.Decimal(strconv.FormatFloat(r.dose, 'f', -1, 64)), "on": r.date,
	})
	return err
}

func newSamb(b *testing.B, n int) *sambEngine {
	db, err := sambandha.Open(":memory:", sambandha.Options{SyncOff: true})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := db.Exec(scSchema); err != nil {
		b.Fatal(err)
	}
	e := &sambEngine{db: db, patients: patientsFor(n)}
	db.Exec(`BEGIN`)
	for i := 0; i < n; i++ {
		if err := e.insertRow(rxRow(i, e.patients)); err != nil {
			b.Fatal(i, err)
		}
	}
	if _, err := db.Exec(`COMMIT`); err != nil {
		b.Fatal(err)
	}
	return e
}

func (e *sambEngine) run(q question) ([][]string, error) {
	rows, err := e.db.Query(q.path, questionArgs[q.name])
	if err != nil {
		return nil, err
	}
	var out [][]string
	for _, r := range rows {
		keys := make([]string, 0, len(r))
		for k := range r {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		row := make([]string, len(keys))
		for i, k := range keys {
			row[i] = fmt.Sprint(r[k])
		}
		out = append(out, row)
	}
	return out, nil
}

func (e *sambEngine) insertOne(i int) error {
	e.counter++
	r := rxRow(i, e.patients)
	// a fresh day for every 1000 inserts: within one day the patient differs on every call
	// (patients >= 2000), so (doctor, patient, drug, date) never repeats
	r.date = time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, e.counter/1000).Format("2006-01-02")
	r.doctor, r.patient = e.counter%scDoctors, scDoctors+e.counter%e.patients
	return e.insertRow(r)
}

// ---------- correctness gate ----------

// canon turns result rows into a sorted, numerically normalized form so the
// engines' differing column order and number formatting compare equal.
func canon(rows [][]string) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		parts := make([]string, len(r))
		for j, v := range r {
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				parts[j] = strconv.FormatFloat(math.Round(f*1e6)/1e6, 'f', -1, 64)
			} else {
				parts[j] = v
			}
		}
		sort.Strings(parts) // column order differs between engines (map keys vs select list)
		out[i] = strings.Join(parts, "|")
	}
	sort.Strings(out)
	return out
}

func checkAgainst(b *testing.B, ref, other engine, q question) {
	b.Helper()
	want, err := ref.run(q)
	if err != nil {
		b.Fatalf("%s %s: %v", ref.name(), q.name, err)
	}
	got, err := other.run(q)
	if err != nil {
		b.Fatalf("%s %s: %v", other.name(), q.name, err)
	}
	cw, cg := canon(want), canon(got)
	if len(cw) != len(cg) {
		b.Fatalf("%s on %s: %d rows, sqlite has %d", other.name(), q.name, len(cg), len(cw))
	}
	for i := range cw {
		if cw[i] != cg[i] {
			b.Fatalf("%s on %s differs from sqlite at row %d:\n  %s\n  %s", other.name(), q.name, i, cg[i], cw[i])
		}
	}
}

func memorySnapshot() runtime.MemStats {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m
}

func reportLoadMemory(b *testing.B, n int, engine string, before, after runtime.MemStats) {
	b.Helper()
	b.Logf("LOAD rows=%d engine=%s heap_change_mb=%.1f process_live_heap_mb=%.1f go_alloc_mb=%.1f go_allocs=%d",
		n, engine, (float64(after.HeapAlloc)-float64(before.HeapAlloc))/1e6,
		float64(after.HeapAlloc)/1e6,
		float64(after.TotalAlloc-before.TotalAlloc)/1e6,
		after.Mallocs-before.Mallocs)
}

// ---------- the benchmark ----------

func BenchmarkScale(b *testing.B) {
	cqliteMax := envInt("BENCH_CQLITE_MAX", 100000)
	for _, n := range scalesFromEnv() {
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			mem0 := memorySnapshot()
			t0 := time.Now()
			ref := newSQLite(b, n)
			b.Logf("LOAD rows=%d engine=sqlite seconds=%.2f", n, time.Since(t0).Seconds())
			mem1 := memorySnapshot()
			reportLoadMemory(b, n, "sqlite-go-heap", mem0, mem1)

			engines := []engine{ref}
			mem0 = memorySnapshot()
			t0 = time.Now()
			samb := newSamb(b, n)
			b.Logf("LOAD rows=%d engine=sambandha seconds=%.2f", n, time.Since(t0).Seconds())
			mem1 = memorySnapshot()
			reportLoadMemory(b, n, "sambandha", mem0, mem1)
			engines = append(engines, samb)
			if n <= cqliteMax {
				mem0 = memorySnapshot()
				t0 = time.Now()
				c := newCQlite(b, n)
				b.Logf("LOAD rows=%d engine=cqlite seconds=%.2f", n, time.Since(t0).Seconds())
				mem1 = memorySnapshot()
				reportLoadMemory(b, n, "cqlite", mem0, mem1)
				engines = append(engines, c)
			}

			// same answers or no timing
			for _, e := range engines[1:] {
				for _, q := range questions {
					if q.checked {
						checkAgainst(b, ref, e, q)
					}
				}
			}
			b.Logf("CHECK rows=%d all engines agree with sqlite on %d questions", n, countChecked())

			for _, q := range questions {
				for _, e := range engines {
					b.Run(q.name+"/"+e.name(), func(b *testing.B) {
						b.ReportAllocs()
						for i := 0; i < b.N; i++ {
							if _, err := e.run(q); err != nil {
								b.Fatal(err)
							}
						}
					})
				}
			}
			for _, e := range engines {
				b.Run("insert_one/"+e.name(), func(b *testing.B) {
					b.ReportAllocs()
					for i := 0; i < b.N; i++ {
						if err := e.insertOne(n + i); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}

func countChecked() int {
	c := 0
	for _, q := range questions {
		if q.checked {
			c++
		}
	}
	return c
}
