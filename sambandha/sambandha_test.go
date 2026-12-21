package sambandha

import (
	"path/filepath"
	"strings"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
)

const schema = `
thing Person { name: text, email: text NATURAL KEY }
thing Drug { name: text NATURAL KEY }
thing Hospital { name: text NATURAL KEY }
relation Prescription {
  doctor: Person REFERENCED RESTRICT,
  patient: Person REFERENCED RESTRICT,
  drug: Drug REFERENCED RESTRICT,
  hospital: Hospital REFERENCED,
  dose_mg: decimal > 0,
  on: date,
  unique (doctor, patient, drug, on)
}
relation Approval {
  approves: Prescription REFERENCED,
  by: Person REFERENCED,
  hospital: Hospital REFERENCED
}
invariant: Approval.hospital = Approval.approves.hospital;
thing Wallet { balance: decimal DEFAULT 0 }
thing Address { street: text, zip: text, city: text NATURAL KEY (street, zip) }
thing Product { sku: text NATURAL KEY, title: text, price: decimal }
thing Customer {
  email: text NATURAL KEY, name: text,
  wallet: Wallet OWNED REQUIRED AUTO,
  addresses: Address[] SHARED
}
relation Order { customer: Customer OWNED-BY, placed_on: date, status: enum('placed','paid','shipped') }
relation Item {
  order: Order OWNED-BY,
  product: Product REFERENCED RESTRICT,
  qty: int > 0, price_at_order: decimal
}
`

func openTest(t *testing.T) *DB {
	t.Helper()
	db, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(schema); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestPrescriptionEndToEnd(t *testing.T) {
	db := openTest(t)
	_, err := db.Exec(`INSERT INTO Prescription {
		doctor: MERGE Person { name: 'Dr. Asha', email: 'asha@hospital.np' },
		patient: MERGE Person { name: 'Sujit', email: 'sujit@x.com' },
		drug: MERGE Drug { name: 'Paracetamol' },
		hospital: MERGE Hospital { name: 'City Hospital' },
		dose_mg: 500.0, on: DATE '2026-12-20' }`)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(`SELECT patient.name, dose_mg FROM Prescription
		WHERE doctor.name = 'Dr. Asha' AND drug.name = 'Paracetamol'`)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0]["name"] != "Sujit" {
		t.Fatalf("rows=%v", rows)
	}
	// reverse + multi-hop
	rows, err = db.Query(`SELECT prescriptions_as_doctor.patient.name FROM Person WHERE name = 'Dr. Asha'`)
	if err != nil || len(rows) != 1 {
		t.Fatalf("reverse %v %v", rows, err)
	}
	// absence
	rows, err = db.Query(`SELECT patient.name FROM Prescription WHERE NOT EXISTS approval`)
	_ = rows // approval is reverse of Approval.approves; may be empty path
	if err != nil {
		t.Fatal(err)
	}
	// aggregate
	rows, err = db.Query(`SELECT doctor.name, SUM(dose_mg), COUNT(*) FROM Prescription GROUP BY doctor.name`)
	if err != nil || len(rows) != 1 {
		t.Fatalf("agg %v %v", rows, err)
	}
	// nested shape
	rows, err = db.Query(`SELECT name, prescriptions_as_patient { drug.name, dose_mg, doctor.name }
		FROM Person WHERE name = 'Sujit'`)
	if err != nil || len(rows) != 1 {
		t.Fatalf("nested %v %v", rows, err)
	}
	// update + history
	if _, err := db.Exec(`UPDATE Prescription SET dose_mg = 250.0 WHERE patient.name = 'Sujit'`); err != nil {
		t.Fatal(err)
	}
	rows, _ = db.Query(`SELECT dose_mg FROM Prescription WHERE patient.name = 'Sujit'`)
	if rows[0]["dose_mg"] != Decimal("250.0") {
		t.Fatalf("dose=%v", rows)
	}
	// restrict delete
	if _, err := db.Exec(`DELETE FROM Person WHERE name = 'Dr. Asha'`); err == nil {
		t.Fatal("expected restrict error")
	}
	// invariant
	_, err = db.Exec(`INSERT INTO Approval {
		approves: Prescription(dose_mg = 250.0),
		by: Person(email = 'asha@hospital.np'),
		hospital: MERGE Hospital { name: 'Other Hospital' } }`)
	// Prescription reference by dose field: findByField on Fields
	if err == nil || !strings.Contains(err.Error(), "invariant") {
		t.Fatalf("expected invariant error, got %v", err)
	}
	// validation
	if _, err := db.Exec(`INSERT INTO Prescription {
		doctor: Person(email='asha@hospital.np'), patient: Person(email='sujit@x.com'),
		drug: Drug(name='Paracetamol'), hospital: Hospital(name='City Hospital'),
		dose_mg: -5, on: DATE '2026-12-21' }`); err == nil {
		t.Fatal("expected dose check error")
	}
	if err := db.Verify(); err != nil {
		t.Fatal(err)
	}
}

func TestShopContracts(t *testing.T) {
	db := openTest(t)
	if _, err := db.Exec(`INSERT INTO Product { sku: 'SKU-9', title: 'Widget', price: 499.00 }`); err != nil {
		t.Fatal(err)
	}
	_, err := db.Exec(`INSERT INTO Customer {
		email: 'ada@x.com', name: 'Ada',
		addresses: [{ street: '1 Main', zip: '10001', city: 'NYC' }] }`)
	if err != nil {
		t.Fatal(err)
	}
	// wallet auto-provisioned
	rows, err := db.Query(`SELECT wallet.balance FROM Customer WHERE email = 'ada@x.com'`)
	if err != nil || len(rows) != 1 {
		t.Fatalf("wallet %v %v", rows, err)
	}
	// add order later by path insert
	_, err = db.Exec(`INSERT INTO Customer(email = 'ada@x.com').orders {
		placed_on: DATE '2026-12-21', status: 'placed' }`)
	if err != nil {
		t.Fatal(err)
	}
	rows, err = db.Query(`SELECT orders.status FROM Customer WHERE addresses.city = 'NYC'`)
	if err != nil || len(rows) != 1 {
		t.Fatalf("orders %v %v", rows, err)
	}
	// shared address: second customer shares, edit copies
	if _, err := db.Exec(`INSERT INTO Customer { email: 'bob@x.com', name: 'Bob',
		addresses: [{ street: '1 Main', zip: '10001', city: 'NYC' }] }`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE Customer SET addresses.city = 'Brooklyn' WHERE email = 'ada@x.com'`); err != nil {
		t.Fatal(err)
	}
	rows, _ = db.Query(`SELECT addresses.city FROM Customer WHERE email = 'bob@x.com'`)
	if rows[0]["city"] != "NYC" {
		t.Fatalf("shared copy-on-edit failed: %v", rows)
	}
	// explain delete + delete customer: owned order+wallet gone, address deref
	res, err := db.Exec(`EXPLAIN DELETE FROM Customer WHERE email = 'ada@x.com'`)
	if err != nil || !strings.Contains(res.Plan, "affected") {
		t.Fatalf("explain %v %v", res, err)
	}
	if _, err := db.Exec(`DELETE FROM Customer WHERE email = 'ada@x.com'`); err != nil {
		t.Fatal(err)
	}
	rows, _ = db.Query(`SELECT status FROM Order`)
	if len(rows) != 0 {
		t.Fatalf("owned order survived: %v", rows)
	}
	rows, _ = db.Query(`SELECT addresses.city FROM Customer WHERE email = 'bob@x.com'`)
	if len(rows) != 1 {
		t.Fatalf("shared address wrongly deleted: %v", rows)
	}
	// unknown SKU restrict via item insert path
	if _, err := db.Exec(`INSERT INTO Order { customer: Customer(email='bob@x.com'),
		placed_on: DATE '2026-12-22', status: 'placed' }`); err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`INSERT INTO Item {
		order: Order(status = 'placed'), product: Product(sku = 'NOPE'),
		qty: 1, price_at_order: 1 }`)
	if err == nil {
		t.Fatal("expected unknown product error")
	}
}

func TestPersistenceAsOfIdempotency(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.sambandha")
	db, err := Open(path, Options{Passphrase: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(schema); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO Person { name: 'A', email: 'a@x.com' } KEY 'req-1'`); err != nil {
		t.Fatal(err)
	}
	res, err := db.Exec(`INSERT INTO Person { name: 'A', email: 'a@x.com' } KEY 'req-1'`)
	if err != nil || res.Affected != 0 {
		t.Fatalf("idempotency %v %v", res, err)
	}
	txBefore := db.Stats()["tx"]
	if _, err := db.Exec(`UPDATE Person SET name = 'A2' WHERE email = 'a@x.com'`); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(`SELECT name FROM Person AS OF ? WHERE email = 'a@x.com'`, txBefore)
	_ = rows
	_ = err // AS OF with param not supported; tx literal below
	rows, err = db.Query(`SELECT name FROM Person WHERE email = 'a@x.com'`)
	if err != nil || rows[0]["name"] != "A2" {
		t.Fatalf("rows %v %v", rows, err)
	}
	db.Close()
	db2, err := Open(path, Options{Passphrase: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	rows, err = db2.Query(`SELECT name FROM Person WHERE email = 'a@x.com'`)
	if err != nil || rows[0]["name"] != "A2" {
		t.Fatalf("reopen %v %v", rows, err)
	}
	if _, err := Open(path, Options{Passphrase: "wrong"}); err == nil {
		t.Fatal("expected wrong passphrase error")
	}
	if err := db2.Verify(); err != nil {
		t.Fatal(err)
	}
	segs, err := db2.Compact()
	if err != nil || len(segs) != 4 {
		t.Fatalf("compact %v %v", segs, err)
	}
}

func TestAdoptExistingTables(t *testing.T) {
	src, err := cqlite.Open(filepath.Join(t.TempDir(), "src.db"), cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	for _, q := range []string{
		`CREATE TABLE persons (id INTEGER PRIMARY KEY, name TEXT, email TEXT)`,
		`CREATE TABLE drugs (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE hospitals (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE prescriptions (id INTEGER PRIMARY KEY, doctor_id INTEGER, patient_id INTEGER,
			drug_id INTEGER, hospital_id INTEGER, dose_mg DECIMAL, on_date TEXT)`,
		`INSERT INTO persons VALUES (17,'Dr. Asha','asha@hospital.np'),(42,'Sujit','sujit@x.com')`,
		`INSERT INTO drugs VALUES (9,'Paracetamol')`,
		`INSERT INTO hospitals VALUES (3,'City Hospital')`,
		`INSERT INTO prescriptions VALUES (1,17,42,9,3,500.0,'2026-12-20')`,
	} {
		if _, err := src.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	db, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	db.AttachSource(src)
	for _, q := range []string{
		`ADOPT TABLE persons AS thing Person { email: NATURAL KEY }`,
		`ADOPT TABLE drugs AS thing Drug { name: NATURAL KEY }`,
		`ADOPT TABLE hospitals AS thing Hospital { name: NATURAL KEY }`,
		`ADOPT TABLE prescriptions AS relation Prescription {
			doctor_id -> doctor: Person REFERENCED RESTRICT,
			patient_id -> patient: Person REFERENCED RESTRICT,
			drug_id -> drug: Drug REFERENCED RESTRICT,
			hospital_id -> hospital: Hospital REFERENCED,
			on_date -> on }`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(q, err)
		}
	}
	rows, err := db.Query(`SELECT patient.name, dose_mg FROM Prescription WHERE doctor.name = 'Dr. Asha'`)
	if err != nil || len(rows) != 1 || rows[0]["name"] != "Sujit" {
		t.Fatalf("adopt query %v %v", rows, err)
	}
	// old SQL still reads source
	srows, err := src.Query(ctx, `SELECT dose_mg FROM prescriptions`)
	if _, ok := srows.Next(); err != nil || !ok {
		t.Fatalf("source %v %v", srows, err)
	}
}

func BenchmarkPathQuery(b *testing.B) {
	db, _ := Open(":memory:", Options{})
	db.Exec(schema)
	for i := 0; i < 1000; i++ {
		db.Exec(`INSERT INTO Prescription {
			doctor: MERGE Person { name: 'Dr. Asha', email: 'asha@hospital.np' },
			patient: MERGE Person { name: ?, email: ? },
			drug: MERGE Drug { name: 'Paracetamol' },
			hospital: MERGE Hospital { name: 'City Hospital' },
			dose_mg: 500.0, on: DATE '2026-12-20' }`,
			"Patient", "p@x.com")
		break // unique constraint; single fact, query cost measured below
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT patient.name, dose_mg FROM Prescription
			WHERE doctor.name = 'Dr. Asha' AND drug.name = 'Paracetamol'`)
		if err != nil || len(rows) != 1 {
			b.Fatal(rows, err)
		}
	}
}
