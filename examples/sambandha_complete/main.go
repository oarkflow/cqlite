// Complete Sambandha example: declaration, nested insert, path query,
// contracts (owned/shared/referenced/auto), update, history, delete,
// adoption of existing cQlite tables, persistence, verify, compact.
//
// Run: go run ./examples/sambandha_complete
// Expect: relationship queries, historical values, lifecycle plans and storage
// statistics, followed by a completion message. Uses temporary demo databases.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/sambandha"
)

func mustExec(db *sambandha.DB, stmt string, params ...any) *sambandha.Result {
	r, err := db.Exec(stmt, params...)
	if err != nil {
		log.Fatalf("%s\n  -> %v", stmt, err)
	}
	return r
}
func mustQuery(db *sambandha.DB, stmt string, params ...any) {
	rows, err := db.Query(stmt, params...)
	if err != nil {
		log.Fatalf("%s\n  -> %v", stmt, err)
	}
	fmt.Printf("%s\n  -> %v\n", stmt, rows)
}

func main() {
	dir, err := os.MkdirTemp("", "sambandha-example")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)
	db, err := sambandha.Open(filepath.Join(dir, "app.sambandha"), sambandha.Options{})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	fmt.Println("== declare things, relations, contracts ==")
	mustExec(db, `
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
}
relation Approval {
  approves: Prescription REFERENCED,
  by: Person REFERENCED, hospital: Hospital REFERENCED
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
relation Order { customer: Customer OWNED-BY, placed_on: date,
  status: enum('placed','paid','shipped') }
relation Item { order: Order OWNED-BY, product: Product REFERENCED RESTRICT,
  qty: int > 0, price_at_order: decimal }
`)

	fmt.Println("\n== nested insert: one statement, whole relationship ==")
	mustExec(db, `INSERT INTO Prescription {
		doctor: MERGE Person { name: :name, email: :email },
		patient: MERGE Person { name: :name2, email: :email2 },
		drug: MERGE Drug { name: :name3 },
		hospital: MERGE Hospital { name: :name4 },
		dose_mg: :dose_mg, on: DATE :on }`, map[string]any{"name": "Dr. Asha", "email": "asha@hospital.np", "name2": "Sujit", "email2": "sujit@x.com", "name3": "Paracetamol", "name4": "City Hospital", "dose_mg": sambandha.Decimal("500.0"), "on": "2026-12-20"})

	fmt.Println("\n== path queries, no JOINs ==")
	mustQuery(db, `SELECT patient.name, dose_mg FROM Prescription
		WHERE doctor.name = :name AND drug.name = :name2`, map[string]any{"name": "Dr. Asha", "name2": "Paracetamol"})
	mustQuery(db, `SELECT prescriptions_as_doctor.patient.name FROM Person WHERE name = :name`, map[string]any{"name": "Dr. Asha"})
	mustQuery(db, `SELECT DISTINCT prescriptions_as_doctor.patient.prescriptions_as_patient.drug.name
		FROM Person WHERE name = :name`, map[string]any{"name": "Dr. Asha"})
	mustQuery(db, `SELECT doctor.name, SUM(dose_mg), COUNT(*) FROM Prescription GROUP BY doctor.name`)
	mustQuery(db, `SELECT name, prescriptions { drug.name as drug_name, dose_mg, doctor.name as prescribed_by }
		FROM Person WHERE name = :name`, map[string]any{"name": "Sujit"})

	fmt.Println("\n== update keeps history; AS OF and WHY ==")
	tx := db.Stats()["tx"]
	mustExec(db, `UPDATE Prescription SET dose_mg = :dose_mg WHERE patient.name = :name`, map[string]any{"dose_mg": sambandha.Decimal("250.0"), "name": "Sujit"})
	mustQuery(db, `SELECT dose_mg FROM Prescription WHERE patient.name = :name`, map[string]any{"name": "Sujit"})
	mustQuery(db, `SELECT dose_mg FROM Prescription AS OF :tx WHERE patient.name = :name`, map[string]any{"tx": tx, "name": "Sujit"})
	mustQuery(db, `SELECT WHY dose_mg FROM Prescription WHERE patient.name = :name`, map[string]any{"name": "Sujit"})

	fmt.Println("\n== shop contracts: owned / shared / referenced / auto ==")
	mustExec(db, `INSERT INTO Product { sku: :sku, title: :title, price: :price }`, map[string]any{"sku": "SKU-9", "title": "Widget", "price": sambandha.Decimal("499.00")})
	mustExec(db, `INSERT INTO Customer { email: :email, name: :name,
		addresses: [{ street: :street, zip: :zip, city: :city }] }`, map[string]any{"email": "ada@x.com", "name": "Ada", "street": "1 Main", "zip": "10001", "city": "NYC"})
	mustQuery(db, `SELECT wallet.balance FROM Customer WHERE email = :email`, map[string]any{"email": "ada@x.com"})
	mustExec(db, `INSERT INTO Customer(email = :email).orders {
		placed_on: DATE :placed_on, status: :status }`, map[string]any{"email": "ada@x.com", "placed_on": "2026-12-21", "status": "placed"})
	mustQuery(db, `SELECT name, orders.status FROM Customer WHERE addresses.city = :city`, map[string]any{"city": "NYC"})
	mustExec(db, `INSERT INTO Customer { email: :email, name: :name,
		addresses: [{ street: :street, zip: :zip, city: :city }] }`, map[string]any{"email": "bob@x.com", "name": "Bob", "street": "1 Main", "zip": "10001", "city": "NYC"})
	mustExec(db, `UPDATE Customer SET addresses.city = :city WHERE email = :email`, map[string]any{"city": "Brooklyn", "email": "ada@x.com"})
	fmt.Println("shared copy-on-edit: Bob keeps NYC")
	mustQuery(db, `SELECT addresses.city FROM Customer WHERE email = :email`, map[string]any{"email": "bob@x.com"})

	fmt.Println("\n== explain + delete follows the contract ==")
	res := mustExec(db, `EXPLAIN DELETE FROM Customer WHERE email = :email`, map[string]any{"email": "ada@x.com"})
	fmt.Println(res.Plan)
	mustExec(db, `DELETE FROM Customer WHERE email = :email`, map[string]any{"email": "ada@x.com"})
	mustQuery(db, `SELECT status FROM Order`)
	if _, err := db.Exec(`DELETE FROM Person WHERE name = :name`, map[string]any{"name": "Dr. Asha"}); err != nil {
		fmt.Println("restrict works:", err)
	}

	fmt.Println("\n== adopt existing cQlite tables ==")
	src, err := cqlite.Open(filepath.Join(dir, "legacy.db"), cqlite.Options{})
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	for _, q := range []string{
		`CREATE TABLE persons (id INTEGER PRIMARY KEY, name TEXT, email TEXT)`,
		`CREATE TABLE drugs (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE hospitals (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE prescriptions (id INTEGER PRIMARY KEY, doctor_id INTEGER,
			patient_id INTEGER, drug_id INTEGER, hospital_id INTEGER,
			dose_mg DECIMAL, on_date TEXT)`,
		`INSERT INTO persons VALUES (17,'Dr. Bibek','bibek@hospital.np'),(43,'Mina','mina@x.com')`,
		`INSERT INTO drugs VALUES (10,'Ibuprofen')`,
		`INSERT INTO hospitals VALUES (4,'General Hospital')`,
		`INSERT INTO prescriptions VALUES (1,17,43,10,4,200.0,'2026-12-19')`,
	} {
		if _, err := src.Exec(ctx, q); err != nil {
			log.Fatal(err)
		}
	}
	legacy, err := sambandha.Open(":memory:", sambandha.Options{})
	if err != nil {
		log.Fatal(err)
	}
	legacy.AttachSource(src)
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
		mustExec(legacy, q)
	}
	mustQuery(legacy, `SELECT patient.name, dose_mg FROM Prescription WHERE doctor.name = :name`, map[string]any{"name": "Dr. Bibek"})

	fmt.Println("\n== verify, compact, stats ==")
	if err := db.Verify(); err != nil {
		log.Fatal(err)
	}
	segs, err := db.Compact()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("segments:", segs)
	fmt.Println("stats:", db.Stats())
	fmt.Println("\nOK: complete Sambandha example finished")
}
