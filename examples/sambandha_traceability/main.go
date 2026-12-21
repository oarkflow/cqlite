// Supply-chain traceability: find stores affected by a recalled supplier lot.
//
// Shows: n-ary shipment relations, multi-hop paths, DISTINCT, grouped totals,
// and a reference contract that prevents deleting a lot still in shipments.
// Run: go run ./examples/sambandha_traceability
// Expect: two affected stores, 15 recalled units, and a protected lot record.
// All supplier, lot and store data are fictional; no external services needed.
package main

import (
	"encoding/json"
	"fmt"

	"github.com/oarkflow/cqlite/sambandha"
)

func main() {
	db, err := sambandha.Open(":memory:", sambandha.Options{})
	must(err)
	defer func() { must(db.Close()) }()
	exec(db, `
 thing Supplier { code: text NATURAL KEY, name: text }
 thing Product { sku: text NATURAL KEY, title: text }
 thing Lot {
  code: text NATURAL KEY, supplier: Supplier REFERENCED RESTRICT,
  product: Product REFERENCED RESTRICT, status: enum('released','recalled')
 }
 thing Store { code: text NATURAL KEY, name: text }
 relation Shipment {
  tracking: text NATURAL KEY, lot: Lot REFERENCED RESTRICT,
  destination: Store REFERENCED RESTRICT, units: int > 0, shipped_on: date
 }`)
	exec(db, `INSERT INTO Lot { code: :code,
  supplier: MERGE Supplier { code: :supplier, name: :name },
  product: MERGE Product { sku: :sku, title: :title }, status: :status }`, map[string]any{"code": "LOT-42", "supplier": "SUP-1", "name": "Hill Foods", "sku": "TEA", "title": "Tea", "status": "released"})
	exec(db, `INSERT INTO Lot { code: :code,
  supplier: Supplier(code = :supplier), product: Product(sku = :sku), status: :status }`, map[string]any{"code": "LOT-43", "supplier": "SUP-1", "sku": "TEA", "status": "released"})
	// A typed slice is executed as one atomic batch, one INSERT per record.
	shipments := []struct {
		Tracking, Lot, Store, Name string
		Units                      int
		ShippedOn                  string `db:"shipped_on"`
	}{
		{"S-1", "LOT-42", "KTM", "Kathmandu", 10, "2026-12-20"},
		{"S-2", "LOT-42", "PKR", "Pokhara", 3, "2026-12-20"},
		{"S-3", "LOT-42", "PKR", "Pokhara", 2, "2026-12-20"},
		{"S-4", "LOT-43", "BKT", "Bhaktapur", 20, "2026-12-20"},
	}
	inserted, err := db.ExecBatch(`INSERT INTO Shipment { tracking: :tracking, lot: Lot(code = :lot),
        destination: MERGE Store { code: :store, name: :name }, units: :units, shipped_on: DATE :shipped_on }`, shipments)
	must(err)
	if len(inserted) != len(shipments) {
		panic("shipment batch result count")
	}
	for _, result := range inserted {
		if result.Affected != 1 {
			panic("shipment batch did not insert one record")
		}
	}
	// QueryBatch preserves one result set for each filter object.
	lots, err := db.QueryBatch(`SELECT tracking FROM Shipment WHERE lot.code = :lot ORDER BY tracking`,
		[]map[string]any{{"lot": "LOT-42"}, {"lot": "LOT-43"}})
	must(err)
	encoded, err := json.Marshal(lots)
	must(err)
	if string(encoded) != `[[{"tracking":"S-1"},{"tracking":"S-2"},{"tracking":"S-3"}],[{"tracking":"S-4"}]]` {
		panic(fmt.Sprintf("lot shipment batches: %s", encoded))
	}
	fmt.Printf("Shipments by lot: %s\n", encoded)

	exec(db, `UPDATE Lot SET status = :status WHERE code = :lot`, map[string]any{"lot": "LOT-42", "status": "recalled"})
	// Traverse shipment -> lot -> supplier without joining tables in user code.
	check(db, "Recall contact list", `SELECT DISTINCT destination.name AS store FROM Shipment
  WHERE lot.supplier.code = :supplier AND lot.status = :status ORDER BY store`,
		`[{"store":"Kathmandu"},{"store":"Pokhara"}]`, map[string]any{"supplier": "SUP-1", "status": "recalled"})
	check(db, "Units to recover by store", `SELECT destination.name, SUM(units) AS units
  FROM Shipment WHERE lot.status = :status GROUP BY destination.name ORDER BY name`,
		`[{"name":"Kathmandu","units":"10"},{"name":"Pokhara","units":"5"}]`, map[string]any{"status": "recalled"})
	check(db, "Unaffected shipment", `SELECT tracking FROM Shipment WHERE lot.status = :status`, `[{"tracking":"S-4"}]`, map[string]any{"status": "released"})
	_, err = db.Exec(`DELETE FROM Lot WHERE code = :lot`, map[string]any{"lot": "LOT-42"})
	if err == nil {
		panic("lot with shipment references should be protected")
	}
	fmt.Println("Deleting a lot with shipment references was rejected")
	check(db, "Traceability record retained", `SELECT code FROM Lot WHERE code = :code`, `[{"code":"LOT-42"}]`, map[string]any{"code": "LOT-42"})
	must(db.Verify())
}

func exec(db *sambandha.DB, statement string, args ...any) *sambandha.Result {
	result, err := db.Exec(statement, args...)
	must(err)
	return result
}

// Compare JSON so every printed result is also an executable assertion.
func check(db *sambandha.DB, label, statement, want string, args ...any) {
	rows, err := db.Query(statement, args...)
	must(err)
	data, err := json.Marshal(rows)
	must(err)
	if string(data) != want {
		panic(fmt.Sprintf("%s: got %s, want %s", label, data, want))
	}
	fmt.Printf("%s: %s\n", label, data)
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
