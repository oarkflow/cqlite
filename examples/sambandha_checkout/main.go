// Checkout: accept a small shop order and safely handle a delivery retry.
//
// Shows: existing product references, nested MERGE, exact decimal totals,
// idempotency keys, explicit transactions and automatic abort on failure.
// This is a sequential checkout demonstration, not inventory reservation.
// Run: go run ./examples/sambandha_checkout
// Expect: one order after a retry, total 39.9, and no partial failed order.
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
 thing Customer { email: text NATURAL KEY, name: text }
 thing Product { sku: text NATURAL KEY, title: text }
 relation Order {
  number: text NATURAL KEY, customer: Customer REFERENCED RESTRICT,
  status: enum('placed','paid')
 }
 relation Item {
  order: Order OWNED-BY, product: Product REFERENCED RESTRICT,
  qty: int > 0, line_total: decimal > 0
 }`)
	exec(db, `INSERT INTO Product { sku: :sku, title: :title }`, map[string]any{"sku": "TEA", "title": "Ilam tea"})
	exec(db, `thing Collection { name:text NATURAL KEY, products:Product[] REFERENCED RESTRICT }`)
	exec(db, `INSERT INTO Collection {name::name, products::products}`, map[string]any{
		"name": "Featured", "products": []map[string]string{{"sku": "TEA"}},
	})
	check(db, "Featured products", `SELECT products.sku AS sku FROM Collection WHERE name=:name`,
		`[{"sku":"TEA"}]`, map[string]any{"name": "Featured"})

	// Use the same event-scoped key and payload when retrying a delivery.
	// A KEY applies to one INSERT, so give the order and item separate keys.
	// The application supplies the line total as a decimal, not a float.
	checkout := func() {
		exec(db, `BEGIN`)
		exec(db, `INSERT INTO Order {
   number: :number, customer: MERGE Customer { email: :email, name: :name }, status: :status
  } KEY :key`, map[string]any{"number": "ORD-100", "email": "asha@example.test", "name": "Asha", "status": "placed", "key": "checkout-100/order"})
		exec(db, `INSERT INTO Item {
   order: Order(number = :number), product: :product,
   qty: :qty, line_total: :total
  } KEY :key`, struct {
			Number  string            `db:"number"`
			Key     string            `db:"key"`
			Product map[string]string `db:"product"`
			Qty     int               `db:"qty"`
			Total   sambandha.Decimal `db:"total"`
		}{"ORD-100", "checkout-100/item-1", map[string]string{"sku": "TEA"}, 2, "39.90"})
		exec(db, `COMMIT`)
	}
	checkout()
	checkout()
	check(db, "Retry created only one order", `SELECT number FROM Order`, `[{"number":"ORD-100"}]`)
	check(db, "Order total", `SELECT SUM(line_total) AS total FROM Item
  WHERE order.customer.email = :email`, `[{"total":"39.9"}]`, map[string]any{"email": "asha@example.test"})
	check(db, "Retry created only one item", `SELECT qty FROM Item`, `[{"qty":2}]`)

	// If a later statement fails, Sambandha aborts the entire transaction.
	exec(db, `BEGIN`)
	exec(db, `INSERT INTO Order { number: :number,
  customer: Customer(email = :email), status: :status }`, map[string]any{"number": "ORD-101", "email": "asha@example.test", "status": "placed"})
	_, err = db.Exec(`INSERT INTO Item { order: Order(number = :number),
  product: :product, qty: :qty, line_total: :line_total }`, map[string]any{"number": "ORD-101", "product": map[string]string{"sku": "MISSING"}, "qty": 1, "line_total": sambandha.Decimal("10.00")})
	if err == nil {
		panic("missing product should reject checkout")
	}
	fmt.Println("Unknown product rejected; transaction automatically aborted")
	check(db, "Failed checkout left no order", `SELECT number FROM Order WHERE number = :number`, `[]`, map[string]any{"number": "ORD-101"})
	exec(db, `UPDATE Order SET status = :status WHERE number = :number`, map[string]any{"number": "ORD-100", "status": "paid"})
	check(db, "Fulfilment queue", `SELECT number, customer.name AS buyer FROM Order WHERE status = :status`,
		`[{"buyer":"Asha","number":"ORD-100"}]`, map[string]any{"status": "paid"})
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
