// Pharmacy sales analytics: GROUP BY, aggregates, HAVING, ORDER BY and LIMIT
// over relationships, with no JOINs.
//
// A chain of six pharmacies sells eight products. 240 sales are loaded with
// one ExecBatch, then the head office asks the usual questions: revenue per
// store, per category and per region, the best stores, stores worth a visit,
// a month-to-date total, and a per-store drill-down with QueryBatch.
// Shows: group by a path (store.code, product.category, store.region), SUM /
// COUNT / AVG / MIN / MAX, exact decimal totals, WHERE with named parameters,
// HAVING, ORDER BY an aggregate with LIMIT/OFFSET parameters, ungrouped
// aggregates, and two stores sharing a city grouping into ONE group by value.
// Every figure is checked against a total computed independently in Go from
// the same records, so a wrong answer fails the program.
// Run: go run ./examples/sambandha_analytics
// Expect: every check prints OK and the program exits 0.
package main

import (
	"fmt"
	"math/big"
	"sort"

	"github.com/oarkflow/cqlite/sambandha"
)

// Store and Product are bound straight from their struct tags: ExecBatch takes
// the slice as it is, no conversion to maps. PriceCents has no tag in the INSERT
// and is simply never referenced by it.
type Store struct {
	Code   string `db:"code"`
	City   string `db:"city"`
	Region string `db:"region"`
}
type Product struct {
	SKU        string `db:"sku"`
	Name       string `db:"name"`
	Category   string `db:"category"`
	PriceCents int64  `db:"price_cents"`
}

var stores = []Store{
	{"KTM1", "Kathmandu", "central"}, {"KTM2", "Kathmandu", "central"},
	{"PKR1", "Pokhara", "west"}, {"BRT1", "Biratnagar", "east"},
	{"BRT2", "Biratnagar", "east"}, {"JNK1", "Janakpur", "central"},
}

var products = []Product{
	{"PARA500", "Paracetamol 500mg", "analgesic", 120}, {"IBU400", "Ibuprofen 400mg", "analgesic", 185},
	{"AMOX250", "Amoxicillin 250mg", "antibiotic", 640}, {"AZI500", "Azithromycin 500mg", "antibiotic", 1250},
	{"VITC1000", "Vitamin C 1000mg", "vitamin", 450}, {"VITD3", "Vitamin D3", "vitamin", 520},
	{"BANDAGE", "Elastic bandage", "first-aid", 310}, {"ANTISEP", "Antiseptic 100ml", "first-aid", 275},
}

// sale is one ExecBatch record. Store and Product are the natural keys (a store
// code, a product SKU) of the things the sale links to.
type sale struct {
	Store   string            `db:"store"`
	Product string            `db:"product"`
	Qty     int               `db:"qty"`
	Amount  sambandha.Decimal `db:"amount"`
	SoldOn  string            `db:"sold_on"`
}

func main() {
	db, err := sambandha.Open(":memory:", sambandha.Options{})
	must(err)
	defer func() { must(db.Close()) }()

	exec(db, `
 thing Store { code: text NATURAL KEY, city: text, region: enum('east','central','west') }
 thing Product { sku: text NATURAL KEY, name: text, category: text }
 relation Sale {
  store: Store REFERENCED RESTRICT, product: Product REFERENCED RESTRICT,
  qty: int > 0, amount: decimal > 0, sold_on: date
 }`)
	// Master data: one batch each (one commit each), the typed slices passed as they are.
	_, err = db.ExecBatch(`INSERT INTO Store { code: :code, city: :city, region: :region }`, stores)
	must(err)
	_, err = db.ExecBatch(`INSERT INTO Product { sku: :sku, name: :name, category: :category }`, products)
	must(err)

	// 240 deterministic sales. The totals below are computed from this same
	// slice, in integer cents, never from the database.
	var sales []sale
	var cents []int64 // amount of each sale in cents, index-aligned with sales
	var storeOf, productOf []int
	for i := 0; i < 240; i++ {
		st, pr, qty := i%len(stores), (i*7)%len(products), int64(1+i%5)
		amount := qty * products[pr].PriceCents
		sales = append(sales, sale{
			Store: stores[st].Code, Product: products[pr].SKU,
			Qty: int(qty), Amount: sambandha.Decimal(fmt.Sprintf("%d.%02d", amount/100, amount%100)), SoldOn: fmt.Sprintf("2026-12-%02d", 1+i%20),
		})
		cents, storeOf, productOf = append(cents, amount), append(storeOf, st), append(productOf, pr)
	}
	results, err := db.ExecBatch(`INSERT INTO Sale { store: :store, product: :product, qty: :qty, amount: :amount, sold_on: :sold_on }`, sales)
	must(err)
	fmt.Printf("loaded %d sales in one batch\n\n", len(results))

	// ---- 1. revenue per store: every aggregate in one pass ---------------------
	rows := query(db, `SELECT store.code AS code, SUM(amount) AS revenue, COUNT(*) AS sales,
   AVG(amount) AS avg_sale, MIN(amount) AS smallest, MAX(amount) AS largest
  FROM Sale GROUP BY store.code`)
	expect(len(rows) == len(stores), "one group per store, got %d", len(rows))
	for _, r := range rows {
		var sum, n, lo, hi int64
		lo = 1 << 62
		for i, c := range cents {
			if stores[storeOf[i]].Code != r["code"] {
				continue
			}
			sum, n = sum+c, n+1
			lo, hi = min(lo, c), max(hi, c)
		}
		equalMoney("revenue "+r["code"].(string), r["revenue"], sum)
		equalMoney("smallest "+r["code"].(string), r["smallest"], lo)
		equalMoney("largest "+r["code"].(string), r["largest"], hi)
		equalRat("avg "+r["code"].(string), r["avg_sale"], big.NewRat(sum, 100*n))
		expect(r["sales"] == n, "%s sale count %v != %d", r["code"], r["sales"], n)
	}
	ok("revenue, count, average, min and max per store")

	// ---- 2. group by a path two hops away: product.category -------------------
	rows = query(db, `SELECT product.category AS category, SUM(amount) AS revenue, COUNT(*) AS sales
  FROM Sale GROUP BY product.category`)
	byCat := map[string]int64{}
	for i, c := range cents {
		byCat[products[productOf[i]].Category] += c
	}
	expect(len(rows) == len(byCat), "%d categories, got %d", len(byCat), len(rows))
	for _, r := range rows {
		equalMoney("category "+r["category"].(string), r["revenue"], byCat[r["category"].(string)])
	}
	ok("revenue per product category")

	// ---- 3. two stores share a city: grouping is by VALUE, as in SQL ---------
	rows = query(db, `SELECT store.city AS city, COUNT(*) AS sales FROM Sale GROUP BY store.city`)
	cities := map[string]int64{}
	for i := range cents {
		cities[stores[storeOf[i]].City]++
	}
	expect(len(rows) == len(cities), "6 stores but %d cities, got %d groups", len(cities), len(rows))
	for _, r := range rows {
		expect(r["sales"] == cities[r["city"].(string)], "city %v: %v sales, want %d", r["city"], r["sales"], cities[r["city"].(string)])
	}
	ok("KTM1 and KTM2 (both Kathmandu) form one group; so do BRT1 and BRT2")

	// ---- 4. WHERE + GROUP BY with named parameters -----------------------------
	rows = query(db, `SELECT product.name AS product, SUM(qty) AS units FROM Sale
  WHERE store.region = :region AND qty >= :min_qty GROUP BY product.name`,
		map[string]any{"region": "central", "min_qty": 3})
	want := map[string]int64{}
	for i := range cents {
		if stores[storeOf[i]].Region == "central" && sales[i].Qty >= 3 {
			want[products[productOf[i]].Name] += int64(sales[i].Qty)
		}
	}
	expect(len(rows) == len(want), "central units: %d groups, want %d", len(rows), len(want))
	for _, r := range rows {
		equalRat("units "+r["product"].(string), r["units"], big.NewRat(want[r["product"].(string)], 1))
	}
	ok("units sold in the central region in quantities of 3 or more")

	// ---- 5. HAVING: only stores above a sales threshold ------------------------
	rows = query(db, `SELECT store.code AS code, COUNT(*) AS sales FROM Sale
  GROUP BY store.code HAVING COUNT(*) > :min_sales`, map[string]any{"min_sales": 39})
	expect(len(rows) == len(stores), "every store has 40 sales; HAVING > 39 keeps all, got %d", len(rows))
	rows = query(db, `SELECT store.code AS code, COUNT(*) AS sales FROM Sale
  GROUP BY store.code HAVING COUNT(*) > :min_sales`, map[string]any{"min_sales": 40})
	expect(len(rows) == 0, "HAVING > 40 keeps nothing, got %d", len(rows))
	ok("HAVING COUNT(*) > :min_sales keeps or drops every group")

	// ---- 6. top stores: ORDER BY an aggregate, LIMIT and OFFSET as parameters --
	revenue := map[string]int64{}
	for i, c := range cents {
		revenue[stores[storeOf[i]].Code] += c
	}
	ranked := make([]string, 0, len(stores))
	for _, s := range stores {
		ranked = append(ranked, s.Code)
	}
	sort.Slice(ranked, func(i, j int) bool {
		if revenue[ranked[i]] != revenue[ranked[j]] {
			return revenue[ranked[i]] > revenue[ranked[j]]
		}
		return ranked[i] < ranked[j]
	})
	rows = query(db, `SELECT store.code AS code, SUM(amount) AS revenue FROM Sale
  GROUP BY store.code ORDER BY revenue DESC LIMIT :top OFFSET :skip`,
		map[string]any{"top": 3, "skip": 1})
	expect(len(rows) == 3, "LIMIT 3 OFFSET 1 should give 3 rows, got %d", len(rows))
	for i, r := range rows {
		equalMoney(fmt.Sprintf("rank %d", i+2), r["revenue"], revenue[ranked[i+1]])
	}
	ok("stores ranked 2nd to 4th by revenue: " + fmt.Sprint(ranked[1:4]))

	// ---- 7. ungrouped aggregates over a date range ----------------------------
	rows = query(db, `SELECT SUM(amount) AS revenue, COUNT(*) AS sales, AVG(qty) AS avg_qty
  FROM Sale WHERE sold_on >= :from AND sold_on <= :to`,
		map[string]any{"from": "2026-12-01", "to": "2026-12-10"})
	var firstTen, firstTenN, qtySum int64
	for i, c := range cents {
		if day := i % 20; day < 10 {
			firstTen, firstTenN, qtySum = firstTen+c, firstTenN+1, qtySum+int64(sales[i].Qty)
		}
	}
	equalMoney("first ten days", rows[0]["revenue"], firstTen)
	expect(rows[0]["sales"] == firstTenN, "first ten days: %v sales, want %d", rows[0]["sales"], firstTenN)
	equalRat("average quantity", rows[0]["avg_qty"], big.NewRat(qtySum, firstTenN))
	ok("1-10 December totals")

	// ---- 8. exact decimals: ten sales of 0.10 add up to exactly 1.00 -----------
	exec(db, `thing Tip { jar: text, amount: decimal }`)
	for i := 0; i < 10; i++ {
		exec(db, `INSERT INTO Tip { jar: :jar, amount: :amount }`, map[string]any{"jar": "counter", "amount": sambandha.Decimal("0.10")})
	}
	rows = query(db, `SELECT SUM(amount) AS total FROM Tip`)
	equalRat("ten times 0.10", rows[0]["total"], big.NewRat(1, 1))
	ok("decimal sums are exact (no floating point)")

	// ---- 9. drill-down for several stores at once with QueryBatch ----------------
	type filter struct{ Code string }
	drill, err := db.QueryBatch(`SELECT SUM(amount) AS revenue, COUNT(*) AS sales FROM Sale WHERE store.code = :code`,
		[]filter{{"KTM1"}, {"PKR1"}, {"NOPE"}})
	must(err)
	expect(len(drill) == 3, "one result set per filter, got %d", len(drill))
	equalMoney("KTM1 drill-down", drill[0][0]["revenue"], revenue["KTM1"])
	equalMoney("PKR1 drill-down", drill[1][0]["revenue"], revenue["PKR1"])
	expect(len(drill[2]) == 0 || drill[2][0]["sales"] == int64(0) || drill[2][0]["sales"] == nil, "unknown store should have no sales: %v", drill[2])
	ok("QueryBatch answered three stores in one call (struct records, named :code)")

	// The same drill-down with plain scalars: each record binds the single ?.
	scalar, err := db.QueryBatch(`SELECT COUNT(*) AS sales FROM Sale WHERE store.code = ?`, []string{"KTM2", "BRT1"})
	must(err)
	expect(len(scalar) == 2 && scalar[0][0]["sales"] == int64(40) && scalar[1][0]["sales"] == int64(40),
		"each store has 40 sales, got %v", scalar)
	ok("QueryBatch with scalar records (one ? each)")

	must(db.Verify())
	fmt.Println("\nOK: all analytics checks passed")
}

// ---------- helpers ----------

func exec(db *sambandha.DB, statement string, args ...any) *sambandha.Result {
	r, err := db.Exec(statement, args...)
	must(err)
	return r
}

func query(db *sambandha.DB, statement string, args ...any) []map[string]any {
	rows, err := db.Query(statement, args...)
	must(err)
	return rows
}

func toRat(v any) *big.Rat {
	r, ok := new(big.Rat).SetString(fmt.Sprint(v))
	if !ok {
		panic(fmt.Sprintf("unexpected result: %v (%T) is not a number", v, v))
	}
	return r
}

func equalRat(label string, got any, want *big.Rat) {
	if toRat(got).Cmp(want) != 0 {
		panic(fmt.Sprintf("unexpected result: %s = %v, want %s", label, got, want.RatString()))
	}
}

func equalMoney(label string, got any, cents int64) { equalRat(label, got, big.NewRat(cents, 100)) }

func expect(cond bool, format string, args ...any) {
	if !cond {
		panic("unexpected result: " + fmt.Sprintf(format, args...))
	}
}

func ok(what string) { fmt.Println("OK  ", what) }

func must(err error) {
	if err != nil {
		panic(err)
	}
}
