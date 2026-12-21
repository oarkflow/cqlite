package sambandha

import (
	"path/filepath"
	"testing"
)

func TestBoundRelationshipObjects(t *testing.T) {
	path := filepath.Join(t.TempDir(), "links.sambandha")
	db, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	run := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(q, args...); err != nil {
			t.Fatal(err)
		}
	}
	run(`thing Product {sku:text NATURAL KEY,title:text}
 thing Cart {code:text NATURAL KEY,product:Product REFERENCED RESTRICT,products:Product[] REFERENCED RESTRICT}`)
	run(`INSERT INTO Product {sku::sku,title::title}`, map[string]any{"sku": "A", "title": "Tea"})
	run(`INSERT INTO Product {sku::sku,title::title}`, map[string]any{"sku": "B", "title": "Coffee"})
	type product struct {
		SKU string `json:"sku"`
	}
	run(`INSERT INTO Cart {code::code,product::product,products::products}`, map[string]any{
		"code": "cart", "product": &product{"A"}, "products": []product{{"A"}, {"B"}},
	})
	rows, err := db.Query(`SELECT product.sku AS sku FROM Cart WHERE code=:code`, map[string]string{"code": "cart"})
	if err != nil || len(rows) != 1 || rows[0]["sku"] != "A" {
		t.Fatalf("single object: %v %v", rows, err)
	}
	run(`UPDATE Cart SET product=:product,products=:products WHERE code=:code`, map[string]any{
		"code": "cart", "product": map[string]string{"sku": "B"}, "products": [1]product{{"B"}},
	})
	// Missing targets must roll back an earlier role assignment in the statement.
	if _, err := db.Exec(`UPDATE Cart SET product=:product,products=:products WHERE code=:code`, map[string]any{
		"code": "cart", "product": map[string]string{"sku": "A"}, "products": []map[string]string{{"sku": "A"}, {"sku": "missing"}},
	}); err == nil {
		t.Fatal("missing target accepted")
	}
	rows, err = db.Query(`SELECT product.sku AS sku FROM Cart WHERE code=:code`, map[string]string{"code": "cart"})
	if err != nil || len(rows) != 1 || rows[0]["sku"] != "B" {
		t.Fatalf("rollback: %v %v", rows, err)
	}
	if _, err := db.Exec(`DELETE FROM Product WHERE sku=:sku`, map[string]string{"sku": "B"}); err == nil {
		t.Fatal("reference contract bypassed")
	}
	run(`UPDATE Cart SET products=:products WHERE code=:code`, map[string]any{"code": "cart", "products": []product{}})
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err = db.Query(`SELECT product.sku AS sku FROM Cart`)
	if err != nil || len(rows) != 1 || rows[0]["sku"] != "B" {
		t.Fatalf("reopen: %v %v", rows, err)
	}
	if err := db.Verify(); err != nil {
		t.Fatal(err)
	}
}

func TestBoundRelationshipContracts(t *testing.T) {
	db, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	run := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(q, args...); err != nil {
			t.Fatal(err)
		}
	}
	run(`thing Product {supplier:text,sku:text NATURAL KEY (supplier,sku)}
 thing Detail {note:text}
 thing Bundle {code:text NATURAL KEY, product:Product REFERENCED RESTRICT, detail:Detail OWNED}`)
	run(`INSERT INTO Product {supplier::supplier,sku::sku}`, map[string]string{"supplier": "one", "sku": "A"})
	run(`INSERT INTO Product {supplier::supplier,sku::sku}`, map[string]string{"supplier": "one", "sku": "B"})
	stmt := `INSERT INTO Bundle {code::code,product::product,detail::detail}`
	args := map[string]any{"code": "bundle", "product": map[string]string{"supplier": "one", "sku": "B"}, "detail": map[string]string{"note": "owned"}}
	run(stmt, args)
	rows, err := db.Query(`SELECT product.sku AS sku,detail.note AS note FROM Bundle`)
	if err != nil || len(rows) != 1 || rows[0]["sku"] != "B" || rows[0]["note"] != "owned" {
		t.Fatalf("composite/nested: %v %v", rows, err)
	}
	for _, bad := range []any{nil, []map[string]string{{"sku": "B"}}, map[string]string{"sku": "B"}, map[string]string{"supplier": "one", "sku": "B", "typo": "x"}} {
		args["code"] = "bad"
		args["product"] = bad
		if _, err := db.Exec(stmt, args); err == nil {
			t.Fatalf("invalid relationship accepted: %v", bad)
		}
	}
	// A nested owned graph can itself contain a reference supplied as an object.
	run(`thing Box {product:Product REFERENCED RESTRICT}
 thing Owner {code:text NATURAL KEY,box:Box OWNED}`)
	run(`INSERT INTO Owner {code::code,box::box}`, map[string]any{"code": "owner", "box": map[string]any{"product": map[string]string{"supplier": "one", "sku": "A"}}})
	rows, err = db.Query(`SELECT box.product.sku AS sku FROM Owner`)
	if err != nil || len(rows) != 1 || rows[0]["sku"] != "A" {
		t.Fatalf("nested graph: %v %v", rows, err)
	}
	cycle := map[string]any{}
	cycle["box"] = cycle
	run(`thing Recursive {box:Recursive OWNED}`)
	if _, err := db.Exec(`INSERT INTO Recursive {box::box}`, map[string]any{"box": cycle}); err == nil {
		t.Fatal("cycle accepted")
	}
	// Atomic batches use the same relationship binding rules.
	_, err = db.ExecBatch(`INSERT INTO Owner {code::code,box::box}`, []map[string]any{
		{"code": "batch1", "box": map[string]any{"product": map[string]string{"supplier": "one", "sku": "A"}}},
		{"code": "batch2", "box": map[string]any{"product": map[string]string{"supplier": "one", "sku": "missing"}}},
	})
	if err == nil {
		t.Fatal("bad relationship batch accepted")
	}
	rows, err = db.Query(`SELECT code FROM Owner`)
	if err != nil || len(rows) != 1 {
		t.Fatalf("batch rollback: %v %v", rows, err)
	}
}

func TestBoundSharedAndScalarLinks(t *testing.T) {
	db, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	run := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(q, args...); err != nil {
			t.Fatal(err)
		}
	}
	run(`thing Product {sku:text NATURAL KEY}
 thing Address {city:text NATURAL KEY}
 thing Customer {code:text NATURAL KEY, product:Product REFERENCED RESTRICT, addresses:Address[] SHARED}`)
	run(`INSERT INTO Product {sku::sku}`, map[string]string{"sku": "A"})
	for _, code := range []string{"one", "two"} {
		run(`INSERT INTO Customer {code::code,product::product,addresses::addresses}`, map[string]any{
			"code": code, "product": "A", "addresses": []any{map[string]string{"city": "Kathmandu"}},
		})
	}
	rows, err := db.Query(`SELECT city FROM Address`)
	if err != nil || len(rows) != 1 {
		t.Fatalf("shared dedup: %v %v", rows, err)
	}
	run(`DELETE FROM Customer WHERE code=:code`, map[string]string{"code": "one"})
	rows, err = db.Query(`SELECT addresses.city AS city FROM Customer`)
	if err != nil || len(rows) != 1 || rows[0]["city"] != "Kathmandu" {
		t.Fatalf("shared lifetime: %v %v", rows, err)
	}
	db.opts.Strict = true
	if _, err := db.Exec(`UPDATE Customer SET addresses=:addresses WHERE code=:code`, map[string]any{
		"code": "two", "addresses": []map[string]string{{"city": "Pokhara"}},
	}); err == nil {
		t.Fatal("strict mode bypassed")
	}
	rows, err = db.Query(`SELECT city FROM Address`)
	if err != nil || len(rows) != 1 || rows[0]["city"] != "Kathmandu" {
		t.Fatalf("strict rollback: %v %v", rows, err)
	}
}
