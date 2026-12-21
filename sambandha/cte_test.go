package sambandha

import (
	"fmt"
	"sort"
	"strings"
	"testing"
)

// Common table expressions, compound queries, subqueries and computed columns.
// Data is loaded from struct slices and every value is bound by name.

type cteStore struct {
	Code   string `db:"code"`
	City   string `db:"city"`
	Region string `db:"region"`
}

type cteSale struct {
	Store  map[string]string `db:"store"`
	Qty    int               `db:"qty"`
	Amount Decimal           `db:"amount"`
}

func cteDB(t *testing.T) *DB {
	t.Helper()
	db, _ := Open(":memory:", Options{})
	mustExec(t, db, `
 thing Store { code: text NATURAL KEY, city: text, region: text }
 relation Sale { store: Store REFERENCED RESTRICT, qty: int > 0, amount: decimal > 0 }`)
	if _, err := db.ExecBatch(`INSERT INTO Store { code: :code, city: :city, region: :region }`, []cteStore{
		{"KTM1", "Kathmandu", "central"}, {"KTM2", "Kathmandu", "central"},
		{"PKR1", "Pokhara", "west"}, {"BRT1", "Biratnagar", "east"},
	}); err != nil {
		t.Fatal(err)
	}
	var sales []cteSale
	for i, spec := range []struct {
		store string
		qty   int
		amt   string
	}{
		{"KTM1", 2, "40.00"}, {"KTM1", 1, "10.50"}, {"KTM2", 5, "100.00"}, {"KTM2", 1, "9.50"},
		{"PKR1", 3, "60.00"}, {"BRT1", 1, "5.00"}, {"BRT1", 2, "15.00"}, {"PKR1", 1, "20.00"},
	} {
		_ = i
		sales = append(sales, cteSale{map[string]string{"code": spec.store}, spec.qty, Decimal(spec.amt)})
	}
	if _, err := db.ExecBatch(`INSERT INTO Sale { store: :store, qty: :qty, amount: :amount }`, sales); err != nil {
		t.Fatal(err)
	}
	return db
}

func col(t *testing.T, rows []map[string]any, key string) string {
	t.Helper()
	var out []string
	for _, r := range rows {
		out = append(out, fmt.Sprint(r[key]))
	}
	return strings.Join(out, ",")
}

func TestCTEOverAnAggregate(t *testing.T) {
	db := cteDB(t)
	rows, err := db.Query(`WITH revenue AS (
	    SELECT store.code AS code, SUM(amount) AS total FROM Sale GROUP BY store.code)
	  SELECT code, total FROM revenue WHERE total > :min ORDER BY total DESC`, map[string]any{"min": 20})
	if err != nil {
		t.Fatal(err)
	}
	if got := col(t, rows, "code"); got != "KTM2,PKR1,KTM1" {
		t.Fatalf("codes %s (%v)", got, rows)
	}
	// the CTE is a thing: aggregate over it, group it, count it
	rows, err = db.Query(`WITH revenue AS (SELECT store.code AS code, SUM(amount) AS total FROM Sale GROUP BY store.code)
	  SELECT COUNT(*) AS stores, SUM(total) AS everything, MAX(total) AS best FROM revenue`)
	if err != nil || len(rows) != 1 {
		t.Fatalf("%v %v", rows, err)
	}
	if rows[0]["stores"] != int64(4) || fmt.Sprint(rows[0]["everything"]) != "260" || fmt.Sprint(rows[0]["best"]) != "109.5" {
		t.Fatalf("aggregate over a CTE: %v", rows[0])
	}
}

func TestChainedAndMultipleCTEs(t *testing.T) {
	db := cteDB(t)
	rows, err := db.Query(`WITH
	    revenue AS (SELECT store.code AS code, store.city AS city, SUM(amount) AS total FROM Sale GROUP BY store.code, store.city),
	    by_city AS (SELECT city, SUM(total) AS total, COUNT(*) AS stores FROM revenue GROUP BY city)
	  SELECT city, total, stores FROM by_city ORDER BY total DESC LIMIT :top`, map[string]any{"top": 2})
	if err != nil {
		t.Fatal(err)
	}
	if got := col(t, rows, "city"); got != "Kathmandu,Pokhara" {
		t.Fatalf("%s (%v)", got, rows)
	}
	if rows[0]["stores"] != int64(2) || fmt.Sprint(rows[0]["total"]) != "160" {
		t.Fatalf("Kathmandu: %v", rows[0])
	}
}

func TestCTEColumnListRenamesColumns(t *testing.T) {
	db := cteDB(t)
	rows, err := db.Query(`WITH r(shop, money) AS (SELECT store.code, SUM(amount) FROM Sale GROUP BY store.code)
	  SELECT shop, money FROM r WHERE shop = :shop`, map[string]any{"shop": "PKR1"})
	if err != nil || len(rows) != 1 || fmt.Sprint(rows[0]["money"]) != "80" {
		t.Fatalf("%v %v", rows, err)
	}
	if _, err := db.Query(`WITH r(a, b, c) AS (SELECT store.code FROM Sale) SELECT a FROM r`); err == nil {
		t.Fatal("a column list of the wrong length was accepted")
	}
}

func TestCompoundQueries(t *testing.T) {
	db := cteDB(t)
	west := map[string]any{"a": "west", "b": "east"}
	rows, err := db.Query(`SELECT code FROM Store WHERE region = :a UNION SELECT code FROM Store WHERE region = :b`, west)
	if err != nil || col(t, rows, "code") == "" {
		t.Fatalf("%v %v", rows, err)
	}
	got := strings.Split(col(t, rows, "code"), ",")
	sort.Strings(got)
	if strings.Join(got, ",") != "BRT1,PKR1" {
		t.Fatalf("UNION: %v", got)
	}
	// UNION drops duplicates, UNION ALL keeps them
	both := map[string]any{"r": "central"}
	rows, _ = db.Query(`SELECT city FROM Store WHERE region = :r UNION SELECT city FROM Store WHERE region = :r`, both)
	if len(rows) != 1 {
		t.Fatalf("UNION should merge equal rows: %v", rows)
	}
	rows, _ = db.Query(`SELECT city FROM Store WHERE region = :r UNION ALL SELECT city FROM Store WHERE region = :r`, both)
	if len(rows) != 4 {
		t.Fatalf("UNION ALL should keep them: %v", rows)
	}
	rows, _ = db.Query(`SELECT city FROM Store INTERSECT SELECT city FROM Store WHERE region = :r`, both)
	if len(rows) != 1 || rows[0]["city"] != "Kathmandu" {
		t.Fatalf("INTERSECT: %v", rows)
	}
	rows, _ = db.Query(`SELECT city FROM Store EXCEPT SELECT city FROM Store WHERE region = :r`, both)
	got = strings.Split(col(t, rows, "city"), ",")
	sort.Strings(got)
	if strings.Join(got, ",") != "Biratnagar,Pokhara" {
		t.Fatalf("EXCEPT: %v", got)
	}
	if _, err := db.Query(`SELECT code, city FROM Store UNION SELECT code FROM Store`); err == nil {
		t.Fatal("UNION of different widths accepted")
	}
	// a compound inside a CTE gives the whole union an ORDER BY
	rows, err = db.Query(`WITH u AS (SELECT code AS c FROM Store WHERE region = :a UNION SELECT code AS c FROM Store WHERE region = :b)
	  SELECT c FROM u ORDER BY c DESC`, west)
	if err != nil || col(t, rows, "c") != "PKR1,BRT1" {
		t.Fatalf("%v %v", rows, err)
	}
}

func TestInSubqueryAndLists(t *testing.T) {
	db := cteDB(t)
	// uncorrelated subquery against another kind
	rows, err := db.Query(`SELECT SUM(amount) AS total FROM Sale
	  WHERE store.code IN (SELECT code FROM Store WHERE region = :region)`, map[string]any{"region": "central"})
	if err != nil || fmt.Sprint(rows[0]["total"]) != "160" {
		t.Fatalf("%v %v", rows, err)
	}
	rows, err = db.Query(`SELECT COUNT(*) AS n FROM Sale
	  WHERE store.code NOT IN (SELECT code FROM Store WHERE region = :region)`, map[string]any{"region": "central"})
	if err != nil || rows[0]["n"] != int64(4) {
		t.Fatalf("NOT IN: %v %v", rows, err)
	}
	// the subquery can read a CTE
	rows, err = db.Query(`WITH top AS (SELECT store.code AS code, SUM(amount) AS total FROM Sale GROUP BY store.code HAVING SUM(amount) > :min)
	  SELECT code FROM Store WHERE code IN (SELECT code FROM top) ORDER BY code`, map[string]any{"min": 75})
	if err != nil || col(t, rows, "code") != "KTM2,PKR1" {
		t.Fatalf("%v %v", rows, err)
	}
	// a bound slice is a list, in parentheses or on its own
	for _, q := range []string{`SELECT code FROM Store WHERE code IN (:codes) ORDER BY code`, `SELECT code FROM Store WHERE code IN :codes ORDER BY code`} {
		rows, err = db.Query(q, map[string]any{"codes": []string{"BRT1", "KTM1"}})
		if err != nil || col(t, rows, "code") != "BRT1,KTM1" {
			t.Fatalf("%s: %v %v", q, rows, err)
		}
	}
	if _, err := db.Query(`SELECT code FROM Store WHERE code IN (SELECT code, city FROM Store)`); err == nil {
		t.Fatal("a two-column IN subquery was accepted")
	}
}

func TestPositionalParametersKeepTextualOrder(t *testing.T) {
	db := cteDB(t)
	// ? in a CTE, in a subquery and in the outer query bind in the order written
	rows, err := db.Query(`WITH big AS (SELECT store.code AS code, SUM(amount) AS total FROM Sale GROUP BY store.code HAVING SUM(amount) > ?)
	  SELECT code, region FROM Store WHERE region = ? AND code IN (SELECT code FROM big) AND city <> ? ORDER BY code`,
		50, "central", "Pokhara")
	if err != nil || col(t, rows, "code") != "KTM1,KTM2" && col(t, rows, "code") != "KTM2" {
		t.Fatalf("%v %v", rows, err)
	}
}

func TestComputedAndConstantColumns(t *testing.T) {
	db := cteDB(t)
	rows, err := db.Query(`SELECT store.code AS code, qty * 2 AS doubled, amount / qty AS unit, 'sale' AS kind, 7 AS seven
	  FROM Sale WHERE qty = :qty AND store.code = :code`, map[string]any{"qty": 5, "code": "KTM2"})
	if err != nil || len(rows) != 1 {
		t.Fatalf("%v %v", rows, err)
	}
	r := rows[0]
	if r["doubled"] != int64(10) || fmt.Sprint(r["unit"]) != "20" || r["kind"] != "sale" || r["seven"] != int64(7) {
		t.Fatalf("computed columns: %v", r)
	}
	// exact decimals, no float noise
	rows, _ = db.Query(`SELECT amount * 3 AS triple FROM Sale WHERE amount = :amt`, map[string]any{"amt": Decimal("10.50")})
	if fmt.Sprint(rows[0]["triple"]) != "31.5" {
		t.Fatalf("%v", rows)
	}
	res, err := db.Exec(`SELECT store.code AS code, qty + 1 AS next FROM Sale WHERE qty = :qty`, map[string]any{"qty": 5})
	if err != nil || fmt.Sprint(res.Columns) != "[code next]" {
		t.Fatalf("columns %v %v", res.Columns, err)
	}
	for _, bad := range []string{
		`SELECT qty * 2 FROM Sale`,                     // needs a name
		`SELECT COUNT(*) AS n, qty * 2 AS d FROM Sale`, // not with aggregates
		`SELECT qty * SUM(amount) AS x FROM Sale`,      // no aggregate operands
	} {
		if _, err := db.Query(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

// Recursive CTEs over a hierarchy held as links.
func cteTree(t *testing.T) *DB {
	t.Helper()
	db, _ := Open(":memory:", Options{})
	mustExec(t, db, `thing Employee { name: text NATURAL KEY, boss: Employee REFERENCED OPTIONAL, salary: int }`)
	type emp struct {
		Name   string            `db:"name"`
		Salary int               `db:"salary"`
		Boss   map[string]string `db:"boss"`
	}
	// Asha is the head; Binod and Chitra report to her; Dipak to Binod; Esha to Dipak
	tree := []emp{
		{"Asha", 900, nil}, {"Binod", 500, map[string]string{"name": "Asha"}}, {"Chitra", 450, map[string]string{"name": "Asha"}},
		{"Dipak", 300, map[string]string{"name": "Binod"}}, {"Esha", 200, map[string]string{"name": "Dipak"}},
		{"Farid", 100, map[string]string{"name": "Chitra"}},
	}
	for _, e := range tree {
		args := map[string]any{"name": e.Name, "salary": e.Salary}
		stmt := `INSERT INTO Employee { name: :name, salary: :salary }`
		if e.Boss != nil {
			stmt = `INSERT INTO Employee { name: :name, salary: :salary, boss: :boss }`
			args["boss"] = e.Boss
		}
		mustExec(t, db, stmt, args)
	}
	return db
}

func TestRecursiveCTEWalksAHierarchy(t *testing.T) {
	db := cteTree(t)
	// everyone below Binod, with their depth
	rows, err := db.Query(`WITH RECURSIVE below AS (
	    SELECT name, 0 AS depth FROM Employee WHERE name = :root
	    UNION
	    SELECT name, :round AS depth FROM Employee WHERE boss.name IN (SELECT name FROM below))
	  SELECT name, depth FROM below ORDER BY depth, name`, map[string]any{"root": "Binod"})
	if err != nil {
		t.Fatal(err)
	}
	got := []string{}
	for _, r := range rows {
		got = append(got, fmt.Sprintf("%v@%v", r["name"], r["depth"]))
	}
	if strings.Join(got, " ") != "Binod@0 Dipak@1 Esha@2" {
		t.Fatalf("%v", got)
	}
	// aggregate over the subtree: total salary under (and including) Asha
	rows, err = db.Query(`WITH RECURSIVE team AS (
	    SELECT name FROM Employee WHERE name = :root
	    UNION
	    SELECT name FROM Employee WHERE boss.name IN (SELECT name FROM team))
	  SELECT SUM(salary) AS payroll, COUNT(*) AS people FROM Employee WHERE name IN (SELECT name FROM team)`,
		map[string]any{"root": "Asha"})
	if err != nil || fmt.Sprint(rows[0]["payroll"]) != "2450" || rows[0]["people"] != int64(6) {
		t.Fatalf("%v %v", rows, err)
	}
}

func TestRecursionStopsOnCyclesAndRunawayInput(t *testing.T) {
	db := cteTree(t)
	// make Asha report to Esha: a cycle
	mustExec(t, db, `UPDATE Employee SET boss = :boss WHERE name = :name`,
		map[string]any{"name": "Asha", "boss": map[string]string{"name": "Esha"}})
	// UNION removes rows already seen, so the cycle ends the recursion
	rows, err := db.Query(`WITH RECURSIVE r AS (
	    SELECT name FROM Employee WHERE name = :root
	    UNION
	    SELECT name FROM Employee WHERE boss.name IN (SELECT name FROM r))
	  SELECT COUNT(*) AS n FROM r`, map[string]any{"root": "Asha"})
	if err != nil || rows[0]["n"] != int64(6) {
		t.Fatalf("cycle with UNION: %v %v", rows, err)
	}
	// UNION ALL with a depth that never repeats a row does not end: it is stopped, with an error
	_, err = db.Query(`WITH RECURSIVE r AS (
	    SELECT name, 0 AS depth FROM Employee WHERE name = :root
	    UNION ALL
	    SELECT name, :round AS depth FROM Employee WHERE boss.name IN (SELECT name FROM r))
	  SELECT COUNT(*) AS n FROM r`, map[string]any{"root": "Asha"})
	if err == nil || !strings.Contains(err.Error(), "recursion") {
		t.Fatalf("an endless recursion must be stopped with an error, got %v", err)
	}
}

func TestExplainAndPlainSelectStillWorkWithCTEs(t *testing.T) {
	db := cteDB(t)
	res, err := db.Exec(`EXPLAIN WITH r AS (SELECT store.code AS c FROM Sale) SELECT c FROM r`)
	if err != nil || !strings.Contains(res.Plan, "plan for") {
		t.Fatalf("%v %v", res, err)
	}
	// CTE names do not leak into the next statement
	if _, err := db.Query(`SELECT c FROM r`); err == nil {
		t.Fatal("a CTE outlived its statement")
	}
	// and a CTE may shadow nothing it should not: real kinds still resolve
	if rows, err := db.Query(`SELECT code FROM Store WHERE code = :c`, map[string]any{"c": "KTM1"}); err != nil || len(rows) != 1 {
		t.Fatalf("%v %v", rows, err)
	}
}

func TestOrderByManyKeysAndAggregates(t *testing.T) {
	db := cteDB(t)
	rows, err := db.Query(`SELECT store.city AS city, store.code AS code, qty FROM Sale ORDER BY city DESC, qty ASC, code`)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, r := range rows {
		got = append(got, fmt.Sprintf("%v/%v/%v", r["city"], r["qty"], r["code"]))
	}
	want := "Pokhara/1/PKR1 Pokhara/3/PKR1 Kathmandu/1/KTM1 Kathmandu/1/KTM2 Kathmandu/2/KTM1 Kathmandu/5/KTM2 Biratnagar/1/BRT1 Biratnagar/2/BRT1"
	if strings.Join(got, " ") != want {
		t.Fatalf("\n got %s\nwant %s", strings.Join(got, " "), want)
	}
	// ORDER BY an aggregate that is in the select list sorts the groups by it
	rows, err = db.Query(`SELECT store.code AS code, SUM(amount) AS total FROM Sale GROUP BY store.code ORDER BY SUM(amount) DESC, code`)
	if err != nil || col(t, rows, "code") != "KTM2,PKR1,KTM1,BRT1" {
		t.Fatalf("%v %v", rows, err)
	}
	if _, err := db.Query(`SELECT store.code AS code FROM Sale GROUP BY store.code ORDER BY SUM(amount)`); err == nil {
		t.Fatal("ORDER BY an aggregate that is not selected was accepted")
	}
}

func TestScalarSubquery(t *testing.T) {
	db := cteDB(t)
	// stores whose revenue beats the average store revenue (65)
	rows, err := db.Query(`WITH revenue AS (SELECT store.code AS code, SUM(amount) AS total FROM Sale GROUP BY store.code)
	  SELECT code, total FROM revenue WHERE total > (SELECT AVG(total) FROM revenue) ORDER BY code`)
	if err != nil || col(t, rows, "code") != "KTM2,PKR1" {
		t.Fatalf("%v %v", rows, err)
	}
	// with a parameter inside the subquery
	rows, err = db.Query(`SELECT code FROM Store WHERE city = (SELECT city FROM Store WHERE code = :code)
	  AND code <> :code`, map[string]any{"code": "KTM1"})
	if err != nil || col(t, rows, "code") != "KTM2" {
		t.Fatalf("%v %v", rows, err)
	}
	if _, err := db.Query(`SELECT code FROM Store WHERE city = (SELECT city FROM Store)`); err == nil {
		t.Fatal("a scalar subquery with several rows was accepted")
	}
}

// ORDER BY, LIMIT and OFFSET after a set operation apply to the whole result.
func TestCompoundOrderByAndLimitCoverTheWholeResult(t *testing.T) {
	db := cteDB(t)
	args := map[string]any{"a": "west", "b": "east", "c": "central"}
	rows, err := db.Query(`SELECT code FROM Store WHERE region = :a
	  UNION SELECT code FROM Store WHERE region = :b
	  UNION SELECT code FROM Store WHERE region = :c
	  ORDER BY code DESC LIMIT :n OFFSET :skip`, args, map[string]any{"n": 3, "skip": 1})
	if err != nil || col(t, rows, "code") != "KTM2,KTM1,BRT1" {
		t.Fatalf("%v %v", rows, err)
	}
	// ordering by a column name of the first select, case-insensitively, with several keys
	rows, err = db.Query(`SELECT city AS place, code FROM Store WHERE region = :c
	  UNION ALL SELECT city, code FROM Store WHERE region = :a ORDER BY PLACE, code DESC`, args)
	if err != nil || col(t, rows, "code") != "KTM2,KTM1,PKR1" {
		t.Fatalf("%v %v", rows, err)
	}
	if _, err := db.Query(`SELECT code FROM Store UNION SELECT code FROM Store ORDER BY nosuch`); err == nil {
		t.Fatal("ORDER BY a column the result does not have was accepted")
	}
	// no set operation: the tail still belongs to the select itself
	rows, _ = db.Query(`SELECT code FROM Store ORDER BY code DESC LIMIT 2`)
	if col(t, rows, "code") != "PKR1,KTM2" {
		t.Fatalf("%v", rows)
	}
}
