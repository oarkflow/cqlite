// Company directory: every kind of Sambandha query on one dataset.
//
// Twelve employees in four departments, a reporting hierarchy, four projects
// and the hours people book on them. The program walks through the query
// language one form at a time and checks each answer against a figure it
// computes itself, in Go, from the same slices that were loaded.
//
// Shows: WHERE with =, <>, BETWEEN, LIKE, IN (list and bound slice), NOT IN,
// AND / OR / NOT, dates; paths across links (dept.name, boss.boss.name) and in
// reverse (assignments_as_employee.project.title); DISTINCT; EXISTS and NOT
// EXISTS; nested result shapes; ORDER BY several keys, LIMIT and OFFSET;
// aggregates, GROUP BY and HAVING; computed columns; UNION / INTERSECT /
// EXCEPT; IN (SELECT ...) and scalar subqueries; WITH (CTEs, chained CTEs,
// column lists); WITH RECURSIVE over the reporting chain, down and up; AS OF
// history; EXPLAIN; UPDATE ... RETURNING; ExecBatch and QueryBatch with
// structs, positional lists and scalars.
// Every value is a named parameter (or a positional ? where the point is
// scalars); nothing is pasted into the SQL text.
// Run: go run ./examples/sambandha_queries
// Expect: every check prints OK and the program exits 0.
package main

import (
	"fmt"
	"math/big"
	"sort"
	"strings"

	"github.com/oarkflow/cqlite/sambandha"
)

// ---------- the data ----------

type dept struct {
	Code string `db:"code"`
	Name string `db:"name"`
}

// A link is bound by the natural key of what it points at: Dept is a department
// code, Employee an employee name, Project a project code.
type employee struct {
	Name   string `db:"name"`
	Title  string `db:"title"`
	Salary int    `db:"salary"`
	Joined string `db:"joined"`
	Dept   string `db:"dept"`
}

// reportsTo is one reporting line; the head of the company has none.
type reportsTo struct {
	Name string `db:"name"`
	Boss string `db:"boss"`
}

type project struct {
	Code   string            `db:"code"`
	Title  string            `db:"title"`
	Budget sambandha.Decimal `db:"budget"`
}

type assignment struct {
	Employee string `db:"employee"` // an employee name
	Project  string `db:"project"`  // a project code
	Hours    int    `db:"hours"`
}

var depts = []dept{{"MGT", "Management"}, {"ENG", "Engineering"}, {"SAL", "Sales"}, {"FIN", "Finance"}}

var staff = []employee{
	{"Asha", "Chief Executive", 900, "2018-01-15", "MGT"},
	{"Binod", "Chief Technology Officer", 700, "2018-03-01", "ENG"},
	{"Chitra", "Head of Sales", 650, "2019-02-11", "SAL"},
	{"Dipak", "Engineering Manager", 500, "2019-06-03", "ENG"},
	{"Esha", "Senior Engineer", 420, "2020-01-20", "ENG"},
	{"Farid", "Engineer", 300, "2021-04-12", "ENG"},
	{"Gita", "Engineer", 310, "2021-09-01", "ENG"},
	{"Hari", "Sales Manager", 400, "2020-08-17", "SAL"},
	{"Indra", "Sales Executive", 250, "2022-02-07", "SAL"},
	{"Janaki", "Sales Executive", 240, "2023-05-22", "SAL"},
	{"Kiran", "Accountant", 350, "2019-11-04", "FIN"},
	{"Laxmi", "Intern", 120, "2024-06-10", "ENG"},
}

var lines = []reportsTo{
	{"Binod", "Asha"}, {"Chitra", "Asha"}, {"Dipak", "Binod"}, {"Esha", "Dipak"}, {"Farid", "Dipak"},
	{"Gita", "Dipak"}, {"Hari", "Chitra"}, {"Indra", "Hari"}, {"Janaki", "Hari"}, {"Kiran", "Asha"}, {"Laxmi", "Esha"},
}

var projects = []project{
	{"BILL", "Billing portal", "120000.00"}, {"APP", "Mobile app", "80000.50"},
	{"MKT", "Market expansion", "45000.00"}, {"AUD", "Audit 2026", "15000.00"},
}

var bookings = []assignment{
	{"Binod", "BILL", 40}, {"Dipak", "BILL", 120},
	{"Esha", "BILL", 200}, {"Farid", "BILL", 180},
	{"Esha", "APP", 90}, {"Gita", "APP", 210},
	{"Laxmi", "APP", 60}, {"Farid", "APP", 40},
	{"Chitra", "MKT", 80}, {"Hari", "MKT", 150},
	{"Indra", "MKT", 170},
	{"Kiran", "AUD", 100},
} // Asha and Janaki have booked nothing

func main() {
	db, err := sambandha.Open(":memory:", sambandha.Options{})
	must(err)
	defer func() { must(db.Close()) }()

	exec(db, `
 thing Department { code: text NATURAL KEY, name: text }
 thing Employee {
  name: text NATURAL KEY, title: text, salary: int, joined: date,
  dept: Department REFERENCED RESTRICT, boss: Employee REFERENCED OPTIONAL
 }
 thing Project { code: text NATURAL KEY, title: text, budget: decimal }
 relation Assignment {
  employee: Employee REFERENCED RESTRICT, project: Project REFERENCED RESTRICT, hours: int > 0
 }`)
	// Typed slices go in as they are: one statement, one commit, each field bound by name.
	_, err = db.ExecBatch(`INSERT INTO Department { code: :code, name: :name }`, depts)
	must(err)
	_, err = db.ExecBatch(`INSERT INTO Project { code: :code, title: :title, budget: :budget }`, projects)
	must(err)
	_, err = db.ExecBatch(`INSERT INTO Employee { name: :name, title: :title, salary: :salary, joined: :joined, dept: :dept }`, staff)
	must(err)
	_, err = db.ExecBatch(`UPDATE Employee SET boss = :boss WHERE name = :name`, lines)
	must(err)
	_, err = db.ExecBatch(`INSERT INTO Assignment { employee: :employee, project: :project, hours: :hours }`, bookings)
	must(err)
	fmt.Printf("loaded %d departments, %d employees, %d projects, %d assignments\n\n", len(depts), len(staff), len(projects), len(bookings))

	// =========================== 1. filters ===========================
	section("1. filters")
	rows := query(db, `SELECT name FROM Employee WHERE salary BETWEEN :lo AND :hi AND title LIKE :pattern ORDER BY name`,
		map[string]any{"lo": 250, "hi": 500, "pattern": "%Engineer%"})
	same("BETWEEN + LIKE", names(rows, "name"), pick(func(e employee) bool {
		return e.Salary >= 250 && e.Salary <= 500 && strings.Contains(e.Title, "Engineer")
	}))

	rows = query(db, `SELECT name FROM Employee WHERE joined >= :since AND NOT dept.code = :dept ORDER BY name`,
		map[string]any{"since": "2022-01-01", "dept": "ENG"})
	same("date comparison with NOT", names(rows, "name"), pick(func(e employee) bool { return e.Joined >= "2022-01-01" && e.Dept != "ENG" }))

	rows = query(db, `SELECT name FROM Employee WHERE (dept.code = :a OR dept.code = :b) AND salary <> :s ORDER BY name`,
		map[string]any{"a": "FIN", "b": "MGT", "s": 900})
	same("OR in parentheses, <>", names(rows, "name"), pick(func(e employee) bool {
		return (e.Dept == "FIN" || e.Dept == "MGT") && e.Salary != 900
	}))

	want := []string{"Dipak", "Hari"}
	rows = query(db, `SELECT name FROM Employee WHERE name IN (:names) ORDER BY name`, map[string]any{"names": want})
	same("IN with a bound slice", names(rows, "name"), want)
	rows = query(db, `SELECT name FROM Employee WHERE name NOT IN (:names) AND dept.code = :dept ORDER BY name`,
		map[string]any{"names": []string{"Dipak", "Esha", "Farid"}, "dept": "ENG"})
	same("NOT IN", names(rows, "name"), pick(func(e employee) bool {
		return e.Dept == "ENG" && e.Name != "Dipak" && e.Name != "Esha" && e.Name != "Farid"
	}))

	// =========================== 2. paths ===========================
	section("2. paths across links, ordering and paging")
	rows = query(db, `SELECT name, boss.name AS boss, boss.boss.name AS grandboss FROM Employee WHERE name = :name`, map[string]any{"name": "Laxmi"})
	expect(rows[0]["boss"] == "Esha" && rows[0]["grandboss"] == "Dipak", "Laxmi's chain: %v", rows[0])
	ok("two hops up: Laxmi -> Esha -> Dipak")

	rows = query(db, `SELECT name, dept.name AS dept, salary FROM Employee ORDER BY dept, salary DESC, name`)
	got := []string{}
	for _, r := range rows {
		got = append(got, fmt.Sprintf("%v/%v", r["dept"], r["name"]))
	}
	sorted := append([]employee{}, staff...)
	sort.SliceStable(sorted, func(i, j int) bool {
		di, dj := deptName(sorted[i]), deptName(sorted[j])
		if di != dj {
			return di < dj
		}
		if sorted[i].Salary != sorted[j].Salary {
			return sorted[i].Salary > sorted[j].Salary
		}
		return sorted[i].Name < sorted[j].Name
	})
	wantOrder := []string{}
	for _, e := range sorted {
		wantOrder = append(wantOrder, deptName(e)+"/"+e.Name)
	}
	same("ORDER BY dept, salary DESC, name", got, wantOrder)

	rows = query(db, `SELECT name FROM Employee ORDER BY salary DESC LIMIT :n OFFSET :skip`, map[string]any{"n": 3, "skip": 2})
	byPay := append([]employee{}, staff...)
	sort.SliceStable(byPay, func(i, j int) bool { return byPay[i].Salary > byPay[j].Salary })
	same("LIMIT 3 OFFSET 2", names(rows, "name"), []string{byPay[2].Name, byPay[3].Name, byPay[4].Name})

	// =========================== 3. reverse paths, DISTINCT, EXISTS ===========================
	section("3. reverse paths, DISTINCT, EXISTS, nested shapes")
	rows = query(db, `SELECT DISTINCT assignments_as_employee.project.title AS project FROM Employee WHERE dept.code = :dept ORDER BY project`,
		map[string]any{"dept": "ENG"})
	titles := map[string]bool{}
	for _, b := range bookings {
		if find(b.Employee).Dept == "ENG" {
			titles[projectTitle(b.Project)] = true
		}
	}
	same("projects Engineering works on (DISTINCT)", names(rows, "project"), keys(titles))

	rows = query(db, `SELECT name FROM Employee WHERE NOT EXISTS assignments_as_employee ORDER BY name`)
	booked := map[string]bool{}
	for _, b := range bookings {
		booked[b.Employee] = true
	}
	same("people with no bookings (NOT EXISTS)", names(rows, "name"), pick(func(e employee) bool { return !booked[e.Name] }))
	rows = query(db, `SELECT name FROM Employee WHERE EXISTS assignments_as_employee ORDER BY name`)
	same("people with bookings (EXISTS)", names(rows, "name"), pick(func(e employee) bool { return booked[e.Name] }))

	rows = query(db, `SELECT name, assignments_as_employee { project.title AS project, hours } AS work FROM Employee WHERE name = :name`,
		map[string]any{"name": "Esha"})
	work, _ := rows[0]["work"].([]any)
	expect(len(work) == 2, "Esha has two bookings, got %v", rows[0]["work"])
	ok("nested shape: each of Esha's bookings with its project and hours")

	// =========================== 4. aggregates ===========================
	section("4. aggregates, GROUP BY, HAVING")
	rows = query(db, `SELECT project.title AS project, SUM(hours) AS hours, COUNT(*) AS people, MAX(hours) AS most
	  FROM Assignment GROUP BY project.title HAVING SUM(hours) > :min ORDER BY SUM(hours) DESC, project`, map[string]any{"min": 300})
	hoursBy, countBy, maxBy := map[string]int{}, map[string]int{}, map[string]int{}
	for _, b := range bookings {
		t := projectTitle(b.Project)
		hoursBy[t] += b.Hours
		countBy[t]++
		maxBy[t] = max(maxBy[t], b.Hours)
	}
	var wantRows []string
	for t, h := range hoursBy {
		if h > 300 {
			wantRows = append(wantRows, t)
		}
	}
	sort.Slice(wantRows, func(i, j int) bool {
		if hoursBy[wantRows[i]] != hoursBy[wantRows[j]] {
			return hoursBy[wantRows[i]] > hoursBy[wantRows[j]]
		}
		return wantRows[i] < wantRows[j] // ties by name, as the query does
	})
	same("projects above 300 hours, busiest first (ties by name)", names(rows, "project"), wantRows)
	for _, r := range rows {
		t := r["project"].(string)
		equalRat("hours "+t, r["hours"], big.NewRat(int64(hoursBy[t]), 1))
		equalRat("most "+t, r["most"], big.NewRat(int64(maxBy[t]), 1))
		expect(r["people"] == int64(countBy[t]), "%s: %v people, want %d", t, r["people"], countBy[t])
	}
	ok("SUM, COUNT and MAX agree for every project")

	rows = query(db, `SELECT dept.name AS dept, COUNT(*) AS heads, SUM(salary) AS payroll, AVG(salary) AS average FROM Employee GROUP BY dept.name`)
	for _, r := range rows {
		var heads, pay int64
		for _, e := range staff {
			if deptName(e) == r["dept"] {
				heads, pay = heads+1, pay+int64(e.Salary)
			}
		}
		expect(r["heads"] == heads, "%v heads", r)
		equalRat("payroll "+r["dept"].(string), r["payroll"], big.NewRat(pay, 1))
		nearRat("average "+r["dept"].(string), r["average"], big.NewRat(pay, heads)) // repeating decimals are rounded to 20 places
	}
	ok("payroll and average pay per department")

	// =========================== 5. computed columns ===========================
	section("5. computed and constant columns")
	rows = query(db, `SELECT name, salary * 12 AS annual, salary / 4 AS quarter, 'staff' AS kind FROM Employee WHERE name = :name`, map[string]any{"name": "Gita"})
	equalRat("annual", rows[0]["annual"], big.NewRat(310*12, 1))
	equalRat("quarter", rows[0]["quarter"], big.NewRat(310, 4))
	expect(rows[0]["kind"] == "staff", "constant column: %v", rows[0])
	ok("salary * 12 and salary / 4 are exact (77.5, not a float)")

	// =========================== 6. set operations ===========================
	section("6. UNION, INTERSECT, EXCEPT")
	onBill := bookedOn("BILL")
	onApp := bookedOn("APP")
	args := map[string]any{"a": "BILL", "b": "APP"}
	rows = query(db, `SELECT employee.name AS name FROM Assignment WHERE project.code = :a
	  UNION SELECT employee.name AS name FROM Assignment WHERE project.code = :b ORDER BY name`, args)
	same("UNION: on either project", names(rows, "name"), union(onBill, onApp))
	rows = query(db, `SELECT employee.name AS name FROM Assignment WHERE project.code = :a
	  INTERSECT SELECT employee.name AS name FROM Assignment WHERE project.code = :b`, args)
	same("INTERSECT: on both", sortedCopy(names(rows, "name")), intersect(onBill, onApp))
	rows = query(db, `SELECT employee.name AS name FROM Assignment WHERE project.code = :a
	  EXCEPT SELECT employee.name AS name FROM Assignment WHERE project.code = :b`, args)
	same("EXCEPT: on the first only", sortedCopy(names(rows, "name")), except(onBill, onApp))

	// =========================== 7. subqueries ===========================
	section("7. IN (SELECT ...) and scalar subqueries")
	rows = query(db, `SELECT name FROM Employee
	  WHERE name IN (SELECT employee.name FROM Assignment WHERE project.budget > :budget) ORDER BY name`, map[string]any{"budget": sambandha.Decimal("50000")})
	bigProjects := map[string]bool{"BILL": true, "APP": true}
	var onBig []string
	for _, e := range staff {
		for _, b := range bookings {
			if b.Employee == e.Name && bigProjects[b.Project] {
				onBig = append(onBig, e.Name)
				break
			}
		}
	}
	same("people booked on a project over 50,000", names(rows, "name"), onBig)

	var total, n int
	for _, e := range staff {
		total, n = total+e.Salary, n+1
	}
	rows = query(db, `SELECT name FROM Employee WHERE salary > (SELECT AVG(salary) FROM Employee) ORDER BY name`)
	same("paid above the company average", names(rows, "name"), pick(func(e employee) bool { return e.Salary*n > total }))

	// =========================== 8. CTEs ===========================
	section("8. WITH (common table expressions)")
	rows = query(db, `WITH payroll AS (SELECT dept.name AS dept, SUM(salary) AS total, COUNT(*) AS heads FROM Employee GROUP BY dept.name)
	  SELECT dept, total FROM payroll WHERE total > (SELECT AVG(total) FROM payroll) ORDER BY total DESC`)
	pay := map[string]int{}
	for _, e := range staff {
		pay[deptName(e)] += e.Salary
	}
	var sumPay int
	for _, v := range pay {
		sumPay += v
	}
	var above []string
	for d, v := range pay {
		if v*len(pay) > sumPay {
			above = append(above, d)
		}
	}
	sort.Slice(above, func(i, j int) bool { return pay[above[i]] > pay[above[j]] })
	same("departments whose payroll beats the average department", names(rows, "dept"), above)

	rows = query(db, `WITH
	    per_person AS (SELECT employee.name AS who, employee.dept.name AS dept, SUM(hours) AS hours FROM Assignment GROUP BY employee.name, employee.dept.name),
	    per_dept AS (SELECT dept, SUM(hours) AS hours, COUNT(*) AS people FROM per_person GROUP BY dept)
	  SELECT dept, hours, people FROM per_dept ORDER BY hours DESC, dept`)
	deptHours := map[string]int{}
	deptPeople := map[string]map[string]bool{}
	for _, b := range bookings {
		d := deptName(find(b.Employee))
		deptHours[d] += b.Hours
		if deptPeople[d] == nil {
			deptPeople[d] = map[string]bool{}
		}
		deptPeople[d][b.Employee] = true
	}
	for _, r := range rows {
		d := r["dept"].(string)
		equalRat("hours "+d, r["hours"], big.NewRat(int64(deptHours[d]), 1))
		expect(r["people"] == int64(len(deptPeople[d])), "%s: %v people, want %d", d, r["people"], len(deptPeople[d]))
	}
	ok("two chained CTEs: hours and head-count per department")

	rows = query(db, `WITH booked(who, total) AS (SELECT employee.name, SUM(hours) FROM Assignment GROUP BY employee.name)
	  SELECT who, total FROM booked WHERE total >= :min ORDER BY total DESC, who`, map[string]any{"min": 200})
	perPerson := map[string]int{}
	for _, b := range bookings {
		perPerson[b.Employee] += b.Hours
	}
	var heavy []string
	for who, h := range perPerson {
		if h >= 200 {
			heavy = append(heavy, who)
		}
	}
	sort.Slice(heavy, func(i, j int) bool {
		if perPerson[heavy[i]] != perPerson[heavy[j]] {
			return perPerson[heavy[i]] > perPerson[heavy[j]]
		}
		return heavy[i] < heavy[j]
	})
	same("a CTE with a column list (who, total): people booked 200+ hours", names(rows, "who"), heavy)

	// =========================== 9. recursion ===========================
	section("9. WITH RECURSIVE over the reporting chain")
	rows = query(db, `WITH RECURSIVE team AS (
	    SELECT name, 0 AS depth FROM Employee WHERE name = :root
	    UNION
	    SELECT name, :round AS depth FROM Employee WHERE boss.name IN (SELECT name FROM team))
	  SELECT name, depth FROM team ORDER BY depth, name`, map[string]any{"root": "Binod"})
	depthOf := reportDepths("Binod")
	var gotTeam []string
	for _, r := range rows {
		gotTeam = append(gotTeam, fmt.Sprintf("%v@%v", r["name"], r["depth"]))
	}
	same("everyone under Binod, with their depth", gotTeam, depthList(depthOf))

	rows = query(db, `WITH RECURSIVE team AS (
	    SELECT name FROM Employee WHERE name = :root
	    UNION
	    SELECT name FROM Employee WHERE boss.name IN (SELECT name FROM team))
	  SELECT SUM(salary) AS payroll, COUNT(*) AS people FROM Employee WHERE name IN (SELECT name FROM team)`, map[string]any{"root": "Chitra"})
	var subPay, subN int
	for name := range reportDepths("Chitra") {
		subPay, subN = subPay+find(name).Salary, subN+1
	}
	equalRat("Chitra's organisation payroll", rows[0]["payroll"], big.NewRat(int64(subPay), 1))
	expect(rows[0]["people"] == int64(subN), "people %v want %d", rows[0]["people"], subN)
	ok("payroll of a whole subtree: a recursive CTE feeding an IN subquery")

	rows = query(db, `WITH RECURSIVE chain AS (
	    SELECT name FROM Employee WHERE name = :who
	    UNION
	    SELECT boss.name AS name FROM Employee WHERE name IN (SELECT name FROM chain))
	  SELECT name FROM chain ORDER BY name`, map[string]any{"who": "Laxmi"})
	same("Laxmi's chain of command, walking up", names(rows, "name"), sortedCopy([]string{"Laxmi", "Esha", "Dipak", "Binod", "Asha"}))

	// =========================== 10. history, plan, writes ===========================
	section("10. history, EXPLAIN, RETURNING, batches")
	before := db.Stats()["tx"]
	res := exec(db, `UPDATE Employee SET salary = salary + :raise WHERE dept.code = :dept RETURNING name, salary`, map[string]any{"raise": 50, "dept": "SAL"})
	expect(res.Affected == 4 && fmt.Sprint(res.Columns) == "[name salary]", "UPDATE ... RETURNING: %+v", res)
	ok("UPDATE ... RETURNING gave back the four raised salaries, columns in the order written")

	rows = query(db, `SELECT salary FROM Employee AS OF :tx WHERE name = :name`, map[string]any{"tx": before, "name": "Hari"})
	equalRat("Hari before the raise", rows[0]["salary"], big.NewRat(400, 1))
	rows = query(db, `SELECT salary FROM Employee WHERE name = :name`, map[string]any{"name": "Hari"})
	equalRat("Hari now", rows[0]["salary"], big.NewRat(450, 1))
	ok("AS OF the earlier transaction still shows 400; now it is 450")

	plan := exec(db, `EXPLAIN WITH r AS (SELECT name FROM Employee WHERE salary > :s) SELECT name FROM r`, map[string]any{"s": 500})
	expect(strings.Contains(plan.Plan, "plan for"), "EXPLAIN: %q", plan.Plan)
	ok("EXPLAIN works on a WITH query without running its writes")

	// positional lists in a batch: (new salary, name) per record
	_, err = db.ExecBatch(`UPDATE Employee SET salary = ? WHERE name = ?`, [][]any{{260, "Indra"}, {250, "Janaki"}})
	must(err)
	sets, err := db.QueryBatch(`SELECT salary FROM Employee WHERE name = ?`, []string{"Indra", "Janaki", "Nobody"})
	must(err)
	expect(len(sets) == 3 && sets[0][0]["salary"] == int64(260) && sets[1][0]["salary"] == int64(250) && len(sets[2]) == 0, "batch with lists and scalars: %v", sets)
	ok("ExecBatch with positional lists, QueryBatch with scalars")

	must(db.Verify())
	fmt.Println("\nOK: every query form checked")
}

// ---------- ground truth (computed from the slices, never from the database) ----------

func deptName(e employee) string {
	for _, d := range depts {
		if d.Code == e.Dept {
			return d.Name
		}
	}
	return ""
}

func find(name string) employee {
	for _, e := range staff {
		if e.Name == name {
			return e
		}
	}
	panic("no employee " + name)
}

func projectTitle(code string) string {
	for _, p := range projects {
		if p.Code == code {
			return p.Title
		}
	}
	panic("no project " + code)
}

func pick(keep func(employee) bool) []string {
	var out []string
	for _, e := range staff {
		if keep(e) {
			out = append(out, e.Name)
		}
	}
	sort.Strings(out)
	return out
}

func bookedOn(code string) []string {
	seen := map[string]bool{}
	for _, b := range bookings {
		if b.Project == code {
			seen[b.Employee] = true
		}
	}
	return keys(seen)
}

func keys(m map[string]bool) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func union(a, b []string) []string {
	m := map[string]bool{}
	for _, x := range append(append([]string{}, a...), b...) {
		m[x] = true
	}
	return keys(m)
}

func intersect(a, b []string) []string {
	in := map[string]bool{}
	for _, x := range b {
		in[x] = true
	}
	m := map[string]bool{}
	for _, x := range a {
		if in[x] {
			m[x] = true
		}
	}
	return keys(m)
}

func except(a, b []string) []string {
	in := map[string]bool{}
	for _, x := range b {
		in[x] = true
	}
	m := map[string]bool{}
	for _, x := range a {
		if !in[x] {
			m[x] = true
		}
	}
	return keys(m)
}

// reportDepths returns every person at or below root with their depth.
func reportDepths(root string) map[string]int {
	out := map[string]int{root: 0}
	for changed := true; changed; {
		changed = false
		for _, l := range lines {
			if d, ok := out[l.Boss]; ok {
				if _, seen := out[l.Name]; !seen {
					out[l.Name] = d + 1
					changed = true
				}
			}
		}
	}
	return out
}

func depthList(m map[string]int) []string {
	type kv struct {
		name  string
		depth int
	}
	var all []kv
	for k, v := range m {
		all = append(all, kv{k, v})
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].depth != all[j].depth {
			return all[i].depth < all[j].depth
		}
		return all[i].name < all[j].name
	})
	var out []string
	for _, x := range all {
		out = append(out, fmt.Sprintf("%s@%d", x.name, x.depth))
	}
	return out
}

// ---------- helpers ----------

func section(title string) { fmt.Printf("-- %s\n", title) }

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

func names(rows []map[string]any, key string) []string {
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, fmt.Sprint(r[key]))
	}
	return out
}

func sortedCopy(in []string) []string {
	out := append([]string{}, in...)
	sort.Strings(out)
	return out
}

func same(label string, got, want []string) {
	if strings.Join(got, ",") != strings.Join(want, ",") {
		panic(fmt.Sprintf("unexpected result: %s\n  got  %v\n  want %v", label, got, want))
	}
	ok(fmt.Sprintf("%s: %s", label, strings.Join(got, " ")))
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

// nearRat accepts the 20-place rounding of a repeating decimal such as 1175/3.
func nearRat(label string, got any, want *big.Rat) {
	diff := new(big.Rat).Sub(toRat(got), want)
	if diff.Abs(diff).Cmp(big.NewRat(1, 1000000000000)) > 0 {
		panic(fmt.Sprintf("unexpected result: %s = %v, want about %s", label, got, want.FloatString(12)))
	}
}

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
