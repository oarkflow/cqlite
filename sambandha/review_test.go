package sambandha

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
)

// Second code-review round.

// 1: PURGE reaches the nodes a cascade or an OWNED relationship deletes.
// Customers are created two ways, single named-parameter inserts and an
// ExecBatch of named records, and one PURGE must erase victims from both.
// Every value is a named parameter, and the leak checks reuse the same
// variables, so no literal is repeated between the statements and the asserts.
func TestPurgeReachesOwnedAndCascadedNodes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "p.sambandha")
	db := openFile(t, path, Options{SyncOff: true})
	mustExec(t, db, schema)

	victims := []map[string]any{
		{"email": "p@x.com", "name": "Pat", "balance": 77},  // inserted one by one
		{"email": "r@x.com", "name": "Rosa", "balance": 88}, // inserted in a batch
	}
	keepers := []map[string]any{
		{"email": "q@x.com", "name": "Quinn", "balance": 5}, // one by one
		{"email": "s@x.com", "name": "Sam", "balance": 6},   // batch
	}
	const insert = `INSERT INTO Customer { email: :email, name: :name }`
	const setBalance = `UPDATE Customer SET wallet.balance = :balance WHERE email = :email`

	single := []map[string]any{victims[0], keepers[0]}
	batched := []map[string]any{victims[1], keepers[1]}
	for _, c := range single {
		mustExec(t, db, insert, c)
		mustExec(t, db, setBalance, c)
	}
	txBefore := db.Stats()["tx"].(int64)
	results, err := db.ExecBatch(insert, batched)
	if err != nil || len(results) != len(batched) {
		t.Fatalf("batch insert: %v %v", results, err)
	}
	for i, r := range results {
		if r.Affected != 1 {
			t.Fatalf("batch record %d affected %d", i, r.Affected)
		}
	}
	if _, err := db.ExecBatch(setBalance, batched); err != nil {
		t.Fatal(err)
	}
	if got := db.Stats()["tx"].(int64); got != txBefore+2 {
		t.Fatalf("each batch should commit once: tx %d -> %d", txBefore, got)
	}
	if err := db.Verify(); err != nil {
		t.Fatal(err)
	}
	reopenSame(t, db, path, Options{}) // the batch and single writes replay to the same state

	mustExec(t, db, `PURGE FROM Customer WHERE email = :first OR email = :second`,
		map[string]any{"first": victims[0]["email"], "second": victims[1]["email"]})

	live := 0
	for _, n := range db.st.Nodes {
		live++
		if n.Deleted {
			t.Fatalf("soft-deleted node #%d (%s) kept its data after PURGE: %v", n.ID, n.Kind, n.Fields)
		}
		for _, v := range victims {
			if n.Fields["balance"] == Decimal(fmt.Sprint(v["balance"])) || n.Fields["email"] == v["email"] {
				t.Fatalf("purged data still in live state: %v", n.Fields)
			}
		}
	}
	if want := 2 * len(keepers); live != want { // each kept customer and its wallet
		t.Fatalf("expected %d surviving nodes, have %d", want, live)
	}
	raw, _ := os.ReadFile(path)
	for _, v := range victims {
		for _, secret := range []string{
			fmt.Sprintf(`"balance":"%v"`, v["balance"]), v["email"].(string), v["name"].(string),
		} {
			if strings.Contains(string(raw), secret) {
				t.Fatalf("PURGE left %q in the log", secret)
			}
		}
	}
	for _, k := range keepers {
		rows, err := db.Query(`SELECT name, wallet.balance FROM Customer WHERE email = :email`, map[string]any{"email": k["email"]})
		if err != nil || len(rows) != 1 || rows[0]["name"] != k["name"] ||
			rows[0]["balance"] != Decimal(fmt.Sprint(k["balance"])) {
			t.Fatalf("kept customer %v damaged: %v %v", k["email"], rows, err)
		}
	}
	if err := db.Verify(); err != nil {
		t.Fatal(err)
	}
	reopenSame(t, db, path, Options{})
}

// 2: a failed log commit leaves neither state nor dirty residue behind.
func TestFailedCommitRollsBackStateAndDirtySet(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "c.sambandha")
	db := openFile(t, path, Options{SyncOff: true})
	mustExec(t, db, schema)
	mustExec(t, db, `INSERT INTO Person { name: :name, email: :email }`, map[string]any{"name": "A", "email": "a@x.com"})
	bad := filepath.Join(dir, "isadir")
	if err := os.Mkdir(bad, 0o755); err != nil {
		t.Fatal(err)
	}
	// autocommit statement
	db.path = bad
	if _, err := db.Exec(`INSERT INTO Person { name: :name, email: :email }`, map[string]any{"name": "B", "email": "b@x.com"}); err == nil {
		t.Fatal("expected the log write to fail")
	}
	if _, err := db.Exec(`UPDATE Person SET name = :name WHERE email = :email`, map[string]any{"name": "A2", "email": "a@x.com"}); err == nil {
		t.Fatal("expected the log write to fail")
	}
	// explicit transaction: COMMIT fails
	db.path = path
	mustExec(t, db, `BEGIN`)
	mustExec(t, db, `INSERT INTO Person { name: :name, email: :email }`, map[string]any{"name": "C", "email": "c@x.com"})
	db.path = bad
	if _, err := db.Exec(`COMMIT`); err == nil {
		t.Fatal("expected COMMIT to fail")
	}
	db.path = path
	if db.inTx {
		t.Fatal("failed COMMIT left the transaction open")
	}
	rows, _ := db.Query(`SELECT name FROM Person`)
	if len(rows) != 1 || rows[0]["name"] != "A" {
		t.Fatalf("state a failed commit reported as failed is visible: %v", rows)
	}
	if len(db.dirtyNodes) != 0 {
		t.Fatalf("dirty set kept: %v", db.dirtyNodes)
	}
	// the retry must not drag the failed writes into the log
	mustExec(t, db, `INSERT INTO Person { name: :name, email: :email }`, map[string]any{"name": "D", "email": "d@x.com"})
	db2 := reopenSame(t, db, path, Options{})
	rows, _ = db2.Query(`SELECT name FROM Person`)
	if len(rows) != 2 {
		t.Fatalf("after reopen: %v", rows)
	}
}

// 3: UPDATE enforces natural-key and unique contracts like INSERT does.
func TestUpdateEnforcesUniquenessAndNaturalKey(t *testing.T) {
	db, _ := Open(":memory:", Options{})
	mustExec(t, db, `thing Acct { num: text NATURAL KEY, mail: text, unique (mail) }`)
	mustExec(t, db, `INSERT INTO Acct { num: :num, mail: :mail }, { num: :num2, mail: :mail2 }`, map[string]any{"num": "1", "mail": "a@x", "num2": "2", "mail2": "b@x"})
	if _, err := db.Exec(`UPDATE Acct SET num = :num WHERE num = :num2`, map[string]any{"num": "1", "num2": "2"}); err == nil {
		t.Fatal("UPDATE created a duplicate natural key")
	}
	if _, err := db.Exec(`UPDATE Acct SET mail = :mail WHERE num = :num`, map[string]any{"mail": "a@x", "num": "2"}); err == nil {
		t.Fatal("UPDATE created a duplicate unique value")
	}
	rows, _ := db.Query(`SELECT num, mail FROM Acct ORDER BY num`)
	if len(rows) != 2 || rows[1]["num"] != "2" || rows[1]["mail"] != "b@x" {
		t.Fatalf("failed UPDATE was not rolled back: %v", rows)
	}
	// legal updates still work
	mustExec(t, db, `UPDATE Acct SET mail = :mail WHERE num = :num`, map[string]any{"mail": "c@x", "num": "2"})
	mustExec(t, db, `UPDATE Acct SET mail = :mail WHERE num = :num`, map[string]any{"mail": "b@x", "num": "2"}) // its own old value is not a duplicate
	// a statement that touches several rows may not leave two equal
	if _, err := db.Exec(`UPDATE Acct SET mail = :mail`, map[string]any{"mail": "same"}); err == nil {
		t.Fatal("one UPDATE gave two rows the same unique value")
	}
}

func TestExecSQLUpdateEnforcesNaturalKey(t *testing.T) {
	db, src := adoptedFixture(t, "orders")
	if _, err := db.ExecSQL(`UPDATE orders SET ref = :ref WHERE id = :id`, cqlite.Named("ref", "a"), cqlite.Named("id", 2)); err == nil {
		t.Fatal("ExecSQL UPDATE created a duplicate natural key")
	}
	rows, _ := src.Query(context.Background(), `SELECT ref FROM orders WHERE id = 2`)
	if r, _ := rows.Next(); r[0] != "b" {
		t.Fatalf("source changed by a refused update: %v", r)
	}
}

// 4: ExecSQL INSERT checks the column/value count.
func TestExecSQLInsertChecksArity(t *testing.T) {
	db, src := adoptedFixture(t, "orders")
	for _, q := range []string{
		`INSERT INTO orders (id, ref, qty) VALUES (7, 'x')`,
		`INSERT INTO orders (id, ref) VALUES (7, 'x', 3)`,
		`INSERT INTO orders (id, ref) VALUES (7, 'x'), (8)`,
	} {
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("%q panicked: %v", q, r)
				}
			}()
			if _, err := db.ExecSQL(q); err == nil {
				t.Errorf("%q accepted", q)
			}
		}()
	}
	if n := countRows(t, src, "orders"); n != 3 {
		t.Fatalf("source changed: %d", n)
	}
}

// 5: replaying an idempotent INSERT works with RETURNING.
func TestIdempotentReplayWithReturning(t *testing.T) {
	db := openTest(t)
	q := `INSERT INTO Person { name: 'A', email: 'a@x.com' } KEY 'k1' RETURNING name, email`
	first, err := db.Exec(q)
	if err != nil || len(first.Rows) != 1 {
		t.Fatalf("first: %v %v", first, err)
	}
	second, err := db.Exec(q)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if second.Affected != 0 || len(second.Rows) != 1 || second.Rows[0]["name"] != "A" {
		t.Fatalf("replay should return the original row, got %+v", second)
	}
	if rows, _ := db.Query(`SELECT name FROM Person`); len(rows) != 1 {
		t.Fatalf("replay inserted again: %v", rows)
	}
}

// 6: positional parameters continue across the statements of one Exec.
func TestPositionalParamsAcrossStatements(t *testing.T) {
	db := openTest(t)
	mustExec(t, db, `INSERT INTO Person { name: ?, email: ? }; INSERT INTO Person { name: ?, email: ? }`,
		"A", "a@x.com", "B", "b@x.com")
	rows, _ := db.Query(`SELECT name, email FROM Person ORDER BY name`)
	if len(rows) != 2 || rows[0]["email"] != "a@x.com" || rows[1]["name"] != "B" || rows[1]["email"] != "b@x.com" {
		t.Fatalf("later statement re-bound the first parameters: %v", rows)
	}
	mustExec(t, db, `UPDATE Person SET name = ? WHERE email = ?; UPDATE Person SET name = ? WHERE email = ?`,
		"A2", "a@x.com", "B2", "b@x.com")
	rows, _ = db.Query(`SELECT name FROM Person ORDER BY name`)
	if rows[0]["name"] != "A2" || rows[1]["name"] != "B2" {
		t.Fatalf("updates: %v", rows)
	}
	// EXPLAIN keeps its place too
	res := mustExec(t, db, `EXPLAIN UPDATE Person SET name = ? WHERE email = ?`, "Z", "a@x.com")
	if res.Affected != 1 {
		t.Fatalf("explain with params: %+v", res)
	}
}

// 7: LIMIT and OFFSET accept parameters and reject nonsense.
func TestLimitOffsetParametersAndValidation(t *testing.T) {
	db := openTest(t)
	for i := 0; i < 5; i++ {
		mustExec(t, db, `INSERT INTO Person { name: ?, email: ? }`, string(rune('A'+i)), string(rune('a'+i))+"@x.com")
	}
	rows, err := db.Query(`SELECT name FROM Person ORDER BY name LIMIT ? OFFSET ?`, 2, 1)
	if err != nil || len(rows) != 2 || rows[0]["name"] != "B" || rows[1]["name"] != "C" {
		t.Fatalf("LIMIT ? OFFSET ?: %v %v", rows, err)
	}
	rows, err = db.Query(`SELECT name FROM Person ORDER BY name LIMIT :n`, map[string]any{"n": 3})
	if err != nil || len(rows) != 3 {
		t.Fatalf("LIMIT :n: %v %v", rows, err)
	}
	for _, bad := range []string{`LIMIT -1`, `LIMIT 'x'`, `LIMIT 1.5`, `OFFSET -2`, `LIMIT`} {
		if _, err := db.Query(`SELECT name FROM Person ` + bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

// 8: a path insert links the child through the role the path names.
func TestPathInsertLinksTheNamedRole(t *testing.T) {
	db, _ := Open(":memory:", Options{})
	mustExec(t, db, `thing Cust { email: text NATURAL KEY }
thing Ord { customer: Cust, note: text }
thing Acct { num: int NATURAL KEY }
relation Transfer { from: Acct REFERENCED, to: Acct REFERENCED, amt: int }`)
	mustExec(t, db, `INSERT INTO Cust { email: :email }`, map[string]any{"email": "a@x"})
	mustExec(t, db, `INSERT INTO Acct { num: 1 }, { num: 2 }`)

	// non-relation child: used to be created with no link to the parent
	mustExec(t, db, `INSERT INTO Cust(email = :email).ords { note: :note }`, map[string]any{"email": "a@x", "note": "first"})
	rows, err := db.Query(`SELECT customer.email, note FROM Ord`)
	if err != nil || len(rows) != 1 || rows[0]["email"] != "a@x" {
		t.Fatalf("child not linked to its parent: %v %v", rows, err)
	}

	// relation child with two roles to the same kind: the path names the role
	mustExec(t, db, `INSERT INTO Acct(num = 1).transfers_as_to { from: Acct(num = 2), amt: 5 }`)
	rows, err = db.Query(`SELECT from.num, to.num, amt FROM Transfer`)
	if err != nil || len(rows) != 1 || rows[0]["to.num"] != int64(1) || rows[0]["from.num"] != int64(2) {
		t.Fatalf("transfer: %v %v", rows, err)
	}
	var to, from *Node
	for _, n := range db.st.Nodes {
		if n.Kind == "Transfer" {
			to, from = db.st.Nodes[n.Links["to"][0]], db.st.Nodes[n.Links["from"][0]]
		}
	}
	if to.Fields["num"] != int64(1) || from.Fields["num"] != int64(2) {
		t.Fatalf("wrong role filled: to=%v from=%v", to.Fields, from.Fields)
	}
	mustExec(t, db, `INSERT INTO Acct(num = 1).transfers_as_from { to: Acct(num = 2), amt: 7 }`)
	for _, n := range db.st.Nodes {
		if n.Kind == "Transfer" && n.Fields["amt"] == int64(7) {
			if db.st.Nodes[n.Links["from"][0]].Fields["num"] != int64(1) {
				t.Fatal("transfers_as_from did not fill `from`")
			}
		}
	}
}

// 9: the columnar GROUP BY groups by value and ignores nothing.
func TestGroupByColumnarMatchesValueSemantics(t *testing.T) {
	db, _ := Open(":memory:", Options{})
	mustExec(t, db, `thing Doc { name: text }
thing Rx { doctor: Doc, dose: decimal }`)
	mustExec(t, db, `INSERT INTO Doc { name: :name }, { name: :name }, { name: :name2 }`, map[string]any{"name": "Ann", "name2": "Bob"})
	var anns []int64
	var bob int64
	for id := int64(1); id < db.st.NextID; id++ {
		n := db.st.Nodes[id]
		if n == nil || n.Kind != "Doc" {
			continue
		}
		if n.Fields["name"] == "Ann" {
			anns = append(anns, id)
		} else {
			bob = id
		}
	}
	rx := func(doc int64, dose string) {
		n := &Node{ID: db.st.NextID, Kind: "Rx", Gen: 1, Fields: map[string]any{}, Links: map[string][]int64{"doctor": {doc}}}
		if dose != "" {
			n.Fields["dose"] = Decimal(dose)
		}
		db.st.NextID++
		db.st.Nodes[n.ID] = n
		db.markDirty(n.ID)
		db.idx = nil
	}
	rx(anns[0], "10")
	rx(anns[1], "20")
	rx(anns[0], "30")
	rx(bob, "5")
	rx(bob, "") // no dose recorded

	rows, err := db.Query(`SELECT doctor.name, SUM(dose), COUNT(*), COUNT(dose), AVG(dose), MIN(dose) FROM Rx GROUP BY doctor.name`)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("two doctors named Ann must be one group: %v", rows)
	}
	byName := map[any]map[string]any{}
	for _, r := range rows {
		byName[r["name"]] = r
	}
	ann, bobRow := byName["Ann"], byName["Bob"]
	if ann == nil || bobRow == nil {
		t.Fatalf("groups: %v", rows)
	}
	if toFloat(ann["sum(dose)"]) != 60 || ann["count"] != int64(3) {
		t.Fatalf("Ann: %v", ann)
	}
	if bobRow["count"] != int64(2) || bobRow["count(dose)"] != int64(1) ||
		toFloat(bobRow["avg(dose)"]) != 5 || toFloat(bobRow["min(dose)"]) != 5 {
		t.Fatalf("a row with no dose must not count as 0: %v", bobRow)
	}
}

// 10: SET x = <path> <op> <literal> is exact decimal arithmetic on the path named.
func TestSetArithmeticUsesNamedOperandAndExactDecimals(t *testing.T) {
	db, _ := Open(":memory:", Options{})
	mustExec(t, db, `thing Line { code: text NATURAL KEY, price: decimal, total: decimal, qty: int }`)
	mustExec(t, db, `INSERT INTO Line { code: :code, price: 10.50, total: 1, qty: 3 }`, map[string]any{"code": "A"})
	mustExec(t, db, `UPDATE Line SET total = price * 2 WHERE code = :code`, map[string]any{"code": "A"})
	rows, _ := db.Query(`SELECT total FROM Line`)
	if toFloat(rows[0]["total"]) != 21 {
		t.Fatalf("total = price * 2 must use price, got %v", rows[0]["total"])
	}
	mustExec(t, db, `UPDATE Line SET total = 0`)
	for i := 0; i < 10; i++ {
		mustExec(t, db, `UPDATE Line SET total = total + 0.1`)
	}
	rows, _ = db.Query(`SELECT total FROM Line`)
	if got := rows[0]["total"]; got != Decimal("1") && got != Decimal("1.0") {
		t.Fatalf("ten additions of 0.1 must be exactly 1, got %v", got)
	}
	mustExec(t, db, `UPDATE Line SET total = 0.0000001`)
	mustExec(t, db, `UPDATE Line SET total = total * 3`)
	rows, _ = db.Query(`SELECT total FROM Line`)
	if got := string(rows[0]["total"].(Decimal)); strings.ContainsAny(got, "eE") || got != "0.0000003" {
		t.Fatalf("small decimals must stay plain decimal text, got %q", got)
	}
	// int fields stay int
	mustExec(t, db, `UPDATE Line SET qty = qty * 2`)
	rows, _ = db.Query(`SELECT qty FROM Line`)
	if rows[0]["qty"] != int64(6) {
		t.Fatalf("int arithmetic: %#v", rows[0]["qty"])
	}
	if _, err := db.Exec(`UPDATE Line SET total = total / 0`); err == nil {
		t.Fatal("division by zero accepted")
	}
}

// A select-list alias on a grouped path column names the result key.
func TestGroupByKeyHonoursAlias(t *testing.T) {
	db, _ := Open(":memory:", Options{})
	mustExec(t, db, `thing Doc { name: text }
thing Rx { doctor: Doc, dose: decimal }`)
	mustExec(t, db, `INSERT INTO Doc { name: :name }`, map[string]any{"name": "Ann"})
	mustExec(t, db, `INSERT INTO Rx { doctor: Doc(name = :name), dose: :dose }`,
		map[string]any{"name": "Ann", "dose": Decimal("10.5")})
	for _, noColumnar := range []bool{false, true} { // both group paths
		db.noColumnar = noColumnar
		rows, err := db.Query(`SELECT doctor.name AS physician, SUM(dose) AS total FROM Rx GROUP BY doctor.name`)
		if err != nil || len(rows) != 1 {
			t.Fatalf("noColumnar=%v: %v %v", noColumnar, rows, err)
		}
		if rows[0]["physician"] != "Ann" {
			t.Fatalf("noColumnar=%v: alias ignored: %v", noColumnar, rows[0])
		}
		if _, leaked := rows[0]["name"]; leaked {
			t.Fatalf("noColumnar=%v: the path's own name leaked beside the alias: %v", noColumnar, rows[0])
		}
	}
}

// Results carry their column order, and the schema is introspectable.
func TestResultColumnsKeepSelectListOrder(t *testing.T) {
	db := openTest(t)
	mustExec(t, db, `INSERT INTO Person { name: :name, email: :email }`, map[string]any{"name": "Ada", "email": "ada@x.com"})
	res := mustExec(t, db, `SELECT name AS who, email, COUNT(*) AS n FROM Person GROUP BY name, email`)
	if got := fmt.Sprint(res.Columns); got != "[who email n]" {
		t.Fatalf("columns %v (rows %v)", res.Columns, res.Rows)
	}
	res = mustExec(t, db, `INSERT INTO Person { name: :name, email: :email } RETURNING email, name`,
		map[string]any{"name": "Bob", "email": "bob@x.com"})
	if got := fmt.Sprint(res.Columns); got != "[email name]" {
		t.Fatalf("RETURNING columns %v", res.Columns)
	}
	kinds := db.Kinds()
	var names []string
	for _, k := range kinds {
		names = append(names, k.Name)
	}
	if !strings.Contains(strings.Join(names, ","), "Prescription") {
		t.Fatalf("kinds: %v", names)
	}
	for _, k := range kinds {
		if k.Name == "Person" && (len(k.Fields) != 2 || !k.Fields[1].NaturalKey) {
			t.Fatalf("Person fields: %+v", k.Fields)
		}
	}
}
