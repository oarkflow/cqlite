package sambandha

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
)

// Regression tests for the ultrareview findings on this package.

func openFile(t *testing.T, path string, opts Options) *DB {
	t.Helper()
	db, err := Open(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func TestRecordHashMatchesLegacyConcatenation(t *testing.T) {
	prev := "0123456789abcdef"
	payload := []byte(`{"delta":{"next_id":3}}`)
	legacy := sha256.Sum256(append([]byte(prev), payload...))
	if got, want := recordHash(prev, payload), hex.EncodeToString(legacy[:]); got != want {
		t.Fatalf("record hash = %s, want %s", got, want)
	}
}

func mustExec(t *testing.T, db *DB, q string, args ...any) *Result {
	t.Helper()
	r, err := db.Exec(q, args...)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return r
}

// sameState reports the first difference between the live state of a and the
// replayed state of b: kinds, adoption, and every node including Go types.
func sameState(a, b *DB) error {
	if len(a.st.Kinds) != len(b.st.Kinds) {
		return fmt.Errorf("kinds: %d vs %d", len(a.st.Kinds), len(b.st.Kinds))
	}
	for name, ka := range a.st.Kinds {
		kb := b.st.Kinds[name]
		if kb == nil || mustJSON(ka) != mustJSON(kb) {
			return fmt.Errorf("kind %s differs: %s vs %s", name, mustJSON(ka), mustJSON(kb))
		}
	}
	if !reflect.DeepEqual(nonEmpty(a.st.Idem), nonEmpty(b.st.Idem)) {
		return fmt.Errorf("idempotency keys: %v vs %v", a.st.Idem, b.st.Idem)
	}
	if mustJSON(a.st.Invariants) != mustJSON(b.st.Invariants) && len(a.st.Invariants)+len(b.st.Invariants) > 0 {
		return fmt.Errorf("invariants: %v vs %v", a.st.Invariants, b.st.Invariants)
	}
	if !reflect.DeepEqual(nonEmpty(a.st.Adopted), nonEmpty(b.st.Adopted)) {
		return fmt.Errorf("adopted: %v vs %v", a.st.Adopted, b.st.Adopted)
	}
	if len(a.st.Nodes) != len(b.st.Nodes) {
		return fmt.Errorf("nodes: %d vs %d", len(a.st.Nodes), len(b.st.Nodes))
	}
	for id, na := range a.st.Nodes {
		nb := b.st.Nodes[id]
		if nb == nil {
			return fmt.Errorf("node #%d missing after reopen", id)
		}
		if na.Kind != nb.Kind || na.Gen != nb.Gen || na.Deleted != nb.Deleted {
			return fmt.Errorf("node #%d header: %+v vs %+v", id, na, nb)
		}
		if len(na.Fields) != len(nb.Fields) {
			return fmt.Errorf("node #%d fields: %#v vs %#v", id, na.Fields, nb.Fields)
		}
		for k, va := range na.Fields {
			if !reflect.DeepEqual(va, nb.Fields[k]) {
				return fmt.Errorf("node #%d field %s: %#v vs %#v", id, k, va, nb.Fields[k])
			}
		}
		if len(na.Links) != len(nb.Links) {
			return fmt.Errorf("node #%d links: %v vs %v", id, na.Links, nb.Links)
		}
		for k, va := range na.Links {
			if !reflect.DeepEqual(va, nb.Links[k]) {
				return fmt.Errorf("node #%d links %s: %v vs %v", id, k, va, nb.Links[k])
			}
		}
	}
	return nil
}

func nonEmpty(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	return m
}

func reopenSame(t *testing.T, db *DB, path string, opts Options) *DB {
	t.Helper()
	db2, err := Open(path, opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if err := sameState(db, db2); err != nil {
		t.Fatalf("state after reopen differs from live state: %v", err)
	}
	if err := db2.Verify(); err != nil {
		t.Fatalf("verify after reopen: %v", err)
	}
	return db2
}

// Finding 1: writes after the first commit must reach the log.
func TestEveryWriteSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "w.sambandha")
	db := openFile(t, path, Options{SyncOff: true})
	mustExec(t, db, schema)
	mustExec(t, db, `INSERT INTO Product { sku: :sku, title: :title, price: 499.00 }`, map[string]any{"sku": "SKU-9", "title": "Widget"})
	mustExec(t, db, `INSERT INTO Customer { email: :email, name: :name,
		addresses: [{ street: :street, zip: :zip, city: :city }] }`, map[string]any{"email": "ada@x.com", "name": "Ada", "street": "1 Main", "zip": "10001", "city": "NYC"})
	mustExec(t, db, `INSERT INTO Customer { email: :email, name: :name,
		addresses: [{ street: :street, zip: :zip, city: :city }] }`, map[string]any{"email": "bob@x.com", "name": "Bob", "street": "1 Main", "zip": "10001", "city": "NYC"})
	// nested path insert appends a link to the parent
	mustExec(t, db, `INSERT INTO Customer(email = 'ada@x.com').orders { placed_on: DATE '2026-12-21', status: 'placed' }`)
	// shared copy-on-edit creates a clone and relinks the parent
	mustExec(t, db, `UPDATE Customer SET addresses.city = :city WHERE email = :email`, map[string]any{"city": "Brooklyn", "email": "ada@x.com"})
	// plain field edit
	mustExec(t, db, `UPDATE Customer SET name = :name WHERE email = :email`, map[string]any{"name": "Ada L.", "email": "ada@x.com"})
	// owned/linked edit in place (wallet is OWNED)
	mustExec(t, db, `UPDATE Customer SET wallet.balance = 25 WHERE email = :email`, map[string]any{"email": "bob@x.com"})
	if err := db.Verify(); err != nil {
		t.Fatal(err)
	}
	reopenSame(t, db, path, Options{})
}

// Finding 2: an UPDATE inside BEGIN..COMMIT must be persisted, whatever else
// the transaction does.
func TestUpdateInsideTransactionSurvivesReopen(t *testing.T) {
	for _, order := range []string{"update-first", "insert-first"} {
		t.Run(order, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "tx.sambandha")
			db := openFile(t, path, Options{SyncOff: true})
			mustExec(t, db, schema)
			mustExec(t, db, `INSERT INTO Person { name: :name, email: :email }`, map[string]any{"name": "A", "email": "a@x.com"})
			mustExec(t, db, `BEGIN`)
			if order == "update-first" {
				mustExec(t, db, `UPDATE Person SET name = :name WHERE email = :email`, map[string]any{"name": "A2", "email": "a@x.com"})
				mustExec(t, db, `INSERT INTO Person { name: :name, email: :email }`, map[string]any{"name": "B", "email": "b@x.com"})
			} else {
				mustExec(t, db, `INSERT INTO Person { name: :name, email: :email }`, map[string]any{"name": "B", "email": "b@x.com"})
				mustExec(t, db, `UPDATE Person SET name = :name WHERE email = :email`, map[string]any{"name": "A2", "email": "a@x.com"})
			}
			mustExec(t, db, `COMMIT`)
			db2 := reopenSame(t, db, path, Options{})
			rows, err := db2.Query(`SELECT name FROM Person WHERE email = :email`, map[string]any{"email": "a@x.com"})
			if err != nil || len(rows) != 1 || rows[0]["name"] != "A2" {
				t.Fatalf("update lost: %v %v", rows, err)
			}
		})
	}
}

func TestRolledBackTransactionLeavesNoDirtyResidue(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rb.sambandha")
	db := openFile(t, path, Options{SyncOff: true})
	mustExec(t, db, schema)
	mustExec(t, db, `INSERT INTO Person { name: :name, email: :email }`, map[string]any{"name": "A", "email": "a@x.com"})
	mustExec(t, db, `BEGIN`)
	mustExec(t, db, `UPDATE Person SET name = :name WHERE email = :email`, map[string]any{"name": "ZZ", "email": "a@x.com"})
	mustExec(t, db, `ROLLBACK`)
	mustExec(t, db, `INSERT INTO Person { name: :name, email: :email }`, map[string]any{"name": "B", "email": "b@x.com"})
	db2 := reopenSame(t, db, path, Options{})
	rows, _ := db2.Query(`SELECT name FROM Person WHERE email = :email`, map[string]any{"email": "a@x.com"})
	if len(rows) != 1 || rows[0]["name"] != "A" {
		t.Fatalf("rolled-back update leaked: %v", rows)
	}
}

// Finding 3: history records are immutable snapshots.
func TestHistoryIsNotRewrittenByLaterUpdates(t *testing.T) {
	db, _ := Open(":memory:", Options{})
	mustExec(t, db, `thing Patient { email: text NATURAL KEY, dose: int }`)
	mustExec(t, db, `INSERT INTO Patient { email: :email, dose: 1 }`, map[string]any{"email": "p@x.com"})
	tx := db.Stats()["tx"].(int64)
	// a declaration marks no node dirty; the next in-place update used to
	// alias the live node inside the history record
	mustExec(t, db, `thing Other { name: text }`)
	mustExec(t, db, `UPDATE Patient SET dose = 5 WHERE email = :email`, map[string]any{"email": "p@x.com"})
	old := db.stateAsOfTx(tx)
	for _, n := range old.Nodes {
		if n.Kind == "Patient" && n.Fields["dose"] != int64(1) {
			t.Fatalf("history rewritten by later update: dose=%v at tx %d", n.Fields["dose"], tx)
		}
	}
	if err := db.Verify(); err != nil {
		t.Fatalf("verify after update: %v", err)
	}
}

func TestReplayedHistoryIsNotAliasedEither(t *testing.T) {
	path := filepath.Join(t.TempDir(), "alias.sambandha")
	db := openFile(t, path, Options{SyncOff: true})
	mustExec(t, db, `thing Patient { email: text NATURAL KEY, dose: int }`)
	mustExec(t, db, `INSERT INTO Patient { email: :email, dose: 1 }`, map[string]any{"email": "p@x.com"})
	tx := db.Stats()["tx"].(int64)
	db.Close()
	db2 := openFile(t, path, Options{})
	mustExec(t, db2, `UPDATE Patient SET dose = 5 WHERE email = :email`, map[string]any{"email": "p@x.com"})
	for _, n := range db2.stateAsOfTx(tx).Nodes {
		if n.Kind == "Patient" && n.Fields["dose"] != int64(1) {
			t.Fatalf("replayed history aliased live node: %v", n.Fields["dose"])
		}
	}
}

// Finding 4: PURGE must not erase history unless its write commits.
func TestPurgeIsDeferredUntilCommit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "purge.sambandha")
	db := openFile(t, path, Options{SyncOff: true})
	mustExec(t, db, `thing Patient { email: text NATURAL KEY, name: text }`)
	mustExec(t, db, `INSERT INTO Patient { email: :email, name: :name }`, map[string]any{"email": "p@x.com", "name": "Pat"})
	mustExec(t, db, `UPDATE Patient SET name = :name WHERE email = :email`, map[string]any{"name": "Pat2", "email": "p@x.com"})
	before, _ := os.ReadFile(path)

	mustExec(t, db, `EXPLAIN PURGE FROM Patient WHERE email = :email`, map[string]any{"email": "p@x.com"})
	mustExec(t, db, `BEGIN`)
	mustExec(t, db, `PURGE FROM Patient WHERE email = :email`, map[string]any{"email": "p@x.com"})
	mustExec(t, db, `ROLLBACK`)
	if _, err := db.Exec(`PURGE FROM Patient WHERE email = :email RETURNING nope.nope.`, map[string]any{"email": "p@x.com"}); err == nil {
		t.Fatal("expected failing RETURNING")
	}
	after, _ := os.ReadFile(path)
	if string(before) != string(after) {
		t.Fatal("log was rewritten by a dry run / rolled back / failed PURGE")
	}
	if rows, _ := db.Query(`SELECT name FROM Patient`); len(rows) != 1 {
		t.Fatalf("live state damaged by rolled-back PURGE: %v", rows)
	}
	if !strings.Contains(string(after), "Pat") {
		t.Fatal("history already lost")
	}

	// a committed PURGE does erase history, and the log stays verifiable
	mustExec(t, db, `PURGE FROM Patient WHERE email = :email`, map[string]any{"email": "p@x.com"})
	raw, _ := os.ReadFile(path)
	// neither node data nor statement text keeps the purged value
	if strings.Contains(string(raw), "p@x.com") || strings.Contains(string(raw), "Pat2") {
		t.Fatalf("PURGE left the purged value in the log:\n%s", raw)
	}
	if !strings.Contains(string(raw), purgedStatement) {
		t.Fatalf("statements were not redacted:\n%s", raw)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		var rec txRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatal(err)
		}
		if rec.Delta != nil && rec.Delta.Nodes[1] != nil {
			t.Fatalf("PURGE left node #1 in record %d: %s", rec.Tx, line)
		}
	}
	if err := db.Verify(); err != nil {
		t.Fatalf("verify after purge: %v", err)
	}
	db2 := reopenSame(t, db, path, Options{})
	if rows, _ := db2.Query(`SELECT name FROM Patient`); len(rows) != 0 {
		t.Fatalf("purged row came back: %v", rows)
	}
}

// Finding 5: RELEASE must persist.
func TestReleasePersists(t *testing.T) {
	src, err := cqlite.Open(filepath.Join(t.TempDir(), "src.db"), cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, q := range []string{
		`CREATE TABLE accounts (id INTEGER PRIMARY KEY, number INTEGER, balance DECIMAL)`,
		`INSERT INTO accounts VALUES (1, 1234567, 10.5)`,
	} {
		if _, err := src.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "rel.sambandha")
	db := openFile(t, path, Options{SyncOff: true})
	db.AttachSource(src)
	mustExec(t, db, `ADOPT TABLE accounts AS thing Account { number: NATURAL KEY }`)
	mustExec(t, db, `RELEASE Account`)
	if len(db.st.Kinds) != 0 || len(db.st.Adopted) != 0 {
		t.Fatalf("release did not clear live state: %v %v", db.st.Kinds, db.st.Adopted)
	}
	db2 := reopenSame(t, db, path, Options{})
	if len(db2.st.Kinds) != 0 || len(db2.st.Adopted) != 0 || len(db2.st.AdoptMaps) != 0 {
		t.Fatalf("released kind/adoption came back: kinds=%v adopted=%v maps=%v",
			db2.st.Kinds, db2.st.Adopted, db2.st.AdoptMaps)
	}
	// and the released table is writable directly again
	db2.AttachSource(src)
	if _, err := src.Exec(ctx, `INSERT INTO accounts VALUES (2, 7, 1)`); err != nil {
		t.Fatalf("released table still guarded: %v", err)
	}
}

// Finding 6: values keep their Go types across reopen and rollback.
func TestTypesSurviveReopenAndRollback(t *testing.T) {
	path := filepath.Join(t.TempDir(), "types.sambandha")
	db := openFile(t, path, Options{SyncOff: true})
	mustExec(t, db, `thing Account { number: int NATURAL KEY, balance: decimal, big: int, ok: bool, note: text }`)
	mustExec(t, db, `INSERT INTO Account { number: 1234567, balance: 99.5, big: 9007199254740993, ok: true, note: :note }`, map[string]any{"note": "1e+06"})
	db2 := reopenSame(t, db, path, Options{})

	rows, err := db2.Query(`SELECT number, balance, big, ok, note FROM Account WHERE number = 1234567`)
	if err != nil || len(rows) != 1 {
		t.Fatalf("lookup by large int after reopen: %v %v", rows, err)
	}
	r := rows[0]
	if _, ok := r["number"].(int64); !ok {
		t.Fatalf("number is %T, want int64", r["number"])
	}
	if _, ok := r["balance"].(Decimal); !ok {
		t.Fatalf("balance is %T, want Decimal", r["balance"])
	}
	if r["big"] != int64(9007199254740993) {
		t.Fatalf("int above 2^53 lost precision: %v", r["big"])
	}
	if r["ok"] != true || r["note"] != "1e+06" {
		t.Fatalf("bool/text changed: %v", r)
	}
	// numeric comparison on a decimal must stay numeric
	mustExec(t, db2, `INSERT INTO Account { number: 2, balance: 99.5, big: 1, ok: false, note: :note }`, map[string]any{"note": "x"})
	rows, _ = db2.Query(`SELECT number FROM Account WHERE balance < 100`)
	if len(rows) != 2 {
		t.Fatalf("decimal compared as text after reopen: %v", rows)
	}
	// natural-key uniqueness still holds for large ints after reopen
	if _, err := db2.Exec(`INSERT INTO Account { number: 1234567, balance: 1, big: 1, ok: true, note: :note }`, map[string]any{"note": "dup"}); err == nil {
		t.Fatal("duplicate natural key accepted after reopen")
	}
	// a failed statement restores nodes from the undo journal with types intact
	if _, err := db2.Exec(`UPDATE Account SET balance = 5, number = :number WHERE number = 2`, map[string]any{"number": "oops"}); err == nil {
		t.Fatal("expected type error")
	}
	for _, n := range db2.st.Nodes {
		if n.Kind == "Account" {
			if _, ok := n.Fields["number"].(int64); !ok {
				t.Fatalf("undo copy lost int64: %#v", n.Fields)
			}
			if _, ok := n.Fields["balance"].(Decimal); !ok {
				t.Fatalf("undo copy lost Decimal: %#v", n.Fields)
			}
		}
	}
}

// helper: a file source with an adopted table `orders` and a plain table `other`.
func adoptedFixture(t *testing.T, adoptAs string) (*DB, *cqlite.DB) {
	t.Helper()
	src, err := cqlite.Open(filepath.Join(t.TempDir(), "src.db"), cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, q := range []string{
		`CREATE TABLE orders (id INTEGER PRIMARY KEY, ref TEXT, qty INTEGER)`,
		`CREATE TABLE other (id INTEGER PRIMARY KEY, y TEXT)`,
		`INSERT INTO orders VALUES (1,'a',1),(2,'b',2),(3,'c',3)`,
		`INSERT INTO other VALUES (1,'z')`,
	} {
		if _, err := src.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	db, _ := Open(":memory:", Options{})
	db.AttachSource(src)
	mustExec(t, db, fmt.Sprintf(`ADOPT TABLE %s AS thing Order_ { ref: NATURAL KEY }`, adoptAs))
	return db, src
}

func countRows(t *testing.T, src *cqlite.DB, table string) int {
	t.Helper()
	rows, err := src.Query(context.Background(), "SELECT * FROM "+table)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for {
		if _, ok := rows.Next(); !ok {
			return n
		}
		n++
	}
}

// Finding 7: the adopted-table guard cannot be bypassed.
func TestAdoptedGuardCannotBeBypassed(t *testing.T) {
	_, src := adoptedFixture(t, "orders")
	ctx := context.Background()
	for _, q := range []string{
		`DROP TABLE orders`,
		`ALTER TABLE orders ADD COLUMN x TEXT`,
		`INSERT INTO ORDERS VALUES (9,'q',9)`,
		`INSERT INTO "orders" VALUES (9,'q',9)`,
		`INSERT INTO main.orders VALUES (9,'q',9)`,
		`INSERT INTO orders SELECT id+10, y, 1 FROM other`,
		`UPDATE orders SET ref = (SELECT y FROM other LIMIT 1)`,
		`UPDATE OR REPLACE orders SET qty = 0`,
		`DELETE FROM [orders]`,
		"WITH c AS (SELECT 1)\nDELETE FROM orders",
		`SELECT 1; DELETE FROM orders`,
		`REPLACE INTO orders VALUES (1,'zz',1)`,
		`CREATE TRIGGER t AFTER INSERT ON other BEGIN DELETE FROM orders; END`,
	} {
		if _, err := src.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "adopted") {
			t.Errorf("%q was not refused: %v", q, err)
		}
	}
	if n := countRows(t, src, "orders"); n != 3 {
		t.Fatalf("orders changed through a bypass: %d rows", n)
	}
	// reads of an adopted table, and writes to other tables, stay allowed
	for _, q := range []string{
		`SELECT * FROM orders`,
		`INSERT INTO other SELECT id+100, ref FROM orders`,
		`UPDATE other SET y = (SELECT ref FROM orders LIMIT 1)`,
		`DELETE FROM other WHERE id > 100`,
	} {
		if _, err := src.Exec(ctx, q); err != nil {
			t.Errorf("%q wrongly refused: %v", q, err)
		}
	}
}

// A table adopted under a mixed-case name used to be unguarded: the guard
// looked up a lower-cased name in a map keyed by the original case.
func TestGuardMixedCaseAdoptedTable(t *testing.T) {
	src, err := cqlite.Open(filepath.Join(t.TempDir(), "src.db"), cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, q := range []string{
		`CREATE TABLE Orders (id INTEGER PRIMARY KEY, ref TEXT)`,
		`INSERT INTO Orders VALUES (1,'a')`,
	} {
		if _, err := src.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	db, _ := Open(":memory:", Options{})
	db.AttachSource(src)
	mustExec(t, db, `ADOPT TABLE Orders AS thing Order_ { ref: NATURAL KEY }`)
	for _, q := range []string{`DELETE FROM Orders`, `DELETE FROM orders`, `DELETE FROM ORDERS`} {
		if _, err := src.Exec(ctx, q); err == nil {
			t.Errorf("%q bypassed the guard", q)
		}
	}
	if _, err := db.ExecSQL(`UPDATE orders SET ref = :ref WHERE id = :id`, cqlite.Named("ref", "b"), cqlite.Named("id", 1)); err != nil {
		t.Fatalf("ExecSQL with different case: %v", err)
	}
}

func TestGuardFollowsAdoptedNameCase(t *testing.T) {
	_, src := adoptedFixture(t, "orders")
	// adopted under the lower-case name; mixed-case direct write is refused too
	if _, err := src.Exec(context.Background(), `DELETE FROM Orders`); err == nil {
		t.Fatal("case-folded table name bypassed the guard")
	}
}

// the mirror bypass must be per call, not a flag any goroutine can ride on
func TestMirrorBypassDoesNotLeakToOtherWriters(t *testing.T) {
	db, src := adoptedFixture(t, "orders")
	ctx := context.Background()
	var wg sync.WaitGroup
	stop := make(chan struct{})
	var bypassed int32
	var mu sync.Mutex
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := src.Exec(ctx, `DELETE FROM orders WHERE id = 3`); err == nil {
					mu.Lock()
					bypassed++
					mu.Unlock()
				}
			}
		}()
	}
	for i := 0; i < 40; i++ {
		if _, err := db.ExecSQL(fmt.Sprintf(`UPDATE orders SET qty = %d WHERE id = 1`, i)); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
	if bypassed != 0 {
		t.Fatalf("%d direct writes slipped through during mirror windows", bypassed)
	}
	if n := countRows(t, src, "orders"); n != 3 {
		t.Fatalf("rows lost: %d", n)
	}
}

// Finding 8: ExecSQL must not mirror what it did not check.
func TestExecSQLRejectsUnparsedRemainder(t *testing.T) {
	db, src := adoptedFixture(t, "orders")
	for _, q := range []string{
		`DELETE FROM orders WHERE id = 1 OR 1 = 1`,
		`DELETE FROM orders WHERE id = 1; DROP TABLE other`,
		`UPDATE orders SET qty = 0 WHERE id = 1 OR id = 2`,
		`UPDATE orders SET qty = 0 WHERE id = 1 RETURNING id`,
		`DELETE FROM orders WHERE nosuchcol = 1`,
		`UPDATE orders SET qty = 0 WHERE nosuchcol = 1`,
	} {
		if _, err := db.ExecSQL(q); err == nil {
			t.Errorf("%q accepted", q)
		}
	}
	if n := countRows(t, src, "orders"); n != 3 {
		t.Fatalf("source changed by a refused statement: %d rows", n)
	}
	if rows, _ := db.Query(`SELECT ref FROM Order_`); len(rows) != 3 {
		t.Fatalf("contract state changed by a refused statement: %v", rows)
	}
	// a normal statement, with a trailing semicolon, still works
	if _, err := db.ExecSQL(`DELETE FROM orders WHERE id = 1;`); err != nil {
		t.Fatal(err)
	}
	if n := countRows(t, src, "orders"); n != 2 {
		t.Fatalf("rows %d", n)
	}
}

func TestExecSQLUpdateIsPersistedAndIndexed(t *testing.T) {
	src, err := cqlite.Open(filepath.Join(t.TempDir(), "src.db"), cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, q := range []string{
		`CREATE TABLE orders (id INTEGER PRIMARY KEY, ref TEXT, qty INTEGER)`,
		`INSERT INTO orders VALUES (1,'a',1),(2,'b',2)`,
	} {
		if _, err := src.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "sql.sambandha")
	db := openFile(t, path, Options{SyncOff: true})
	db.AttachSource(src)
	mustExec(t, db, `ADOPT TABLE orders AS thing Order_ { ref: NATURAL KEY }`)
	if _, err := db.ExecSQL(`UPDATE orders SET qty = 77 WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecSQL(`UPDATE orders SET ref = :ref WHERE id = :id`, cqlite.Named("ref", "zz"), cqlite.Named("id", 2)); err != nil {
		t.Fatal(err)
	}
	if rows, _ := db.Query(`SELECT qty FROM Order_ WHERE ref = :ref`, map[string]any{"ref": "a"}); len(rows) != 1 || rows[0]["qty"] != int64(77) {
		t.Fatalf("stale: %v", rows)
	}
	// the field index must see the rename immediately
	if rows, _ := db.Query(`SELECT ref FROM Order_ WHERE ref = :ref`, map[string]any{"ref": "b"}); len(rows) != 0 {
		t.Fatalf("stale index returned the old key: %v", rows)
	}
	if rows, _ := db.Query(`SELECT ref FROM Order_ WHERE ref = :ref`, map[string]any{"ref": "zz"}); len(rows) != 1 {
		t.Fatalf("index missed the new key: %v", rows)
	}
	db2 := reopenSame(t, db, path, Options{})
	if rows, _ := db2.Query(`SELECT qty FROM Order_ WHERE ref = :ref`, map[string]any{"ref": "a"}); len(rows) != 1 || rows[0]["qty"] != int64(77) {
		t.Fatalf("ExecSQL update lost on reopen: %v", rows)
	}
}

// Finding 9: AttachSource keeps the authorizer the source already had.
func TestAttachSourceChainsExistingAuthorizer(t *testing.T) {
	var seen []string
	src, err := cqlite.Open(filepath.Join(t.TempDir(), "src.db"), cqlite.Options{
		Authorizer: func(action, table, sql string) error {
			seen = append(seen, action)
			if table == "secret" && action == "write" {
				return fmt.Errorf("role may not modify secret")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, q := range []string{
		`CREATE TABLE secret (id INTEGER PRIMARY KEY, v TEXT)`,
		`CREATE TABLE orders (id INTEGER PRIMARY KEY, ref TEXT)`,
	} {
		if _, err := src.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	db, _ := Open(":memory:", Options{})
	db.AttachSource(src)
	if _, err := src.Exec(ctx, `INSERT INTO secret VALUES (:id, :v)`, cqlite.Named("id", 1), cqlite.Named("v", "x")); err == nil {
		t.Fatal("existing authorizer stopped running after AttachSource")
	}
	if _, err := src.Exec(ctx, `INSERT INTO orders VALUES (:id, :ref)`, cqlite.Named("id", 1), cqlite.Named("ref", "a")); err != nil {
		t.Fatalf("unrelated write refused: %v", err)
	}
	mustExec(t, db, `ADOPT TABLE orders AS thing Order_ { ref: NATURAL KEY }`)
	// both layers apply: the old authorizer still refuses, the guard refuses
	if _, err := src.Exec(ctx, `INSERT INTO secret VALUES (:id, :v)`, cqlite.Named("id", 2), cqlite.Named("v", "y")); err == nil {
		t.Fatal("secret writable")
	}
	if _, err := src.Exec(ctx, `INSERT INTO orders VALUES (:id, :ref)`, cqlite.Named("id", 2), cqlite.Named("ref", "b")); err == nil {
		t.Fatal("adopted table writable")
	}
	// ExecSQL's own mirror passes through the previous authorizer as well
	if _, err := db.ExecSQL(`INSERT INTO orders (id, ref) VALUES (:id, :ref)`, cqlite.Named("id", 5), cqlite.Named("ref", "e")); err != nil {
		t.Fatalf("mirror write refused: %v", err)
	}
	if len(seen) == 0 {
		t.Fatal("previous authorizer never consulted")
	}
}

// Finding 10: the log is tamper-evident.
func TestFactLogDetectsEditedContent(t *testing.T) {
	for _, pass := range []string{"", "secret"} {
		t.Run("passphrase="+pass, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "tamper.sambandha")
			opts := Options{Passphrase: pass, SyncOff: true}
			db := openFile(t, path, opts)
			mustExec(t, db, `thing Account { number: int NATURAL KEY, balance: decimal }`)
			mustExec(t, db, `INSERT INTO Account { number: 1, balance: 100 }`)
			mustExec(t, db, `INSERT INTO Account { number: 2, balance: 200 }`)
			if err := db.Verify(); err != nil {
				t.Fatal(err)
			}
			// a clean reopen works
			if _, err := Open(path, opts); err != nil {
				t.Fatal(err)
			}
			raw, _ := os.ReadFile(path)
			if pass != "" {
				// sealed records are authenticated encryption: flip a byte
				i := strings.Index(string(raw), `"sealed":"`) + len(`"sealed":"`) + 40
				b := []byte(raw)
				if b[i] == 'a' {
					b[i] = 'b'
				} else {
					b[i] = 'a'
				}
				raw = b
			} else {
				if !strings.Contains(string(raw), `"balance":"100"`) {
					t.Fatalf("fixture changed, log: %s", raw)
				}
				// edit the value, leave prev/hash/crc untouched
				raw = []byte(strings.Replace(string(raw), `"balance":"100"`, `"balance":"999"`, 1))
			}
			if err := os.WriteFile(path, raw, 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := Open(path, opts); err == nil {
				t.Fatal("edited log opened without complaint")
			}
		})
	}
}

func TestVerifyDetectsInMemoryTamper(t *testing.T) {
	db, _ := Open(":memory:", Options{})
	mustExec(t, db, `thing Account { number: int NATURAL KEY, balance: decimal }`)
	mustExec(t, db, `INSERT INTO Account { number: 1, balance: 100 }`)
	if err := db.Verify(); err != nil {
		t.Fatal(err)
	}
	for _, n := range db.history[len(db.history)-1].Delta.Nodes {
		n.Fields["balance"] = Decimal("999")
	}
	if err := db.Verify(); err == nil {
		t.Fatal("Verify missed an edited record")
	}
}

// The strongest check: after a mixed workload the replayed state equals the
// live state, so no write path can be missing from the log.
func TestReplayEqualsLiveAfterMixedWorkload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mixed.sambandha")
	db := openFile(t, path, Options{SyncOff: true})
	mustExec(t, db, schema)
	mustExec(t, db, `INSERT INTO Product { sku: :sku, title: :title, price: 499.00 }, { sku: :sku2, title: :title2, price: 12.50 }`, map[string]any{"sku": "SKU-9", "title": "Widget", "sku2": "SKU-3", "title2": "Gadget"})
	for i := 0; i < 5; i++ {
		mustExec(t, db, fmt.Sprintf(`INSERT INTO Customer { email: 'c%d@x.com', name: 'C%d',
			addresses: [{ street: '%d Main', zip: '1000%d', city: 'NYC' }] }`, i, i, i%2, i%2))
	}
	mustExec(t, db, `INSERT INTO Customer(email = 'c1@x.com').orders { placed_on: DATE '2026-12-21', status: 'placed' }`)
	mustExec(t, db, `UPDATE Customer SET addresses.city = :city WHERE email = :email`, map[string]any{"city": "LA", "email": "c0@x.com"})
	mustExec(t, db, `UPDATE Customer SET wallet.balance = 40 WHERE email = :email`, map[string]any{"email": "c2@x.com"})
	mustExec(t, db, `BEGIN`)
	mustExec(t, db, `UPDATE Customer SET name = :name WHERE email = :email`, map[string]any{"name": "renamed", "email": "c3@x.com"})
	mustExec(t, db, `DELETE FROM Customer WHERE email = :email`, map[string]any{"email": "c4@x.com"})
	mustExec(t, db, `COMMIT`)
	mustExec(t, db, `BEGIN`)
	mustExec(t, db, `UPDATE Customer SET name = :name WHERE email = :email`, map[string]any{"name": "nope", "email": "c0@x.com"})
	mustExec(t, db, `ROLLBACK`)
	if _, err := db.Exec(`INSERT INTO Customer { email: :email, name: :name }`, map[string]any{"email": "c0@x.com", "name": "dup"}); err == nil {
		t.Fatal("expected duplicate natural key")
	}
	mustExec(t, db, `UPDATE Product SET price = 13 WHERE sku = :sku`, map[string]any{"sku": "SKU-3"})
	mustExec(t, db, `INSERT INTO Person { name: :name, email: :email } KEY :key`, map[string]any{"key": "k1", "name": "A", "email": "a@x.com"})
	reopenSame(t, db, path, Options{})
	// and it keeps being equal across a second generation
	db2, _ := Open(path, Options{SyncOff: true})
	mustExec(t, db2, `UPDATE Product SET price = 14 WHERE sku = :sku`, map[string]any{"sku": "SKU-3"})
	reopenSame(t, db2, path, Options{})
}

// ExecBatch shares the commit path: its inserts, updates and rolled-back
// failures must replay to exactly the live state.
func TestBatchWritesSurviveReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "batch.sambandha")
	db := openFile(t, path, Options{SyncOff: true})
	mustExec(t, db, `thing Lot {code:text NATURAL KEY, status:text, units:int > 0}`)
	ins := `INSERT INTO Lot {code::code,status::status,units::units}`
	if _, err := db.ExecBatch(ins, []map[string]any{
		{"code": "A", "status": "new", "units": 1},
		{"code": "B", "status": "new", "units": 2},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecBatch(`UPDATE Lot SET status=:status WHERE code=:code`,
		[]map[string]any{{"code": "A", "status": "held"}}); err != nil {
		t.Fatal(err)
	}
	// second record violates units > 0: whole batch rolls back, nothing leaks
	if _, err := db.ExecBatch(ins, []map[string]any{
		{"code": "C", "status": "new", "units": 3},
		{"code": "D", "status": "new", "units": -1},
	}); err == nil {
		t.Fatal("expected batch failure")
	}
	mustExec(t, db, `UPDATE Lot SET status = :status WHERE code = :code`, map[string]any{"status": "shipped", "code": "B"})
	db2 := reopenSame(t, db, path, Options{})
	rows, _ := db2.Query(`SELECT code, status FROM Lot`)
	got := map[any]any{}
	for _, r := range rows {
		got[r["code"]] = r["status"]
	}
	if len(got) != 2 || got["A"] != "held" || got["B"] != "shipped" {
		t.Fatalf("after reopen: %v", got)
	}
}

// ExecSQL's SELECT passthrough must not carry a write to an adopted table.
func TestExecSQLSelectPassthroughCannotSmuggleWrites(t *testing.T) {
	db, src := adoptedFixture(t, "orders")
	for _, q := range []string{
		`SELECT 1; DELETE FROM orders`,
		"SELECT 1;\nDROP TABLE orders",
		`SELECT * FROM orders; UPDATE orders SET qty = 0`,
	} {
		_, _ = db.ExecSQL(q) // may error or run only the read; it must never write
	}
	if n := countRows(t, src, "orders"); n != 3 {
		t.Fatalf("a write got through the SELECT passthrough: %d rows", n)
	}
	if rows, err := db.ExecSQL(`SELECT ref FROM orders WHERE id = 2`); err != nil || len(rows.Rows) != 1 {
		t.Fatalf("plain SELECT passthrough broken: %v %v", rows, err)
	}
}

// PURGE redaction also applies to an encrypted log.
func TestPurgeRedactsEncryptedLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "enc.sambandha")
	opts := Options{Passphrase: "secret", SyncOff: true}
	db := openFile(t, path, opts)
	mustExec(t, db, `thing Patient { email: text NATURAL KEY, name: text }`)
	mustExec(t, db, `INSERT INTO Patient { email: :email, name: :name }, { email: :email2, name: :name2 }`, map[string]any{"email": "p@x.com", "name": "Pat", "email2": "q@x.com", "name2": "Quinn"})
	mustExec(t, db, `PURGE FROM Patient WHERE email = :email`, map[string]any{"email": "p@x.com"})
	db2 := reopenSame(t, db, path, opts)
	for _, rec := range db2.history {
		if strings.Contains(rec.Stmt, "p@x.com") {
			t.Fatalf("statement text survived PURGE: %q", rec.Stmt)
		}
		if rec.Delta != nil {
			for _, n := range rec.Delta.Nodes {
				if fmt.Sprint(n.Fields["email"]) == "p@x.com" {
					t.Fatalf("node data survived PURGE in tx %d", rec.Tx)
				}
			}
		}
	}
	if rows, _ := db2.Query(`SELECT email FROM Patient`); len(rows) != 1 || rows[0]["email"] != "q@x.com" {
		t.Fatalf("wrong survivors: %v", rows)
	}
}

// ExecSQL commits the log before it writes the source; a source failure the
// planner could not foresee is compensated, ids are not reused, and replay
// still equals the live state.
func TestExecSQLSourceFailureIsCompensatedInLog(t *testing.T) {
	src, err := cqlite.Open(filepath.Join(t.TempDir(), "src.db"), cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, q := range []string{
		`CREATE TABLE orders (id INTEGER PRIMARY KEY, ref TEXT, qty INTEGER CHECK (qty < 100))`,
		`INSERT INTO orders VALUES (1,'a',1)`,
	} {
		if _, err := src.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "mirror.sambandha")
	db := openFile(t, path, Options{SyncOff: true})
	db.AttachSource(src)
	mustExec(t, db, `ADOPT TABLE orders AS thing Order_ { ref: NATURAL KEY }`)
	txBefore := db.Stats()["tx"].(int64)

	// the contract planner has no CHECK; only the source refuses these
	if _, err := db.ExecSQL(`INSERT INTO orders (id, ref, qty) VALUES (:id, :ref, :qty)`, cqlite.Named("id", 2), cqlite.Named("ref", "b"), cqlite.Named("qty", 500)); err == nil ||
		!strings.Contains(err.Error(), "rolled back") {
		t.Fatalf("expected mirror failure, got %v", err)
	}
	if _, err := db.ExecSQL(`UPDATE orders SET qty = 500 WHERE id = 1`); err == nil {
		t.Fatal("expected mirror failure")
	}
	if rows, _ := db.Query(`SELECT ref, qty FROM Order_`); len(rows) != 1 || rows[0]["qty"] != int64(1) {
		t.Fatalf("contract state not rolled back: %v", rows)
	}
	if got := db.Stats()["tx"].(int64); got != txBefore+4 {
		t.Fatalf("log should hold each attempt and its compensation: tx %d -> %d", txBefore, got)
	}
	if n := countRows(t, src, "orders"); n != 1 {
		t.Fatalf("source changed: %d rows", n)
	}
	// ids handed out by the rolled-back attempt are never reused
	if _, err := db.ExecSQL(`INSERT INTO orders (id, ref, qty) VALUES (:id, :ref, :qty)`, cqlite.Named("id", 3), cqlite.Named("ref", "c"), cqlite.Named("qty", 3)); err != nil {
		t.Fatal(err)
	}
	seen := map[int64]bool{}
	for _, rec := range db.history {
		if rec.Delta == nil {
			continue
		}
		for id, n := range rec.Delta.Nodes {
			if n.Fields["ref"] == "c" && seen[id] {
				t.Fatalf("node id %d reused", id)
			}
		}
	}
	if err := db.Verify(); err != nil {
		t.Fatal(err)
	}
	reopenSame(t, db, path, Options{})
}

func TestHistoryNodeMapsDetachBeforeLaterMutation(t *testing.T) {
	db, err := Open(":memory:", Options{SyncOff: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec(t, db, schema)
	mustExec(t, db, `INSERT INTO Person { name: 'A', email: 'a@x.com' }`)
	var id int64
	for nodeID, node := range db.st.Nodes {
		if node.Kind == "Person" && node.Fields["email"] == "a@x.com" {
			id = nodeID
			break
		}
	}
	if id == 0 {
		t.Fatal("inserted Person node not found")
	}
	var snapshot *Node
	for i := len(db.history) - 1; i >= 0; i-- {
		if n := db.history[i].Delta.Nodes[id]; n != nil {
			snapshot = n
			break
		}
	}
	if snapshot == nil || snapshot.Fields["name"] != "A" {
		t.Fatalf("initial history snapshot = %#v", snapshot)
	}
	if _, err := db.Exec(`UPDATE Person SET name = 'B' WHERE email = 'a@x.com'`); err != nil {
		t.Fatal(err)
	}
	if snapshot.Fields["name"] != "A" {
		t.Fatalf("later update changed prior history snapshot: %#v", snapshot.Fields)
	}
	if db.st.Nodes[id].Fields["name"] != "B" {
		t.Fatalf("live node name = %#v, want B", db.st.Nodes[id].Fields["name"])
	}
}
