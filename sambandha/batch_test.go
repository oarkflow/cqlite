package sambandha

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

func TestNamedCRUDObjectsAndBatches(t *testing.T) {
	path := filepath.Join(t.TempDir(), "batch.sambandha")
	db, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`thing Lot {code:text NATURAL KEY, status:text, units:int > 0, on:date}`); err != nil {
		t.Fatal(err)
	}
	insert := `INSERT INTO Lot {code::code,status::status,units::units,on:DATE :on} KEY :key`
	one := map[string]any{"code": "A", "status": "released", "units": 1, "on": "2026-12-20", "key": "one"}
	if _, err := db.Exec(insert, one); err != nil {
		t.Fatal(err)
	}
	records := []map[string]any{
		{"code": "B", "status": "released", "units": 2, "on": "2026-12-20", "key": "two"},
		{"code": "C", "status": "released", "units": 3, "on": "2026-12-20", "key": "three"},
	}
	before := db.Stats()["tx"].(int64)
	results, err := db.ExecBatch(insert, records)
	if err != nil || len(results) != 2 || results[0].Affected != 1 || results[1].Affected != 1 {
		t.Fatalf("insert: %v %v", results, err)
	}
	if db.Stats()["tx"].(int64) != before+1 {
		t.Fatal("batch should commit once")
	}
	results, err = db.ExecBatch(insert, records)
	if err != nil || len(results) != 2 || results[0].Affected != 0 || results[1].Affected != 0 {
		t.Fatalf("retry: %v %v", results, err)
	}
	filters := [2]struct{ Code string }{{"B"}, {"C"}}
	historical := db.Stats()["tx"]
	updates := []struct{ Code, Status string }{{"B", "recalled"}, {"C", "held"}}
	results, err = db.ExecBatch(`UPDATE Lot SET status=:status WHERE code=:code`, updates)
	if err != nil || len(results) != 2 || results[0].Affected != 1 || results[1].Affected != 1 {
		t.Fatalf("update: %v %v", results, err)
	}
	rows, err := db.QueryBatch(`SELECT code,status FROM Lot WHERE code=:code`, filters)
	if err != nil || len(rows) != 2 || len(rows[0]) != 1 || len(rows[1]) != 1 || rows[0][0]["status"] != "recalled" || rows[1][0]["status"] != "held" {
		t.Fatalf("query: %v %v", rows, err)
	}
	old, err := db.Query(`SELECT status FROM Lot AS OF :tx WHERE code=:code`, map[string]any{"tx": historical, "code": "B"})
	if err != nil || len(old) != 1 || old[0]["status"] != "released" {
		t.Fatalf("history: %v %v", old, err)
	}
	results, err = db.ExecBatch(`DELETE FROM Lot WHERE code=:code`, filters)
	if err != nil || len(results) != 2 || results[0].Affected != 1 || results[1].Affected != 1 {
		t.Fatalf("delete: %v %v", results, err)
	}
	rows, err = db.QueryBatch(`SELECT code FROM Lot WHERE code=:code`, filters)
	if err != nil || len(rows) != 2 || len(rows[0]) != 0 || len(rows[1]) != 0 {
		t.Fatalf("empty results: %v %v", rows, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	persisted, err := reopened.Query(`SELECT status FROM Lot AS OF :tx WHERE code=:code`, map[string]any{"tx": historical, "code": "B"})
	if err != nil || len(persisted) != 1 || persisted[0]["status"] != "released" {
		t.Fatalf("persisted batch history: %v %v", persisted, err)
	}
	remaining, err := reopened.Query(`SELECT code FROM Lot`)
	if err != nil || len(remaining) != 1 || remaining[0]["code"] != "A" {
		t.Fatalf("reopen: %v %v", remaining, err)
	}
}

func TestBatchFailureAndValidation(t *testing.T) {
	db, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`thing Item {code:text NATURAL KEY,qty:int > 0}`); err != nil {
		t.Fatal(err)
	}
	insert := `INSERT INTO Item {code::code,qty::qty} KEY :key`
	records := []map[string]any{{"code": "A", "qty": 1, "key": "a"}, {"code": "B", "qty": 0, "key": "b"}}
	before := db.Stats()["tx"]
	if result, err := db.ExecBatch(insert, records); err == nil || result != nil || !strings.Contains(err.Error(), "record 1") {
		t.Fatalf("failure: %v %v", result, err)
	}
	rows, err := db.Query(`SELECT code FROM Item`)
	if err != nil || len(rows) != 0 || db.Stats()["tx"] != before {
		t.Fatalf("rollback: %v %v", rows, err)
	}
	records[1]["qty"] = 2
	if result, err := db.ExecBatch(insert, records); err != nil || len(result) != 2 || result[0].Affected != 1 {
		t.Fatalf("retry after rollback: %v %v", result, err)
	}
	// A missing binding on a later record also rolls back earlier updates.
	if _, err := db.ExecBatch(`UPDATE Item SET qty=:qty WHERE code=:code`, []map[string]any{{"code": "A", "qty": 10}, {"code": "B"}}); err == nil {
		t.Fatal("missing binding accepted")
	}
	rows, err = db.Query(`SELECT qty FROM Item WHERE code=:code`, map[string]any{"code": "A"})
	if err != nil || len(rows) != 1 || fmt.Sprint(rows[0]["qty"]) != "1" {
		t.Fatalf("update rollback: %v %v", rows, err)
	}
	for _, stmt := range []string{insert + `; COMMIT`, insert + ` COMMIT`, insert + ` DELETE FROM Item`, `BEGIN`, `SELECT code FROM Item`} {
		if _, err := db.ExecBatch(stmt, records); err == nil {
			t.Fatalf("accepted invalid batch %s", stmt)
		}
	}
	// a single record is valid (see TestBindingShapes); these are not: nothing, a scalar
	// where the statement names its parameters, a nil record, a map without string keys
	for _, input := range []any{nil, []int{1}, []any{records[0], nil}, []any{records[0], map[int]int{1: 2}}} {
		if _, err := db.ExecBatch(insert, input); err == nil {
			t.Fatalf("accepted invalid input %T", input)
		}
	}
	if result, err := db.ExecBatch(insert, []map[string]any{}); err != nil || len(result) != 0 {
		t.Fatalf("empty batch: %v %v", result, err)
	}
	if _, err := db.QueryBatch(`DELETE FROM Item`, records); err == nil {
		t.Fatal("query batch accepted write")
	}
	if _, err := db.QueryBatch(`SELECT code FROM Item DELETE FROM Item`, records); err == nil {
		t.Fatal("query batch accepted trailing write")
	}
	after, err := db.Query(`SELECT code FROM Item`)
	if err != nil || len(after) != 2 {
		t.Fatalf("query batch mutated state: %v %v", after, err)
	}
	if _, err := db.Exec(`BEGIN`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecBatch(insert, records); err == nil {
		t.Fatal("nested transaction accepted")
	}
	if _, err := db.Exec(`ROLLBACK`); err != nil {
		t.Fatal(err)
	}
}
