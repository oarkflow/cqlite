package cqlite

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func ruleDB(t *testing.T) (*DB, context.Context) {
	t.Helper()
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	if _, err := d.Exec(ctx, `CREATE TABLE orders (id INTEGER PRIMARY KEY, total INTEGER, status TEXT, secret TEXT)`); err != nil {
		t.Fatal(err)
	}
	return d, ctx
}

type evRow struct {
	Topic   string
	Key     string
	Payload map[string]any
}

func events(t *testing.T, d *DB, ctx context.Context) []evRow {
	t.Helper()
	if !d.tableExists("_cq_events") {
		return nil
	}
	rows, err := d.queryMaps(ctx, `SELECT topic, ekey, payload FROM _cq_events ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	var out []evRow
	for _, r := range rows {
		e := evRow{Topic: r["topic"].(string)}
		if r["ekey"] != nil {
			e.Key = r["ekey"].(string)
		}
		if err := json.Unmarshal([]byte(r["payload"].(string)), &e.Payload); err != nil {
			t.Fatalf("bad payload %v: %v", r["payload"], err)
		}
		out = append(out, e)
	}
	return out
}

func mustExec(t *testing.T, d *DB, ctx context.Context, q string, args ...any) {
	t.Helper()
	if _, err := d.Exec(ctx, q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func TestEmitOnDefaultPayload(t *testing.T) {
	d, ctx := ruleDB(t)
	if err := d.EmitOn(ctx, EventRule{Name: "orders_all", Table: "orders", Exclude: []string{"secret"}}); err != nil {
		t.Fatal(err)
	}
	mustExec(t, d, ctx, `INSERT INTO orders VALUES (1, 100, 'new', 's3')`)
	mustExec(t, d, ctx, `UPDATE orders SET total = 100 WHERE id = 1`) // no-op
	mustExec(t, d, ctx, `UPDATE orders SET status = 'paid', total = 120 WHERE id = 1`)
	mustExec(t, d, ctx, `UPDATE orders SET secret = 'changed' WHERE id = 1`) // excluded column only
	mustExec(t, d, ctx, `DELETE FROM orders WHERE id = 1`)

	ev := events(t, d, ctx)
	if len(ev) != 3 {
		t.Fatalf("want 3 events (insert, update, delete), got %d: %+v", len(ev), ev)
	}
	if ev[0].Topic != "orders.insert" || ev[1].Topic != "orders.update" || ev[2].Topic != "orders.delete" {
		t.Fatalf("topics: %+v", ev)
	}
	if ev[0].Key != "1" {
		t.Fatalf("key = %q, want the primary key", ev[0].Key)
	}
	after := ev[0].Payload["after"].(map[string]any)
	if _, leaked := after["secret"]; leaked {
		t.Fatalf("excluded column leaked: %v", after)
	}
	dirty := ev[1].Payload["dirty"].([]any)
	if len(dirty) != 2 {
		t.Fatalf("dirty = %v, want status and total", dirty)
	}
	if ev[1].Payload["before"].(map[string]any)["status"] != "new" || ev[1].Payload["after"].(map[string]any)["status"] != "paid" {
		t.Fatalf("update payload: %v", ev[1].Payload)
	}
	if ev[2].Payload["before"] == nil || ev[2].Payload["after"] != nil {
		t.Fatalf("delete payload: %v", ev[2].Payload)
	}
}

func TestEmitOnRollbackEmitsNothing(t *testing.T) {
	d, ctx := ruleDB(t)
	if err := d.EmitOn(ctx, EventRule{Name: "r", Table: "orders", On: []string{ChangeInsert}, Topic: "order.created"}); err != nil {
		t.Fatal(err)
	}
	tx, _ := d.Begin(ctx, TxOptions{})
	tx.Exec(ctx, `INSERT INTO orders VALUES (1, 1, 'x', NULL)`)
	tx.Rollback()
	tx, _ = d.Begin(ctx, TxOptions{})
	tx.Exec(ctx, `INSERT INTO orders VALUES (2, 2, 'x', NULL)`)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	ev := events(t, d, ctx)
	if len(ev) != 1 || ev[0].Topic != "order.created" || ev[0].Key != "2" {
		t.Fatalf("got %+v", ev)
	}
}

func TestEmitOnTransitionAndWhen(t *testing.T) {
	d, ctx := ruleDB(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(d.EmitOn(ctx, EventRule{Name: "paid", Table: "orders", On: []string{ChangeUpdate}, Columns: []string{"status"},
		When: "NEW.status = 'paid'", Topic: "order.paid"}))
	must(d.EmitOn(ctx, EventRule{Name: "big", Table: "orders", On: []string{ChangeInsert}, When: "NEW.total >= 1000", Topic: "order.big",
		Payload: map[string]string{"order_id": "NEW.id", "total": "NEW.total"}}))
	mustExec(t, d, ctx, `INSERT INTO orders VALUES (1, 50, 'new', NULL)`)
	mustExec(t, d, ctx, `INSERT INTO orders VALUES (2, 5000, 'new', NULL)`)
	mustExec(t, d, ctx, `UPDATE orders SET total = 60 WHERE id = 1`)       // status unchanged
	mustExec(t, d, ctx, `UPDATE orders SET status = 'shipped' WHERE id=1`) // wrong value
	mustExec(t, d, ctx, `UPDATE orders SET status = 'paid' WHERE id = 1`)
	ev := events(t, d, ctx)
	if len(ev) != 2 || ev[0].Topic != "order.big" || ev[1].Topic != "order.paid" {
		t.Fatalf("got %+v", ev)
	}
	if ev[0].Payload["order_id"].(float64) != 2 || ev[0].Payload["total"].(float64) != 5000 {
		t.Fatalf("custom payload: %v", ev[0].Payload)
	}
}

func TestEmitOnDirtyInCustomPayload(t *testing.T) {
	d, ctx := ruleDB(t)
	if err := d.EmitOn(ctx, EventRule{Name: "c", Table: "orders", On: []string{ChangeUpdate}, Topic: "order.changed",
		Payload: map[string]string{"id": "NEW.id", "fields": "$dirty"}}); err != nil {
		t.Fatal(err)
	}
	mustExec(t, d, ctx, `INSERT INTO orders VALUES (1, 1, 'a', NULL)`)
	mustExec(t, d, ctx, `UPDATE orders SET status = NULL WHERE id = 1`)
	ev := events(t, d, ctx)
	f := ev[0].Payload["fields"].([]any)
	if len(ev) != 1 || len(f) != 1 || f[0] != "status" {
		t.Fatalf("got %+v", ev)
	}
}

func TestEmitOnSchemaDriftAndDrop(t *testing.T) {
	d, ctx := ruleDB(t)
	if err := d.EmitOn(ctx, EventRule{Name: "o", Table: "orders", On: []string{ChangeInsert}}); err != nil {
		t.Fatal(err)
	}
	mustExec(t, d, ctx, `ALTER TABLE orders ADD COLUMN note TEXT`)
	mustExec(t, d, ctx, `INSERT INTO orders VALUES (1, 1, 'a', NULL, 'hello')`)
	ev := events(t, d, ctx)
	if len(ev) != 1 || ev[0].Payload["after"].(map[string]any)["note"] != "hello" {
		t.Fatalf("new column missing from event: %+v", ev)
	}
	rules, _ := d.EventRules(ctx)
	if len(rules) != 1 || rules[0].Name != "o" {
		t.Fatalf("rules: %+v", rules)
	}
	if err := d.DropEventRule(ctx, "o"); err != nil {
		t.Fatal(err)
	}
	mustExec(t, d, ctx, `INSERT INTO orders VALUES (2, 1, 'a', NULL, 'x')`)
	if n := len(events(t, d, ctx)); n != 1 {
		t.Fatalf("dropped rule still emitting: %d events", n)
	}
	if rules, _ := d.EventRules(ctx); len(rules) != 0 {
		t.Fatalf("rule not removed: %+v", rules)
	}
}

func TestEmitOnRejectsBadRules(t *testing.T) {
	d, ctx := ruleDB(t)
	bad := map[string]EventRule{
		"system table":   {Name: "a", Table: "_cq_events"},
		"bad name":       {Name: "a-b", Table: "orders"},
		"no table":       {Name: "a", Table: "nope"},
		"bad column":     {Name: "a", Table: "orders", Exclude: []string{"ghost"}},
		"bad expression": {Name: "a", Table: "orders", When: "NEW.total >"},
		"OLD on insert":  {Name: "a", Table: "orders", On: []string{ChangeInsert}, When: "OLD.total > 1"},
		"NEW on delete":  {Name: "a", Table: "orders", On: []string{ChangeDelete}, Key: "NEW.id"},
		"columns insert": {Name: "a", Table: "orders", On: []string{ChangeInsert}, Columns: []string{"status"}},
		"dirty insert":   {Name: "a", Table: "orders", On: []string{ChangeInsert}, Payload: map[string]string{"x": "$dirty"}},
	}
	for name, r := range bad {
		if err := d.EmitOn(ctx, r); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
	// Failed registrations leave nothing behind.
	rows, _ := d.queryMaps(ctx, `SELECT name FROM _cq_event_rules`)
	if len(rows) != 0 {
		t.Fatalf("rules left behind: %v", rows)
	}
	mustExec(t, d, ctx, `INSERT INTO orders VALUES (1, 1, 'a', NULL)`)
	if n := len(events(t, d, ctx)); n != 0 {
		t.Fatalf("%d stray events", n)
	}
}

func TestEmitOnSkipsRemoteChanges(t *testing.T) {
	d, ctx := ruleDB(t)
	d.EmitOn(ctx, EventRule{Name: "local", Table: "orders", On: []string{ChangeInsert}, Topic: "local"})
	d.EmitOn(ctx, EventRule{Name: "any", Table: "orders", On: []string{ChangeInsert}, Topic: "any", IncludeRemote: true})
	mustExec(t, d, ctx, `INSERT INTO _cq_origin(origin, ts) VALUES ('peer', 1)`) // as Sync does while applying
	mustExec(t, d, ctx, `INSERT INTO orders VALUES (1, 1, 'a', NULL)`)
	mustExec(t, d, ctx, `DELETE FROM _cq_origin`)
	mustExec(t, d, ctx, `INSERT INTO orders VALUES (2, 1, 'a', NULL)`)
	var topics []string
	for _, e := range events(t, d, ctx) {
		topics = append(topics, e.Topic+":"+e.Key)
	}
	if got := strings.Join(topics, ","); got != "any:1,local:2,any:2" && got != "any:1,any:2,local:2" {
		t.Fatalf("got %s", got)
	}
}

func TestEmitOnConsumable(t *testing.T) {
	d, ctx := ruleDB(t)
	d.EmitOn(ctx, EventRule{Name: "o", Table: "orders", On: []string{ChangeInsert}, Topic: "order.created"})
	mustExec(t, d, ctx, `INSERT INTO orders VALUES (7, 1, 'a', NULL)`)
	m, err := d.Poll(ctx, "order.created", "g", ConsumeOptions{})
	if err != nil || m == nil {
		t.Fatalf("poll: %v %v", m, err)
	}
	var p struct {
		After struct{ ID int }
	}
	if err := m.Decode(&p); err != nil || p.After.ID != 7 || m.Key != "7" {
		t.Fatalf("decode: %+v key=%q err=%v", p, m.Key, err)
	}
}

func TestEmitOnTypes(t *testing.T) {
	ctx := context.Background()
	d, _ := Open(":memory:", Options{})
	defer d.Close()
	mustExec(t, d, ctx, `CREATE TABLE docs (a INTEGER, b INTEGER, meta JSON, img BLOB, PRIMARY KEY (a, b))`)
	if err := d.EmitOn(ctx, EventRule{Name: "d", Table: "docs", On: []string{ChangeInsert}}); err != nil {
		t.Fatal(err)
	}
	mustExec(t, d, ctx, `INSERT INTO docs VALUES (1, 2, '{"k":[1,2]}', x'00ff')`)
	ev := events(t, d, ctx)
	if len(ev) != 1 || ev[0].Key != "1:2" {
		t.Fatalf("composite key: %+v", ev)
	}
	after := ev[0].Payload["after"].(map[string]any)
	if _, ok := after["img"]; ok {
		t.Fatalf("BLOB should be omitted by default: %v", after)
	}
	if m, ok := after["meta"].(map[string]any); !ok || m["k"] == nil {
		t.Fatalf("JSON column should be embedded, not a string: %#v", after["meta"])
	}
}

func TestEmitOnSchemaDriftInsideTransaction(t *testing.T) {
	d, ctx := ruleDB(t)
	if err := d.EmitOn(ctx, EventRule{Name: "o", Table: "orders", On: []string{ChangeInsert}}); err != nil {
		t.Fatal(err)
	}
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `ALTER TABLE orders ADD COLUMN note TEXT`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO orders VALUES (1, 1, 'a', NULL, 'in tx')`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	ev := events(t, d, ctx)
	if len(ev) != 1 || ev[0].Payload["after"].(map[string]any)["note"] != "in tx" {
		t.Fatalf("event after an in-transaction ALTER lacks the new column: %+v", ev)
	}

	// A rolled-back ALTER leaves the old triggers, and the schema, as they were.
	tx, _ = d.Begin(ctx, TxOptions{})
	tx.Exec(ctx, `ALTER TABLE orders ADD COLUMN extra TEXT`)
	tx.Rollback()
	mustExec(t, d, ctx, `INSERT INTO orders VALUES (2, 1, 'a', NULL, 'x')`)
	ev = events(t, d, ctx)
	if len(ev) != 2 {
		t.Fatalf("got %d events", len(ev))
	}
	if _, has := ev[1].Payload["after"].(map[string]any)["extra"]; has {
		t.Fatalf("rolled-back column leaked into events: %v", ev[1].Payload)
	}
}
