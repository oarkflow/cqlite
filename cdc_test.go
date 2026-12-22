package cqlite

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/oarkflow/cqlite/internal/catalog"
)

func cdcState(rows ...rowVersion) persistedState {
	schema := &catalog.Table{
		Name: "items",
		Columns: []catalog.Column{
			{Name: "id", Type: catalog.Integer, DeclType: "INTEGER"},
			{Name: "name", Type: catalog.Text, DeclType: "TEXT"},
		},
	}
	return persistedState{
		Catalog: catalog.Catalog{Tables: map[string]*catalog.Table{"items": schema}},
		Tables:  map[string]*tableData{"items": {Rows: newRowStore(rows)}},
	}
}

func cdcRow(id int64, name string) rowVersion {
	return rowVersion{RowID: id, Pos: []any{id, name}, Values: map[string]any{"id": id, "name": name}}
}

func drainEvents(t *testing.T, ch <-chan ChangeEvent, want int) []ChangeEvent {
	t.Helper()
	var out []ChangeEvent
	timeout := time.After(5 * time.Second)
	for len(out) < want {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("channel closed after %d events, want %d", len(out), want)
			}
			out = append(out, ev)
		case <-timeout:
			t.Fatalf("timed out after %d events, want %d", len(out), want)
		}
	}
	return out
}

func TestCDCDiffEvents(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "db"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	sub := db.SubscribeHandle(16)
	defer sub.Close()
	if !db.hasSubscribers() {
		t.Fatal("hasSubscribers = false after SubscribeHandle")
	}

	oldState := cdcState(cdcRow(1, "one"), cdcRow(2, "two"), cdcRow(3, "three"))
	deleted := cdcRow(3, "three")
	deleted.Deleted = 9
	newState := cdcState(cdcRow(1, "one"), cdcRow(2, "TWO"), deleted, cdcRow(4, "four"))
	db.emitChanges(oldState, newState, 42)

	events := drainEvents(t, sub.C, 3)
	// Ordered by rowid: update 2, delete 3, insert 4. Row 1 unchanged.
	if events[0].Op != ChangeUpdate || events[0].RowID != 2 || events[0].TxID != 42 || events[0].Table != "items" {
		t.Fatalf("event[0] = %+v", events[0])
	}
	if events[0].Before["name"] != "two" || events[0].After["name"] != "TWO" {
		t.Fatalf("update before/after = %v -> %v", events[0].Before, events[0].After)
	}
	if events[1].Op != ChangeDelete || events[1].RowID != 3 || events[1].After != nil || events[1].Before["name"] != "three" {
		t.Fatalf("event[1] = %+v", events[1])
	}
	if events[2].Op != ChangeInsert || events[2].RowID != 4 || events[2].Before != nil || events[2].After["name"] != "four" {
		t.Fatalf("event[2] = %+v", events[2])
	}
	if sub.Dropped() != 0 {
		t.Fatalf("Dropped = %d, want 0", sub.Dropped())
	}

	// No change -> no events.
	db.emitChanges(newState, newState, 43)
	select {
	case ev := <-sub.C:
		t.Fatalf("unexpected event for unchanged state: %+v", ev)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestSubscriptionDropCountingAndClose(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "db"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	sub := db.SubscribeHandle(1) // buffer holds exactly one event
	oldState := cdcState()
	newState := cdcState(cdcRow(1, "a"), cdcRow(2, "b"), cdcRow(3, "c"))
	db.emitChanges(oldState, newState, 7)

	events := drainEvents(t, sub.C, 1)
	if events[0].RowID != 1 {
		t.Fatalf("buffered event rowid = %d, want 1", events[0].RowID)
	}
	if sub.Dropped() != 2 {
		t.Fatalf("Dropped = %d, want 2", sub.Dropped())
	}

	sub.Close()
	sub.Close() // idempotent
	if _, ok := <-sub.C; ok {
		t.Fatal("channel not closed after Close")
	}
	if db.hasSubscribers() {
		t.Fatal("hasSubscribers = true after Close")
	}
	// Emitting with no subscribers is a no-op, not a panic.
	db.emitChanges(oldState, newState, 8)
}

func TestCDCSubscribeWrapperAndRealStates(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "db"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(ctx, `CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO items VALUES (1, 'one')`); err != nil {
		t.Fatal(err)
	}

	ch, cancel := db.Subscribe(8)
	defer cancel()

	db.mu.Lock()
	before := db.state.clone()
	db.mu.Unlock()
	if _, err := db.Exec(ctx, `UPDATE items SET name = 'uno' WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO items VALUES (2, 'two')`); err != nil {
		t.Fatal(err)
	}
	db.mu.Lock()
	after := db.state.clone()
	applied := db.applied
	db.mu.Unlock()

	db.emitChanges(before, after, applied)
	events := drainEvents(t, ch, 2)
	var sawUpdate, sawInsert bool
	for _, ev := range events {
		switch {
		case ev.Op == ChangeUpdate && ev.RowID == 1 && ev.After["name"] == "uno":
			sawUpdate = true
		case ev.Op == ChangeInsert && ev.RowID == 2 && ev.After["name"] == "two":
			sawInsert = true
		default:
			t.Fatalf("unexpected event %+v", ev)
		}
	}
	if !sawUpdate || !sawInsert {
		t.Fatalf("sawUpdate=%v sawInsert=%v events=%+v", sawUpdate, sawInsert, events)
	}

	cancel()
	for range ch { // drain any buffered events; must terminate on close
	}
}
