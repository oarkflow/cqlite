// Support desk: reassign a ticket and answer who owned it before the change.
//
// Shows: role updates, named parameters, AS OF history, and reopening a log.
// Uses synthetic customers and a private temporary directory, removed on exit.
// Run: go run ./examples/sambandha_support
// Expect: Mina owns the current ticket, Asha owned the earlier version, and
// both answers remain available after closing and reopening the database.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/oarkflow/cqlite/sambandha"
)

func main() {
	dir, err := os.MkdirTemp("", "sambandha-support-")
	must(err)
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "support.sambandha")
	db, err := sambandha.Open(path, sambandha.Options{})
	must(err)
	defer func(opened *sambandha.DB) { must(opened.Close()) }(db)
	exec(db, `
 thing Customer { email: text NATURAL KEY, name: text }
 thing Agent { email: text NATURAL KEY, name: text }
 relation Ticket {
  number: text NATURAL KEY, customer: Customer REFERENCED RESTRICT,
  assignee: Agent REFERENCED RESTRICT, subject: text,
  status: enum('open','resolved')
 }`)
	exec(db, `INSERT INTO Ticket { number: :number,
  customer: MERGE Customer { email: :email, name: :name },
  assignee: MERGE Agent { email: :email2, name: :name2 },
  subject: :subject, status: :status }`, map[string]any{"number": "SUP-42", "email": "hari@example.test", "name": "Hari", "email2": "asha@example.test", "name2": "Asha", "subject": "Shipment delayed", "status": "open"})
	exec(db, `INSERT INTO Agent { email: :email, name: :name }`, map[string]any{"email": "mina@example.test", "name": "Mina"})
	// A slice groups named binding containers for one statement.
	ticketArgs := []any{map[string]any{"number": "SUP-42"}}
	before := db.Stats()["tx"]
	exec(db, `UPDATE Ticket SET assignee = Agent(email = :email) WHERE number = :number`, ticketArgs, map[string]any{"email": "mina@example.test"})
	check(db, "Reassigned ticket", `SELECT number, assignee.name AS owner FROM Ticket
  WHERE number = :number`, `[{"number":"SUP-42","owner":"Mina"}]`, ticketArgs)
	exec(db, `UPDATE Ticket SET status = :status WHERE number = :number`, ticketArgs, map[string]any{"status": "resolved"})
	check(db, "Open queue after resolution", `SELECT number FROM Ticket WHERE status = :status`, `[]`, map[string]any{"status": "open"})

	// Bind both the historical transaction and the ticket identifier.
	history := `SELECT assignee.name AS owner, status FROM Ticket AS OF :tx WHERE number = :number`
	historyArgs := map[string]any{"tx": before, "number": "SUP-42"}
	check(db, "Original assignment", history, `[{"owner":"Asha","status":"open"}]`, historyArgs)
	must(db.Close())
	db, err = sambandha.Open(path, sambandha.Options{})
	must(err)
	defer func() { must(db.Close()) }()
	check(db, "Current ticket after reopen", `SELECT assignee.name AS owner, status FROM Ticket WHERE number = :number`,
		`[{"owner":"Mina","status":"resolved"}]`, map[string]any{"number": "SUP-42"})
	check(db, "Historical ticket after reopen", history, `[{"owner":"Asha","status":"open"}]`, historyArgs)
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
