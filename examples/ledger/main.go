// A double-entry ledger whose rules live in the database.
//
// Scenario: an accounting module. Every journal entry is a set of lines that
// must add up to zero (money moves, it is never created), a journal is posted
// only when it balances, and a posted journal can never be edited or deleted:
// mistakes are fixed by posting a reversing entry, so the history stays
// honest. Put these rules in triggers and no code path, script or future
// developer can break them, and a failed post rolls back everything it did.
//
// Shows:    triggers with RAISE(ABORT), BEFORE UPDATE / DELETE guards, a rule
//
//	over a set of rows (a subquery in a trigger), immutability, a view
//	for the trial balance, atomic rollback of a failed transaction,
//	and correction by reversal.
//
// Run:      go run ./examples/ledger
// Expect:   a balanced journal posts; an unbalanced one is refused until it is
//
//	fixed; edits and deletes of posted entries are refused; a reversal
//	cancels a mistake; the trial balance always sums to zero.
package main

import (
	"context"
	"fmt"
	"os"
	"strings"

	db "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "ledger:", err)
		os.Exit(1)
	}
}

func expectError(err error, contains, what string) {
	if err == nil || !strings.Contains(err.Error(), contains) {
		fmt.Fprintf(os.Stderr, "ledger: %s: want an error containing %q, got %v\n", what, contains, err)
		os.Exit(1)
	}
	fmt.Printf("  refused: %s\n", what)
}

func main() {
	ctx := context.Background()
	d, err := db.Open(":memory:", db.Options{})
	must(err)
	defer d.Close()

	for _, q := range []string{
		`CREATE TABLE accounts (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE)`,
		`CREATE TABLE journals (id INTEGER PRIMARY KEY, memo TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'draft'
			CHECK (status IN ('draft', 'posted')), reverses INTEGER REFERENCES journals(id))`,
		`CREATE TABLE lines (id INTEGER PRIMARY KEY, journal_id INTEGER NOT NULL REFERENCES journals(id),
			account_id INTEGER NOT NULL REFERENCES accounts(id), cents INTEGER NOT NULL)`,

		// Rule 1: a journal posts only if its lines sum to zero (and there are at least two).
		`CREATE TRIGGER post_must_balance BEFORE UPDATE OF status ON journals
			WHEN NEW.status = 'posted' AND OLD.status = 'draft'
			BEGIN
				SELECT RAISE(ABORT, 'journal does not balance')
					WHERE (SELECT COALESCE(sum(cents), 0) FROM lines WHERE journal_id = NEW.id) <> 0;
				SELECT RAISE(ABORT, 'a journal needs at least two lines')
					WHERE (SELECT count(*) FROM lines WHERE journal_id = NEW.id) < 2;
			END`,
		// Rule 2: posted journals are immutable, and so are their lines.
		`CREATE TRIGGER posted_journal_is_frozen BEFORE UPDATE ON journals WHEN OLD.status = 'posted'
			BEGIN SELECT RAISE(ABORT, 'posted journals cannot be changed'); END`,
		`CREATE TRIGGER posted_journal_cannot_be_deleted BEFORE DELETE ON journals WHEN OLD.status = 'posted'
			BEGIN SELECT RAISE(ABORT, 'posted journals cannot be deleted'); END`,
		`CREATE TRIGGER no_lines_added_to_posted BEFORE INSERT ON lines
			WHEN (SELECT status FROM journals WHERE id = NEW.journal_id) = 'posted'
			BEGIN SELECT RAISE(ABORT, 'posted journals cannot be changed'); END`,
		`CREATE TRIGGER no_lines_edited_in_posted BEFORE UPDATE ON lines
			WHEN (SELECT status FROM journals WHERE id = OLD.journal_id) = 'posted'
			BEGIN SELECT RAISE(ABORT, 'posted journals cannot be changed'); END`,
		`CREATE TRIGGER no_lines_deleted_from_posted BEFORE DELETE ON lines
			WHEN (SELECT status FROM journals WHERE id = OLD.journal_id) = 'posted'
			BEGIN SELECT RAISE(ABORT, 'posted journals cannot be changed'); END`,

		// The trial balance counts posted journals only.
		`CREATE VIEW trial_balance AS
			SELECT a.name AS account, sum(l.cents) AS cents
			FROM lines l JOIN journals j ON j.id = l.journal_id AND j.status = 'posted'
			JOIN accounts a ON a.id = l.account_id GROUP BY a.id`,
		`INSERT INTO accounts(name) VALUES ('cash'), ('sales revenue'), ('rent expense'), ('accounts payable')`,
	} {
		_, err := d.Exec(ctx, q)
		must(err)
	}

	acct := func(name string) int64 {
		rows, err := d.Query(ctx, `SELECT id FROM accounts WHERE name = ?`, name)
		must(err)
		r, _ := rows.Next()
		return r[0].(int64)
	}
	// journal creates a draft with the given lines (cents; debits positive, credits negative).
	journal := func(memo string, lines map[string]int64) int64 {
		res, err := d.Exec(ctx, `INSERT INTO journals(memo) VALUES (?)`, memo)
		must(err)
		for name, cents := range lines {
			_, err := d.Exec(ctx, `INSERT INTO lines(journal_id, account_id, cents) VALUES (?, ?, ?)`, res.LastInsertID, acct(name), cents)
			must(err)
		}
		return res.LastInsertID
	}
	post := func(id int64) error {
		_, err := d.Exec(ctx, `UPDATE journals SET status = 'posted' WHERE id = ?`, id)
		return err
	}
	status := func(id int64) string {
		rows, err := d.Query(ctx, `SELECT status FROM journals WHERE id = ?`, id)
		must(err)
		r, _ := rows.Next()
		return fmt.Sprint(r[0])
	}
	trial := func(label string) {
		fmt.Printf("%s\n", label)
		rows, err := d.Query(ctx, `SELECT account, cents FROM trial_balance ORDER BY account`)
		must(err)
		total := int64(0)
		for r, ok := rows.Next(); ok; r, ok = rows.Next() {
			fmt.Printf("  %-18v %10.2f\n", r[0], float64(r[1].(int64))/100)
			total += r[1].(int64)
		}
		fmt.Printf("  %-18s %10.2f   <- always zero\n", "TOTAL", float64(total)/100)
		if total != 0 {
			must(fmt.Errorf("the trial balance does not sum to zero: %d", total))
		}
	}

	// 1. A sale: debit cash, credit revenue.
	fmt.Println("1. post a balanced journal")
	sale := journal("Invoice 1001", map[string]int64{"cash": 12000, "sales revenue": -12000})
	must(post(sale))
	fmt.Println("  posted:", status(sale) == "posted")

	// 2. An unbalanced journal cannot be posted; fix it and it can.
	fmt.Println("\n2. an unbalanced journal")
	rent := journal("Rent, March", map[string]int64{"rent expense": 80000, "cash": -50000})
	expectError(post(rent), "does not balance", "posting a journal whose lines sum to 300.00")
	fmt.Println("  still a draft:", status(rent) == "draft")
	_, err = d.Exec(ctx, `INSERT INTO lines(journal_id, account_id, cents) VALUES (?, ?, ?)`, rent, acct("accounts payable"), -30000)
	must(err)
	must(post(rent))
	fmt.Println("  after adding the missing line it posts:", status(rent) == "posted")

	// 3. Posted entries are frozen.
	fmt.Println("\n3. posted journals cannot be touched")
	_, err = d.Exec(ctx, `UPDATE lines SET cents = 99999 WHERE journal_id = ?`, sale)
	expectError(err, "cannot be changed", "editing a line of a posted journal")
	_, err = d.Exec(ctx, `DELETE FROM lines WHERE journal_id = ?`, sale)
	expectError(err, "cannot be changed", "deleting a line of a posted journal")
	_, err = d.Exec(ctx, `INSERT INTO lines(journal_id, account_id, cents) VALUES (?, ?, 1)`, sale, acct("cash"))
	expectError(err, "cannot be changed", "adding a line to a posted journal")
	_, err = d.Exec(ctx, `DELETE FROM journals WHERE id = ?`, sale)
	expectError(err, "cannot be deleted", "deleting a posted journal")
	_, err = d.Exec(ctx, `UPDATE journals SET memo = 'edited' WHERE id = ?`, sale)
	expectError(err, "cannot be changed", "renaming a posted journal")

	// 4. A failed post inside a transaction undoes everything the transaction did.
	fmt.Println("\n4. atomicity: the whole entry or nothing")
	before := count(ctx, d, `SELECT count(*) FROM journals`)
	tx, err := d.Begin(ctx, db.TxOptions{})
	must(err)
	res, err := tx.Exec(ctx, `INSERT INTO journals(memo) VALUES ('Typo entry')`)
	must(err)
	_, err = tx.Exec(ctx, `INSERT INTO lines(journal_id, account_id, cents) VALUES (?, ?, 100), (?, ?, -90)`, res.LastInsertID, acct("cash"), res.LastInsertID, acct("sales revenue"))
	must(err)
	_, err = tx.Exec(ctx, `UPDATE journals SET status = 'posted' WHERE id = ?`, res.LastInsertID)
	expectError(err, "does not balance", "posting inside a transaction")
	must(tx.Rollback())
	fmt.Println("  journals before and after the failed transaction:", before, count(ctx, d, `SELECT count(*) FROM journals`))
	if count(ctx, d, `SELECT count(*) FROM journals`) != before {
		must(fmt.Errorf("the failed transaction left a journal behind"))
	}

	// 5. Fixing a mistake: reverse it.
	fmt.Println("\n5. correct a posted mistake with a reversing entry")
	trial("   before:")
	rev := journal("Reverse Invoice 1001 (customer cancelled)", map[string]int64{"cash": -12000, "sales revenue": 12000})
	_, err = d.Exec(ctx, `UPDATE journals SET reverses = ? WHERE id = ?`, sale, rev)
	must(err)
	must(post(rev))
	fmt.Println()
	trial("   after the reversal:")
	fmt.Println("\nthe original entry is still in the books:", count(ctx, d, `SELECT count(*) FROM journals WHERE id = `+fmt.Sprint(sale)) == 1)
}

func count(ctx context.Context, d *db.DB, q string) int64 {
	rows, err := d.Query(ctx, q)
	must(err)
	r, _ := rows.Next()
	return r[0].(int64)
}
