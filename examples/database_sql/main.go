// database/sql: using cQlite as an ordinary Go SQL driver.
//
// Scenario: a service already written against database/sql (a repository layer,
// an ORM, sqlx, sqlc) can use cQlite by importing the driver and opening
// "cqlite". This is a small notes repository: prepared statements, named
// arguments, a transaction, NULL handling with sql.NullString, sql.ErrNoRows
// and a connection pool with concurrent readers.
//
// Shows:    sql.Open("cqlite", path), PrepareContext, sql.Named, BeginTx,
//
//	QueryRow / Scan, Rows iteration, sql.NullString, sql.ErrNoRows.
//
// Run:      go run ./examples/database_sql
// Expect:   three notes saved, one listed with its NULL author, a missing note
//
//	reported as sql.ErrNoRows.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"

	_ "github.com/oarkflow/cqlite/driver"
)

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "database_sql:", err)
		os.Exit(1)
	}
}

// Notes is a tiny repository, the shape most services put around database/sql.
type Notes struct{ db *sql.DB }

func (n Notes) Add(ctx context.Context, author *string, body string) (int64, error) {
	res, err := n.db.ExecContext(ctx, `INSERT INTO notes(author, body) VALUES (:author, :body)`,
		sql.Named("author", author), sql.Named("body", body))
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

func (n Notes) Get(ctx context.Context, id int64) (author sql.NullString, body string, err error) {
	err = n.db.QueryRowContext(ctx, `SELECT author, body FROM notes WHERE id = ?`, id).Scan(&author, &body)
	return
}

func main() {
	ctx := context.Background()
	file, err := os.CreateTemp("", "cqlite-driver-*.cq")
	must(err)
	path := file.Name()
	must(file.Close())
	defer os.Remove(path)

	db, err := sql.Open("cqlite", path)
	must(err)
	defer db.Close()
	db.SetMaxOpenConns(4) // a pool works as usual
	_, err = db.ExecContext(ctx, `CREATE TABLE notes (id INTEGER PRIMARY KEY, author TEXT, body TEXT NOT NULL)`)
	must(err)

	repo := Notes{db}
	ada := "ada"
	id1, err := repo.Add(ctx, &ada, "Ship the release on Friday")
	must(err)
	id2, err := repo.Add(ctx, nil, "Anonymous feedback: the docs are great") // nil binds NULL
	must(err)

	// A prepared statement, reused.
	stmt, err := db.PrepareContext(ctx, `INSERT INTO notes(author, body) VALUES (?, ?)`)
	must(err)
	defer stmt.Close()
	_, err = stmt.ExecContext(ctx, "grace", "Review the migration plan")
	must(err)

	// A transaction through the standard API.
	tx, err := db.BeginTx(ctx, nil)
	must(err)
	_, err = tx.ExecContext(ctx, `UPDATE notes SET body = body || ' (reviewed)' WHERE id = ?`, id1)
	must(err)
	must(tx.Commit())

	// NULL columns scan into sql.NullString.
	author, body, err := repo.Get(ctx, id2)
	must(err)
	fmt.Printf("note %d: author valid=%v body=%q\n", id2, author.Valid, body)
	author, body, err = repo.Get(ctx, id1)
	must(err)
	fmt.Printf("note %d: author=%q body=%q\n", id1, author.String, body)

	// A missing row is the standard sql.ErrNoRows.
	_, _, err = repo.Get(ctx, 999)
	fmt.Println("missing note:", errors.Is(err, sql.ErrNoRows))
	if !errors.Is(err, sql.ErrNoRows) {
		must(fmt.Errorf("want sql.ErrNoRows, got %v", err))
	}

	// Several goroutines can read through the pool at once.
	var wg sync.WaitGroup
	counts := make([]int, 4)
	for i := range counts {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rows, err := db.QueryContext(ctx, `SELECT id FROM notes`)
			if err != nil {
				return
			}
			defer rows.Close()
			for rows.Next() {
				counts[i]++
			}
		}(i)
	}
	wg.Wait()
	fmt.Println("rows seen by 4 concurrent readers:", counts)
	for _, c := range counts {
		if c != 3 {
			must(fmt.Errorf("a reader saw %d rows, want 3", c))
		}
	}
}
