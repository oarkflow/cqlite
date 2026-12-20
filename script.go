package cqlite

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
)

// Multi-statement scripts.
//
// Exec, Query and their Tx counterparts accept several statements separated by
// semicolons, e.g. CREATE TABLE ...; WITH ... INSERT ...; SELECT ... . Exec runs
// them in order and reports the summed RowsAffected and the last insert id;
// Query runs all but the last with Exec and returns the rows of the last one.
// Statements are split with the same lexer-aware splitter ImportSQL uses, so
// semicolons inside strings, comments and CREATE TRIGGER ... BEGIN ... END
// bodies do not split. Bound parameters are distributed over the statements
// (see scriptArgs), and a script of plain data/DDL statements is atomic: if one
// fails, none of the earlier ones stays applied.

// scriptStatements returns the statements of query when it holds more than
// one, and nil for the (overwhelmingly common) single statement.
func scriptStatements(query string) []string {
	i := strings.IndexByte(query, ';')
	if i < 0 || strings.TrimSpace(query[i+1:]) == "" {
		return nil
	}
	var stmts []string
	for _, st := range splitSQLStatements(query) {
		if strings.Trim(st, "; \t\r\n") == "" {
			continue // ";;" and comment-only fragments are empty statements
		}
		stmts = append(stmts, st)
	}
	if len(stmts) == 1 {
		return nil // a single statement with stray semicolons: normal path
	}
	if stmts == nil {
		stmts = []string{} // only empty statements: a no-op script
	}
	return stmts
}

// scriptOf splits query into statements when it holds several, enforcing
// MaxSQLBytes on the whole script before any splitting work is done. It
// returns (nil, nil) for an ordinary single statement.
func (d *DB) scriptOf(query string) ([]string, error) {
	if strings.IndexByte(query, ';') < 0 {
		return nil, nil
	}
	maxSQL := d.opts.MaxSQLBytes
	if maxSQL == 0 {
		maxSQL = 1 << 20
	}
	if len(query) > maxSQL {
		return nil, fmt.Errorf("%w: SQL length %d exceeds limit %d", ErrLimitExceeded, len(query), maxSQL)
	}
	return scriptStatements(query), nil
}

type stmtRunner interface {
	Exec(ctx context.Context, query string, args ...any) (Result, error)
	Query(ctx context.Context, query string, args ...any) (*Rows, error)
}

// scriptArgs distributes a script's bound parameters over its statements.
// Named arguments (sql.Named, maps, structs) are visible to every statement;
// positional arguments are consumed in order, each statement taking as many as
// it has placeholders, so `INSERT ... VALUES (?); INSERT ... VALUES (?)` with
// two arguments binds one to each statement.
func scriptArgs(stmts []string, args []any) ([][]any, error) {
	out := make([][]any, len(stmts))
	if len(args) == 0 {
		return out, nil
	}
	var named, positional []any
	for _, a := range args {
		if isNamedSource(a) {
			named = append(named, a)
		} else {
			positional = append(positional, a)
		}
	}
	pos := 0
	for i, st := range stmts {
		n := countPlaceholders(st)
		if n < 0 { // unreliable count (named parameters only): give it all it may need
			n = 0
		}
		if pos+n > len(positional) {
			return nil, fmt.Errorf("statement %d of %d: not enough bind parameters", i+1, len(stmts))
		}
		a := append([]any(nil), positional[pos:pos+n]...)
		a = append(a, named...)
		out[i] = a
		pos += n
	}
	if pos < len(positional) {
		return nil, fmt.Errorf("script has %d bound parameters but its statements use %d", len(positional), pos)
	}
	return out, nil
}

// scriptAtomic reports whether every statement is plain data/DDL, which can
// safely run inside an implicit transaction. A script that manages its own
// transaction (BEGIN/COMMIT/SAVEPOINT) or runs PRAGMA/ATTACH/VACUUM keeps the
// statement-by-statement behaviour of sqlite3_exec.
func scriptAtomic(stmts []string) bool {
	for _, st := range stmts {
		if _, ok := classifyTxCommand(st); ok {
			return false
		}
		switch statementKind(st) {
		case "read", "write", "ddl":
		default:
			return false
		}
	}
	return true
}

var scriptSeq atomic.Uint64

// runAtomically runs body so that a failure leaves no statement of the script
// applied: in its own transaction on a bare DB, or behind a savepoint when a
// transaction is already open (Tx, or a DB inside BEGIN ... COMMIT).
func runAtomically(ctx context.Context, r stmtRunner, stmts []string, body func(stmtRunner) error) error {
	if !scriptAtomic(stmts) || scriptDB(r).opts.NonAtomicScripts || writeCount(stmts) < 2 {
		return body(r) // nothing to undo: no or a single write statement
	}
	switch x := r.(type) {
	case *DB:
		if x.explicitTx == nil {
			tx, err := x.Begin(ctx, TxOptions{})
			if err != nil {
				return err
			}
			if err := body(tx); err != nil {
				_ = tx.Rollback()
				return err
			}
			return tx.Commit()
		}
	}
	name := fmt.Sprintf("cq_script_%d", scriptSeq.Add(1))
	if _, err := r.Exec(ctx, "SAVEPOINT "+name); err != nil {
		return err
	}
	if err := body(r); err != nil {
		_, _ = r.Exec(ctx, "ROLLBACK TO "+name)
		_, _ = r.Exec(ctx, "RELEASE "+name)
		return err
	}
	_, err := r.Exec(ctx, "RELEASE "+name)
	return err
}

func runScriptExec(ctx context.Context, r stmtRunner, stmts []string, args []any) (Result, error) {
	per, err := scriptArgs(stmts, args)
	if err != nil {
		return Result{}, err
	}
	var total Result
	err = runAtomically(ctx, r, stmts, func(r stmtRunner) error {
		total = Result{}
		for i, stmt := range stmts {
			if err := ctx.Err(); err != nil {
				return err
			}
			res, err := r.Exec(ctx, stmt, per[i]...)
			if err != nil {
				return fmt.Errorf("statement %d of %d: %w", i+1, len(stmts), err)
			}
			total.RowsAffected += res.RowsAffected
			if res.LastInsertID != 0 {
				total.LastInsertID = res.LastInsertID
			}
		}
		return nil
	})
	if err != nil {
		return Result{}, err
	}
	return total, nil
}

func runScriptQuery(ctx context.Context, r stmtRunner, stmts []string, args []any) (*Rows, error) {
	if len(stmts) == 0 {
		return &Rows{}, nil
	}
	per, err := scriptArgs(stmts, args)
	if err != nil {
		return nil, err
	}
	var rows *Rows
	err = runAtomically(ctx, r, stmts, func(r stmtRunner) error {
		for i, stmt := range stmts[:len(stmts)-1] {
			if _, err := r.Exec(ctx, stmt, per[i]...); err != nil {
				return fmt.Errorf("statement %d of %d: %w", i+1, len(stmts), err)
			}
		}
		last := len(stmts) - 1
		var err error
		rows, err = r.Query(ctx, stmts[last], per[last]...)
		if err != nil {
			return fmt.Errorf("statement %d of %d: %w", last+1, len(stmts), err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func scriptDB(r stmtRunner) *DB {
	switch x := r.(type) {
	case *DB:
		return x
	case *Tx:
		return x.db
	}
	return &DB{}
}

// writeCount counts the statements that change data.
func writeCount(stmts []string) int {
	n := 0
	for _, st := range stmts {
		if statementKind(st) != "read" {
			n++
		}
	}
	return n
}
