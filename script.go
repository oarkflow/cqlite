package cqlite

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// Multi-statement scripts.
//
// Exec, Query and their Tx counterparts accept several statements separated by
// semicolons, e.g. CREATE TABLE ...; WITH ... INSERT ...; SELECT ... . Exec runs
// them in order and reports the summed RowsAffected and the last insert id;
// Query runs all but the last with Exec and returns the rows of the last one.
// Statements are split with the same lexer-aware splitter ImportSQL uses, so
// semicolons inside strings, comments and CREATE TRIGGER ... BEGIN ... END
// bodies do not split. Bound parameters are not supported in scripts because
// each statement numbers its own placeholders; run parameterised statements
// one at a time.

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

var errScriptArgs = errors.New("bound parameters are not supported in multi-statement scripts; run parameterised statements one at a time")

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

func runScriptExec(ctx context.Context, r stmtRunner, stmts []string, args []any) (Result, error) {
	if len(args) > 0 {
		return Result{}, errScriptArgs
	}
	var total Result
	for i, stmt := range stmts {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		res, err := r.Exec(ctx, stmt)
		if err != nil {
			return total, fmt.Errorf("statement %d of %d: %w", i+1, len(stmts), err)
		}
		total.RowsAffected += res.RowsAffected
		if res.LastInsertID != 0 {
			total.LastInsertID = res.LastInsertID
		}
	}
	return total, nil
}

func runScriptQuery(ctx context.Context, r stmtRunner, stmts []string, args []any) (*Rows, error) {
	if len(args) > 0 {
		return nil, errScriptArgs
	}
	for i, stmt := range stmts[:maxInt(len(stmts)-1, 0)] {
		if _, err := r.Exec(ctx, stmt); err != nil {
			return nil, fmt.Errorf("statement %d of %d: %w", i+1, len(stmts), err)
		}
	}
	if len(stmts) == 0 {
		return &Rows{}, nil
	}
	return r.Query(ctx, stmts[len(stmts)-1])
}
