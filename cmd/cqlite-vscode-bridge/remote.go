package main

import (
	"context"
	"fmt"
	"os"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/client"
)

// conn is what every schema, query and edit command talks to: a database file the
// bridge opened itself, or a running cqlited reached over TCP or HTTP. The two answer
// the same calls, so a command does not care which it has.
type conn struct {
	db     *cqlite.DB  // set for a local database
	remote client.Conn // set for a remote one
}

// tokenEnv carries a remote server's token to the bridge (never on the command line).
const tokenEnv = "CQLITE_TOKEN"

func (c *conn) isRemote() bool { return c.remote != nil }

// local returns the database file, or an error naming what needs one.
func (c *conn) local(what string) (*cqlite.DB, error) {
	if c.db == nil {
		return nil, fmt.Errorf("%s is not available on a remote connection (%s): it works on the database file", what, c.remote.Target())
	}
	return c.db, nil
}

func (c *conn) Close() error {
	if c.remote != nil {
		return c.remote.Close()
	}
	if c.db != nil {
		return c.db.Close()
	}
	return nil
}

// rowSet is a query result read row by row, whichever side produced it.
type rowSet struct {
	Columns []string
	next    func() ([]any, bool)
}

func (r *rowSet) Next() ([]any, bool) { return r.next() }

func (c *conn) Query(ctx context.Context, sql string, args ...any) (*rowSet, error) {
	if c.remote != nil {
		rows, err := c.remote.Query(ctx, sql, args...)
		if err != nil {
			return nil, err
		}
		i := 0
		return &rowSet{Columns: rows.Columns, next: func() ([]any, bool) {
			if i >= len(rows.Data) {
				return nil, false
			}
			i++
			return rows.Data[i-1], true
		}}, nil
	}
	rows, err := c.db.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return &rowSet{Columns: rows.Columns, next: func() ([]any, bool) {
		row, ok := rows.Next()
		if !ok {
			return nil, false
		}
		out := make([]any, len(row))
		for i, v := range row {
			out[i] = v
		}
		return out, true
	}}, nil
}

func (c *conn) Exec(ctx context.Context, sql string, args ...any) (cqlite.Result, error) {
	if c.remote != nil {
		r, err := c.remote.Exec(ctx, sql, args...)
		return cqlite.Result{RowsAffected: r.RowsAffected, LastInsertID: r.LastInsertID}, err
	}
	return c.db.Exec(ctx, sql, args...)
}

// dialRemote connects to a cqlited. The token comes from the environment.
func dialRemote(target string) (*conn, error) {
	c, err := client.Dial(target, client.Options{Token: os.Getenv(tokenEnv)})
	if err != nil {
		return nil, err
	}
	return &conn{remote: c}, nil
}
