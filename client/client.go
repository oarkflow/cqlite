// Package client connects to a remote cqlited over TCP (the binary protocol) or
// HTTP, and runs SQL and Sambandha on it through one interface.
//
//	c, err := client.Dial("tcp://db.internal:7466", client.Options{Token: token})
//	c, err := client.Dial("https://db.internal:8080", client.Options{Token: token})
//
//	rows, err := c.Query(ctx, "SELECT name FROM users WHERE age > :age", map[string]any{"age": 30})
//	res, err := c.Sambandha(ctx, sambandha.Request{
//	    Statement: "WITH t AS (SELECT ...) SELECT ... FROM t WHERE x > :min",
//	    Params:    map[string]any{"min": 10},
//	})
//
// Both transports bind the same way as the local API: ? from positional values,
// :name from a struct, a string-keyed map, or cqlite.Named / sql.Named. A server answers Sambandha calls only when it was
// started with a Sambandha database.
package client

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/internal/stmtsplit"
	"github.com/oarkflow/cqlite/sambandha"
	"github.com/oarkflow/cqlite/server/binaryproto"
)

// Options configures a connection.
type Options struct {
	// Token is the server's shared token (bearer token over HTTP, auth frame over TCP).
	Token string
	// TLS configures tcps:// and https:// connections (nil = system roots).
	TLS *tls.Config
	// Timeout bounds each HTTP request (0 = 30s). TCP calls follow their context.
	Timeout time.Duration
	// HTTPClient replaces the default HTTP client (for proxies, tests, ...).
	HTTPClient *http.Client
}

// Rows is a materialized query result.
type Rows struct {
	Columns []string
	Data    [][]any
}

// ExecResult is the outcome of a write.
type ExecResult struct {
	RowsAffected int64
	LastInsertID int64
}

// Conn is a connection to a remote server. Methods are safe for concurrent use.
type Conn interface {
	Query(ctx context.Context, sql string, args ...any) (*Rows, error)
	Exec(ctx context.Context, sql string, args ...any) (ExecResult, error)
	// Sambandha runs a Sambandha request; it fails if the server has no Sambandha database.
	Sambandha(ctx context.Context, req sambandha.Request) (*sambandha.Result, error)
	// Transport names the transport in use: "tcp" or "http".
	Transport() string
	// Target is the address the connection was opened with.
	Target() string
	Close() error
}

// ErrUnsupportedScheme is returned for an address that is not tcp, tcps, http or https.
var ErrUnsupportedScheme = errors.New("client: address must be tcp://host:port, tcps://, http:// or https://")

// Dial opens a connection. target is tcp://host:port, tcps://host:port (TLS),
// http://host:port, https://host:port, or a bare host:port (TCP).
func Dial(target string, opts Options) (Conn, error) {
	scheme, rest := "tcp", target
	if i := strings.Index(target, "://"); i >= 0 {
		scheme, rest = strings.ToLower(target[:i]), target[i+3:]
	}
	switch scheme {
	case "tcp", "tcps":
		addr := strings.TrimSuffix(rest, "/")
		var c *binaryproto.Client
		var err error
		if scheme == "tcps" {
			cfg := opts.TLS
			if cfg == nil {
				cfg = &tls.Config{MinVersion: tls.VersionTLS12}
			}
			c, err = binaryproto.DialTLS(addr, opts.Token, cfg)
		} else {
			c, err = binaryproto.Dial(addr, opts.Token)
		}
		if err != nil {
			return nil, fmt.Errorf("client: %s: %w", target, err)
		}
		return &tcpConn{c: c, target: target}, nil
	case "http", "https":
		u, err := url.Parse(scheme + "://" + strings.TrimSuffix(rest, "/"))
		if err != nil || u.Host == "" {
			return nil, fmt.Errorf("client: bad address %q", target)
		}
		hc := opts.HTTPClient
		if hc == nil {
			timeout := opts.Timeout
			if timeout == 0 {
				timeout = 30 * time.Second
			}
			tr := http.DefaultTransport.(*http.Transport).Clone()
			if opts.TLS != nil {
				tr.TLSClientConfig = opts.TLS
			}
			hc = &http.Client{Timeout: timeout, Transport: tr}
		}
		c := &httpConn{base: u.String(), token: opts.Token, hc: hc, target: target}
		if err := c.ping(context.Background()); err != nil {
			return nil, fmt.Errorf("client: %s: %w", target, err)
		}
		return c, nil
	}
	return nil, ErrUnsupportedScheme
}

// bindingArgs prepares arguments for the wire, which carries only positional values
// and named arguments: when the statement uses :name placeholders, a map or struct
// becomes one named argument per key or field (as the local API binds it); otherwise
// the arguments are sent as they are (a map in a positional place is a value).
func bindingArgs(sql string, args []any) []any {
	if len(args) == 0 || !stmtsplit.HasNamedPlaceholder(sql) {
		return args
	}
	return cqlite.ExpandNamedSources(args)
}

// ---------- TCP ----------

type tcpConn struct {
	c      *binaryproto.Client
	target string
}

func (t *tcpConn) Transport() string { return "tcp" }
func (t *tcpConn) Target() string    { return t.target }
func (t *tcpConn) Close() error      { return t.c.Close() }

func (t *tcpConn) Query(ctx context.Context, sql string, args ...any) (*Rows, error) {
	rs, err := t.c.Query(ctx, sql, bindingArgs(sql, args)...)
	if err != nil {
		return nil, err
	}
	return &Rows{Columns: rs.Columns, Data: rs.Rows}, nil
}

func (t *tcpConn) Exec(ctx context.Context, sql string, args ...any) (ExecResult, error) {
	r, err := t.c.Exec(ctx, sql, bindingArgs(sql, args)...)
	return ExecResult{RowsAffected: r.RowsAffected, LastInsertID: r.LastInsertID}, err
}

func (t *tcpConn) Sambandha(ctx context.Context, req sambandha.Request) (*sambandha.Result, error) {
	return t.c.Sambandha(ctx, req)
}
