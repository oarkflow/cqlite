package cqlite

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// statementKind classifies SQL for read-only enforcement, authorizer checks
// and audit logging. It is deliberately conservative: anything unrecognized
// is treated as a write.
func statementKind(query string) string {
	q := strings.TrimSpace(query)
	// Skip leading comments.
	for {
		if strings.HasPrefix(q, "--") {
			if i := strings.IndexByte(q, '\n'); i >= 0 {
				q = strings.TrimSpace(q[i+1:])
				continue
			}
			return "read"
		}
		if strings.HasPrefix(q, "/*") {
			if i := strings.Index(q, "*/"); i >= 0 {
				q = strings.TrimSpace(q[i+2:])
				continue
			}
			return "write"
		}
		break
	}
	word := q
	if i := strings.IndexAny(word, " \t\r\n("); i >= 0 {
		word = word[:i]
	}
	switch strings.ToUpper(word) {
	case "SELECT", "VALUES", "EXPLAIN":
		return "read"
	case "WITH":
		// WITH can precede INSERT/UPDATE/DELETE.
		upper := strings.ToUpper(q)
		{
			for _, kw := range []string{" INSERT ", " UPDATE ", " DELETE ", " REPLACE "} {
				if strings.Contains(upper, kw) {
					return "write"
				}
			}
		}
		return "read"
	case "PRAGMA":
		if strings.Contains(q, "=") {
			return "pragma-write"
		}
		return "read"
	case "CREATE", "DROP", "ALTER":
		return "ddl"
	case "ATTACH", "DETACH":
		return "attach"
	case "VACUUM", "REINDEX", "ANALYZE":
		return "maintenance"
	case "BEGIN", "COMMIT", "END", "ROLLBACK", "SAVEPOINT", "RELEASE":
		return "tx"
	default:
		return "write"
	}
}

func isWriteKind(kind string) bool {
	switch kind {
	case "read", "tx":
		return false
	default:
		return true
	}
}

// guardStatement enforces limits, read-only mode and the authorizer.
// It returns the statement kind for audit use.
func (d *DB) guardStatement(query string, args []any) (string, error) {
	maxSQL := d.opts.MaxSQLBytes
	if maxSQL == 0 {
		maxSQL = 1 << 20
	}
	if len(query) > maxSQL {
		return "", fmt.Errorf("%w: SQL length %d exceeds limit %d", ErrLimitExceeded, len(query), maxSQL)
	}
	maxParams := d.opts.MaxParams
	if maxParams == 0 {
		maxParams = 32766
	}
	if len(args) > maxParams {
		return "", fmt.Errorf("%w: %d parameters exceeds limit %d", ErrLimitExceeded, len(args), maxParams)
	}
	kind := statementKind(query)
	if d.opts.ReadOnly && isWriteKind(kind) {
		return kind, ErrReadOnly
	}
	if d.opts.Authorizer != nil {
		action := kind
		switch kind {
		case "pragma-write":
			action = "pragma"
		case "maintenance":
			action = "vacuum"
		}
		if err := d.opts.Authorizer(action, statementTable(query), query); err != nil {
			return kind, fmt.Errorf("%w: %v", ErrUnauthorized, err)
		}
	}
	return kind, nil
}

// withQueryTimeout applies Options.QueryTimeout when set.
func (d *DB) withQueryTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if d.opts.QueryTimeout > 0 {
		return context.WithTimeout(ctx, d.opts.QueryTimeout)
	}
	return ctx, func() {}
}

// audit records a statement outcome when an audit logger is registered
// (see audit.go: SetAuditLogger). It is a no-op otherwise.
func (d *DB) audit(kind, query string, rowsAffected int64, err error, start time.Time) {
	d.recordStats(query, start)
	if d.auditLogger() == nil {
		return
	}
	ev := AuditEvent{
		Time:         start,
		Action:       kind,
		SQL:          query,
		RowsAffected: rowsAffected,
		Duration:     time.Since(start),
	}
	if err != nil {
		ev.Err = err.Error()
	}
	d.auditEvent(ev)
}

var errResultTooLarge = errors.New("result row limit exceeded")

// enforceResultLimit truncates-checks a materialized result.
func (d *DB) enforceResultLimit(rows *Rows) (*Rows, error) {
	if d.opts.MaxResultRows <= 0 || rows == nil {
		return rows, nil
	}
	n := len(rows.Values)
	if rows.Width > 0 {
		n = len(rows.Flat) / rows.Width
	}
	if n > d.opts.MaxResultRows {
		return nil, fmt.Errorf("%w: %d rows exceeds limit %d", ErrLimitExceeded, n, d.opts.MaxResultRows)
	}
	return rows, nil
}
