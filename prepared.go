package cqlite

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
)

// Prepared is a parsed, validated statement ready for repeated execution.
// The parse/plan work happens once in Prepare; Exec/Query reuse the cached
// simple-plan classification and placeholder count.
type Prepared struct {
	db       *DB
	query    string
	kind     string
	params   int
	plan     simpleDMLPlan
	planOK   bool
	schemaAt int64
}

// Prepare validates and caches a statement. Syntax errors surface here
// rather than at first execution.
func (d *DB) Prepare(ctx context.Context, query string) (*Prepared, error) {
	if err := d.checkOpen(); err != nil {
		return nil, err
	}
	if _, err := d.guardStatement(query, nil); err != nil {
		return nil, err
	}
	// Validate syntax once (EXPLAIN forces a full parse+plan without
	// executing writes). PRAGMA/tx statements skip validation.
	kind := statementKind(query)
	if kind == "read" || kind == "write" || kind == "ddl" {
		if _, err := d.Query(ctx, "EXPLAIN "+query); err != nil {
			// Some valid statements cannot be EXPLAINed; only reject when
			// the error looks like a syntax error.
			if isSyntaxError(err) {
				return nil, err
			}
		}
	}
	plan, planOK := simplePlan(query)
	d.mu.RLock()
	schemaAt := d.state.Pragmas.SchemaVer
	d.mu.RUnlock()
	return &Prepared{
		db: d, query: query, kind: kind,
		params: countPlaceholders(query), plan: plan, planOK: planOK,
		schemaAt: schemaAt,
	}, nil
}

// NumInput returns the number of ? placeholders.
func (p *Prepared) NumInput() int { return p.params }

// Query executes the prepared statement as a query.
func (p *Prepared) Query(ctx context.Context, args ...any) (*Rows, error) {
	if err := p.checkArgs(args); err != nil {
		return nil, err
	}
	return p.db.Query(ctx, p.query, args...)
}

// Exec executes the prepared statement as a write/DDL.
func (p *Prepared) Exec(ctx context.Context, args ...any) (Result, error) {
	if err := p.checkArgs(args); err != nil {
		return Result{}, err
	}
	return p.db.Exec(ctx, p.query, args...)
}

func (p *Prepared) checkArgs(args []any) error {
	if p.params >= 0 && len(args) != p.params {
		// Named parameters make exact counting unreliable; only enforce
		// when the statement uses positional ? placeholders exclusively.
		if !strings.ContainsAny(p.query, ":@$") {
			return errors.New("prepared statement argument count mismatch")
		}
	}
	return nil
}

func isSyntaxError(err error) bool {
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "syntax") || strings.Contains(msg, "parse") ||
		strings.Contains(msg, "unexpected")
}

// countPlaceholders counts ? placeholders outside strings/comments.
func countPlaceholders(query string) int {
	n, maxIdx := 0, 0
	for i := 0; i < len(query); i++ {
		switch query[i] {
		case '\'':
			i++
			for i < len(query) {
				if query[i] == '\'' {
					if i+1 < len(query) && query[i+1] == '\'' {
						i += 2
						continue
					}
					break
				}
				i++
			}
		case '"', '`':
			quote := query[i]
			i++
			for i < len(query) && query[i] != quote {
				i++
			}
		case '-':
			if i+1 < len(query) && query[i+1] == '-' {
				for i < len(query) && query[i] != '\n' {
					i++
				}
			}
		case '/':
			if i+1 < len(query) && query[i+1] == '*' {
				i += 2
				for i+1 < len(query) && !(query[i] == '*' && query[i+1] == '/') {
					i++
				}
				i++
			}
		case '?':
			// ?NNN names its index; a bare ? takes the next one after the
			// largest used so far (SQLite numbering).
			j := i + 1
			for j < len(query) && query[j] >= '0' && query[j] <= '9' {
				j++
			}
			if j > i+1 {
				if v, err := strconv.Atoi(query[i+1 : j]); err == nil && v > maxIdx {
					maxIdx = v
				}
				i = j - 1
			} else {
				maxIdx++
			}
		}
	}
	_ = n
	return maxIdx
}

// planCache caches simple-plan classification per SQL text.
type planCache struct {
	mu sync.RWMutex
	m  map[string]cachedPlan
}

type cachedPlan struct {
	plan   simpleDMLPlan
	planOK bool
}

func (c *planCache) lookup(query string) (simpleDMLPlan, bool, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.m == nil {
		return simpleDMLPlan{}, false, false
	}
	cp, ok := c.m[query]
	return cp.plan, cp.planOK, ok
}

func (c *planCache) store(query string, plan simpleDMLPlan, planOK bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m == nil {
		c.m = make(map[string]cachedPlan)
	}
	if len(c.m) > 4096 {
		c.m = make(map[string]cachedPlan)
	}
	c.m[query] = cachedPlan{plan: plan, planOK: planOK}
}

// cachedSimplePlan is simplePlan with memoization on the DB.
func (d *DB) cachedSimplePlan(query string) (simpleDMLPlan, bool) {
	if plan, planOK, hit := d.plans.lookup(query); hit {
		return plan, planOK
	}
	plan, planOK := simplePlan(query)
	d.plans.store(query, plan, planOK)
	return plan, planOK
}

// QueryEach streams result rows to fn without the caller materializing the
// full result. Returning an error from fn stops iteration. Rows are
// delivered in chunks internally; fn receives a slice it must not retain.
func (d *DB) QueryEach(ctx context.Context, query string, args []any, fn func(row []any) error) error {
	rows, err := d.Query(ctx, query, args...)
	if err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		row, ok := rows.Next()
		if !ok {
			return nil
		}
		if err := fn(row); err != nil {
			return err
		}
	}
}
