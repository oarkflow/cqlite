package sambandha

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/oarkflow/cqlite/internal/stmtsplit"
)

// This file is the transport-neutral request layer used by the network servers
// (HTTP and the binary protocol) and by clients that want one entry point: a
// Request in, a Result out, both plain JSON.

// Request is one call to a Sambandha database.
type Request struct {
	// Statement is one or more statements (';' optional, multi-line allowed).
	Statement string `json:"statement,omitempty"`
	// Params bind :name placeholders; Args bind ? in order.
	Params map[string]any `json:"params,omitempty"`
	Args   []any          `json:"args,omitempty"`
	// Atomic runs all the statements as one transaction (all or nothing).
	// A connection has no transaction of its own, so BEGIN / COMMIT / ROLLBACK
	// are refused: use Atomic instead.
	Atomic bool `json:"atomic,omitempty"`
	// Command asks for something other than a statement: "verify", "stats",
	// "kinds" or "adopted".
	Command string `json:"command,omitempty"`
}

// Do runs a request. It is what a server calls for each remote Sambandha call.
func (d *DB) Do(req Request) (*Result, error) {
	switch strings.ToLower(req.Command) {
	case "":
	case "verify":
		if err := d.Verify(); err != nil {
			return nil, err
		}
		return &Result{Plan: "ok"}, nil
	case "stats":
		st := d.Stats()
		keys := make([]string, 0, len(st))
		for k := range st {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		res := &Result{Columns: []string{"name", "value"}}
		for _, k := range keys {
			res.Rows = append(res.Rows, map[string]any{"name": k, "value": fmt.Sprint(st[k])})
		}
		return res, nil
	case "kinds":
		res := &Result{Columns: []string{"kind", "type", "field", "field_type", "lifecycle", "natural_key"}}
		for _, k := range d.Kinds() {
			typ := "thing"
			if k.Relation {
				typ = "relation"
			}
			for _, f := range k.Fields {
				ft := f.Type
				if f.Array {
					ft += "[]"
				}
				res.Rows = append(res.Rows, map[string]any{"kind": k.Name, "type": typ, "field": f.Name,
					"field_type": ft, "lifecycle": f.Lifecycle, "natural_key": f.NaturalKey})
			}
		}
		return res, nil
	case "adopted":
		res := &Result{Columns: []string{"table"}}
		for _, t := range d.AdoptedTables() {
			res.Rows = append(res.Rows, map[string]any{"table": t})
		}
		return res, nil
	default:
		return nil, fmt.Errorf("unknown command %q (verify, stats, kinds, adopted)", req.Command)
	}

	stmts := stmtsplit.All(req.Statement, stmtsplit.Options{Sambandha: true})
	if len(stmts) == 0 {
		return &Result{}, nil
	}
	args := make([]any, 0, len(req.Args)+1)
	for _, a := range req.Args {
		args = append(args, FromJSON(a))
	}
	if len(req.Params) > 0 {
		args = append(args, FromJSON(req.Params))
	}
	for _, s := range stmts {
		switch stmtsplit.FirstWord(s) {
		case "BEGIN", "COMMIT", "ROLLBACK", "END":
			return nil, fmt.Errorf("%s is not available on a connection (a connection has no transaction of its own); send the statements together with atomic set to run them as one transaction", stmtsplit.FirstWord(s))
		}
	}
	if req.Atomic {
		results, err := d.ExecAtomic(stmts, args...)
		if err != nil {
			return nil, err
		}
		return results[len(results)-1], nil
	}
	var last *Result
	for _, s := range stmts {
		r, err := d.ExecAuto(s, args...)
		if err != nil {
			return nil, err
		}
		last = r
	}
	return last, nil
}

// adoptedWrite matches the statements that write a table: INSERT INTO t, UPDATE t, DELETE FROM t.
var adoptedWrite = regexp.MustCompile("(?is)^\\s*(?:insert\\s+(?:or\\s+\\w+\\s+)?into|update|delete\\s+from)\\s+[\"`\\[]?(\\w+)")

// ExecAuto runs a statement like Exec, except that an INSERT / UPDATE / DELETE
// whose target is a table adopted with ADOPT TABLE (and which is not written in
// Sambandha's own object syntax) goes through ExecSQL, so plain SQL against an
// adopted table is checked against its contracts and mirrored to the source.
func (d *DB) ExecAuto(stmt string, args ...any) (*Result, error) {
	if m := adoptedWrite.FindStringSubmatch(trimLeadingComments(stmt)); m != nil && !strings.Contains(firstStatementLine(stmt), "{") {
		d.mu.RLock()
		adopted := false
		for t := range d.st.Adopted {
			if strings.EqualFold(t, m[1]) {
				adopted = true
				break
			}
		}
		d.mu.RUnlock()
		if adopted {
			return d.ExecSQL(stmt, args...)
		}
	}
	return d.Exec(stmt, args...)
}

func trimLeadingComments(stmt string) string {
	for {
		t := strings.TrimLeft(stmt, " \t\r\n")
		switch {
		case strings.HasPrefix(t, "--"):
			i := strings.IndexByte(t, '\n')
			if i < 0 {
				return ""
			}
			stmt = t[i+1:]
		case strings.HasPrefix(t, "/*"):
			i := strings.Index(t, "*/")
			if i < 0 {
				return ""
			}
			stmt = t[i+2:]
		default:
			return t
		}
	}
}

func firstStatementLine(stmt string) string {
	s := trimLeadingComments(stmt)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

// ExecAtomic runs the statements as one transaction under a single lock: every
// statement takes effect or none does. Positional ? continue across the
// statements. SQL against adopted tables cannot join a transaction.
func (d *DB) ExecAtomic(stmts []string, args ...any) ([]*Result, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	defer d.refreshGuard()
	if d.closed {
		return nil, fmt.Errorf("sambandha: closed")
	}
	if d.inTx {
		return nil, fmt.Errorf("an atomic script cannot start inside a transaction")
	}
	for _, s := range stmts {
		if m := adoptedWrite.FindStringSubmatch(trimLeadingComments(s)); m != nil && !strings.Contains(firstStatementLine(s), "{") {
			for t := range d.st.Adopted {
				if strings.EqualFold(t, m[1]) {
					return nil, fmt.Errorf("SQL against the adopted table %q is checked and mirrored one statement at a time and cannot be part of an atomic script", t)
				}
			}
		}
	}
	if _, err := d.execOneLocked("BEGIN", nil); err != nil {
		return nil, err
	}
	results := make([]*Result, 0, len(stmts))
	pi := 0
	for i, s := range stmts {
		r, err := d.execOneAt(s, args, &pi)
		if err != nil {
			_, _ = d.execOneLocked("ROLLBACK", nil)
			return nil, fmt.Errorf("statement %d: %w", i+1, err)
		}
		results = append(results, r)
	}
	if _, err := d.execOneLocked("COMMIT", nil); err != nil {
		return nil, err
	}
	return results, nil
}

// FromJSON turns a decoded JSON value into the values the engine binds: numbers
// that are whole become int64, other numbers (decoded with UseNumber) become an
// exact Decimal, and maps and slices are converted recursively. Values that did
// not come from JSON pass through unchanged.
func FromJSON(v any) any {
	switch x := v.(type) {
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return n
		}
		return Decimal(x.String())
	case float64:
		return normalize(x)
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = FromJSON(e)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = FromJSON(e)
		}
		return out
	}
	return v
}

// DecodeJSON decodes data into out keeping numbers exact (json.Number), for
// use with FromJSON.
func DecodeJSON(data []byte, out any) error {
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.UseNumber()
	return dec.Decode(out)
}

// ResultFromJSON rebuilds a Result from its JSON form, with whole numbers as
// int64 and other numbers as exact Decimal values.
func ResultFromJSON(data []byte) (*Result, error) {
	var raw struct {
		Rows     []map[string]any `json:"rows"`
		Columns  []string         `json:"columns"`
		Affected int              `json:"affected"`
		Plan     string           `json:"plan"`
	}
	if err := DecodeJSON(data, &raw); err != nil {
		return nil, err
	}
	res := &Result{Columns: raw.Columns, Affected: raw.Affected, Plan: raw.Plan}
	for _, r := range raw.Rows {
		res.Rows = append(res.Rows, FromJSON(r).(map[string]any))
	}
	return res, nil
}
