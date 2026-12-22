package shard

import (
	"fmt"
	"strconv"
	"strings"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
)

// normalizeParams rewrites named (:name, @name) and numbered ($1) parameters to
// positional ? placeholders, with the arguments reordered to match, so routing
// can read every value. Statements without them are returned untouched.
func normalizeParams(sql string, args []any) (string, []any, error) {
	// Named parameters start with :, @ or $; without any of those bytes
	// (even inside string literals, which only cause a needless lex) the
	// statement cannot contain one, so skip lexing entirely.
	if !strings.ContainsAny(sql, ":@$") {
		return sql, args, nil
	}
	toks := lexAll(sql)
	has := false
	for _, t := range toks {
		if t.Type == lexer.NAMEDPARAM {
			has = true
			break
		}
	}
	if !has {
		return sql, args, nil // a map or struct here is a positional value (VALUES ?), not a source of names
	}
	// a map or struct binds :name exactly as it does on a single database
	args = cqlite.ExpandNamedSources(args)
	named := map[string]any{}
	var positional []any
	for _, a := range args {
		if na, ok := a.(cqlite.NamedArg); ok {
			named[strings.ToLower(na.Name)] = na.Value
		} else {
			positional = append(positional, a)
		}
	}
	var sb strings.Builder
	var out []any
	last, nextPos := 0, 0
	for _, t := range toks {
		isQ := string(t.Raw) == "?"
		if t.Type != lexer.NAMEDPARAM && !isQ {
			continue
		}
		sb.WriteString(sql[last:t.Pos])
		last = int(t.Pos) + len(t.Raw)
		sb.WriteByte('?')
		if isQ {
			if nextPos >= len(positional) {
				return "", nil, fmt.Errorf("shard: too few arguments")
			}
			out = append(out, positional[nextPos])
			nextPos++
			continue
		}
		name := strings.ToLower(string(t.Raw[1:]))
		if n, err := strconv.Atoi(name); err == nil && t.Raw[0] == '$' {
			if n < 1 || n > len(positional) {
				return "", nil, fmt.Errorf("shard: no argument for $%d", n)
			}
			out = append(out, positional[n-1])
			continue
		}
		v, ok := named[name]
		if !ok {
			return "", nil, fmt.Errorf("shard: no value for parameter %s", t.Raw)
		}
		out = append(out, v)
	}
	sb.WriteString(sql[last:])
	return sb.String(), out, nil
}
