package sambandha

import "strings"

// sqlWriteTargets returns the table names a SQL string may modify, so the
// source guard can tell a write to an adopted table from a read of one. It
// tokenizes the SQL (quotes, comments, schema-qualified names) and handles
// multiple statements. Where it cannot be precise (DDL, WITH ... DML, pragma
// writes, anything unrecognized) it returns every identifier in the
// statement: refusing too much is safe, missing a target is not.
func sqlWriteTargets(sql string) []string {
	var out []string
	for _, st := range splitSQLStatements(lexSQL(sql)) {
		out = append(out, statementTargets(st)...)
	}
	return out
}

type sqlWord struct {
	text   string
	quoted bool // quoted identifier ("x", `x`, [x])
	punct  bool
	str    bool // string literal
}

func lexSQL(s string) []sqlWord {
	var out []sqlWord
	i := 0
	for i < len(s) {
		c := s[i]
		switch {
		case c == ' ' || c == '\t' || c == '\r' || c == '\n':
			i++
		case c == '-' && i+1 < len(s) && s[i+1] == '-':
			for i < len(s) && s[i] != '\n' {
				i++
			}
		case c == '/' && i+1 < len(s) && s[i+1] == '*':
			j := strings.Index(s[i+2:], "*/")
			if j < 0 {
				i = len(s)
			} else {
				i += 2 + j + 2
			}
		case c == '\'':
			j := i + 1
			for j < len(s) {
				if s[j] == '\'' {
					if j+1 < len(s) && s[j+1] == '\'' {
						j += 2
						continue
					}
					break
				}
				j++
			}
			out = append(out, sqlWord{text: s[i+1 : min(j, len(s))], str: true})
			i = j + 1
		case c == '"' || c == '`' || c == '[':
			closer := c
			if c == '[' {
				closer = ']'
			}
			j := i + 1
			var b strings.Builder
			for j < len(s) {
				if s[j] == closer {
					if c != '[' && j+1 < len(s) && s[j+1] == closer {
						b.WriteByte(closer)
						j += 2
						continue
					}
					break
				}
				b.WriteByte(s[j])
				j++
			}
			out = append(out, sqlWord{text: b.String(), quoted: true})
			i = j + 1
		case isWordByte(c):
			j := i
			for j < len(s) && isWordByte(s[j]) {
				j++
			}
			out = append(out, sqlWord{text: s[i:j]})
			i = j
		default:
			out = append(out, sqlWord{text: string(c), punct: true})
			i++
		}
	}
	return out
}

func isWordByte(c byte) bool {
	return c == '_' || c == '$' || c >= 0x80 || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func splitSQLStatements(ws []sqlWord) [][]sqlWord {
	var out [][]sqlWord
	start := 0
	for i, w := range ws {
		if w.punct && w.text == ";" {
			if i > start {
				out = append(out, ws[start:i])
			}
			start = i + 1
		}
	}
	if start < len(ws) {
		out = append(out, ws[start:])
	}
	return out
}

func (w sqlWord) is(kw string) bool {
	return !w.punct && !w.quoted && !w.str && strings.EqualFold(w.text, kw)
}

func (w sqlWord) ident() bool { return !w.punct && !w.str }

// qualifiedName reads name or schema.name starting at i and returns the last
// segment and the index after it.
func qualifiedName(ws []sqlWord, i int) (string, int) {
	if i >= len(ws) || !ws[i].ident() {
		return "", i
	}
	name := ws[i].text
	i++
	for i+1 < len(ws) && ws[i].punct && ws[i].text == "." && ws[i+1].ident() {
		name = ws[i+1].text
		i += 2
	}
	return name, i
}

func allIdents(ws []sqlWord) []string {
	var out []string
	for _, w := range ws {
		if w.ident() {
			out = append(out, w.text)
		}
	}
	return out
}

func statementTargets(ws []sqlWord) []string {
	if len(ws) == 0 {
		return nil
	}
	first := strings.ToUpper(ws[0].text)
	if ws[0].quoted || ws[0].punct || ws[0].str {
		return allIdents(ws)
	}
	switch first {
	case "SELECT", "VALUES", "EXPLAIN", "BEGIN", "COMMIT", "END", "ROLLBACK", "SAVEPOINT", "RELEASE",
		"VACUUM", "REINDEX", "ANALYZE", "ATTACH", "DETACH":
		return nil
	case "INSERT", "REPLACE":
		i := 1
		if i < len(ws) && ws[i].is("OR") {
			i += 2
		}
		if i < len(ws) && ws[i].is("INTO") {
			i++
		}
		if name, _ := qualifiedName(ws, i); name != "" {
			return []string{name}
		}
		return allIdents(ws)
	case "UPDATE":
		i := 1
		if i < len(ws) && ws[i].is("OR") {
			i += 2
		}
		if name, _ := qualifiedName(ws, i); name != "" {
			return []string{name}
		}
		return allIdents(ws)
	case "DELETE":
		if len(ws) > 1 && ws[1].is("FROM") {
			if name, _ := qualifiedName(ws, 2); name != "" {
				return []string{name}
			}
		}
		return allIdents(ws)
	case "WITH":
		for _, w := range ws {
			if w.is("INSERT") || w.is("UPDATE") || w.is("DELETE") || w.is("REPLACE") {
				return allIdents(ws)
			}
		}
		return nil
	case "PRAGMA":
		for _, w := range ws {
			if w.punct && w.text == "=" {
				return allIdents(ws)
			}
		}
		return nil
	}
	// CREATE / DROP / ALTER / anything unrecognized
	return allIdents(ws)
}
