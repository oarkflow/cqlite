// Package stmtsplit finds statement boundaries in SQL and Sambandha text so the
// command-line tools can accept multi-line input.
//
// A statement ends at a ';' that is not inside a string, a quoted identifier, a
// comment, a bracket pair, or a trigger/CASE block, so these stay in one piece:
//
//	SELECT 'a;b' AS s,           -- a ';' in a comment;
//	       /* and ; here */ 1
//	  FROM t;
//	CREATE TRIGGER t1 AFTER INSERT ON a BEGIN
//	  UPDATE b SET n = n + 1;    -- ';' inside BEGIN ... END
//	END;
//
// Sambandha text (Options.Sambandha) may also end without a ';': a declaration
// ("thing X { ... }") ends at its closing brace, a line that begins with a
// statement keyword starts a new statement, and a lone BEGIN/COMMIT/ROLLBACK/
// VERIFY line is a statement of its own. Multi-line queries are therefore
// written naturally, and older ';'-free scripts keep working.
package stmtsplit

import "strings"

// Options selects the dialect.
type Options struct {
	// Sambandha enables the ';'-optional rules and treats '[' as an array
	// bracket instead of an identifier quote.
	Sambandha bool
}

// Next returns the first complete statement in text and what follows it. ok is
// false when text holds no complete statement yet (more input is needed). The
// returned statement is trimmed and has its terminating ';' removed. Text that
// is only whitespace and comments never yields a statement.
func Next(text string, o Options) (stmt, rest string, ok bool) {
	for {
		s, r, found := next(text, o)
		if !found {
			return "", text, false
		}
		if Blank(s) {
			text = r
			continue
		}
		return strings.TrimSpace(s), r, true
	}
}

// All splits a complete script. Unlike Next it also returns a final statement
// that has no terminator, because the end of the script ends it.
func All(text string, o Options) []string {
	var out []string
	for {
		s, r, ok := Next(text, o)
		if !ok {
			break
		}
		out = append(out, s)
		text = r
	}
	if !Blank(text) {
		out = append(out, strings.TrimSpace(text))
	}
	return out
}

// Blank reports whether text holds nothing but whitespace and comments.
func Blank(text string) bool {
	i := 0
	for i < len(text) {
		switch c := text[i]; {
		case c == ' ' || c == '\t' || c == '\r' || c == '\n':
			i++
		case c == '-' && i+1 < len(text) && text[i+1] == '-':
			i = lineEnd(text, i)
		case c == '/' && i+1 < len(text) && text[i+1] == '*':
			i = blockEnd(text, i)
		default:
			return false
		}
	}
	return true
}

// FirstWord returns the upper-cased first word of a statement, skipping
// leading whitespace and comments ("" for a blank statement).
func FirstWord(stmt string) string {
	i := 0
	for i < len(stmt) {
		switch c := stmt[i]; {
		case c == ' ' || c == '\t' || c == '\r' || c == '\n':
			i++
		case c == '-' && i+1 < len(stmt) && stmt[i+1] == '-':
			i = lineEnd(stmt, i)
		case c == '/' && i+1 < len(stmt) && stmt[i+1] == '*':
			i = blockEnd(stmt, i)
		case isWordByte(c):
			j := i
			for j < len(stmt) && isWordByte(stmt[j]) {
				j++
			}
			return strings.ToUpper(stmt[i:j])
		default:
			return ""
		}
	}
	return ""
}

// Words returns the first n word tokens of a statement (upper-cased), skipping
// comments, strings and punctuation. Useful for spotting "INSERT INTO <table>".
func Words(stmt string, n int, o Options) []string {
	var out []string
	scan(stmt, o, func(kind tokenKind, text string, _ int) bool {
		if kind == tokWord {
			out = append(out, strings.ToUpper(text))
		}
		return len(out) < n
	})
	return out
}

// HasWord reports whether the statement contains word (case-insensitive) as a
// whole word outside strings, quoted identifiers and comments.
func HasWord(stmt, word string, o Options) bool {
	found := false
	scan(stmt, o, func(kind tokenKind, text string, _ int) bool {
		if kind == tokWord && strings.EqualFold(text, word) {
			found = true
			return false
		}
		return true
	})
	return found
}

// NamedParams returns the distinct :name placeholders of a statement, in order
// of first use, ignoring those inside strings and comments. For SQL a "::" is a
// cast, not a placeholder; Sambandha allows the "{code::code}" shorthand.
func NamedParams(stmt string, o Options) []string {
	var names []string
	seen := map[string]bool{}
	prevColon := false // the previous byte was a ':' (so this one may be a '::' cast)
	i := 0
	for i < len(stmt) {
		c := stmt[i]
		switch {
		case c == '\'' || c == '"' || c == '`':
			i = quoteEnd(stmt, i)
		case c == '[' && !o.Sambandha:
			i = bracketEnd(stmt, i)
		case c == '-' && i+1 < len(stmt) && stmt[i+1] == '-':
			i = lineEnd(stmt, i)
		case c == '/' && i+1 < len(stmt) && stmt[i+1] == '*':
			i = blockEnd(stmt, i)
		case c == ':':
			j := i + 1
			if j < len(stmt) && (isWordByte(stmt[j]) && !(stmt[j] >= '0' && stmt[j] <= '9')) {
				if !(prevColon && !o.Sambandha) {
					k := j
					for k < len(stmt) && isWordByte(stmt[k]) {
						k++
					}
					if name := stmt[j:k]; !seen[name] {
						seen[name] = true
						names = append(names, name)
					}
					i, prevColon = k, false
					continue
				}
			}
			prevColon = true
			i++
			continue
		default:
			i++
		}
		prevColon = false
	}
	return names
}

// HasNamedPlaceholder reports whether a SQL statement uses a named parameter
// (:name, @name or $name; a numbered $1 and a "::" cast do not count), ignoring
// strings, quoted names and comments. It tells a caller whether a map or struct
// argument is meant as a source of named values or as a positional value.
func HasNamedPlaceholder(stmt string) bool {
	i := 0
	for i < len(stmt) {
		c := stmt[i]
		switch {
		case c == '\'' || c == '"' || c == '`':
			i = quoteEnd(stmt, i)
		case c == '[':
			i = bracketEnd(stmt, i)
		case c == '-' && i+1 < len(stmt) && stmt[i+1] == '-':
			i = lineEnd(stmt, i)
		case c == '/' && i+1 < len(stmt) && stmt[i+1] == '*':
			i = blockEnd(stmt, i)
		case c == ':' && i+1 < len(stmt) && stmt[i+1] == ':':
			i += 2 // a cast
		case c == ':' || c == '@' || c == '$':
			if i+1 < len(stmt) && isWordByte(stmt[i+1]) && !(stmt[i+1] >= '0' && stmt[i+1] <= '9') {
				return true
			}
			i++
		default:
			i++
		}
	}
	return false
}

// ---------- scanner ----------

type tokenKind int

const (
	tokWord tokenKind = iota
	tokPunct
	tokString
)

// scan walks text calling fn for each word, punctuation byte and string token.
// Comments and whitespace are skipped. fn returns false to stop.
func scan(text string, o Options, fn func(kind tokenKind, text string, pos int) bool) {
	i := 0
	for i < len(text) {
		c := text[i]
		switch {
		case c == ' ' || c == '\t' || c == '\r' || c == '\n':
			i++
		case c == '-' && i+1 < len(text) && text[i+1] == '-':
			i = lineEnd(text, i)
		case c == '/' && i+1 < len(text) && text[i+1] == '*':
			i = blockEnd(text, i)
		case c == '\'' || c == '"' || c == '`':
			j := quoteEnd(text, i)
			if !fn(tokString, text[i:j], i) {
				return
			}
			i = j
		case c == '[' && !o.Sambandha:
			j := bracketEnd(text, i)
			if !fn(tokString, text[i:j], i) {
				return
			}
			i = j
		case isWordByte(c):
			j := i
			for j < len(text) && isWordByte(text[j]) {
				j++
			}
			if !fn(tokWord, text[i:j], i) {
				return
			}
			i = j
		default:
			if !fn(tokPunct, text[i:i+1], i) {
				return
			}
			i++
		}
	}
}

func isWordByte(c byte) bool {
	return c == '_' || c == '$' || c >= 0x80 || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

// lineEnd returns the index just after the newline ending a -- comment at i.
func lineEnd(s string, i int) int {
	for i < len(s) && s[i] != '\n' {
		i++
	}
	return i
}

// blockEnd returns the index just after the */ closing a /* comment at i
// (len(s) when it is unterminated).
func blockEnd(s string, i int) int {
	if j := strings.Index(s[i+2:], "*/"); j >= 0 {
		return i + 2 + j + 2
	}
	return len(s)
}

// quoteEnd returns the index just after the quote opened at i; a doubled quote
// character is an escaped one. An unterminated quote runs to the end.
func quoteEnd(s string, i int) int {
	q := s[i]
	for j := i + 1; j < len(s); j++ {
		if s[j] == q {
			if j+1 < len(s) && s[j+1] == q {
				j++
				continue
			}
			return j + 1
		}
	}
	return len(s)
}

func bracketEnd(s string, i int) int {
	if j := strings.IndexByte(s[i:], ']'); j >= 0 {
		return i + j + 1
	}
	return len(s)
}

var lineStartKeywords = map[string]bool{
	"THING": true, "ENTITY": true, "RELATION": true, "INVARIANT": true,
	"INSERT": true, "UPDATE": true, "DELETE": true, "PURGE": true,
	"SELECT": true, "WITH": true, "EXPLAIN": true, "ADOPT": true, "RELEASE": true,
	"BEGIN": true, "COMMIT": true, "ROLLBACK": true, "VERIFY": true,
}

var bareStatements = map[string]bool{"BEGIN": true, "COMMIT": true, "ROLLBACK": true, "VERIFY": true}

// startsNew reports whether a line beginning with word begins a new Sambandha
// statement, given the first word of the one in progress.
func startsNew(word, first string, mainSelect bool) bool {
	if !lineStartKeywords[word] {
		return false
	}
	switch first {
	case "EXPLAIN": // EXPLAIN SELECT ...
		return false
	case "WITH": // WITH x AS (...) SELECT ...: new statements start only after that SELECT
		return mainSelect
	case "INSERT":
		return word != "SELECT" // INSERT INTO k \n SELECT ...
	}
	return true
}

func next(text string, o Options) (stmt, rest string, ok bool) {
	var (
		depth, block int
		first        string
		isTrigger    bool
		prev         string // the previous word at depth 0
		mainSelect   bool   // a WITH statement has reached the SELECT it feeds
		lineStart    = true
		i            int
	)
	for i < len(text) {
		c := text[i]
		switch {
		case c == '\n':
			lineStart = true
			i++
		case c == ' ' || c == '\t' || c == '\r':
			i++
		case c == '-' && i+1 < len(text) && text[i+1] == '-':
			i = lineEnd(text, i)
		case c == '/' && i+1 < len(text) && text[i+1] == '*':
			i = blockEnd(text, i)
		case c == '\'' || c == '"' || c == '`':
			if first == "" {
				first = "?"
			}
			i, lineStart = quoteEnd(text, i), false
		case c == '[' && !o.Sambandha:
			if first == "" {
				first = "?"
			}
			i, lineStart = bracketEnd(text, i), false
		case isWordByte(c):
			j := i
			for j < len(text) && isWordByte(text[j]) {
				j++
			}
			word := strings.ToUpper(text[i:j])
			// a SELECT after UNION / INTERSECT / EXCEPT [ALL] continues the query, and so
			// does the first SELECT after a WITH clause (the query the WITH feeds)
			continues := word == "SELECT" && (prev == "UNION" || prev == "ALL" || prev == "INTERSECT" || prev == "EXCEPT" ||
				(first == "WITH" && !mainSelect && depth == 0))
			if o.Sambandha && lineStart && first != "" && depth == 0 && block == 0 && !continues && startsNew(word, first, mainSelect) {
				return text[:i], text[i:], true // the previous statement ended without ';'
			}
			if word == "SELECT" && depth == 0 && first == "WITH" {
				mainSelect = true
			}
			if depth == 0 {
				prev = word
			}
			if first == "" {
				first = word
			}
			switch word {
			case "TRIGGER":
				if first == "CREATE" {
					isTrigger = true
				}
			case "CASE":
				block++
			case "BEGIN":
				if isTrigger {
					block++
				}
			case "END":
				if block > 0 {
					block--
				}
			}
			i, lineStart = j, false
		default:
			lineStart = false
			switch c {
			case '(', '{':
				depth++
			case '[': // Sambandha array
				depth++
			case ')', ']':
				if depth > 0 {
					depth--
				}
			case '}':
				if depth > 0 {
					depth--
				}
				if o.Sambandha && depth == 0 && isDeclaration(first) {
					return text[:i+1], text[i+1:], true
				}
			case ';':
				if depth == 0 && block == 0 {
					return text[:i], text[i+1:], true
				}
			}
			if first == "" {
				first = "?"
			}
			i++
		}
	}
	// A lone BEGIN / COMMIT / ROLLBACK / VERIFY line is complete once its line ends.
	if o.Sambandha && strings.HasSuffix(text, "\n") {
		if w := strings.TrimSpace(text); bareStatements[strings.ToUpper(w)] {
			return text, "", true
		}
	}
	return "", text, false
}

func isDeclaration(first string) bool {
	return first == "THING" || first == "ENTITY" || first == "RELATION"
}
