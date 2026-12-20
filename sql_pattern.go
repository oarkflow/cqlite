package cqlite

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
)

// ---- pattern matching -------------------------------------------------------
//
//	LIKE / NOT LIKE [ESCAPE]   SQL wildcards % and _; ASCII case-insensitive
//	                           (as SQLite), character-aware, linear time
//	GLOB                       case-sensitive * ? [...], linear time
//	REGEXP / ~                 RE2 regular expression, unanchored
//	~* / !~ / !~*              case-insensitive / negated forms
//	ILIKE                      Unicode case-insensitive LIKE
//	SIMILAR TO                 SQL regular expression, matches the whole value
//	regexp(pattern, text)      function form of REGEXP
//	ilike(pattern, text [, esc])
//
// Regular expressions use Go's RE2 engine: guaranteed linear time, no
// backreferences or lookaround.

// maxRegexpCache bounds the compiled-pattern cache.
const maxRegexpCache = 512

var (
	regexpCache   sync.Map // "c:"/"i:" + pattern -> *regexp.Regexp
	regexpCacheMu sync.Mutex
	regexpCacheN  int
)

func compileRegexp(pattern string, caseInsensitive bool) (*regexp.Regexp, error) {
	key := "c:" + pattern
	if caseInsensitive {
		key = "i:" + pattern
	}
	if v, ok := regexpCache.Load(key); ok {
		return v.(*regexp.Regexp), nil
	}
	src := pattern
	if caseInsensitive {
		src = "(?i)" + pattern
	}
	re, err := regexp.Compile(src)
	if err != nil {
		return nil, fmt.Errorf("invalid regular expression %q: %v", pattern, err)
	}
	regexpCacheMu.Lock()
	if regexpCacheN >= maxRegexpCache {
		regexpCache.Range(func(k, _ any) bool { regexpCache.Delete(k); return true })
		regexpCacheN = 0
	}
	regexpCache.Store(key, re)
	regexpCacheN++
	regexpCacheMu.Unlock()
	return re, nil
}

// similarToRegexp converts a SQL SIMILAR TO pattern to an anchored RE2 source:
// % -> .*, _ -> ., | * + ? ( ) [ ] { } keep their regex meaning, and the escape
// character (default none) makes the next character literal.
func similarToRegexp(pattern string, escape rune) string {
	var b strings.Builder
	b.WriteString(`^(?s:`)
	rs := []rune(pattern)
	for i := 0; i < len(rs); i++ {
		c := rs[i]
		switch {
		case escape != 0 && c == escape && i+1 < len(rs):
			i++
			b.WriteString(regexp.QuoteMeta(string(rs[i])))
		case c == '%':
			b.WriteString(".*")
		case c == '_':
			b.WriteString(".")
		case strings.ContainsRune("|*+?()[]{}", c):
			b.WriteRune(c)
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	b.WriteString(`)$`)
	return b.String()
}

// matchPattern evaluates one LikeExpr-style test (before NOT is applied).
func matchPattern(mode ast.LikeMode, glob bool, value, pattern string, escape rune) (bool, error) {
	switch mode {
	case ast.LikeRegexp, ast.LikeRegexpCI:
		re, err := compileRegexp(pattern, mode == ast.LikeRegexpCI)
		if err != nil {
			return false, err
		}
		return re.MatchString(value), nil
	case ast.LikeILike:
		return matchLike(strings.ToLower(pattern), strings.ToLower(value), escape), nil
	case ast.LikeSimilarTo:
		re, err := compileRegexp(similarToRegexp(pattern, escape), false)
		if err != nil {
			return false, err
		}
		return re.MatchString(value), nil
	}
	if glob {
		return matchGlob(pattern, value), nil
	}
	return matchLike(pattern, value, escape), nil
}

func fnRegexp(args []any) (any, error) {
	if len(args) != 2 {
		return nil, errors.New("regexp expects 2 arguments (pattern, text)")
	}
	if args[0] == nil || args[1] == nil {
		return nil, nil
	}
	ok, err := matchPattern(ast.LikeRegexp, false, sqliteText(args[1]), sqliteText(args[0]), 0)
	if err != nil {
		return nil, err
	}
	return sqlBool(ok), nil
}

func fnILike(args []any) (any, error) {
	if len(args) < 2 || len(args) > 3 {
		return nil, errors.New("ilike expects 2 or 3 arguments")
	}
	if args[0] == nil || args[1] == nil {
		return nil, nil
	}
	esc := rune(0)
	if len(args) == 3 && args[2] != nil {
		esc, _ = utf8.DecodeRuneInString(sqliteText(args[2]))
	}
	ok, _ := matchPattern(ast.LikeILike, false, sqliteText(args[1]), sqliteText(args[0]), esc)
	return sqlBool(ok), nil
}

// globMatch implements SQLite GLOB in linear time: a single remembered '*'
// position is retried instead of recursing.
func globMatch(p, t []rune) bool {
	pi, ti := 0, 0
	starP, starT := -1, 0
	for ti < len(t) {
		if pi < len(p) {
			switch p[pi] {
			case '*':
				starP, starT = pi, ti
				pi++
				continue
			case '?':
				pi++
				ti++
				continue
			case '[':
				matched, next, ok := globClass(p, pi, t[ti])
				if !ok {
					return false // an unterminated [ class never matches (as SQLite)
				}
				if matched {
					pi, ti = next, ti+1
					continue
				}
			default:
				if p[pi] == t[ti] {
					pi++
					ti++
					continue
				}
			}
		}
		if starP < 0 {
			return false
		}
		starT++
		pi, ti = starP+1, starT
	}
	for pi < len(p) && p[pi] == '*' {
		pi++
	}
	return pi == len(p)
}

// globClass tests ch against the [...] class starting at p[i]. It returns
// whether it matched, the index after the closing ']', and ok=false when the
// class is unterminated.
func globClass(p []rune, i int, ch rune) (matched bool, next int, ok bool) {
	j := i + 1
	neg := false
	if j < len(p) && p[j] == '^' { // SQLite negates with ^ only
		neg = true
		j++
	}
	first := true
	for j < len(p) && (p[j] != ']' || first) {
		first = false
		if j+2 < len(p) && p[j+1] == '-' && p[j+2] != ']' {
			if ch >= p[j] && ch <= p[j+2] {
				matched = true
			}
			j += 3
			continue
		}
		if p[j] == ch {
			matched = true
		}
		j++
	}
	if j >= len(p) {
		return false, 0, false
	}
	return matched != neg, j + 1, true
}
