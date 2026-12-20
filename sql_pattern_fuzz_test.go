package cqlite

import (
	"math/rand"
	"testing"
	"unicode/utf8"
)

// Reference matchers: obviously-correct exponential recursion, used only on
// short inputs to cross-check the linear-time implementations.

func foldASCII(r rune) rune {
	if r >= 'A' && r <= 'Z' {
		return r + 32
	}
	return r
}

func refLike(p, s []rune, esc rune) bool {
	if len(p) == 0 {
		return len(s) == 0
	}
	if esc != 0 && p[0] == esc && len(p) >= 2 {
		return len(s) > 0 && foldASCII(p[1]) == foldASCII(s[0]) && refLike(p[2:], s[1:], esc)
	}
	switch p[0] {
	case '%':
		for i := 0; i <= len(s); i++ {
			if refLike(p[1:], s[i:], esc) {
				return true
			}
		}
		return false
	case '_':
		return len(s) > 0 && refLike(p[1:], s[1:], esc)
	}
	return len(s) > 0 && foldASCII(p[0]) == foldASCII(s[0]) && refLike(p[1:], s[1:], esc)
}

// refGlob follows SQLite's GLOB: * ? [set] [^set], ranges, ']' first in a set
// is literal, and an unterminated '[' never matches.
func refGlob(p, s []rune) bool {
	if len(p) == 0 {
		return len(s) == 0
	}
	switch p[0] {
	case '*':
		for i := 0; i <= len(s); i++ {
			if refGlob(p[1:], s[i:]) {
				return true
			}
		}
		return false
	case '?':
		return len(s) > 0 && refGlob(p[1:], s[1:])
	case '[':
		if len(s) == 0 {
			return false
		}
		matched, next, ok := globClass(p, 0, s[0])
		return ok && matched && refGlob(p[next:], s[1:])
	}
	return len(s) > 0 && p[0] == s[0] && refGlob(p[1:], s[1:])
}

func randString(r *rand.Rand, alphabet []rune, max int) string {
	out := make([]rune, r.Intn(max+1))
	for i := range out {
		out[i] = alphabet[r.Intn(len(alphabet))]
	}
	return string(out)
}

func TestLikeGlobMatchReference(t *testing.T) {
	r := rand.New(rand.NewSource(42))
	likeAlpha := []rune("abAB%_\\é")
	textAlpha := []rune("abAB%_\\éz")
	globAlpha := []rune("ab*?[]^-!")
	for i := 0; i < 300000; i++ {
		pat, txt := randString(r, likeAlpha, 7), randString(r, textAlpha, 8)
		esc := []rune{0, '\\'}[r.Intn(2)]
		if got, want := matchLike(pat, txt, esc), refLike([]rune(pat), []rune(txt), esc); got != want {
			t.Fatalf("LIKE %q ESCAPE %q on %q: got %v want %v", pat, esc, txt, got, want)
		}
		gp, gt := randString(r, globAlpha, 7), randString(r, []rune("ab]^-!["), 7)
		if got, want := matchGlob(gp, gt), refGlob([]rune(gp), []rune(gt)); got != want {
			t.Fatalf("GLOB %q on %q: got %v want %v", gp, gt, got, want)
		}
	}
}

func FuzzLikeGlobNoPanic(f *testing.F) {
	f.Add("a%b", "aXb", byte('\\'))
	f.Add("[a-", "a", byte(0))
	f.Fuzz(func(t *testing.T, pat, txt string, esc byte) {
		if !utf8.ValidString(pat) || !utf8.ValidString(txt) || len(pat) > 40 || len(txt) > 40 {
			return
		}
		_ = matchLike(pat, txt, rune(esc))
		_ = matchGlob(pat, txt)
		if _, err := matchPattern(0, false, txt, pat, rune(esc)); err != nil {
			t.Fatal(err)
		}
	})
}
