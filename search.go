package cqlite

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/oarkflow/cqlite/internal/vector"
)

// Search functions for hybrid (keyword + vector + filter) queries:
//
//	SELECT name, hybrid_score(text_score(description, :q), similarity(embedding, :v), 0.4, 0.6) AS score
//	FROM products WHERE price < 2000 ORDER BY score DESC LIMIT 20
//
//	text_score(text, query)        keyword relevance in [0, 1): the average, over
//	                               the query's words, of tf/(tf+1) for that word
//	similarity(a, b)               cosine similarity of two vectors (JSON arrays)
//	hybrid_score(s1, s2[, w1, w2]) weighted mean of two normalised scores
//	fuzzy_match(text, word, k)     1 when some word of text is within k edits of word
//	levenshtein(a, b)              edit distance
//
// These are scalar functions, so they compose with every other filter, join
// and index the engine already has.
//
// The hot paths scan ASCII text in place (no lower-casing copy, no token
// slice, no term-frequency map, no []rune conversion, stack DP rows) and
// parse vectors streaming. Anything non-ASCII or otherwise outside the fast
// path falls back to the original Unicode implementation below, unchanged.

func init() {
	RegisterFunction("text_score", fnTextScore)
	RegisterFunction("similarity", fnSimilarity)
	RegisterFunction("hybrid_score", fnHybridScore)
	RegisterFunction("fuzzy_match", fnFuzzyMatch)
	RegisterFunction("levenshtein", fnLevenshtein)
}

// Typed search API.
//
// The SQL scalar functions above return any, so every row pays for an
// argument slice in the evaluator, boxing the float64 result, and
// re-boxing it in normalizeSQLiteFloat: measured 4 allocs/row for
// SELECT id, text_score(...) / similarity(...) over 5k rows, of which
// only the result boxing is inherent to a []any result row. The typed
// entry points below compute the identical scores with no per-row
// allocation, and the batch forms parse the query (words or vector)
// once instead of once per row. Use them when scanning rows in Go;
// use the SQL functions when the score must compose inside a query.
//
// TextScore is text_score(text, query): keyword relevance in [0, 1).
// An empty query (no words) scores 0, as in SQL.
func TextScore(text, query string) float64 {
	if v, ok := textScoreASCII(text, query); ok {
		return v
	}
	return textScoreGeneral(text, query)
}

// TextScores scores every text against query, reusing dst when it has
// capacity. The query's words are split once for the whole batch.
func TextScores(dst []float64, texts []string, query string) []float64 {
	dst = dst[:0]
	if isASCII(query) {
		if qlo, qhi, nq, ok := splitQueryWords(query); ok {
			for _, text := range texts {
				if isASCII(text) {
					dst = append(dst, textScoreASCIIQ(text, query, qlo, qhi, nq))
				} else {
					dst = append(dst, textScoreGeneral(text, query))
				}
			}
			return dst
		}
	}
	for _, text := range texts {
		dst = append(dst, TextScore(text, query))
	}
	return dst
}

// Similarity is similarity(a, b): cosine similarity of two vectors in
// JSON-array text form, with the same errors as the SQL function.
func Similarity(a, b string) (float64, error) {
	return similarityText(a, b)
}

// Similarities scores every vector against query, reusing dst when it
// has capacity. The query vector is parsed once (after the first
// vector, so a malformed first vector reports its own error first,
// matching per-row SQL evaluation). On error dst holds the scores
// computed before the failing vector.
func Similarities(dst []float64, vectors []string, query string) ([]float64, error) {
	dst = dst[:0]
	var qbuf [64]float32
	var qv []float32
	var qNorm float64
	var vbuf [64]float32
	for _, text := range vectors {
		va, err := parseVectorInto(text, vbuf[:0])
		if err != nil {
			return dst, err
		}
		if qv == nil {
			if qv, err = parseVectorInto(query, qbuf[:0]); err != nil {
				return dst, err
			}
			for _, x := range qv {
				qNorm += float64(x) * float64(x)
			}
		}
		if len(va) != len(qv) {
			return dst, fmt.Errorf("%w: %d vs %d", vector.ErrDimensionMismatch, len(va), len(qv))
		}
		var dot, na float64
		for i, x := range va {
			na += float64(x) * float64(x)
			dot += float64(x) * float64(qv[i])
		}
		if na == 0 || qNorm == 0 {
			return dst, fmt.Errorf("%w: cosine of zero vector", vector.ErrInvalidVector)
		}
		dst = append(dst, cosineFromDot(dot, na, qNorm))
	}
	return dst, nil
}

// FuzzyMatch is fuzzy_match(text, word, maxEdits) == 1: some word of
// text is within maxEdits edits of word (case-insensitive).
func FuzzyMatch(text, word string, maxEdits int) bool {
	if v, ok := fuzzyASCII(text, word, maxEdits); ok {
		return v == 1
	}
	target := strings.ToLower(word)
	for _, w := range words(text) {
		if abs(len(w)-len(target)) <= maxEdits && levenshtein(w, target) <= maxEdits {
			return true
		}
	}
	return false
}

// Levenshtein is levenshtein(a, b): case-insensitive edit distance.
func Levenshtein(a, b string) int {
	if isASCII(a) && isASCII(b) {
		return levenshteinASCII(a, b)
	}
	return levenshtein(strings.ToLower(a), strings.ToLower(b))
}

func words(s string) []string {
	return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
}

func textOf(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	}
	return stringifySQL(v)
}

func isASCII[T string | []byte](s T) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

func isWordByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

func lowerByte(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c + ('a' - 'A')
	}
	return c
}

// equalFoldASCII compares two ASCII byte strings case-insensitively.
func equalFoldASCII[T, U string | []byte](a T, b U) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		if lowerByte(a[i]) != lowerByte(b[i]) {
			return false
		}
	}
	return true
}

func fnTextScore(args []any) (any, error) {
	if len(args) != 2 {
		return nil, errors.New("text_score expects (text, query)")
	}
	if args[0] == nil || args[1] == nil {
		return nil, nil
	}
	// Fast path: count only the query's words while scanning the text once.
	// For pure ASCII this is exactly words()/ToLower semantics: word bytes
	// are [A-Za-z0-9] and folding is A-Z -> a-z.
	switch text := args[0].(type) {
	case string:
		switch query := args[1].(type) {
		case string:
			if v, ok := textScoreASCII(text, query); ok {
				return v, nil
			}
		case []byte:
			if v, ok := textScoreASCII(text, query); ok {
				return v, nil
			}
		}
	case []byte:
		switch query := args[1].(type) {
		case string:
			if v, ok := textScoreASCII(text, query); ok {
				return v, nil
			}
		case []byte:
			if v, ok := textScoreASCII(text, query); ok {
				return v, nil
			}
		}
	}
	return textScoreGeneral(textOf(args[0]), textOf(args[1])), nil
}

// textScoreGeneral is the Unicode text_score: term frequencies over
// lower-cased words. The ASCII fast path above matches it exactly for
// pure-ASCII input.
func textScoreGeneral(text, query string) float64 {
	tf := map[string]int{}
	for _, w := range words(text) {
		tf[w]++
	}
	q := words(query)
	if len(q) == 0 {
		return 0
	}
	sum := 0.0
	for _, w := range q {
		n := float64(tf[w])
		sum += n / (n + 1)
	}
	return sum / float64(len(q))
}

// splitQueryWords locates the query's words as offsets into query.
// ok=false when there are more words than the stack table holds.
func splitQueryWords[T string | []byte](query T) (qlo, qhi [16]int, nq int, ok bool) {
	for i := 0; i < len(query); {
		if !isWordByte(query[i]) {
			i++
			continue
		}
		j := i + 1
		for j < len(query) && isWordByte(query[j]) {
			j++
		}
		if nq == len(qlo) {
			return qlo, qhi, 0, false
		}
		qlo[nq], qhi[nq] = i, j
		nq++
		i = j
	}
	return qlo, qhi, nq, true
}

// textScoreASCIIQ scans text once counting only the query's words.
// Both inputs must be pure ASCII (checked by the caller).
func textScoreASCIIQ[T, U string | []byte](text T, query U, qlo, qhi [16]int, nq int) float64 {
	if nq == 0 {
		return 0
	}
	var counts [16]int
	for i := 0; i < len(text); {
		if !isWordByte(text[i]) {
			i++
			continue
		}
		j := i + 1
		for j < len(text) && isWordByte(text[j]) {
			j++
		}
		tok := text[i:j]
		for q := 0; q < nq; q++ {
			if equalFoldASCII(tok, query[qlo[q]:qhi[q]]) {
				counts[q]++
			}
		}
		i = j
	}
	sum := 0.0
	for q := 0; q < nq; q++ {
		n := float64(counts[q])
		sum += n / (n + 1)
	}
	return sum / float64(nq)
}

// textScoreASCII returns ok=false when the input is not pure ASCII or the
// query has more words than the stack table holds; the caller then runs the
// general implementation.
func textScoreASCII[T, U string | []byte](text T, query U) (float64, bool) {
	if !isASCII(text) || !isASCII(query) {
		return 0, false
	}
	qlo, qhi, nq, ok := splitQueryWords(query)
	if !ok {
		return 0, false
	}
	return textScoreASCIIQ(text, query, qlo, qhi, nq), true
}

func fnSimilarity(args []any) (any, error) {
	if len(args) != 2 {
		return nil, errors.New("similarity expects (vector, vector)")
	}
	if args[0] == nil || args[1] == nil {
		return nil, nil
	}
	a, aok := args[0].(string)
	b, bok := args[1].(string)
	if aok && bok {
		return similarityText(a, b)
	}
	v, err := callScalarFunc("vector_distance_cosine", args)
	if err != nil || v == nil {
		return v, err
	}
	return 1 - toFloat(v), nil
}

// similarityText is vector.Parse + CosineDistance without materialising
// either vector on the heap: the first is held in a stack buffer (heap
// only past 64 dimensions), the second is accumulated while parsing.
// Parse errors, dimension/empty/zero-vector errors and float32 rounding
// match internal/vector exactly.
func similarityText(a, b string) (float64, error) {
	var buf [64]float32
	va, err := parseVectorInto(a, buf[:0])
	if err != nil {
		return 0, err
	}
	var na float64
	for _, x := range va {
		na += float64(x) * float64(x)
	}
	dot, nb, nbCount, err := parseVectorDot(b, va)
	if err != nil {
		return 0, err
	}
	if len(va) != nbCount {
		return 0, fmt.Errorf("%w: %d vs %d", vector.ErrDimensionMismatch, len(va), nbCount)
	}
	if na == 0 || nb == 0 {
		return 0, fmt.Errorf("%w: cosine of zero vector", vector.ErrInvalidVector)
	}
	return cosineFromDot(dot, na, nb), nil
}

// cosineFromDot applies the float32 round-trips of
// CosineSimilarity/CosineDistance and the 1-distance of the original
// implementation, so typed and SQL scores are bit-identical.
func cosineFromDot(dot, na, nb float64) float64 {
	s := dot / math.Sqrt(na*nb)
	if s > 1 {
		s = 1
	} else if s < -1 {
		s = -1
	}
	return 1 - float64(float32(1-float32(s)))
}

// vectorInner validates the [..] framing exactly as vector.Parse does
// and returns the trimmed interior.
func vectorInner(s string) (string, error) {
	s = strings.TrimSpace(s)
	if len(s) < 2 || s[0] != '[' || s[len(s)-1] != ']' {
		return "", fmt.Errorf("%w: expected [..] array", vector.ErrInvalidVector)
	}
	inner := strings.TrimSpace(s[1 : len(s)-1])
	if inner == "" {
		return "", vector.ErrEmptyVector
	}
	return inner, nil
}

// parseVectorInto mirrors vector.Parse, appending components to buf
// (reused across rows by the batch path; heap only past its capacity).
func parseVectorInto(s string, buf []float32) ([]float32, error) {
	inner, err := vectorInner(s)
	if err != nil {
		return buf, err
	}
	for {
		part := inner
		if i := strings.IndexByte(inner, ','); i >= 0 {
			part, inner = inner[:i], inner[i+1:]
			f, err := parseVectorComponent(strings.TrimSpace(part))
			if err != nil {
				return buf, err
			}
			buf = append(buf, f)
			continue
		}
		f, err := parseVectorComponent(strings.TrimSpace(part))
		if err != nil {
			return buf, err
		}
		return append(buf, f), nil
	}
}

// parseVectorDot parses s like parseVectorInto but accumulates the dot
// product with va and the squared norm instead of storing components.
func parseVectorDot(s string, va []float32) (dot, nb float64, n int, err error) {
	inner, err := vectorInner(s)
	if err != nil {
		return 0, 0, 0, err
	}
	for {
		part := inner
		last := true
		if i := strings.IndexByte(inner, ','); i >= 0 {
			part, inner, last = inner[:i], inner[i+1:], false
		}
		f, err := parseVectorComponent(strings.TrimSpace(part))
		if err != nil {
			return 0, 0, 0, err
		}
		nb += float64(f) * float64(f)
		if n < len(va) {
			dot += float64(va[n]) * float64(f)
		}
		n++
		if last {
			return dot, nb, n, nil
		}
	}
}

func parseVectorComponent(p string) (float32, error) {
	if p == "" {
		return 0, fmt.Errorf("%w: empty component", vector.ErrInvalidVector)
	}
	f, err := strconv.ParseFloat(p, 32)
	if err != nil {
		return 0, fmt.Errorf("%w: %q", vector.ErrInvalidVector, p)
	}
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, fmt.Errorf("%w: non-finite component", vector.ErrInvalidVector)
	}
	return float32(f), nil
}

func fnHybridScore(args []any) (any, error) {
	if len(args) != 2 && len(args) != 4 {
		return nil, errors.New("hybrid_score expects (s1, s2) or (s1, s2, w1, w2)")
	}
	if args[0] == nil && args[1] == nil {
		return nil, nil
	}
	w1, w2 := 1.0, 1.0
	if len(args) == 4 {
		w1, w2 = toFloat(args[2]), toFloat(args[3])
	}
	if w1 < 0 || w2 < 0 || w1+w2 == 0 {
		return nil, errors.New("hybrid_score weights must be non-negative and not both zero")
	}
	// A missing score counts as zero relevance for that signal.
	return (w1*toFloat(args[0]) + w2*toFloat(args[1])) / (w1 + w2), nil
}

// levenshteinRunes is the edit distance of two rune slices, reusing two DP
// rows (stack buffers supplied by the caller when they fit).
func levenshteinRunes(ra, rb []rune, prev, cur []int) int {
	if len(rb) > len(ra) { // fewer columns: same distance
		ra, rb = rb, ra
	}
	prev, cur = prev[:len(rb)+1], cur[:len(rb)+1]
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(ra); i++ {
		cur[0] = i
		for j := 1; j <= len(rb); j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			cur[j] = min3(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}
		prev, cur = cur, prev
	}
	return prev[len(rb)]
}

func min3(a, b, c int) int {
	if b < a {
		a = b
	}
	if c < a {
		a = c
	}
	return a
}

func levenshtein(a, b string) int {
	var raBuf, rbBuf [128]rune
	ra := decodeRunes(a, raBuf[:0])
	rb := decodeRunes(b, rbBuf[:0])
	n := min(len(ra), len(rb)) + 1
	var prevBuf, curBuf [129]int
	prev, cur := prevBuf[:], curBuf[:]
	if n > len(prevBuf) {
		prev, cur = make([]int, n), make([]int, n)
	}
	return levenshteinRunes(ra, rb, prev, cur)
}

func decodeRunes(s string, buf []rune) []rune {
	for len(s) > 0 {
		r, size := utf8.DecodeRuneInString(s)
		buf = append(buf, r)
		s = s[size:]
	}
	return buf
}

func fnLevenshtein(args []any) (any, error) {
	if len(args) != 2 {
		return nil, errors.New("levenshtein expects (a, b)")
	}
	if args[0] == nil || args[1] == nil {
		return nil, nil
	}
	if a, ok := args[0].(string); ok {
		if b, ok := args[1].(string); ok && isASCII(a) && isASCII(b) {
			return int64(levenshteinASCII(a, b)), nil
		}
	}
	return int64(levenshtein(strings.ToLower(textOf(args[0])), strings.ToLower(textOf(args[1])))), nil
}

// levenshteinASCII is the edit distance of two ASCII strings folded to
// lower case on the fly (strings.ToLower semantics for ASCII).
func levenshteinASCII[T, U string | []byte](a T, b U) int {
	if len(b) > len(a) {
		// Swap through the generic parameters by recursing once.
		return levenshteinASCII(b, a)
	}
	var prevBuf, curBuf [129]int
	prev, cur := prevBuf[:], curBuf[:]
	if len(b)+1 > len(prevBuf) {
		prev, cur = make([]int, len(b)+1), make([]int, len(b)+1)
	}
	prev, cur = prev[:len(b)+1], cur[:len(b)+1]
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		cur[0] = i
		ca := lowerByte(a[i-1])
		for j := 1; j <= len(b); j++ {
			cost := 1
			if ca == lowerByte(b[j-1]) {
				cost = 0
			}
			cur[j] = min3(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}
		prev, cur = cur, prev
	}
	return prev[len(b)]
}

// levWithinASCII reports whether the folded edit distance of a and b is at
// most k, abandoning a DP row whose minimum already exceeds k.
func levWithinASCII[T, U string | []byte](a T, b U, k int) bool {
	if abs(len(a)-len(b)) > k {
		return false
	}
	if len(b) > len(a) {
		return levWithinASCII(b, a, k)
	}
	var prevBuf, curBuf [129]int
	prev, cur := prevBuf[:], curBuf[:]
	if len(b)+1 > len(prevBuf) {
		prev, cur = make([]int, len(b)+1), make([]int, len(b)+1)
	}
	prev, cur = prev[:len(b)+1], cur[:len(b)+1]
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		cur[0] = i
		rowMin := i
		ca := lowerByte(a[i-1])
		for j := 1; j <= len(b); j++ {
			cost := 1
			if ca == lowerByte(b[j-1]) {
				cost = 0
			}
			cur[j] = min3(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
			if cur[j] < rowMin {
				rowMin = cur[j]
			}
		}
		if rowMin > k {
			return false
		}
		prev, cur = cur, prev
	}
	return prev[len(b)] <= k
}

func fnFuzzyMatch(args []any) (any, error) {
	if len(args) != 3 {
		return nil, errors.New("fuzzy_match expects (text, word, max_edits)")
	}
	if args[0] == nil || args[1] == nil {
		return nil, nil
	}
	k := int(toInt64(args[2]))
	if text, ok := args[0].(string); ok {
		if target, ok := args[1].(string); ok {
			if v, ok := fuzzyASCII(text, target, k); ok {
				return v, nil
			}
		}
	}
	target := strings.ToLower(textOf(args[1]))
	for _, w := range words(textOf(args[0])) {
		if abs(len(w)-len(target)) <= k && levenshtein(w, target) <= k {
			return int64(1), nil
		}
	}
	return int64(0), nil
}

// fuzzyASCII scans the text's words in place. ok=false means non-ASCII
// input: the caller runs the general implementation.
func fuzzyASCII(text, target string, k int) (int64, bool) {
	if !isASCII(text) || !isASCII(target) {
		return 0, false
	}
	if k < 0 {
		return 0, true
	}
	for i := 0; i < len(text); {
		if !isWordByte(text[i]) {
			i++
			continue
		}
		j := i + 1
		for j < len(text) && isWordByte(text[j]) {
			j++
		}
		if levWithinASCII(text[i:j], target, k) {
			return 1, true
		}
		i = j
	}
	return 0, true
}

func abs(n int) int {
	if n < 0 {
		return -n
	}
	return n
}
