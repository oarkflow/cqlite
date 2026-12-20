package cqlite

import (
	"errors"
	"math"
	"strings"
	"unicode"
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

func init() {
	RegisterFunction("text_score", fnTextScore)
	RegisterFunction("similarity", fnSimilarity)
	RegisterFunction("hybrid_score", fnHybridScore)
	RegisterFunction("fuzzy_match", fnFuzzyMatch)
	RegisterFunction("levenshtein", fnLevenshtein)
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

func fnTextScore(args []any) (any, error) {
	if len(args) != 2 {
		return nil, errors.New("text_score expects (text, query)")
	}
	if args[0] == nil || args[1] == nil {
		return nil, nil
	}
	tf := map[string]int{}
	for _, w := range words(textOf(args[0])) {
		tf[w]++
	}
	q := words(textOf(args[1]))
	if len(q) == 0 {
		return float64(0), nil
	}
	sum := 0.0
	for _, w := range q {
		n := float64(tf[w])
		sum += n / (n + 1)
	}
	return sum / float64(len(q)), nil
}

func fnSimilarity(args []any) (any, error) {
	if len(args) != 2 {
		return nil, errors.New("similarity expects (vector, vector)")
	}
	if args[0] == nil || args[1] == nil {
		return nil, nil
	}
	v, err := callScalarFunc("vector_distance_cosine", args)
	if err != nil || v == nil {
		return v, err
	}
	return 1 - toFloat(v), nil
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

func levenshtein(a, b string) int {
	ra, rb := []rune(a), []rune(b)
	prev := make([]int, len(rb)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(ra); i++ {
		cur := make([]int, len(rb)+1)
		cur[0] = i
		for j := 1; j <= len(rb); j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			cur[j] = int(math.Min(float64(prev[j]+1), math.Min(float64(cur[j-1]+1), float64(prev[j-1]+cost))))
		}
		prev = cur
	}
	return prev[len(rb)]
}

func fnLevenshtein(args []any) (any, error) {
	if len(args) != 2 {
		return nil, errors.New("levenshtein expects (a, b)")
	}
	if args[0] == nil || args[1] == nil {
		return nil, nil
	}
	return int64(levenshtein(strings.ToLower(textOf(args[0])), strings.ToLower(textOf(args[1])))), nil
}

func fnFuzzyMatch(args []any) (any, error) {
	if len(args) != 3 {
		return nil, errors.New("fuzzy_match expects (text, word, max_edits)")
	}
	if args[0] == nil || args[1] == nil {
		return nil, nil
	}
	k := int(toInt64(args[2]))
	target := strings.ToLower(textOf(args[1]))
	for _, w := range words(textOf(args[0])) {
		if abs(len(w)-len(target)) <= k && levenshtein(w, target) <= k {
			return int64(1), nil
		}
	}
	return int64(0), nil
}

func abs(n int) int {
	if n < 0 {
		return -n
	}
	return n
}
