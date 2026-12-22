package cqlite

import (
	"math"
	"strconv"

	"github.com/oarkflow/cqlite/internal/catalog"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
)

// Hash joins.
//
// A join whose condition contains `left.col = right.col` used to test every
// pair of rows (and clone a row map per pair to evaluate the condition), so a
// 1,000 x 1,000 join took 1.5 s. The equality conjuncts of the condition now
// index one side by key and each row of the other side probes only the rows
// that share its key. The hash only *narrows* the candidates: every candidate
// pair still goes through the full original predicate, so results, row order
// and outer-join behaviour are exactly those of the nested loop. When the keys
// are not safely hashable (mixed types, non-binary collations, BLOBs, a name
// that resolves on both sides) the nested loop runs as before.

// hashJoinsDisabled turns hash joins off (tests compare both strategies).
var hashJoinsDisabled bool

type equiPair struct {
	left, right string // row-map keys
	lexpr, rexp ast.Expr
}

// equiConjuncts returns the equality conjuncts of expr that compare a column of
// the left row set with a column of the right one.
func equiConjuncts(expr ast.Expr, left, right map[string]any) []equiPair {
	var out []equiPair
	var walk func(e ast.Expr)
	walk = func(e ast.Expr) {
		be, ok := e.(*ast.BinaryExpr)
		if !ok {
			return
		}
		switch be.Op {
		case lexer.AND:
			walk(be.Left)
			walk(be.Right)
		case lexer.EQ:
			a, aok := joinKey(be.Left)
			b, bok := joinKey(be.Right)
			if !aok || !bok {
				return
			}
			_, aL := left[a]
			_, aR := right[a]
			_, bL := left[b]
			_, bR := right[b]
			switch {
			case aL && !aR && bR && !bL:
				out = append(out, equiPair{left: a, right: b, lexpr: be.Left, rexp: be.Right})
			case bL && !bR && aR && !aL:
				out = append(out, equiPair{left: b, right: a, lexpr: be.Right, rexp: be.Left})
			}
		}
	}
	walk(expr)
	return out
}

// joinKey is the row-map key a plain column reference resolves to.
func joinKey(e ast.Expr) (string, bool) {
	switch x := e.(type) {
	case *ast.Ident:
		return catalog.Normalize(x.Unquoted), true
	case *ast.QualifiedIdent:
		if n := len(x.Parts); n >= 2 {
			return catalog.Normalize(x.Parts[n-2].Unquoted) + "." + catalog.Normalize(x.Parts[n-1].Unquoted), true
		}
	}
	return "", false
}

// hashKeyOf canonicalises a join key value. ok is false for values whose SQL
// equality is not plain equality of this encoding (BLOBs, bools, times...).
func hashKeyOf(v any) (key string, class byte, ok bool) {
	switch x := v.(type) {
	case int64:
		return "n" + strconv.FormatInt(x, 10), 'n', true
	case int:
		return "n" + strconv.Itoa(x), 'n', true
	case float64:
		if x == math.Trunc(x) && math.Abs(x) < 9e18 {
			return "n" + strconv.FormatInt(int64(x), 10), 'n', true
		}
		return "n" + strconv.FormatFloat(x, 'g', -1, 64), 'n', true
	case string:
		return "s" + x, 's', true
	}
	return "", 0, false
}

type joinIndex struct {
	pairs   []equiPair
	buckets map[string][]int   // composite keys: right row positions, in order
	single  map[joinKey1][]int // one pair: keyed without building a string
}

// joinKey1 is hashKeyOf as a comparable value, so a single-column join key
// costs no allocation per row.
type joinKey1 struct {
	kind byte
	i    int64
	s    string
}

func key1Of(v any) (joinKey1, bool) {
	switch x := v.(type) {
	case int64:
		return joinKey1{kind: 'i', i: x}, true
	case int:
		return joinKey1{kind: 'i', i: int64(x)}, true
	case float64:
		if x == math.Trunc(x) && math.Abs(x) < 9e18 {
			return joinKey1{kind: 'i', i: int64(x)}, true
		}
		if x != x {
			return joinKey1{kind: 'N'}, true // every NaN shares a bucket, as "NaN" did
		}
		return joinKey1{kind: 'f', i: int64(math.Float64bits(x))}, true
	case string:
		return joinKey1{kind: 's', s: x}, true
	}
	return joinKey1{}, false
}

// buildJoinIndexNamed is buildJoinIndex for pairs given only by key names (the
// USING / NATURAL columns); their collation comes from the tables.
func buildJoinIndexNamed(tables []*catalog.Table, pairs []equiPair, lr, rr []rowContext) *joinIndex {
	for i := range pairs {
		if pairs[i].lexpr == nil {
			id := &ast.Ident{Unquoted: pairs[i].left}
			pairs[i].lexpr, pairs[i].rexp = id, id
		}
	}
	return buildJoinIndex(tables, pairs, lr, rr)
}

// buildJoinIndex indexes the right rows by the pairs' keys. It returns nil when
// hashing is not safe for these rows.
func buildJoinIndex(tables []*catalog.Table, pairs []equiPair, lr, rr []rowContext) *joinIndex {
	if hashJoinsDisabled || len(pairs) == 0 || len(lr) == 0 || len(rr) == 0 {
		return nil
	}
	for _, p := range pairs {
		if collationForExpr(tables, p.lexpr) != "BINARY" || collationForExpr(tables, p.rexp) != "BINARY" {
			return nil
		}
	}
	classes := make([]byte, len(pairs)) // the one value class each pair may have
	check := func(rows []rowContext, side func(equiPair) string) bool {
		for _, r := range rows {
			for i, p := range pairs {
				v := r.Values[side(p)]
				if v == nil {
					continue
				}
				k, ok := key1Of(v)
				if !ok {
					return false
				}
				c := byte('n')
				if k.kind == 's' {
					c = 's'
				}
				if classes[i] == 0 {
					classes[i] = c
				} else if classes[i] != c {
					return false // mixed types: SQL would apply affinity conversions
				}
			}
		}
		return true
	}
	if !check(rr, func(p equiPair) string { return p.right }) || !check(lr, func(p equiPair) string { return p.left }) {
		return nil
	}
	if len(pairs) == 1 {
		idx := &joinIndex{pairs: pairs, single: make(map[joinKey1][]int, len(rr))}
		for i, r := range rr {
			if k, ok := key1Of(r.Values[pairs[0].right]); ok {
				idx.single[k] = append(idx.single[k], i)
			}
		}
		return idx
	}
	idx := &joinIndex{pairs: pairs, buckets: make(map[string][]int, len(rr))}
	for i, r := range rr {
		if k, ok := idx.key(r, false); ok {
			idx.buckets[k] = append(idx.buckets[k], i)
		}
	}
	return idx
}

// key builds the composite key of a row; ok is false when any part is NULL
// (NULL never equals anything).
func (j *joinIndex) key(r rowContext, left bool) (string, bool) {
	var b []byte
	for _, p := range j.pairs {
		name := p.right
		if left {
			name = p.left
		}
		k, _, ok := hashKeyOf(r.Values[name])
		if !ok {
			return "", false
		}
		b = append(b, k...)
		b = append(b, 0)
	}
	return string(b), true
}

// candidates lists, in order, the right positions that can match a left row.
func (j *joinIndex) candidates(l rowContext) []int {
	if j.single != nil {
		k, ok := key1Of(l.Values[j.pairs[0].left])
		if !ok {
			return nil
		}
		return j.single[k]
	}
	k, ok := j.key(l, true)
	if !ok {
		return nil
	}
	return j.buckets[k]
}

// sampleKeys returns the key set of the first row (rows of one source share keys).
func sampleKeys(rows []rowContext) map[string]any {
	if len(rows) == 0 {
		return nil
	}
	return rows[0].Values
}

// crossRowsIndexed is crossRows restricted to the pairs whose join keys match.
func crossRowsIndexed(left, right []rowContext, idx *joinIndex) []rowContext {
	out := make([]rowContext, 0, len(left))
	for _, l := range left {
		for _, i := range idx.candidates(l) {
			out = append(out, mergeRows(l, right[i]))
		}
	}
	return out
}
