package cqlite

import (
	"errors"
	"math"
	"reflect"

	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
)

// Typed evaluation of the float-returning search functions.
//
// SELECT id, text_score(description, '...') FROM p over 5k rows cost
// one allocation per row: boxing the float64 score into the []any
// result. The score itself is computed without allocating (search.go),
// so the box was the whole floor. evalSearchFloatExpr computes the
// identical value as a float64 and the projection stores it through a
// float arena (sql_stream_select.go), so a kept score costs 8 bytes in
// a shared block instead of a 16-byte heap box per row.
//
// Only the registered originals are typed: a user override (or
// unregister) of text_score/similarity/hybrid_score declines to the
// general evaluator, exactly as callSearchFuncDirect does. Wrong
// arity also declines before any argument is evaluated, so the general
// path reproduces its argument-then-arity error order. Once handled,
// arguments are evaluated once, left to right, as evalFunc does;
// nested search calls (hybrid_score(text_score(...), similarity(...)))
// recurse typed instead of boxing each inner score.

// searchTypedDisabled forces the general evaluator (tests compare).
var searchTypedDisabled bool

// searchFuncIsOriginal reports whether the registry still holds the
// search.go implementation for name.
func searchFuncIsOriginal(name string) bool {
	var orig ScalarFunc
	switch name {
	case "text_score":
		orig = fnTextScore
	case "similarity":
		orig = fnSimilarity
	case "hybrid_score":
		orig = fnHybridScore
	case "fuzzy_match":
		orig = fnFuzzyMatch
	case "levenshtein":
		orig = fnLevenshtein
	default:
		return false
	}
	registered, ok := userFuncs.Load(name)
	return ok && reflect.ValueOf(registered.(ScalarFunc)).Pointer() == reflect.ValueOf(orig).Pointer()
}

// isSearchFloatCall reports whether expr is a typed-evaluable search
// call shape (name, arity, no window/filter, original registered).
func isSearchFloatCall(expr ast.Expr) (*ast.FuncCall, string, bool) {
	if searchTypedDisabled {
		return nil, "", false
	}
	fn, ok := expr.(*ast.FuncCall)
	if !ok || fn.Over != nil || fn.Filter != nil {
		return nil, "", false
	}
	name := funcCallName(fn)
	switch name {
	case "text_score", "similarity":
		if len(fn.Args) != 2 {
			return nil, "", false
		}
	case "hybrid_score":
		if len(fn.Args) != 2 && len(fn.Args) != 4 {
			return nil, "", false
		}
	default:
		return nil, "", false
	}
	if !searchFuncIsOriginal(name) {
		return nil, "", false
	}
	return fn, name, true
}

type searchArg struct {
	v      any
	f      float64
	isF    bool
	isNull bool
}

func (a searchArg) float() float64 {
	if a.isF {
		return a.f
	}
	if a.isNull {
		return 0
	}
	return toFloat(a.v)
}

// evalSearchFloatExpr evaluates a search float call. handled is false
// for any other shape; the caller then uses the general evaluator and
// no argument has been evaluated yet. isNull is the SQL NULL result
// (NULL argument, both hybrid inputs NULL, or a NaN score, which
// evalFunc also maps to NULL).
func evalSearchFloatExpr(s *persistedState, expr ast.Expr, row map[string]any, b *binder) (f float64, isNull, handled bool, err error) {
	fn, name, ok := isSearchFloatCall(expr)
	if !ok {
		return 0, false, false, nil
	}
	var args [4]searchArg
	for i, argExpr := range fn.Args {
		if _, _, nested := isSearchFloatCall(argExpr); nested {
			nf, nNull, _, nerr := evalSearchFloatExpr(s, argExpr, row, b)
			if nerr != nil {
				return 0, false, true, nerr
			}
			args[i] = searchArg{f: nf, isF: true, isNull: nNull}
			continue
		}
		v, verr := evalExprState(s, argExpr, row, b)
		if verr != nil {
			return 0, false, true, verr
		}
		args[i] = searchArg{v: v, isNull: v == nil}
	}
	switch name {
	case "text_score":
		if args[0].isNull || args[1].isNull {
			return 0, true, true, nil
		}
		// A nested float argument stringifies exactly as textOf does
		// for the boxed value.
		a0, a1 := args[0].value(), args[1].value()
		switch text := a0.(type) {
		case string:
			switch query := a1.(type) {
			case string:
				if v, ok := textScoreASCII(text, query); ok {
					return v, false, true, nil
				}
			case []byte:
				if v, ok := textScoreASCII(text, query); ok {
					return v, false, true, nil
				}
			}
		case []byte:
			switch query := a1.(type) {
			case string:
				if v, ok := textScoreASCII(text, query); ok {
					return v, false, true, nil
				}
			case []byte:
				if v, ok := textScoreASCII(text, query); ok {
					return v, false, true, nil
				}
			}
		}
		return textScoreGeneral(textOf(a0), textOf(a1)), false, true, nil
	case "similarity":
		if args[0].isNull || args[1].isNull {
			return 0, true, true, nil
		}
		a, aok := args[0].value().(string)
		bb, bok := args[1].value().(string)
		if aok && bok {
			v, verr := similarityText(a, bb)
			return v, false, true, verr
		}
		v, verr := callScalarFunc("vector_distance_cosine", []any{args[0].value(), args[1].value()})
		if verr != nil {
			return 0, false, true, verr
		}
		if v == nil {
			return 0, true, true, nil
		}
		return 1 - toFloat(v), false, true, nil
	case "hybrid_score":
		if args[0].isNull && args[1].isNull {
			return 0, true, true, nil
		}
		w1, w2 := 1.0, 1.0
		if len(fn.Args) == 4 {
			w1, w2 = args[2].float(), args[3].float()
		}
		if w1 < 0 || w2 < 0 || w1+w2 == 0 {
			return 0, false, true, errors.New("hybrid_score weights must be non-negative and not both zero")
		}
		f = (w1*args[0].float() + w2*args[1].float()) / (w1 + w2)
		if math.IsNaN(f) {
			return 0, true, true, nil
		}
		return f, false, true, nil
	}
	return 0, false, false, nil
}

// value materialises a typed argument as any. Only used on the
// non-string fallback shapes, where the general path boxes anyway.
func (a searchArg) value() any {
	if a.isNull {
		return nil
	}
	if a.isF {
		return a.f
	}
	return a.v
}

// evalSearchComparison handles `search_float(...) <op> other` and the
// mirror image without boxing the score. handled is false (nothing
// evaluated yet) unless one side is a typed search call, the operator
// is a comparison, and comparison affinity cannot rewrite the score:
// a TEXT-affinity other operand would convert the float to text, so
// that shape declines. NUMERIC affinity on the other side converts a
// text operand to a number, which is applied here.
func evalSearchComparison(s *persistedState, e *ast.BinaryExpr, row map[string]any, b *binder) (any, bool, error) {
	switch e.Op {
	case lexer.EQ, lexer.NEQ, lexer.LT, lexer.LTE, lexer.GT, lexer.GTE:
	default:
		return nil, false, nil
	}
	_, _, leftSearch := isSearchFloatCall(e.Left)
	_, _, rightSearch := isSearchFloatCall(e.Right)
	if leftSearch == rightSearch {
		return nil, false, nil // neither, or both (rare; general path)
	}
	otherExpr := e.Right
	if rightSearch {
		otherExpr = e.Left
	}
	affinity := ""
	if s != nil && len(s.currentTables) > 0 {
		affinity = columnAffinityOf(s.currentTables, otherExpr)
	}
	if affinity == "TEXT" {
		return nil, false, nil
	}
	// Evaluate in the original left-to-right order.
	var f float64
	var fNull bool
	var other any
	var err error
	if leftSearch {
		f, fNull, _, err = evalSearchFloatExpr(s, e.Left, row, b)
		if err != nil {
			return nil, true, err
		}
		other, err = evalExprState(s, e.Right, row, b)
	} else {
		other, err = evalExprState(s, e.Left, row, b)
		if err != nil {
			return nil, true, err
		}
		f, fNull, _, err = evalSearchFloatExpr(s, e.Right, row, b)
	}
	if err != nil {
		return nil, true, err
	}
	if fNull || other == nil {
		return nil, true, nil
	}
	if affinity == "NUMERIC" {
		if str, ok := other.(string); ok {
			if n, ok := wellFormedNumber(str); ok {
				other = n
			}
		}
	}
	c := compareFloatSQLite(f, other)
	if rightSearch {
		c = -c
	}
	switch e.Op {
	case lexer.EQ:
		return sqlBool(c == 0), true, nil
	case lexer.NEQ:
		return sqlBool(c != 0), true, nil
	case lexer.LT:
		return sqlBool(c < 0), true, nil
	case lexer.LTE:
		return sqlBool(c <= 0), true, nil
	case lexer.GT:
		return sqlBool(c > 0), true, nil
	default:
		return sqlBool(c >= 0), true, nil
	}
}

// compareFloatSQLite orders a float64 against a non-NULL value exactly
// as compareSQLite(float64, other, collate) does: numeric operands
// compare as floats (compareSQLite's exact-integer branch needs both
// sides integral), and numerics sort below text and blobs. Collation
// never applies to a numeric operand.
func compareFloatSQLite(f float64, other any) int {
	switch other.(type) {
	case int, int64, float64, bool:
		rf, _ := asFloat(other)
		switch {
		case f < rf:
			return -1
		case f > rf:
			return 1
		}
		return 0
	default:
		// Text, blob and every other storage class sort above numerics.
		return -1
	}
}
