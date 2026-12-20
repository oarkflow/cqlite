package cqlite

import (
	"fmt"
	"strings"
	"sync"
)

// Function-name validation.
//
// Functions are dispatched by name when they are evaluated, so a call that sits
// in a branch that never runs (`0 AND no_such_fn(1)`) used to go unnoticed.
// The parser now records every function name in a statement and
// checkFunctionNames resolves them before the statement runs, as SQLite does at
// prepare time.

// windowFuncNames are the built-in window functions; they are evaluated by the
// window engine, not by the scalar dispatch table.
var windowFuncNames = map[string]bool{
	"row_number": true, "rank": true, "dense_rank": true, "percent_rank": true,
	"cume_dist": true, "ntile": true, "lag": true, "lead": true,
	"first_value": true, "last_value": true, "nth_value": true,
}

// specialFuncNames are handled outside the scalar dispatch table: table-valued
// functions, full-text auxiliary functions and the connection functions.
var specialFuncNames = map[string]bool{
	"json_each": true, "json_tree": true, "generate_series": true,
	"highlight": true, "snippet": true, "bm25": true, "match": true,
	"changes": true, "total_changes": true, "last_insert_rowid": true,
	"sqlite_version": true, "sqlite_source_id": true, "raise": true,
	"rtreenode": true, "rtreedepth": true, "rtreecheck": true,
}

var funcKnownCache sync.Map // lower-case name -> bool (built-ins only)

// functionExists reports whether name resolves to a callable function.
func functionExists(name string) bool {
	if name == "" {
		return true
	}
	if _, ok := userFuncs.Load(name); ok {
		return true
	}
	if isAggregateFuncName(name) || windowFuncNames[name] || specialFuncNames[name] ||
		strings.HasPrefix(name, "pragma_") {
		return true
	}
	if _, ok := vtabModules[name]; ok {
		return true
	}
	if v, ok := funcKnownCache.Load(name); ok {
		return v.(bool)
	}
	known := probeBuiltinFunction(name)
	funcKnownCache.Store(strings.Clone(name), known)
	return known
}

// probeBuiltinFunction asks the dispatch table whether it knows name by calling
// it with no arguments: every built-in validates its arity (or tolerates the
// call), while an unknown name falls through to "unsupported function".
func probeBuiltinFunction(name string) (known bool) {
	defer func() {
		if recover() != nil {
			known = true // it reached a handler that indexed its arguments
		}
	}()
	_, err := callScalarFuncRaw(name, nil)
	return err == nil || !strings.HasPrefix(err.Error(), "unsupported function")
}

// checkFunctionNames returns an error naming the first function in names that
// does not exist.
func checkFunctionNames(names []string) error {
	for _, n := range names {
		if !functionExists(n) {
			return fmt.Errorf("no such function: %s", n)
		}
	}
	return nil
}
