package sambandha

import (
	"fmt"
	"reflect"
	"strings"
	"time"
)

// ExecBatch executes one INSERT, UPDATE or DELETE for each object in records
// (a slice or array of records, or one record: structs, maps, scalars or positional lists). It returns results in input order. The
// entire batch commits once, or rolls back on failure. An existing transaction
// is not supported; use repeated Exec calls inside that transaction instead.
func (d *DB) ExecBatch(stmt string, records any) ([]*Result, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, fmt.Errorf("sambandha: closed")
	}
	if d.inTx {
		return nil, fmt.Errorf("ExecBatch requires no active transaction")
	}
	args, err := batchArgs(stmt, records, false)
	if err != nil {
		return nil, err
	}
	results := make([]*Result, 0, len(args))
	if len(args) == 0 {
		return results, nil
	}
	if _, err := d.execOneLocked("BEGIN", nil); err != nil {
		return nil, err
	}
	for i, arg := range args {
		result, err := d.batchStatementLocked(stmt, arg)
		if err != nil {
			// Restore the entire batch, including indexes built by earlier records.
			_, _ = d.execOneLocked("ROLLBACK", nil)
			d.resetWriteSet()
			d.undo = nil
			return nil, fmt.Errorf("batch record %d: %w", i, err)
		}
		results = append(results, result)
	}
	if _, err := d.execOneLocked("COMMIT", nil); err != nil {
		return nil, err
	}
	return results, nil
}

// QueryBatch runs one SELECT for each binding object, returning one row set per
// input object (including empty row sets). It holds the database lock throughout.
func (d *DB) QueryBatch(stmt string, records any) ([][]map[string]any, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, fmt.Errorf("sambandha: closed")
	}
	args, err := batchArgs(stmt, records, true)
	if err != nil {
		return nil, err
	}
	results := make([][]map[string]any, 0, len(args))
	for i, arg := range args {
		result, err := d.batchStatementLocked(stmt, arg)
		if err != nil {
			return nil, fmt.Errorf("batch record %d: %w", i, err)
		}
		results = append(results, result.Rows)
	}
	return results, nil
}

// batchArgs turns the records argument into one parameter list per record.
//
// records may be a slice or array of records, or a single record. A record is
// any binding source the single-statement API accepts:
//
//   - a struct or pointer to struct (fields bound by db/sql/json tag or name),
//   - a string-keyed map of any value type,
//   - cqlite.Named / sql.Named values,
//   - a scalar (string, number, bool, Decimal, time.Time, []byte), which binds the
//     statement's single positional ?,
//   - a slice or array of any of these, which is that record's positional
//     parameter list (so [][]any{{"a", 1}, {"b", 2}} binds two ? per record, and
//     []any{map, scalar} mixes named and positional values).
func batchArgs(stmt string, records any, query bool) ([][]any, error) {
	tokens, err := lex(stmt)
	if err != nil {
		return nil, err
	}
	if len(tokens) == 0 {
		return nil, fmt.Errorf("batch requires one statement")
	}
	allowed := map[string]bool{"INSERT": true, "UPDATE": true, "DELETE": true}
	if query {
		allowed = map[string]bool{"SELECT": true}
	}
	if tokens[0].kind != "ident" || !allowed[strings.ToUpper(tokens[0].val)] {
		return nil, fmt.Errorf("unsupported batch statement %q", tokens[0].val)
	}
	value, err := indirect(reflect.ValueOf(records), -1)
	if err != nil {
		return nil, err
	}
	if !value.IsValid() {
		return nil, fmt.Errorf("batch records must not be nil")
	}
	if !isCollection(value) {
		// one record on its own
		params, err := recordParams(value, 0)
		if err != nil {
			return nil, err
		}
		return [][]any{params}, nil
	}
	out := make([][]any, value.Len())
	for i := range out {
		v, err := indirect(value.Index(i), i)
		if err != nil {
			return nil, err
		}
		if !v.IsValid() {
			return nil, fmt.Errorf("batch record %d is nil", i)
		}
		if out[i], err = recordParams(v, i); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// indirect follows interfaces and pointers (bounded, so a cyclic pointer is an error).
func indirect(v reflect.Value, record int) (reflect.Value, error) {
	for depth := 0; v.IsValid() && (v.Kind() == reflect.Interface || v.Kind() == reflect.Pointer); depth++ {
		if depth > 64 {
			return v, fmt.Errorf("batch record %d has cyclic or excessively nested pointers", record)
		}
		if v.IsNil() {
			return reflect.Value{}, nil
		}
		v = v.Elem()
	}
	return v, nil
}

// isCollection reports whether v is a list of records (a slice or array that
// is not a byte string, which is a scalar value).
func isCollection(v reflect.Value) bool {
	if v.Kind() != reflect.Slice && v.Kind() != reflect.Array {
		return false
	}
	return v.Type().Elem().Kind() != reflect.Uint8
}

var timeType = reflect.TypeOf(time.Time{})

// recordParams returns the parameter list one record binds.
func recordParams(v reflect.Value, i int) ([]any, error) {
	switch {
	case v.Kind() == reflect.Map:
		if v.Type().Key().Kind() != reflect.String {
			return nil, fmt.Errorf("batch record %d: a map record needs string keys, has %s", i, v.Type().Key())
		}
		return []any{v.Interface()}, nil
	case v.Kind() == reflect.Struct && v.Type() != timeType:
		return []any{v.Interface()}, nil // includes cqlite.Named and sql.Named
	case isCollection(v):
		list := make([]any, v.Len())
		for j := range list {
			e, err := indirect(v.Index(j), i)
			if err != nil {
				return nil, err
			}
			if e.IsValid() {
				list[j] = e.Interface()
			}
		}
		return list, nil
	default: // scalar
		return []any{v.Interface()}, nil
	}
}

// Dispatch exactly once: trailing statements are errors, never executed.
func (d *DB) batchStatementLocked(stmt string, params []any) (*Result, error) {
	tokens, err := lex(stmt)
	if err != nil {
		return nil, err
	}
	p := &parser{toks: tokens, params: params}
	result, mutating, err := d.dispatchLocked(p, stmt)
	if err != nil {
		return nil, err
	}
	p.eatSym(";")
	if p.pos != len(p.toks) {
		return nil, fmt.Errorf("batch requires exactly one statement")
	}
	_ = mutating // every node write marks itself dirty; the dirty set is the write set
	return result, nil
}
