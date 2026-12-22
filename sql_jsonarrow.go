package cqlite

import (
	"fmt"
	"strings"
)

// jsonArrow implements SQLite's -> and ->> operators.
//
// The right operand is a JSON path ("$.a[1]"), an object label ("a") or an
// array index (1, or -1 for the last element). "->" returns the selected value
// as JSON text; "->>" returns it as a SQL value. A missing path gives NULL.
func jsonArrow(left, right any, asSQL bool) (any, error) {
	if left == nil || right == nil {
		return nil, nil
	}
	doc, err := parseJSON(jsonDocArg(left))
	if err != nil {
		return nil, err
	}
	var path jsonPath
	text := ""
	switch r := right.(type) {
	case int64:
		text = arrowIndexPath(r)
	case int:
		text = arrowIndexPath(int64(r))
	default:
		text = stringifySQL(right)
		if !strings.HasPrefix(text, "$") {
			// A bare operand is one object label, taken literally.
			path = jsonPath{steps: []jsonStep{{key: text}}}
			text = ""
		}
	}
	if text != "" {
		var err error
		path, err = parseJSONPath(text)
		if err != nil {
			return nil, fmt.Errorf("JSON path error near '%s'", stringifySQL(right))
		}
	}
	val, found := walkJSONPath(doc, path)
	if !found {
		return nil, nil
	}
	if !asSQL {
		return encodeJSON(val), nil
	}
	if val == nil {
		return nil, nil
	}
	if b, ok := val.(bool); ok {
		if b {
			return int64(1), nil
		}
		return int64(0), nil
	}
	return jsonScalar(val), nil
}

func arrowIndexPath(n int64) string {
	if n < 0 {
		return fmt.Sprintf("$[#%d]", n)
	}
	return fmt.Sprintf("$[%d]", n)
}
