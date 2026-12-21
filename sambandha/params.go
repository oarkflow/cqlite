package sambandha

import (
	"database/sql"
	"reflect"
	"strings"

	cqlite "github.com/oarkflow/cqlite"
)

// lookupNamed reads binding containers without converting their values. In
// particular, Decimal and slice/map values must retain their original types.
// Depth bounds protect against cyclic pointers and self-containing slices.
func lookupNamed(v reflect.Value, name string, depth int) (any, bool) {
	if !v.IsValid() || depth > 64 {
		return nil, false
	}
	if v.Kind() == reflect.Interface || v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return nil, false
		}
		return lookupNamed(v.Elem(), name, depth+1)
	}
	if v.CanInterface() {
		switch arg := v.Interface().(type) {
		case cqlite.NamedArg:
			return arg.Value, arg.Name == name
		case sql.NamedArg:
			return arg.Value, arg.Name == name
		}
	}
	switch v.Kind() {
	case reflect.Map:
		if v.Type().Key().Kind() != reflect.String {
			return nil, false
		}
		key := reflect.ValueOf(name).Convert(v.Type().Key())
		value := v.MapIndex(key)
		if value.IsValid() {
			return value.Interface(), true
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			field := v.Type().Field(i)
			// An embedded struct is searched even when its type name is
			// unexported: its exported fields are promoted and readable.
			if field.Anonymous && field.PkgPath != "" && field.Tag.Get("db") == "" &&
				field.Tag.Get("sql") == "" && field.Tag.Get("json") == "" {
				if value, ok := lookupNamed(v.Field(i), name, depth+1); ok {
					return value, true
				}
				continue
			}
			if field.PkgPath != "" {
				continue
			} // unexported
			binding := ""
			for _, tag := range []string{"db", "sql", "json"} {
				binding = strings.Split(field.Tag.Get(tag), ",")[0]
				if binding != "" {
					break
				}
			}
			if binding == "-" {
				continue
			}
			if binding != "" {
				if binding == name {
					return v.Field(i).Interface(), true
				}
				continue
			}
			if field.Anonymous {
				if value, ok := lookupNamed(v.Field(i), name, depth+1); ok {
					return value, true
				}
			}
			if field.Name == name || strings.ToLower(field.Name) == name {
				return v.Field(i).Interface(), true
			}
		}
	case reflect.Slice, reflect.Array:
		// Byte slices are values, not collections of binding containers.
		if v.Type().Elem().Kind() == reflect.Uint8 {
			return nil, false
		}
		for i := 0; i < v.Len(); i++ {
			if value, ok := lookupNamed(v.Index(i), name, depth+1); ok {
				return value, true
			}
		}
	}
	return nil, false
}
