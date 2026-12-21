package sambandha

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
)

type boundReference struct{ id int64 }

// bindLinkObject converts Go values using the declared target schema, keeping
// scalar fields intact and applying normal lifecycle rules to nested links.
func (d *DB) bindLinkObject(f *Field, value any, depth int) (any, error) {
	if depth > 64 {
		return nil, fmt.Errorf("%s: cyclic or excessively nested relationship value", f.Name)
	}
	v := reflect.ValueOf(value)
	for v.IsValid() && (v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface) {
		if v.IsNil() {
			return nil, fmt.Errorf("%s: nil relationship value", f.Name)
		}
		depth++
		if depth > 64 {
			return nil, fmt.Errorf("%s: cyclic or excessively nested relationship value", f.Name)
		}
		v = v.Elem()
	}
	if !v.IsValid() {
		return nil, fmt.Errorf("%s: nil relationship value", f.Name)
	}
	if v.Kind() == reflect.Slice || v.Kind() == reflect.Array {
		if !f.Array {
			return nil, fmt.Errorf("%s is a single relationship, not an array", f.Name)
		}
		values := make([]any, v.Len())
		element := *f
		element.Array = false
		for i := range values {
			converted, err := d.bindLinkObject(&element, v.Index(i).Interface(), depth+1)
			if err != nil {
				return nil, fmt.Errorf("%s[%d]: %w", f.Name, i, err)
			}
			values[i] = converted
		}
		return values, nil
	}
	k, err := d.kind(f.Type)
	if err != nil {
		return nil, err
	}
	fields := map[string]any{}
	switch v.Kind() {
	case reflect.Map:
		if v.Type().Key().Kind() != reflect.String {
			return nil, fmt.Errorf("%s: object keys must be strings", f.Name)
		}
		iter := v.MapRange()
		for iter.Next() {
			fields[iter.Key().String()] = iter.Value().Interface()
		}
	case reflect.Struct:
		if err := linkStructFields(v, fields, depth); err != nil {
			return nil, err
		}
	default:
		keys := k.naturalKeyFields()
		if len(keys) != 1 {
			return nil, fmt.Errorf("%s requires an object containing the target natural key", f.Name)
		}
		fields[keys[0]] = v.Interface()
	}
	o := &objVal{Kind: k.Name}
	names := make([]string, 0, len(fields))
	for name := range fields {
		names = append(names, name)
	}
	sort.Strings(names)
	canonical := map[string]any{}
	for _, name := range names {
		field := k.field(name)
		if field == nil {
			return nil, fmt.Errorf("%s has no field/role %q", k.Name, name)
		}
		if _, exists := canonical[field.Name]; exists {
			return nil, fmt.Errorf("duplicate bound field %s.%s", k.Name, field.Name)
		}
		canonical[field.Name] = fields[name]
	}
	// Referenced and owned-by links identify an existing object; they never
	// silently create it or update other fields included in the supplied object.
	if f.Lifecycle == "REFERENCED" || f.Lifecycle == "OWNED-BY" {
		keys := k.naturalKeyFields()
		if len(keys) == 0 {
			return nil, fmt.Errorf("%s needs a natural key for bound references; use an explicit %s(field = value) reference", k.Name, k.Name)
		}
		probe := map[string]any{}
		for _, key := range keys {
			raw, ok := canonical[key]
			if !ok {
				return nil, fmt.Errorf("%s reference missing natural-key field %s", k.Name, key)
			}
			val, err := validateValue(k, k.field(key), raw)
			if err != nil {
				return nil, err
			}
			probe[key] = val
		}
		var match *Node
		for _, n := range d.findByField(k.Name, keys[0], probe[keys[0]]) {
			equal := true
			for _, key := range keys {
				if !equalVal(n.Fields[key], probe[key]) {
					equal = false
					break
				}
			}
			if equal {
				if match != nil {
					return nil, fmt.Errorf("ambiguous %s reference", k.Name)
				}
				match = n
			}
		}
		if match == nil {
			return nil, fmt.Errorf("no %s with supplied natural key (REFERENCED target must exist)", k.Name)
		}
		return boundReference{match.ID}, nil
	}
	for _, field := range k.Fields {
		raw, ok := canonical[field.Name]
		if !ok {
			continue
		}
		if field.Link {
			raw, err = d.bindLinkObject(field, raw, depth+1)
			if err != nil {
				return nil, err
			}
		}
		o.Fields = append(o.Fields, fieldVal{field.Name, normalize(raw)})
	}
	return o, nil
}

func linkStructFields(v reflect.Value, fields map[string]any, depth int) error {
	if depth > 64 {
		return fmt.Errorf("cyclic or excessively nested relationship struct")
	}
	for i := 0; i < v.NumField(); i++ {
		field := v.Type().Field(i)
		if field.PkgPath != "" {
			continue
		}
		name := ""
		for _, tag := range []string{"db", "sql", "json"} {
			name = strings.Split(field.Tag.Get(tag), ",")[0]
			if name != "" {
				break
			}
		}
		if name == "-" {
			continue
		}
		fv := v.Field(i)
		if name == "" && field.Anonymous {
			if fv.Kind() == reflect.Pointer {
				if fv.IsNil() {
					continue
				}
				fv = fv.Elem()
			}
			if fv.Kind() == reflect.Struct {
				if err := linkStructFields(fv, fields, depth+1); err != nil {
					return err
				}
				continue
			}
		}
		if name == "" {
			name = strings.ToLower(field.Name)
		}
		if _, exists := fields[name]; exists {
			return fmt.Errorf("duplicate bound field %s", name)
		}
		fields[name] = v.Field(i).Interface()
	}
	return nil
}
