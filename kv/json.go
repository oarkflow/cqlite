package kv

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// JSON documents are ordinary strings addressed by dot paths: "user.tags.0".
// An empty path or "$" is the whole document; a leading "$." is allowed.
// Object keys that contain a dot cannot be addressed.

// ErrNotJSON reports a value, or an argument, that is not one JSON document.
var ErrNotJSON = errors.New("kv: not a JSON document")

// ErrPath reports a path that runs through a value it cannot enter.
var ErrPath = errors.New("kv: path does not fit the document")

func splitPath(path string) []string {
	if path == "$" {
		return nil
	}
	path = strings.TrimPrefix(path, "$.")
	if path == "" {
		return nil
	}
	return strings.Split(path, ".")
}

func decodeJSON(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber() // keeps large integers exact
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, ErrNotJSON
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, ErrNotJSON
	}
	return v, nil
}

func encodeJSON(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
}

func index(part string, n int) (int, bool) {
	i, err := strconv.Atoi(part)
	if i < 0 {
		i += n
	}
	return i, err == nil && i >= 0
}

// JSONGet returns the JSON at path, or ErrNotFound if there is nothing there.
func (t *Tx) JSONGet(key, path string) ([]byte, error) {
	raw, err := t.Get(key)
	if err != nil {
		return nil, err
	}
	v, err := decodeJSON(raw)
	if err != nil {
		return nil, err
	}
	for _, part := range splitPath(path) {
		switch node := v.(type) {
		case map[string]any:
			child, ok := node[part]
			if !ok {
				return nil, ErrNotFound
			}
			v = child
		case []any:
			i, ok := index(part, len(node))
			if !ok || i >= len(node) {
				return nil, ErrNotFound
			}
			v = node[i]
		default:
			return nil, ErrNotFound
		}
	}
	return encodeJSON(v)
}

// edit rewrites node at parts. Missing objects along the way are created; an
// array index equal to the length appends.
func edit(node any, parts []string, value any) (any, error) {
	if len(parts) == 0 {
		return value, nil
	}
	part := parts[0]
	switch n := node.(type) {
	case nil:
		return edit(map[string]any{}, parts, value)
	case map[string]any:
		child, err := edit(n[part], parts[1:], value)
		n[part] = child
		return n, err
	case []any:
		i, ok := index(part, len(n))
		if !ok || i > len(n) {
			return nil, fmt.Errorf("%w: index %q", ErrPath, part)
		}
		if i == len(n) {
			n = append(n, nil)
		}
		child, err := edit(n[i], parts[1:], value)
		n[i] = child
		return n, err
	}
	return nil, fmt.Errorf("%w: %q is inside a scalar", ErrPath, part)
}

// JSONSet stores value, itself JSON, at path, creating the document if the key
// is absent. An existing expiry is kept.
func (t *Tx) JSONSet(key, path string, value []byte) error {
	v, err := decodeJSON(value)
	if err != nil {
		return err
	}
	var doc any
	raw, err := t.Get(key)
	switch {
	case errors.Is(err, ErrNotFound):
	case err != nil:
		return err
	default:
		if doc, err = decodeJSON(raw); err != nil {
			return err
		}
	}
	if doc, err = edit(doc, splitPath(path), v); err != nil {
		return err
	}
	out, err := encodeJSON(doc)
	if err != nil {
		return err
	}
	_, err = t.SetWith(key, out, SetOptions{KeepTTL: true})
	return err
}

// remove deletes what parts names and reports whether it was there.
func remove(node any, parts []string) (any, bool) {
	part, last := parts[0], len(parts) == 1
	switch n := node.(type) {
	case map[string]any:
		child, ok := n[part]
		if !ok {
			return n, false
		}
		if last {
			delete(n, part)
			return n, true
		}
		n[part], ok = remove(child, parts[1:])
		return n, ok
	case []any:
		i, ok := index(part, len(n))
		if !ok || i >= len(n) {
			return n, false
		}
		if last {
			return append(n[:i], n[i+1:]...), true
		}
		n[i], ok = remove(n[i], parts[1:])
		return n, ok
	}
	return node, false
}

// JSONDelete removes what is at path; the root path deletes the key.
func (t *Tx) JSONDelete(key, path string) (bool, error) {
	parts := splitPath(path)
	if len(parts) == 0 {
		return t.Delete(key)
	}
	raw, err := t.Get(key)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	doc, err := decodeJSON(raw)
	if err != nil {
		return false, err
	}
	doc, removed := remove(doc, parts)
	if !removed {
		return false, nil
	}
	out, err := encodeJSON(doc)
	if err != nil {
		return false, err
	}
	_, err = t.SetWith(key, out, SetOptions{KeepTTL: true})
	return true, err
}

// JSONGet returns the JSON at path in the document at key.
func (d *DB) JSONGet(key, path string) ([]byte, error) { return d.read().JSONGet(key, path) }

// JSONSet stores value at path in the document at key.
func (d *DB) JSONSet(key, path string, value []byte) error {
	return d.Update([]string{key}, func(t *Tx) error { return t.JSONSet(key, path, value) })
}

// JSONDelete removes what is at path in the document at key.
func (d *DB) JSONDelete(key, path string) (removed bool, err error) {
	err = d.Update([]string{key}, func(t *Tx) error {
		removed, err = t.JSONDelete(key, path)
		return err
	})
	return removed, err
}
