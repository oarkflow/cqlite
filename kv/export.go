package kv

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

// Item is one key in an exported namespace. Byte values are base64 in JSON.
type Item struct {
	Key     string   `json:"key"`
	Type    string   `json:"type"`
	TTLms   int64    `json:"ttl_ms,omitempty"`
	Value   []byte   `json:"value,omitempty"`   // string
	Fields  []Pair   `json:"fields,omitempty"`  // hash
	Members []string `json:"members,omitempty"` // set
	List    [][]byte `json:"list,omitempty"`    // list
	Scores  []Member `json:"scores,omitempty"`  // zset
}

func (d *DB) item(t *Tx, key string) (Item, bool, error) {
	typ, err := t.Type(key)
	if err != nil || typ == None {
		return Item{}, false, err
	}
	it := Item{Key: key, Type: typ.String()}
	ttl, err := t.TTL(key)
	if errors.Is(err, ErrNotFound) {
		return Item{}, false, nil
	}
	if err != nil {
		return Item{}, false, err
	}
	if ttl > 0 {
		it.TTLms = max(1, ttl.Milliseconds())
	}
	switch typ {
	case String:
		it.Value, err = t.Get(key)
	case Hash:
		it.Fields, err = t.HGetAll(key)
	case Set:
		it.Members, err = t.SCombine(Union, key)
	case List:
		it.List, err = t.Range(key, 0, -1)
	case ZSet:
		it.Scores, err = t.ZRange(key, 0, -1, false)
	}
	return it, err == nil, err
}

// ExportJSON writes the keys matching the glob pattern, one JSON item a line.
// Keys changed while it runs are written as they are when reached.
func (d *DB) ExportJSON(w io.Writer, pattern string) error {
	keys, err := d.Keys(pattern, "", 0)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(w)
	for _, key := range keys {
		// Update holds writers of this key off, so its parts agree.
		var item Item
		var ok bool
		err := d.Update([]string{key}, func(t *Tx) (err error) {
			item, ok, err = d.item(t, key)
			return err
		})
		if err != nil {
			return err
		}
		if ok {
			if err := enc.Encode(item); err != nil {
				return err
			}
		}
	}
	return nil
}

// ImportJSON loads what ExportJSON wrote, replacing keys of the same name, and
// returns how many it loaded. Each key is applied on its own.
func (d *DB) ImportJSON(r io.Reader) (int, error) {
	dec := json.NewDecoder(r)
	for n := 0; ; n++ {
		var it Item
		if err := dec.Decode(&it); err == io.EOF {
			return n, nil
		} else if err != nil {
			return n, fmt.Errorf("kv: import item %d: %w", n+1, err)
		}
		err := d.Update([]string{it.Key}, func(t *Tx) error {
			if _, err := t.Delete(it.Key); err != nil {
				return err
			}
			var err error
			switch it.Type {
			case "string":
				err = t.Set(it.Key, it.Value)
			case "hash":
				_, err = t.HSet(it.Key, it.Fields...)
			case "set":
				_, err = t.SAdd(it.Key, it.Members...)
			case "list":
				_, err = t.Push(it.Key, Right, it.List...)
			case "zset":
				_, err = t.ZAdd(it.Key, it.Scores...)
			default:
				err = fmt.Errorf("kv: import: unknown type %q", it.Type)
			}
			if err == nil && it.TTLms > 0 {
				_, err = t.Expire(it.Key, time.Duration(it.TTLms)*time.Millisecond)
			}
			return err
		})
		if err != nil {
			return n, err
		}
	}
}

func envName(s string) bool {
	for i, c := range []byte(s) {
		if !(c == '_' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || i > 0 && c >= '0' && c <= '9') {
			return false
		}
	}
	return s != ""
}

// ExportEnv writes the string keys under prefix as NAME="value" lines, the
// prefix removed. A key whose name is not a valid variable name is an error.
func (d *DB) ExportEnv(w io.Writer, prefix string) error {
	var failed error
	err := d.Scan(prefix, "", func(key string, value []byte) bool {
		name := key[len(prefix):]
		if !envName(name) {
			failed = fmt.Errorf("kv: %q is not a variable name", name)
			return false
		}
		_, failed = fmt.Fprintf(w, "%s=%s\n", name, strconv.Quote(string(value)))
		return failed == nil
	})
	return errors.Join(err, failed)
}

// ImportEnv sets prefix+NAME for every NAME=value line. Blank lines, comments
// and a leading "export " are allowed; values may be quoted. It applies all
// lines or, if one is malformed, none.
func (d *DB) ImportEnv(r io.Reader, prefix string) (int, error) {
	var pairs []Pair
	sc := bufio.NewScanner(r)
	sc.Buffer(nil, 8<<20)
	for line := 1; sc.Scan(); line++ {
		text := strings.TrimSpace(sc.Text())
		if text == "" || text[0] == '#' {
			continue
		}
		name, value, ok := strings.Cut(strings.TrimPrefix(text, "export "), "=")
		name, value = strings.TrimSpace(name), strings.TrimSpace(value)
		if !ok || !envName(name) {
			return 0, fmt.Errorf("kv: env line %d is not NAME=value", line)
		}
		if len(value) > 1 && value[0] == '"' && value[len(value)-1] == '"' {
			unquoted, err := strconv.Unquote(value)
			if err != nil {
				return 0, fmt.Errorf("kv: env line %d: bad quoting", line)
			}
			value = unquoted
		} else if len(value) > 1 && value[0] == '\'' && value[len(value)-1] == '\'' {
			value = value[1 : len(value)-1]
		}
		pairs = append(pairs, Pair{Key: prefix + name, Value: []byte(value)})
	}
	if err := sc.Err(); err != nil {
		return 0, err
	}
	return len(pairs), d.SetMany(pairs)
}
