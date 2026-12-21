package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/sambandha"
)

// Sambandha commands. Each runs one sambandha.Request, either on a Sambandha database
// next to a local file (opened for the call, so its log replays; attached to the cQlite
// database so ADOPT TABLE and SQL on adopted tables work) or on a server.
//
//	sambandha         payload {"statement":..., "params":{...}, "args":[...], "atomic":false}
//	sambandhaKinds    the declared things and relations, and the adopted tables
//	sambandhaVerify   check the fact log and the adopted tables
//	sambandhaStats    counters

const sambandhaPassphraseEnv = "SAMBANDHA_PASSPHRASE"

func isSambandhaCommand(cmd string) bool { return strings.HasPrefix(cmd, "sambandha") }

// defaultSambandhaPath is where a local database's Sambandha model lives when none is given.
func defaultSambandhaPath(dbPath string) string {
	if st, err := os.Stat(dbPath); err == nil && st.IsDir() {
		return filepath.Join(dbPath, "model.sbd")
	}
	return dbPath + ".sbd"
}

// sambandhaDo runs a request on whichever side the connection is.
func sambandhaDo(ctx context.Context, database *conn, sambPath string, req sambandha.Request) (*sambandha.Result, error) {
	if database.isRemote() {
		return database.remote.Sambandha(ctx, req)
	}
	sb, err := sambandha.Open(sambPath, sambandha.Options{Passphrase: os.Getenv(sambandhaPassphraseEnv)})
	if err != nil {
		return nil, fmt.Errorf("sambandha %s: %w", sambPath, err)
	}
	defer sb.Close()
	sb.AttachSource(database.db)
	return sb.Do(req)
}

func sambandhaCommand(ctx context.Context, database *conn, cmd, dbPath, sambPath, payload string) (response, error) {
	started := time.Now()
	var req sambandha.Request
	if strings.TrimSpace(payload) != "" {
		if err := sambandha.DecodeJSON([]byte(payload), &req); err != nil {
			return response{}, fmt.Errorf("bad sambandha payload: %w", err)
		}
	}
	switch cmd {
	case "sambandhaKinds":
		return sambandhaKinds(ctx, database, dbPath, sambPath)
	case "sambandhaVerify":
		req = sambandha.Request{Command: "verify"}
	case "sambandhaStats":
		req = sambandha.Request{Command: "stats"}
	case "sambandha":
		if strings.TrimSpace(req.Statement) == "" && req.Command == "" {
			return response{}, fmt.Errorf("missing statement")
		}
	default:
		return response{}, fmt.Errorf("unknown command: %s", cmd)
	}
	res, err := sambandhaDo(ctx, database, sambPath, req)
	if err != nil {
		return response{}, err
	}
	out := resultResponse(res, dbPath)
	out.SQL = req.Statement
	out.DurationMS = time.Since(started).Milliseconds()
	return out, nil
}

// resultResponse turns a Sambandha result (rows as objects) into the bridge's shape
// (columns and rows as arrays), so the same grids render both. Columns follow the
// select list; keys the select list does not name follow, in alphabetical order.
func resultResponse(res *sambandha.Result, dbPath string) response {
	cols := append([]string(nil), res.Columns...)
	seen := map[string]bool{}
	for _, c := range cols {
		seen[c] = true
	}
	var extra []string
	for _, r := range res.Rows {
		for k := range r {
			if !seen[k] {
				seen[k] = true
				extra = append(extra, k)
			}
		}
	}
	sort.Strings(extra)
	cols = append(cols, extra...)
	out := response{OK: true, Database: dbPath, Message: res.Plan, RowsAffected: int64(res.Affected)}
	if len(res.Rows) > 0 {
		out.Columns = cols
		for _, r := range res.Rows {
			row := make([]any, len(cols))
			for i, c := range cols {
				row[i] = r[c]
			}
			out.Rows = append(out.Rows, normalizeRow(row))
		}
	}
	return out
}

type kindField struct {
	Name       string `json:"name"`
	Type       string `json:"type"`
	Lifecycle  string `json:"lifecycle,omitempty"`
	NaturalKey bool   `json:"naturalKey,omitempty"`
	Link       bool   `json:"link,omitempty"`
	Array      bool   `json:"array,omitempty"`
}

type kindInfo struct {
	Name     string      `json:"name"`
	Relation bool        `json:"relation,omitempty"`
	Fields   []kindField `json:"fields"`
}

// sambandhaKinds describes the model: kinds with their fields (a field whose type is
// another kind is a link), and the SQL tables adopted into it.
func sambandhaKinds(ctx context.Context, database *conn, dbPath, sambPath string) (response, error) {
	kinds, err := sambandhaDo(ctx, database, sambPath, sambandha.Request{Command: "kinds"})
	if err != nil {
		return response{}, err
	}
	adopted, err := sambandhaDo(ctx, database, sambPath, sambandha.Request{Command: "adopted"})
	if err != nil {
		return response{}, err
	}
	byName := map[string]*kindInfo{}
	var order []string
	for _, r := range kinds.Rows {
		name := fmt.Sprint(r["kind"])
		k := byName[name]
		if k == nil {
			k = &kindInfo{Name: name, Relation: fmt.Sprint(r["type"]) == "relation", Fields: []kindField{}}
			byName[name] = k
			order = append(order, name)
		}
		typ := fmt.Sprint(r["field_type"])
		array := strings.HasSuffix(typ, "[]")
		typ = strings.TrimSuffix(typ, "[]")
		key, _ := r["natural_key"].(bool)
		lc := fmt.Sprint(r["lifecycle"])
		if lc == "<nil>" {
			lc = ""
		}
		k.Fields = append(k.Fields, kindField{Name: fmt.Sprint(r["field"]), Type: typ, Lifecycle: lc, NaturalKey: key, Array: array})
	}
	// a field is a link when its type is another declared kind
	for _, k := range byName {
		for i := range k.Fields {
			if _, ok := byName[k.Fields[i].Type]; ok {
				k.Fields[i].Link = true
			}
		}
	}
	sort.Strings(order)
	list := make([]kindInfo, 0, len(order))
	for _, n := range order {
		list = append(list, *byName[n])
	}
	var tables []string
	for _, r := range adopted.Rows {
		tables = append(tables, fmt.Sprint(r["table"]))
	}
	sort.Strings(tables)
	data, _ := json.Marshal(map[string]any{"kinds": list, "adopted": tables})
	var generic any
	_ = json.Unmarshal(data, &generic)
	return response{OK: true, Database: dbPath, Data: generic}, nil
}
