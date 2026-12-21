package main

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/oarkflow/cqlite/sambandha"
)

// The atlas command answers "what is around this record?" in one call: the record, the
// things it links to, the things that link to it (grouped by the relation and its
// lifecycle), its state at an earlier transaction, and what deleting or purging it would
// do. The extension draws this as a graph you can walk.
//
//	sambandhaAtlas  payload {"kind":"Customer","id":1,"asOf":0}   (id 0 picks the first record)

type atlasRequest struct {
	Kind  string `json:"kind"`
	ID    int64  `json:"id"`
	AsOf  int64  `json:"asOf"`  // a transaction number; 0 is now
	Limit int    `json:"limit"` // neighbours listed per relation (default 25)
}

type atlasNode struct {
	Kind  string `json:"kind"`
	ID    int64  `json:"id"`
	Label string `json:"label"`
}

type atlasEdge struct {
	Field     string      `json:"field"`
	Kind      string      `json:"kind"`
	Lifecycle string      `json:"lifecycle,omitempty"`
	Array     bool        `json:"array,omitempty"`
	Count     int64       `json:"count"`
	Nodes     []atlasNode `json:"nodes"`
}

type atlasImpact struct {
	OK   bool   `json:"ok"`
	Text string `json:"text"`
}

type atlasResult struct {
	Kind       string                 `json:"kind"`
	Relation   bool                   `json:"relation"`
	ID         int64                  `json:"id"`
	AsOf       int64                  `json:"asOf"`
	Tx         int64                  `json:"tx"`
	Exists     bool                   `json:"exists"`
	Label      string                 `json:"label"`
	Fields     []kindField            `json:"fields"`
	Values     map[string]any         `json:"values"`
	Live       map[string]any         `json:"live,omitempty"`
	Out        []atlasEdge            `json:"out"`
	In         []atlasEdge            `json:"in"`
	Candidates []atlasNode            `json:"candidates"`
	Impact     map[string]atlasImpact `json:"impact,omitempty"`
}

var identRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func asOfClause(tx int64) string {
	if tx > 0 {
		return " AS OF " + strconv.FormatInt(tx, 10)
	}
	return ""
}

func toInt(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	case json.Number:
		n, _ := x.Int64()
		return n
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	}
	return 0
}

// labelFor names a record for a human: its natural key, else its first text value.
func labelFor(k *kindInfo, row map[string]any) string {
	for _, f := range k.Fields {
		if f.NaturalKey && !f.Link {
			if v, ok := row[f.Name]; ok && v != nil {
				return fmt.Sprint(v)
			}
		}
	}
	for _, f := range k.Fields {
		if f.Link || f.Type != "text" {
			continue
		}
		if v, ok := row[f.Name]; ok && v != nil && fmt.Sprint(v) != "" {
			return fmt.Sprint(v)
		}
	}
	return fmt.Sprintf("%s#%d", k.Name, toInt(row["id"]))
}

func scalarNames(k *kindInfo) []string {
	names := []string{"id"}
	for _, f := range k.Fields {
		if !f.Link {
			names = append(names, f.Name)
		}
	}
	return names
}

func sambandhaAtlas(ctx context.Context, database *conn, dbPath, sambPath, payload string) (response, error) {
	var req atlasRequest
	if err := json.Unmarshal([]byte(payload), &req); err != nil {
		return response{}, fmt.Errorf("bad atlas payload: %w", err)
	}
	if req.Limit <= 0 {
		req.Limit = 25
	}
	do, closeFn, err := sambandhaSession(ctx, database, sambPath)
	if err != nil {
		return response{}, err
	}
	defer closeFn()
	m, err := loadModel(do)
	if err != nil {
		return response{}, err
	}
	k := m.ByName[req.Kind]
	if k == nil || !identRe.MatchString(req.Kind) {
		return response{}, fmt.Errorf("unknown kind %q", req.Kind)
	}
	sel := func(stmt string) ([]map[string]any, error) {
		res, err := do(sambandha.Request{Statement: stmt})
		if err != nil {
			return nil, err
		}
		return res.Rows, nil
	}
	out := atlasResult{Kind: k.Name, Relation: k.Relation, AsOf: req.AsOf, Fields: k.Fields, Out: []atlasEdge{}, In: []atlasEdge{}, Candidates: []atlasNode{}}
	if st, err := do(sambandha.Request{Command: "stats"}); err == nil {
		for _, r := range st.Rows {
			if r["name"] == "tx" {
				out.Tx = toInt(r["value"])
			}
		}
	}
	// the records of this kind, to start from
	scalars := strings.Join(scalarNames(k), ", ")
	rows, err := sel(fmt.Sprintf("SELECT %s FROM %s%s LIMIT 25", scalars, k.Name, asOfClause(req.AsOf)))
	if err != nil {
		if req.AsOf > 0 {
			return atlasResponse(out, dbPath), nil // the kind was not declared yet at that transaction
		}
		return response{}, err
	}
	for _, r := range rows {
		out.Candidates = append(out.Candidates, atlasNode{Kind: k.Name, ID: toInt(r["id"]), Label: labelFor(k, r)})
	}
	id := req.ID
	if id == 0 && len(out.Candidates) > 0 {
		id = out.Candidates[0].ID
	}
	out.ID = id
	if id == 0 {
		return atlasResponse(out, dbPath), nil
	}
	all := append([]string{"id"}, func() []string {
		var n []string
		for _, f := range k.Fields {
			n = append(n, f.Name)
		}
		return n
	}()...)
	focus, err := sel(fmt.Sprintf("SELECT %s FROM %s%s WHERE id = %d", strings.Join(all, ", "), k.Name, asOfClause(req.AsOf), id))
	if err != nil {
		return response{}, err
	}
	if len(focus) == 0 {
		return atlasResponse(out, dbPath), nil // it did not exist at that transaction
	}
	row := focus[0]
	out.Exists, out.Label, out.Values = true, labelFor(k, row), row
	if req.AsOf > 0 {
		if live, err := sel(fmt.Sprintf("SELECT %s FROM %s WHERE id = %d", strings.Join(all, ", "), k.Name, id)); err == nil && len(live) > 0 {
			out.Live = live[0]
		} else {
			out.Live = map[string]any{}
		}
	}
	// outgoing: what this record links to
	for _, f := range k.Fields {
		if !f.Link {
			continue
		}
		target := m.ByName[f.Type]
		edge := atlasEdge{Field: f.Name, Kind: f.Type, Lifecycle: f.Lifecycle, Array: f.Array, Nodes: []atlasNode{}}
		var items []any
		switch v := row[f.Name].(type) {
		case nil:
		case []any:
			items = v
		default:
			items = []any{v}
		}
		for _, it := range items {
			if n, ok := it.(map[string]any); ok && len(edge.Nodes) < req.Limit {
				edge.Nodes = append(edge.Nodes, atlasNode{Kind: f.Type, ID: toInt(n["id"]), Label: labelFor(target, n)})
			}
		}
		edge.Count = int64(len(items))
		out.Out = append(out.Out, edge)
	}
	// incoming: every kind with a link field that points at this kind
	for i := range m.Kinds {
		r := &m.Kinds[i]
		for _, f := range r.Fields {
			if !f.Link || f.Type != k.Name {
				continue
			}
			edge := atlasEdge{Field: f.Name, Kind: r.Name, Lifecycle: f.Lifecycle, Array: f.Array, Nodes: []atlasNode{}}
			rs, err := sel(fmt.Sprintf("SELECT %s FROM %s%s WHERE %s.id = %d LIMIT %d", strings.Join(scalarNames(r), ", "), r.Name, asOfClause(req.AsOf), f.Name, id, req.Limit))
			if err != nil {
				continue // a link shape the query language cannot follow backwards is skipped, not fatal
			}
			for _, x := range rs {
				edge.Nodes = append(edge.Nodes, atlasNode{Kind: r.Name, ID: toInt(x["id"]), Label: labelFor(r, x)})
			}
			edge.Count = int64(len(edge.Nodes))
			if cs, err := sel(fmt.Sprintf("SELECT COUNT(*) AS n FROM %s%s WHERE %s.id = %d", r.Name, asOfClause(req.AsOf), f.Name, id)); err == nil && len(cs) > 0 {
				edge.Count = toInt(cs[0]["n"])
			}
			out.In = append(out.In, edge)
		}
	}
	// what removing it would do, asked of the engine itself (only for the present)
	if req.AsOf == 0 {
		out.Impact = map[string]atlasImpact{}
		for _, verb := range []string{"DELETE", "PURGE"} {
			res, err := do(sambandha.Request{Statement: fmt.Sprintf("EXPLAIN %s FROM %s WHERE id = %d", verb, k.Name, id)})
			if err != nil {
				out.Impact[strings.ToLower(verb)] = atlasImpact{OK: false, Text: err.Error()}
				continue
			}
			out.Impact[strings.ToLower(verb)] = atlasImpact{OK: true, Text: res.Plan}
		}
	}
	return atlasResponse(out, dbPath), nil
}

func atlasResponse(a atlasResult, dbPath string) response {
	data, _ := json.Marshal(a)
	var generic any
	_ = json.Unmarshal(data, &generic)
	return response{OK: true, Database: dbPath, Data: generic}
}
