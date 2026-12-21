package sambandha

import (
	"encoding/json"
	"strconv"
	"strings"
)

// delta is one transaction's fact changes: only changed kinds/nodes,
// never a whole-state snapshot. The log is a chain of deltas;
// replay and AS OF reconstruct state by applying them in order.
//
// Deltas stored in history are immutable snapshots: nodes and kinds are
// deep-copied in, so later in-place updates of live nodes can never rewrite
// a past record.
type delta struct {
	Kinds        map[string]*Kind             `json:"kinds,omitempty"`
	RemovedKinds []string                     `json:"removed_kinds,omitempty"`
	Nodes        map[int64]*Node              `json:"nodes,omitempty"`
	Purged       []int64                      `json:"purged,omitempty"`
	NextID       int64                        `json:"next_id"`
	Invariants   []Invariant                  `json:"invariants,omitempty"`
	Idem         map[string]string            `json:"idem,omitempty"`
	Adopted      map[string]string            `json:"adopted,omitempty"`
	AdoptMaps    map[string]map[string]string `json:"adopt_maps,omitempty"`
	// Replace lists the collections above ("invariants", "idem", "adopted",
	// "adopt_maps") that this delta replaces wholesale on replay, even when
	// the new value is empty (omitempty would otherwise drop the clearing).
	Replace []string `json:"replace,omitempty"`
}

func diffState(prev, cur *state) *delta {
	d := &delta{NextID: cur.NextID}
	for name, k := range cur.Kinds {
		if pk, ok := prev.Kinds[name]; !ok || mustJSON(pk) != mustJSON(k) {
			if d.Kinds == nil {
				d.Kinds = map[string]*Kind{}
			}
			d.Kinds[name] = cloneKind(k)
		}
	}
	for name := range prev.Kinds {
		if _, ok := cur.Kinds[name]; !ok {
			d.RemovedKinds = append(d.RemovedKinds, name)
		}
	}
	for id, n := range cur.Nodes {
		if pn, ok := prev.Nodes[id]; !ok || mustJSON(pn) != mustJSON(n) {
			if d.Nodes == nil {
				d.Nodes = map[int64]*Node{}
			}
			d.Nodes[id] = copyNode(n)
		}
	}
	for id := range prev.Nodes {
		if _, ok := cur.Nodes[id]; !ok {
			d.Purged = append(d.Purged, id)
		}
	}
	if mustJSON(prev.Invariants) != mustJSON(cur.Invariants) {
		d.Invariants = append([]Invariant{}, cur.Invariants...)
		d.Replace = append(d.Replace, "invariants")
	}
	if mustJSON(prev.Idem) != mustJSON(cur.Idem) {
		d.Idem = copyStringMap(cur.Idem)
		d.Replace = append(d.Replace, "idem")
	}
	if mustJSON(prev.Adopted) != mustJSON(cur.Adopted) {
		d.Adopted = copyStringMap(cur.Adopted)
		d.Replace = append(d.Replace, "adopted")
	}
	if mustJSON(prev.AdoptMaps) != mustJSON(cur.AdoptMaps) {
		d.AdoptMaps = make(map[string]map[string]string, len(cur.AdoptMaps))
		for k, v := range cur.AdoptMaps {
			d.AdoptMaps[k] = copyStringMap(v)
		}
		d.Replace = append(d.Replace, "adopt_maps")
	}
	return d
}

func copyStringMap(m map[string]string) map[string]string {
	c := make(map[string]string, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

func (d *delta) replaces(name string) bool {
	for _, r := range d.Replace {
		if r == name {
			return true
		}
	}
	return false
}

// applyDelta applies d to st. Nodes are deep-copied so the state never
// aliases the (immutable) history record it came from.
func applyDelta(st *state, d *delta) {
	if d == nil {
		return
	}
	for name, k := range d.Kinds {
		st.Kinds[name] = cloneKind(k)
	}
	for _, name := range d.RemovedKinds {
		delete(st.Kinds, name)
	}
	for id, n := range d.Nodes {
		st.Nodes[id] = copyNode(n)
	}
	for _, id := range d.Purged {
		delete(st.Nodes, id)
	}
	if d.NextID > st.NextID {
		st.NextID = d.NextID
	}
	if d.Invariants != nil || d.replaces("invariants") {
		st.Invariants = append([]Invariant{}, d.Invariants...)
	}
	if d.Idem != nil || d.replaces("idem") {
		st.Idem = copyStringMap(d.Idem)
	}
	if d.Adopted != nil || d.replaces("adopted") {
		st.Adopted = copyStringMap(d.Adopted)
	}
	if d.AdoptMaps != nil || d.replaces("adopt_maps") {
		st.AdoptMaps = make(map[string]map[string]string, len(d.AdoptMaps))
		for k, v := range d.AdoptMaps {
			st.AdoptMaps[k] = copyStringMap(v)
		}
	}
}

// cloneKind deep-copies a kind (fields included).
func cloneKind(k *Kind) *Kind {
	if k == nil {
		return nil
	}
	c := &Kind{Name: k.Name, Relation: k.Relation,
		Unique: append([]string(nil), k.Unique...),
		NatKey: append([]string(nil), k.NatKey...)}
	for _, f := range k.Fields {
		fc := *f
		fc.Enum = append([]string(nil), f.Enum...)
		fc.NatKeyComp = append([]string(nil), f.NatKeyComp...)
		fc.Default = copyValue(f.Default)
		c.Fields = append(c.Fields, &fc)
	}
	return c
}

// copyNode deep-copies a node without a JSON round trip, so Go value types
// (int64, Decimal, ...) are preserved exactly.
func copyNode(n *Node) *Node {
	if n == nil {
		return nil
	}
	c := &Node{ID: n.ID, Kind: n.Kind, Gen: n.Gen, Deleted: n.Deleted, pending: n.pending}
	if n.Fields != nil {
		c.Fields = make(map[string]any, len(n.Fields))
		for k, v := range n.Fields {
			c.Fields[k] = copyValue(v)
		}
	}
	if n.Links != nil {
		c.Links = make(map[string][]int64, len(n.Links))
		for k, v := range n.Links {
			c.Links[k] = append([]int64{}, v...)
		}
	}
	return c
}

// snapshotNode makes an independent node header for the history record while
// sharing its immutable maps with the live node. touchNode detaches those maps
// before any later mutation, so a committed delta remains stable without
// retaining a second full copy of every field and link map.
func snapshotNode(n *Node) *Node {
	if n == nil {
		return nil
	}
	return &Node{ID: n.ID, Kind: n.Kind, Fields: n.Fields, Links: n.Links,
		Gen: n.Gen, Deleted: n.Deleted, pending: n.pending}
}

func copyValue(v any) any {
	switch x := v.(type) {
	case []any:
		c := make([]any, len(x))
		for i, e := range x {
			c[i] = copyValue(e)
		}
		return c
	case map[string]any:
		c := make(map[string]any, len(x))
		for k, e := range x {
			c[k] = copyValue(e)
		}
		return c
	case []float64:
		return append([]float64(nil), x...)
	case []string:
		return append([]string(nil), x...)
	case []int64:
		return append([]int64(nil), x...)
	}
	return v
}

// cloneNode is kept for callers that want an independent copy of a node.
func cloneNode(n *Node) *Node { return copyNode(n) }

// ---------- typed reload ----------
//
// The fact log is JSON. Reading it back with the standard decoder turns
// int64 into float64 and loses Decimal. The log is therefore decoded with
// UseNumber and every field is re-typed from its declared kind, so a
// reopened database holds exactly the Go types it held before.

// retypeValue converts a decoded JSON value to the canonical Go type for a
// field of the given declared type. Unknown fields fall back to a generic
// rule (integer literal -> int64, other numbers -> float64).
func retypeValue(typ string, v any) any {
	switch x := v.(type) {
	case json.Number:
		switch strings.ToLower(typ) {
		case "decimal", "float":
			return Decimal(x.String())
		case "text", "uuid", "geo", "json", "date", "datetime", "time", "enum":
			return x.String()
		}
		if i, err := strconv.ParseInt(x.String(), 10, 64); err == nil {
			return i
		}
		f, _ := x.Float64()
		return f
	case string:
		switch strings.ToLower(typ) {
		case "decimal", "float":
			return Decimal(x)
		}
		return x
	case []any:
		for i, e := range x {
			x[i] = retypeValue(typ, e)
		}
		return x
	case map[string]any:
		for k, e := range x {
			x[k] = retypeValue("", e)
		}
		return x
	}
	return v
}

func retypeNode(k *Kind, n *Node) {
	if n == nil {
		return
	}
	for name, v := range n.Fields {
		typ := ""
		if k != nil {
			if f := k.field(name); f != nil && !f.Link {
				typ = f.Type
			}
		}
		n.Fields[name] = retypeValue(typ, v)
	}
}

// retypeDelta re-types the nodes of a freshly decoded delta. kinds resolves
// a node's kind: the delta's own declarations win over the replayed state.
func retypeDelta(st *state, d *delta) {
	if d == nil {
		return
	}
	for _, n := range d.Nodes {
		k := d.Kinds[n.Kind]
		if k == nil && st != nil {
			k = st.Kinds[n.Kind]
		}
		retypeNode(k, n)
	}
}

func retypeState(s *state) {
	if s == nil {
		return
	}
	for _, n := range s.Nodes {
		retypeNode(s.Kinds[n.Kind], n)
	}
}

func (d *DB) markDirty(id int64) {
	if d.dirtyNodes == nil {
		d.dirtyNodes = map[int64]bool{}
	}
	d.dirtyNodes[id] = true
}

// touchNode must be called before any in-place mutation of an existing
// node. It always marks the node dirty (so the commit delta carries it,
// inside or outside an explicit transaction) and journals the pre-mutation
// copy for statement rollback when an undo journal is active.
func (d *DB) touchNode(n *Node) {
	d.markDirty(n.ID)
	if d.undo != nil {
		if _, ok := d.undo[n.ID]; !ok {
			d.undo[n.ID] = copyNode(n)
		}
	}
	if n.historyShared {
		fields := make(map[string]any, len(n.Fields))
		for k, v := range n.Fields {
			fields[k] = copyValue(v)
		}
		links := make(map[string][]int64, len(n.Links))
		for k, ids := range n.Links {
			links[k] = append([]int64(nil), ids...)
		}
		n.Fields, n.Links = fields, links
		n.historyShared = false
	}
}
