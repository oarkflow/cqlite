// Package sambandha implements the relationship-first architecture
// described in docs/SAMBANDHA.md: things and n-ary relations declared
// with contracts, stored as immutable facts with history, queried by
// following paths. No JOINs, foreign keys or NULL in user code.
package sambandha

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	cqlite "github.com/oarkflow/cqlite"
)

const Version = "1.0.0"

// Decimal is an exact decimal value stored as canonical text.
type Decimal string

type Options struct {
	Passphrase string // AES-256-GCM encryption of the fact log
	Strict     bool   // disable auto-creation, provisioning and cascades
	SyncOff    bool
}

type Field struct {
	Name       string   `json:"name"`
	Type       string   `json:"type"` // text,int,decimal,bool,date,datetime,uuid,json,enum, or a kind name
	Enum       []string `json:"enum,omitempty"`
	Array      bool     `json:"array,omitempty"`
	Link       bool     `json:"link,omitempty"`
	NaturalKey bool     `json:"natural_key,omitempty"`
	Lifecycle  string   `json:"lifecycle,omitempty"` // OWNED, OWNED-BY, SHARED, REFERENCED
	Restrict   bool     `json:"restrict,omitempty"`
	Cascade    bool     `json:"cascade,omitempty"`
	Required   bool     `json:"required,omitempty"`
	Auto       bool     `json:"auto,omitempty"`
	Optional   bool     `json:"optional,omitempty"`
	CheckOp    string   `json:"check_op,omitempty"`
	CheckVal   float64  `json:"check_val,omitempty"`
	NatKeyComp []string `json:"-"`
	Default    any      `json:"default,omitempty"`
}

type Kind struct {
	Name     string   `json:"name"`
	Relation bool     `json:"relation,omitempty"`
	Fields   []*Field `json:"fields"`
	Unique   []string `json:"unique,omitempty"`
	NatKey   []string `json:"nat_key,omitempty"` // composite natural key
	fieldMap map[string]*Field
}

func (k *Kind) field(name string) *Field {
	if k.fieldMap == nil {
		k.fieldMap = map[string]*Field{}
		for _, f := range k.Fields {
			k.fieldMap[strings.ToLower(f.Name)] = f
		}
	}
	if f, ok := k.fieldMap[name]; ok {
		return f
	}
	return k.fieldMap[strings.ToLower(name)]
}
func (k *Kind) naturalKeyFields() []string {
	if len(k.NatKey) > 0 {
		return k.NatKey
	}
	for _, f := range k.Fields {
		if f.NaturalKey {
			return []string{f.Name}
		}
	}
	return nil
}

// Node is one thing instance or one relation fact.
type Node struct {
	ID            int64              `json:"id"`
	Kind          string             `json:"kind"`
	Fields        map[string]any     `json:"fields,omitempty"`
	Links         map[string][]int64 `json:"links,omitempty"`
	Gen           int64              `json:"gen"`
	Deleted       bool               `json:"deleted,omitempty"`
	pending       bool
	historyShared bool
}

type Invariant struct {
	Kind string `json:"kind"`
	LHS  string `json:"lhs"`
	RHS  string `json:"rhs"`
}

type state struct {
	Kinds      map[string]*Kind             `json:"kinds"`
	Nodes      map[int64]*Node              `json:"nodes"`
	NextID     int64                        `json:"next_id"`
	Invariants []Invariant                  `json:"invariants,omitempty"`
	Idem       map[string]string            `json:"idem,omitempty"`
	Adopted    map[string]string            `json:"adopted,omitempty"` // table -> kind
	AdoptMaps  map[string]map[string]string `json:"adopt_maps,omitempty"`
}

func newState() *state {
	return &state{Kinds: map[string]*Kind{}, Nodes: map[int64]*Node{}, NextID: 1,
		Idem: map[string]string{}, Adopted: map[string]string{}, AdoptMaps: map[string]map[string]string{}}
}
func (s *state) clone() *state {
	c := &state{
		Kinds:     make(map[string]*Kind, len(s.Kinds)),
		Nodes:     make(map[int64]*Node, len(s.Nodes)),
		NextID:    s.NextID,
		Idem:      make(map[string]string, len(s.Idem)),
		Adopted:   make(map[string]string, len(s.Adopted)),
		AdoptMaps: make(map[string]map[string]string, len(s.AdoptMaps)),
	}
	for k, v := range s.Kinds {
		c.Kinds[k] = v
	}
	for id, n := range s.Nodes {
		cp := &Node{ID: n.ID, Kind: n.Kind, Gen: n.Gen, Deleted: n.Deleted,
			Fields: make(map[string]any, len(n.Fields)),
			Links:  make(map[string][]int64, len(n.Links))}
		for k, v := range n.Fields {
			cp.Fields[k] = v
		}
		for k, v := range n.Links {
			cp.Links[k] = append([]int64{}, v...)
		}
		c.Nodes[id] = cp
	}
	c.Invariants = append([]Invariant{}, s.Invariants...)
	for k, v := range s.Idem {
		c.Idem[k] = v
	}
	for k, v := range s.Adopted {
		c.Adopted[k] = v
	}
	for k, v := range s.AdoptMaps {
		m := make(map[string]string, len(v))
		for kk, vv := range v {
			m[kk] = vv
		}
		c.AdoptMaps[k] = m
	}
	return c
}

type txRecord struct {
	Tx     int64     `json:"tx"`
	Time   time.Time `json:"time"`
	Stmt   string    `json:"stmt"`
	Prev   string    `json:"prev"`
	Hash   string    `json:"hash"`
	CRC    uint32    `json:"crc"`
	State  *state    `json:"state,omitempty"` // legacy snapshot records
	Delta  *delta    `json:"delta,omitempty"`
	Sealed string    `json:"sealed,omitempty"` // encrypted state+stmt payload
}

type DB struct {
	mu           sync.RWMutex
	path         string
	opts         Options
	st           *state
	tx           int64
	history      []txRecord
	source       *cqlite.DB
	inTx         bool
	txSnap       *state
	closed       bool
	lastCommit   *state
	idx          *index
	idxState     *state
	dirtyNodes   map[int64]bool
	undo         map[int64]*Node
	lexCache     map[string][]tok
	pendingPurge []int64              // PURGE victims; history is erased only when the write commits
	unbound      *unboundInserts      // rows ExecSQL inserted without an id, waiting for the source's
	lastColumns  []string             // select-list order of the statement just run (see takeColumns)
	ctes         map[string]*cteTable // CTEs visible to the statement being run (lower-cased name)
	subErr       error                // first error raised while evaluating an IN (SELECT ...) subquery
	deferTail    bool                 // the next select leaves its ORDER BY / LIMIT / OFFSET to the compound query
	noColumnar   bool                 // test hook: force the general GROUP BY path
	schemaDirty  bool                 // kinds, invariants, idempotency keys or adoption changed since the last commit
	purgeSink    *[]int64             // while a PURGE runs: collects every node the delete removes

	guardMu     sync.RWMutex    // protects guardSet (read by the source authorizer)
	guardSet    map[string]bool // folded names of adopted tables
	mirrorMu    sync.Mutex
	mirrorNonce string // secret tag of the one in-flight ExecSQL mirror write
}

// Open opens (or creates) a Sambandha database at path. The file is a
// hash-chained append-only fact log; each record carries the fact
// state after its transaction, so replay and AS OF are exact.
func Open(path string, opts Options) (*DB, error) {
	d := &DB{path: path, opts: opts, st: newState(), dirtyNodes: map[int64]bool{}}
	if path == "" || path == ":memory:" {
		d.path = ""
		return d, nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil && filepath.Dir(path) != "." {
		return nil, err
	}
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return d, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	dec := json.NewDecoder(f)
	dec.UseNumber() // keep numeric literals exact; re-typed from the schema below
	prev := ""
	for {
		var rec txRecord
		if err := dec.Decode(&rec); err != nil {
			if err == io.EOF {
				break
			}
			return nil, fmt.Errorf("sambandha: corrupt fact log: %w", err)
		}
		if rec.Prev != prev {
			return nil, fmt.Errorf("sambandha: fact log hash chain broken at tx %d", rec.Tx)
		}
		var payload []byte
		if rec.Sealed != "" {
			plain, err := d.unseal(rec.Sealed)
			if err != nil {
				return nil, fmt.Errorf("sambandha: cannot decrypt fact log (wrong passphrase?): %w", err)
			}
			var inner struct {
				Stmt  string `json:"stmt"`
				State *state `json:"state"`
				Delta *delta `json:"delta"`
			}
			idec := json.NewDecoder(bytes.NewReader(plain))
			idec.UseNumber()
			if err := idec.Decode(&inner); err != nil {
				return nil, err
			}
			rec.Stmt, rec.State, rec.Delta = inner.Stmt, inner.State, inner.Delta
			if rec.Delta != nil {
				payload = plain
			}
		} else if rec.Delta != nil {
			payload = recordPayload(rec.Stmt, rec.Delta)
		}
		if rec.State == nil && rec.Delta == nil {
			return nil, fmt.Errorf("sambandha: empty tx record %d", rec.Tx)
		}
		// Recompute CRC and hash from the record's own content: the chain
		// proves order, the recomputation proves the content was not edited.
		// (Legacy snapshot records carry no delta payload and are chain-checked only.)
		if payload != nil {
			if err := checkRecordIntegrity(&rec, payload); err != nil {
				return nil, err
			}
		}
		if rec.State != nil {
			retypeState(rec.State)
			d.st = rec.State // legacy snapshot
		} else {
			retypeDelta(d.st, rec.Delta)
			applyDelta(d.st, rec.Delta)
		}
		d.history = append(d.history, rec)
		d.tx = rec.Tx
		prev = rec.Hash
	}
	d.lastCommit = d.st.metaSnapshot()
	d.refreshGuard()
	return d, nil
}

// recordPayload is the exact byte string a record's CRC and hash cover.
func recordPayload(stmt string, dlt *delta) []byte {
	if b, ok := appendRecordPayload(make([]byte, 0, 256+len(stmt)), stmt, dlt); ok {
		return b
	}
	return marshalRecordPayload(stmt, dlt)
}

func marshalRecordPayload(stmt string, dlt *delta) []byte {
	b, _ := json.Marshal(struct {
		Stmt  string `json:"stmt"`
		Delta *delta `json:"delta"`
	}{stmt, dlt})
	return b
}

func recordHash(prev string, payload []byte) string {
	h := sha256.New()
	_, _ = h.Write([]byte(prev))
	_, _ = h.Write(payload)
	return hex.EncodeToString(h.Sum(nil))
}

func checkRecordIntegrity(rec *txRecord, payload []byte) error {
	if crc32.ChecksumIEEE(payload) != rec.CRC {
		return fmt.Errorf("sambandha: fact log record %d fails its CRC (content altered or corrupt)", rec.Tx)
	}
	if recordHash(rec.Prev, payload) != rec.Hash {
		return fmt.Errorf("sambandha: fact log record %d fails its hash (content altered)", rec.Tx)
	}
	return nil
}

// chainRecord stamps rec with prev, its CRC and its hash.
func chainRecord(rec *txRecord, prev string) []byte {
	rec.Prev = prev
	payload := recordPayload(rec.Stmt, rec.Delta)
	rec.CRC = crc32.ChecksumIEEE(payload)
	rec.Hash = recordHash(prev, payload)
	return payload
}

func (d *DB) key() []byte {
	h := sha256.Sum256([]byte(d.opts.Passphrase))
	return h[:]
}
func (d *DB) seal(plain []byte) (string, error) {
	block, err := aes.NewCipher(d.key())
	if err != nil {
		return "", err
	}
	g, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, g.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	return hex.EncodeToString(g.Seal(nonce, nonce, plain, nil)), nil
}
func (d *DB) unseal(s string) ([]byte, error) {
	raw, err := hex.DecodeString(s)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(d.key())
	if err != nil {
		return nil, err
	}
	g, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	if len(raw) < g.NonceSize() {
		return nil, fmt.Errorf("sealed record too short")
	}
	return g.Open(nil, raw[:g.NonceSize()], raw[g.NonceSize():], nil)
}

// commitLocked appends the current state as a new hash-chained record.
func (d *DB) commitLocked(stmt string) error {
	d.tx++
	hadBaseline := d.lastCommit != nil
	if !hadBaseline {
		d.lastCommit = newState()
	}
	if d.dirtyNodes == nil {
		d.dirtyNodes = map[int64]bool{}
	}
	// Every node mutation goes through touchNode/markDirty/createNode, so the
	// dirty set is the complete write set. Schema-level parts are small and
	// are diffed separately.
	dlt := &delta{NextID: d.st.NextID, Nodes: map[int64]*Node{}}
	for id := range d.dirtyNodes {
		if n, ok := d.st.Nodes[id]; ok {
			dlt.Nodes[id] = snapshotNode(n)
			n.historyShared = true
		} else {
			dlt.Purged = append(dlt.Purged, id)
		}
	}
	sort.Slice(dlt.Purged, func(i, j int) bool { return dlt.Purged[i] < dlt.Purged[j] })
	// The schema-level parts are diffed only when a statement touched them
	// (every such site sets schemaDirty). A data-only commit, the common case,
	// then costs nothing for them instead of JSON-comparing every kind.
	schemaChanged := d.schemaDirty || !hadBaseline
	if schemaChanged {
		small := diffState(&state{Kinds: d.lastCommit.Kinds, Nodes: map[int64]*Node{},
			Invariants: d.lastCommit.Invariants, Idem: d.lastCommit.Idem,
			Adopted: d.lastCommit.Adopted, AdoptMaps: d.lastCommit.AdoptMaps},
			&state{Kinds: d.st.Kinds, Nodes: map[int64]*Node{},
				Invariants: d.st.Invariants, Idem: d.st.Idem,
				Adopted: d.st.Adopted, AdoptMaps: d.st.AdoptMaps})
		dlt.Kinds, dlt.RemovedKinds, dlt.Invariants, dlt.Idem = small.Kinds, small.RemovedKinds, small.Invariants, small.Idem
		dlt.Adopted, dlt.AdoptMaps, dlt.Replace = small.Adopted, small.AdoptMaps, small.Replace
	}
	rec := txRecord{Tx: d.tx, Time: time.Now().UTC(), Stmt: stmt, Delta: dlt}
	prev := ""
	if n := len(d.history); n > 0 {
		prev = d.history[n-1].Hash
	}
	payload := chainRecord(&rec, prev)
	out := rec
	if d.opts.Passphrase != "" {
		sealed, err := d.seal(payload)
		if err != nil {
			d.tx--
			return err
		}
		out.Sealed = sealed
		out.State = nil
		out.Delta = nil
		out.Stmt = ""
	}
	if d.path != "" {
		f, err := os.OpenFile(d.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			d.tx--
			return err
		}
		enc := json.NewEncoder(f)
		if err := enc.Encode(out); err != nil {
			f.Close()
			d.tx--
			return err
		}
		if !d.opts.SyncOff {
			if err := f.Sync(); err != nil {
				f.Close()
				d.tx--
				return err
			}
		}
		f.Close()
	}
	d.history = append(d.history, rec)
	if schemaChanged {
		d.lastCommit = d.st.metaSnapshot()
	} else {
		d.lastCommit.NextID = d.st.NextID
	}
	d.schemaDirty = false
	d.dirtyNodes = map[int64]bool{}
	// PURGE erases history only now that the write is durable.
	if len(d.pendingPurge) > 0 {
		ids := d.pendingPurge
		d.pendingPurge = nil
		if err := d.erasePurged(ids); err != nil {
			return &postCommitError{err}
		}
	}
	return nil
}

// postCommitError marks a failure that happened after the transaction was
// already durable in the log (the PURGE erasure pass). The state must not be
// rolled back: the log has it.
type postCommitError struct{ error }

func (e *postCommitError) Unwrap() error { return e.error }

func isPostCommit(err error) bool {
	var pe *postCommitError
	return errors.As(err, &pe)
}

func (d *DB) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closed = true
	return nil
}

// AttachSource sets the cQlite database used by ADOPT TABLE and installs a
// guard so adopted tables can only be written through ExecSQL (which
// enforces contracts). Any authorizer already set on src keeps running: the
// guard is chained after it, never replacing it.
func (d *DB) AttachSource(src *cqlite.DB) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.source = src
	d.refreshGuard()
	prev := src.GetAuthorizer()
	src.SetAuthorizer(func(action, table, sql string) error {
		if prev != nil {
			if err := prev(action, table, sql); err != nil {
				return err
			}
		}
		if d.isMirrorWrite(sql) {
			return nil
		}
		if t := d.guardedTarget(sql); t != "" {
			return fmt.Errorf("table %q is adopted by Sambandha; write via ExecSQL so contracts are enforced", t)
		}
		return nil
	})
}

// refreshGuard rebuilds the folded set of adopted table names that the
// source authorizer consults. The authorizer must not take d.mu (it runs
// while ExecSQL holds it), so it reads this separately locked copy.
func (d *DB) refreshGuard() {
	set := make(map[string]bool, len(d.st.Adopted))
	for t := range d.st.Adopted {
		set[strings.ToLower(t)] = true
	}
	d.guardMu.Lock()
	d.guardSet = set
	d.guardMu.Unlock()
}

// beginMirror tags the next source write as ExecSQL's own mirror write. The
// tag is a fresh random nonce, valid for exactly one call, so a write from
// any other goroutine (which cannot know it) is still guarded.
func (d *DB) beginMirror(sql string) string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	nonce := hex.EncodeToString(b)
	d.mirrorMu.Lock()
	d.mirrorNonce = nonce
	d.mirrorMu.Unlock()
	return "/*sambandha:" + nonce + "*/ " + sql
}

func (d *DB) endMirror() {
	d.mirrorMu.Lock()
	d.mirrorNonce = ""
	d.mirrorMu.Unlock()
}

func (d *DB) isMirrorWrite(sql string) bool {
	d.mirrorMu.Lock()
	nonce := d.mirrorNonce
	d.mirrorMu.Unlock()
	return nonce != "" && strings.HasPrefix(strings.TrimSpace(sql), "/*sambandha:"+nonce+"*/")
}

// guardedTarget returns the adopted table the statement would modify, or "".
func (d *DB) guardedTarget(sql string) string {
	d.guardMu.RLock()
	set := d.guardSet
	d.guardMu.RUnlock()
	if len(set) == 0 {
		return ""
	}
	for _, t := range sqlWriteTargets(sql) {
		if set[strings.ToLower(t)] {
			return t
		}
	}
	return ""
}

// Verify checks the hash chain, each record's content hash and CRC, and
// derived-state consistency (link targets).
func (d *DB) Verify() error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	prev := ""
	for _, rec := range d.history {
		if rec.Prev != prev {
			return fmt.Errorf("hash chain broken at tx %d", rec.Tx)
		}
		if rec.Delta != nil {
			if err := checkRecordIntegrity(&rec, recordPayload(rec.Stmt, rec.Delta)); err != nil {
				return err
			}
		}
		prev = rec.Hash
	}
	if err := d.verifyStateLocked(); err != nil {
		return err
	}
	return d.verifyAdoptedLocked()
}

// verifyAdoptedLocked compares each adopted table with Sambandha's copy of it. The
// contracts only see writes made through ExecSQL; a table changed some other way
// (another process, the file edited directly) no longer matches, and this says so.
func (d *DB) verifyAdoptedLocked() error {
	if d.source == nil {
		return nil
	}
	for table, kind := range d.st.Adopted {
		have := 0
		for _, n := range d.st.Nodes {
			if n.Kind == kind && !n.Deleted {
				have++
			}
		}
		rows, err := d.source.Query(context.Background(), `SELECT COUNT(*) FROM "`+strings.ReplaceAll(table, `"`, `""`)+`"`)
		if err != nil {
			return fmt.Errorf("adopted table %s cannot be read: %w", table, err)
		}
		row, ok := rows.Next()
		if !ok || len(row) == 0 {
			continue
		}
		if want := fmt.Sprint(row[0]); want != fmt.Sprint(have) {
			return fmt.Errorf("adopted table %s has %s rows but its contracts know %d: it was changed outside ExecSQL; RELEASE it and ADOPT it again to resynchronise", table, want, have)
		}
	}
	return nil
}

// Stats returns counts for inspection.
func (d *DB) Stats() map[string]any {
	d.mu.RLock()
	defer d.mu.RUnlock()
	kinds := map[string]int{}
	live := 0
	for _, n := range d.st.Nodes {
		if !n.Deleted {
			kinds[n.Kind]++
			live++
		}
	}
	return map[string]any{"tx": d.tx, "live_nodes": live, "by_kind": kinds,
		"declared_kinds": len(d.st.Kinds), "history_records": len(d.history)}
}

// Compact writes permutation segment indexes (by-type, adjacency,
// role, natural-key) beside the log and returns their sizes. Segments
// are derived state: rebuildable from the log at any time.
func (d *DB) Compact() (map[string]int, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	byType := map[string][]int64{}
	adj := map[int64][]string{}
	role := map[string][]int64{}
	nat := map[string]int64{}
	ids := make([]int64, 0, len(d.st.Nodes))
	for id, n := range d.st.Nodes {
		if !n.Deleted {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		n := d.st.Nodes[id]
		byType[n.Kind] = append(byType[n.Kind], id)
		for r, targets := range n.Links {
			for _, t := range targets {
				adj[t] = append(adj[t], fmt.Sprintf("%d:%s", id, r))
				adj[id] = append(adj[id], fmt.Sprintf("%d:%s", t, r))
				role[n.Kind+"."+r] = append(role[n.Kind+"."+r], id)
			}
		}
		if k := d.st.Kinds[n.Kind]; k != nil {
			if nk := k.naturalKeyFields(); len(nk) > 0 {
				nat[n.Kind+"|"+keyOf(n, nk)] = id
			}
		}
	}
	segs := map[string]any{"by_type": byType, "role": role, "natural_key": nat}
	sizes := map[string]int{}
	// binary CSR adjacency segment (delta-encoded, mmap-readable)
	csr := map[int64][]int64{}
	for _, id := range ids {
		n := d.st.Nodes[id]
		for _, targets := range n.Links {
			csr[id] = append(csr[id], targets...)
		}
	}
	if d.path != "" {
		dir := d.path + ".segments"
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
		sz, err := writeCSRSegment(filepath.Join(dir, "adjacency.seg"), csr)
		if err != nil {
			return nil, err
		}
		sizes["adjacency"] = sz
		for name, v := range segs {
			b, _ := json.Marshal(v)
			if err := os.WriteFile(filepath.Join(dir, name+".json"), b, 0o644); err != nil {
				return nil, err
			}
			sizes[name] = len(b)
		}
	} else {
		for name, v := range segs {
			b, _ := json.Marshal(v)
			sizes[name] = len(b)
		}
		// measure CSR size via temp encode
		tmp := filepath.Join(os.TempDir(), "sambandha-csr-measure.seg")
		sz, err := writeCSRSegment(tmp, csr)
		if err == nil {
			sizes["adjacency"] = sz
			os.Remove(tmp)
		}
	}
	return sizes, nil
}

func keyOf(n *Node, fields []string) string {
	parts := make([]string, len(fields))
	for i, f := range fields {
		parts[i] = fmt.Sprint(n.Fields[f])
	}
	return strings.Join(parts, "\x00")
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}
func writeFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// shallowClone copies maps but shares nodes; existing-node mutations
// are journaled via touchNode so statement rollback stays exact
// without deep-copying the whole state per statement.
func (s *state) shallowClone() *state {
	c := &state{
		Kinds:      make(map[string]*Kind, len(s.Kinds)),
		Nodes:      make(map[int64]*Node, len(s.Nodes)),
		NextID:     s.NextID,
		Idem:       make(map[string]string, len(s.Idem)),
		Adopted:    make(map[string]string, len(s.Adopted)),
		AdoptMaps:  make(map[string]map[string]string, len(s.AdoptMaps)),
		Invariants: append([]Invariant{}, s.Invariants...),
	}
	for k, v := range s.Kinds {
		c.Kinds[k] = v
	}
	for id, n := range s.Nodes {
		c.Nodes[id] = n
	}
	for k, v := range s.Idem {
		c.Idem[k] = v
	}
	for k, v := range s.Adopted {
		c.Adopted[k] = v
	}
	for k, v := range s.AdoptMaps {
		c.AdoptMaps[k] = v
	}
	return c
}

// metaClone copies only schema-level maps (small), not nodes. Kinds are
// shared: it is the cheap per-statement rollback snapshot.
func (s *state) metaClone() *state {
	c := &state{Kinds: make(map[string]*Kind, len(s.Kinds)), Nodes: map[int64]*Node{},
		NextID: s.NextID, Idem: make(map[string]string, len(s.Idem)),
		Adopted:    make(map[string]string, len(s.Adopted)),
		AdoptMaps:  make(map[string]map[string]string, len(s.AdoptMaps)),
		Invariants: append([]Invariant{}, s.Invariants...)}
	for k, v := range s.Kinds {
		c.Kinds[k] = v
	}
	for k, v := range s.Idem {
		c.Idem[k] = v
	}
	for k, v := range s.Adopted {
		c.Adopted[k] = v
	}
	for k, v := range s.AdoptMaps {
		c.AdoptMaps[k] = copyStringMap(v)
	}
	return c
}

// metaSnapshot is metaClone with independent kinds: the committed baseline
// that the next commit's schema diff is taken against, immune to in-place
// edits of live kinds.
func (s *state) metaSnapshot() *state {
	c := s.metaClone()
	for k, v := range c.Kinds {
		c.Kinds[k] = cloneKind(v)
	}
	return c
}

// takeColumns returns and clears the column order of the last select list.
func (d *DB) takeColumns() []string {
	c := d.lastColumns
	d.lastColumns = nil
	return c
}

// KindInfo describes one declared thing or relation.
type KindInfo struct {
	Name     string
	Relation bool
	Fields   []FieldInfo
}

// FieldInfo describes one field or role of a kind.
type FieldInfo struct {
	Name       string
	Type       string // scalar type, enum, or the kind a role points to
	Array      bool
	Link       bool   // a role pointing at another kind
	Lifecycle  string // OWNED, OWNED-BY, SHARED, REFERENCED for roles
	NaturalKey bool
	Required   bool
}

// Kinds lists the declared things and relations, sorted by name.
func (d *DB) Kinds() []KindInfo {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]KindInfo, 0, len(d.st.Kinds))
	for _, k := range d.st.Kinds {
		ki := KindInfo{Name: k.Name, Relation: k.Relation}
		nk := map[string]bool{}
		for _, f := range k.naturalKeyFields() {
			nk[f] = true
		}
		for _, f := range k.Fields {
			ki.Fields = append(ki.Fields, FieldInfo{Name: f.Name, Type: f.Type, Array: f.Array, Link: f.Link,
				Lifecycle: f.Lifecycle, NaturalKey: nk[f.Name] || f.NaturalKey, Required: f.Required})
		}
		out = append(out, ki)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// AdoptedTables lists the source tables governed by contracts (ADOPT TABLE),
// sorted, so a client can route plain SQL writes to ExecSQL.
func (d *DB) AdoptedTables() []string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]string, 0, len(d.st.Adopted))
	for t := range d.st.Adopted {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

// unboundInserts are the nodes an ExecSQL INSERT created for rows whose id the
// source database assigns (autoincrement). Once the source has written them
// their ids are read back, so later statements can refer to the new rows.
type unboundInserts struct {
	table string // the adopted table, as spelled when adopted
	nodes []int64
}
