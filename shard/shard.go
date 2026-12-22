// Package shard spreads tables over several databases (shards) behind one SQL
// entry point, the Router.
//
// Placement. A table is either hash-sharded on one key column, range-sharded on
// an integer key, or a reference table copied to every shard. Hash-sharded
// tables share one bucket map (Buckets fixed buckets, each owned by a shard),
// so tables sharded on the same kind of key are co-located: a row of orders
// with customer_id = 7 lives on the shard that holds customers with id = 7.
// Adding a shard moves whole buckets (AddShard).
//
// Reads. A statement that pins the shard key (key = 7, key IN (1, 2)) goes
// to the shards that can hold the rows, whatever else it contains. Joins whose
// ON/WHERE equate the shard keys, and joins with reference tables, run on each
// shard and the results are merged. Aggregates (count, sum, min, max, avg, with
// or without GROUP BY), ORDER BY, LIMIT and DISTINCT are merged at the router.
// Anything else (subqueries, CTEs, set operations, windows, joins across
// unrelated keys) is answered by gathering the tables into a scratch database
// and running the statement there, so every query returns the right answer;
// only the cost differs. Explain tells which strategy a statement gets.
//
// Writes. Rows are routed by key. A write that touches several shards is made
// atomic with two-phase commit and a durable decision log (Atomic and Exec both
// use it), so it either happens on every shard or on none, also across a
// coordinator crash (Recover).
//
// Replicated shards refuse statements that would differ between replicas
// (random(), now()); pass such values as arguments. Stand-alone shards accept them.
//
// Queries and writes are serialized through Meta's durable coordinator lock.
// A cross-shard read therefore observes one common point in the router's
// serialized operation order, provided every writer uses this Router and its
// prepared-operation recovery window is not exceeded. Direct writes to a
// backend bypass this guarantee. UNIQUE constraints other than the shard key
// are still enforced per shard only; foreign keys do not span shards;
// AUTOINCREMENT counters are per shard, so supply shard keys yourself.
package shard

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/cluster"
	"github.com/oarkflow/cqlite/internal/sqlparser"
	"github.com/oarkflow/cqlite/internal/sqlparser/ast"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
)

// Backend is one shard: a stand-alone database (cluster.Local) or a replicated
// group (Replicated).
type Backend interface {
	Exec(ctx context.Context, sql string, args ...any) (cqlite.Result, error)
	Query(ctx context.Context, sql string, args ...any) (*cqlite.Rows, error)
	Batch(ctx context.Context, stmts []cluster.Stmt) ([]cqlite.Result, error)
	Prepare(ctx context.Context, txid string, stmts []cluster.Stmt) ([]cqlite.Result, error)
	Commit(ctx context.Context, txid string) error
	Abort(ctx context.Context, txid string) error
	Prepared(ctx context.Context) ([]string, error)
}

// Config configures a Router.
type Config struct {
	Shards []Backend
	// Meta stores the table registry, bucket map and the transaction decision
	// log. Default: the first shard. With a replicated Meta the router itself
	// is stateless and any number of routers can serve the same cluster as long
	// as only one runs DDL or AddShard at a time.
	Meta Backend
	// Buckets is the number of hash buckets, fixed when the cluster is created
	// (default 256). More buckets means finer rebalancing.
	Buckets int
	// ShardRegions names the region of each shard and LocalRegion the region this
	// router runs in. Reads that may use any shard (reference tables, queries
	// over reference tables only) then stay in the local region.
	ShardRegions []string
	LocalRegion  string
	// GatherLimit caps the rows the fallback may pull to the router (default 1,000,000).
	GatherLimit int
}

// TableSpec describes how a table is placed. Use Router.CreateTable.
type TableSpec struct {
	Name string `json:"name"`
	// Key is the shard key column (hash or range placement). Empty for reference tables.
	Key string `json:"key,omitempty"`
	// Reference tables are copied to every shard; reads use one shard.
	Reference bool `json:"reference,omitempty"`
	// Bounds makes the table range-sharded on an integer key: shard i holds keys
	// below Bounds[i], the last shard the rest. Range tables cannot be rebalanced.
	Bounds []int64 `json:"bounds,omitempty"`
	// Lists makes the table geo-partitioned: the key column holds a name (a
	// region, a country) and Lists maps each value to the shard that stores
	// those rows, so data lives in the region it belongs to. Like range tables,
	// list tables are not moved by AddShard.
	Lists map[string]int `json:"lists,omitempty"`

	Columns  []string `json:"columns,omitempty"`
	ColDefs  []string `json:"coldefs,omitempty"` // "name TYPE [COLLATE x]" for the scratch database
	KeyIdx   int      `json:"key_idx"`
	KeyAff   string   `json:"key_aff,omitempty"` // NUMERIC or TEXT
	Collated bool     `json:"collated,omitempty"`
}

func (t *TableSpec) colIndex(name string) int {
	for i, c := range t.Columns {
		if strings.EqualFold(c, name) {
			return i
		}
	}
	return -1
}

type moveState struct {
	To      int   `json:"to"`
	Buckets []int `json:"buckets"`
	Flipped bool  `json:"flipped"`
}

type state struct {
	Version int64                 `json:"version"`
	Shards  int                   `json:"shards"`
	Buckets int                   `json:"buckets"`
	Owner   []int                 `json:"owner"`
	Tables  map[string]*TableSpec `json:"tables"`
	Moving  *moveState            `json:"moving,omitempty"`
}

// Router is the sharded database.
type Router struct {
	cfg    Config
	meta   Backend
	shards []Backend

	mu sync.RWMutex // read: statements; write: DDL and rebalancing
	st state

	pick atomic.Uint64
}

const metaDDL1 = `CREATE TABLE IF NOT EXISTS _shard_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)`
const metaDDL2 = `CREATE TABLE IF NOT EXISTS _shard_txlog (txid TEXT PRIMARY KEY, state TEXT NOT NULL)`
const metaDDL3 = `CREATE TABLE IF NOT EXISTS _shard_coord (id INTEGER PRIMARY KEY, generation INTEGER NOT NULL)`

// Open attaches a router to its shards, creating the registry on first use and
// finishing any transaction or rebalance a previous router left unfinished.
func Open(ctx context.Context, cfg Config) (*Router, error) {
	if len(cfg.Shards) == 0 {
		return nil, errors.New("shard: no shards")
	}
	if cfg.Buckets <= 0 {
		cfg.Buckets = 256
	}
	if cfg.GatherLimit <= 0 {
		cfg.GatherLimit = 1_000_000
	}
	r := &Router{cfg: cfg, meta: cfg.Meta, shards: append([]Backend(nil), cfg.Shards...)}
	if r.meta == nil {
		r.meta = r.shards[0]
	}
	for _, ddl := range []string{metaDDL1, metaDDL2, metaDDL3} {
		if _, err := r.meta.Exec(ctx, ddl); err != nil {
			return nil, err
		}
	}
	if _, err := r.meta.Exec(ctx, `INSERT INTO _shard_coord(id, generation) VALUES (1, 0) ON CONFLICT(id) DO NOTHING`); err != nil {
		return nil, err
	}
	rows, err := r.meta.Query(ctx, `SELECT v FROM _shard_meta WHERE k = 'state'`)
	if err != nil {
		return nil, err
	}
	if row, ok := rows.Next(); ok {
		if err := json.Unmarshal([]byte(fmt.Sprint(row[0])), &r.st); err != nil {
			return nil, fmt.Errorf("shard: corrupt registry: %w", err)
		}
		interrupted := r.st.Moving != nil && !r.st.Moving.Flipped && len(r.shards) == r.st.Shards+1
		if len(r.shards) != r.st.Shards && !interrupted {
			return nil, fmt.Errorf("shard: the cluster has %d shards, %d configured (grow it with AddShard)", r.st.Shards, len(r.shards))
		}
	} else {
		r.st = state{Shards: len(r.shards), Buckets: cfg.Buckets, Tables: map[string]*TableSpec{}}
		r.st.Owner = make([]int, cfg.Buckets)
		for b := range r.st.Owner {
			r.st.Owner[b] = b % len(r.shards)
		}
		if err := r.persist(ctx); err != nil {
			return nil, err
		}
	}
	if err := r.recoverLocked(ctx); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *Router) persist(ctx context.Context) error {
	r.st.Version++
	raw, _ := json.Marshal(&r.st)
	_, err := r.meta.Exec(ctx, `INSERT INTO _shard_meta(k, v) VALUES ('state', ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v`, string(raw))
	return err
}

// Shards returns the number of shards.
func (r *Router) Shards() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.shards)
}

// Tables lists the registered tables.
func (r *Router) Tables() []TableSpec {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []TableSpec
	for _, t := range r.st.Tables {
		out = append(out, *t)
	}
	return out
}

func newTxID() string {
	var b [12]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// ---- placement ----

func normalizeKey(spec *TableSpec, v any) any {
	switch spec.KeyAff {
	case "NUMERIC":
		switch x := v.(type) {
		case string:
			t := strings.TrimSpace(x)
			if i, err := strconv.ParseInt(t, 10, 64); err == nil {
				return i
			}
			if f, err := strconv.ParseFloat(t, 64); err == nil && !strings.ContainsAny(strings.ToLower(t), "xn") {
				return normalizeKey(&TableSpec{KeyAff: "NUMERIC"}, f)
			}
		case float64:
			if x == math.Trunc(x) && math.Abs(x) < 9.2e18 {
				return int64(x)
			}
		case int:
			return int64(x)
		case bool:
			if x {
				return int64(1)
			}
			return int64(0)
		}
	case "TEXT":
		switch x := v.(type) {
		case int:
			return strconv.Itoa(x)
		case int64:
			return strconv.FormatInt(x, 10)
		case float64:
			return strconv.FormatFloat(x, 'g', -1, 64)
		}
	}
	switch x := v.(type) {
	case int:
		return int64(x)
	case float64:
		if x == math.Trunc(x) && math.Abs(x) < 9.2e18 {
			return int64(x)
		}
	}
	return v
}

func hashValue(v any) uint64 {
	h := fnv.New64a()
	switch x := v.(type) {
	case nil:
		h.Write([]byte{0})
	case int64:
		var b [9]byte
		b[0] = 'i'
		for i := 0; i < 8; i++ {
			b[1+i] = byte(uint64(x) >> (8 * i))
		}
		h.Write(b[:])
	case float64:
		var b [9]byte
		b[0] = 'f'
		bits := math.Float64bits(x)
		for i := 0; i < 8; i++ {
			b[1+i] = byte(bits >> (8 * i))
		}
		h.Write(b[:])
	case string:
		h.Write([]byte{'s'})
		h.Write([]byte(x))
	case []byte:
		h.Write([]byte{'x'})
		h.Write(x)
	default:
		h.Write([]byte(fmt.Sprintf("o%v", x)))
	}
	return h.Sum64()
}

// bucketFor returns the hash bucket of a key value.
func (r *Router) bucketFor(spec *TableSpec, v any) int {
	return int(hashValue(normalizeKey(spec, v)) % uint64(r.st.Buckets))
}

// shardFor returns the shard that holds rows of spec with key value v.
func (r *Router) shardFor(spec *TableSpec, v any) (int, error) {
	if spec.Lists != nil {
		k := fmt.Sprint(normalizeKey(spec, v))
		sh, ok := spec.Lists[k]
		if !ok || sh < 0 || sh >= len(r.shards) {
			return 0, fmt.Errorf("shard: table %s has no shard for %s = %q", spec.Name, spec.Key, k)
		}
		return sh, nil
	}
	if len(spec.Bounds) > 0 {
		n, ok := toInt(normalizeKey(spec, v))
		if !ok {
			return 0, fmt.Errorf("shard: range-sharded table %s needs an integer key, got %v", spec.Name, v)
		}
		for i, b := range spec.Bounds {
			if n < b {
				return min(i, len(r.shards)-1), nil
			}
		}
		return min(len(spec.Bounds), len(r.shards)-1), nil
	}
	return r.st.Owner[r.bucketFor(spec, v)], nil
}

// ShardFor reports which shard holds the rows of a table for a key value.
func (r *Router) ShardFor(table string, key any) (int, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	spec := r.st.Tables[strings.ToLower(table)]
	if spec == nil {
		return 0, fmt.Errorf("shard: unknown table %s", table)
	}
	if spec.Reference {
		return 0, nil
	}
	return r.shardFor(spec, key)
}

func toInt(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case float64:
		if x == math.Trunc(x) {
			return int64(x), true
		}
	}
	return 0, false
}

// anyShard picks a shard for a read any shard can answer, preferring the
// router's own region.
func (r *Router) anyShard() int {
	if r.cfg.LocalRegion != "" {
		var local []int
		for i, reg := range r.cfg.ShardRegions {
			if reg == r.cfg.LocalRegion && i < len(r.shards) {
				local = append(local, i)
			}
		}
		if len(local) > 0 {
			return local[int(r.pick.Add(1)%uint64(len(local)))]
		}
	}
	return int(r.pick.Add(1) % uint64(len(r.shards)))
}

func (r *Router) allShards() []int {
	out := make([]int, len(r.shards))
	for i := range out {
		out[i] = i
	}
	return out
}

// ---- DDL and registry ----

// CreateTable creates the table on every shard and registers its placement.
// ddl is a CREATE TABLE statement; spec names the table and its placement
// (Key for hash or range sharding, or Reference).
func (r *Router) CreateTable(ctx context.Context, ddl string, spec TableSpec) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	owned, err := sqlparser.ParseStatementsOwned(ddl)
	var stmts []ast.Statement
	if err == nil {
		stmts = owned.Stmts()
		defer runtime.KeepAlive(owned)
	}
	if err != nil || len(stmts) != 1 {
		return fmt.Errorf("shard: CreateTable takes one CREATE TABLE statement: %v", err)
	}
	ct, ok := stmts[0].(*ast.CreateTableStmt)
	if !ok || ct.Table == nil || ct.Select != nil || ct.Like != nil {
		return errors.New("shard: CreateTable takes a plain CREATE TABLE statement")
	}
	name := ct.Table.Parts[len(ct.Table.Parts)-1].Unquoted
	if spec.Name == "" {
		spec.Name = name
	}
	if !strings.EqualFold(spec.Name, name) {
		return fmt.Errorf("shard: spec names table %s but the statement creates %s", spec.Name, name)
	}
	spec.Name = strings.ToLower(spec.Name)
	if spec.Reference == (spec.Key != "") {
		return errors.New("shard: a table is either a reference table or has a shard key")
	}
	if spec.Reference && len(spec.Bounds) > 0 {
		return errors.New("shard: reference tables have no bounds")
	}
	if len(spec.Lists) > 0 {
		if spec.Reference || len(spec.Bounds) > 0 {
			return errors.New("shard: a list-partitioned table has a key and no bounds")
		}
		for v, sh := range spec.Lists {
			if sh < 0 || sh >= len(r.shards) {
				return fmt.Errorf("shard: %q maps to shard %d, which does not exist", v, sh)
			}
		}
	}
	if len(spec.Bounds) > 0 && len(spec.Bounds) != len(r.shards)-1 {
		return fmt.Errorf("shard: %d shards need %d range bounds", len(r.shards), len(r.shards)-1)
	}
	spec.Columns, spec.ColDefs, spec.KeyIdx, spec.KeyAff, spec.Collated = nil, nil, -1, "", false
	for i, c := range ct.Columns {
		spec.Columns = append(spec.Columns, c.Name.Unquoted)
		typ := ""
		if c.Type != nil {
			typ = dataTypeText(c.Type)
		}
		def := quoteIdent(c.Name.Unquoted)
		if typ != "" {
			def += " " + typ
		}
		if c.Collation != "" {
			def += " COLLATE " + c.Collation
			spec.Collated = true
		}
		if c.PrimaryKey && strings.EqualFold(typ, "INTEGER") && len(ct.Columns) > 0 {
			def += " PRIMARY KEY"
		}
		spec.ColDefs = append(spec.ColDefs, def)
		if spec.Key != "" && strings.EqualFold(c.Name.Unquoted, spec.Key) {
			spec.KeyIdx = i
			spec.KeyAff = affinityOf(typ)
		}
	}
	if !spec.Reference && spec.KeyIdx < 0 {
		return fmt.Errorf("shard: shard key %q is not a column of %s", spec.Key, spec.Name)
	}
	if _, exists := r.st.Tables[spec.Name]; exists && !ct.IfNotExists {
		return fmt.Errorf("shard: table %s already exists", spec.Name)
	}
	for i, b := range r.shards {
		if _, err := b.Exec(ctx, ddl); err != nil {
			return fmt.Errorf("shard %d: %w", i, err)
		}
	}
	r.st.Tables[spec.Name] = &spec
	return r.persist(ctx)
}

func dataTypeText(dt *ast.DataType) string {
	if dt == nil {
		return ""
	}
	return strings.ToUpper(string(dt.Name))
}

func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// affinityOf follows SQLite's rules for a declared type.
func affinityOf(t string) string {
	t = strings.ToUpper(t)
	switch {
	case strings.Contains(t, "INT"):
		return "NUMERIC"
	case strings.Contains(t, "CHAR"), strings.Contains(t, "CLOB"), strings.Contains(t, "TEXT"):
		return "TEXT"
	case t == "" || strings.Contains(t, "BLOB"):
		return ""
	default:
		return "NUMERIC"
	}
}

// ddl broadcasts CREATE INDEX, DROP INDEX, DROP TABLE and ALTER TABLE.
func (r *Router) ddl(ctx context.Context, sql string, kind string) (cqlite.Result, error) {
	tables := cluster.TablesOf(sql)
	for _, t := range tables {
		if _, ok := r.st.Tables[t]; !ok && kind != "index" {
			return cqlite.Result{}, fmt.Errorf("shard: table %s is not registered; create it with CreateTable", t)
		}
	}
	for i, b := range r.shards {
		if _, err := b.Exec(ctx, sql); err != nil {
			return cqlite.Result{}, fmt.Errorf("shard %d: %w", i, err)
		}
	}
	switch kind {
	case "drop":
		for _, t := range tables {
			delete(r.st.Tables, t)
		}
		return cqlite.Result{}, r.persist(ctx)
	case "alter":
		for _, t := range tables {
			if err := r.refreshColumns(ctx, r.st.Tables[t]); err != nil {
				return cqlite.Result{}, err
			}
		}
		return cqlite.Result{}, r.persist(ctx)
	}
	return cqlite.Result{}, nil
}

func (r *Router) refreshColumns(ctx context.Context, spec *TableSpec) error {
	rows, err := r.shards[0].Query(ctx, fmt.Sprintf(`SELECT name, type FROM pragma_table_info(%s)`, quoteString(spec.Name)))
	if err != nil {
		return err
	}
	var cols, defs []string
	for row, ok := rows.Next(); ok; row, ok = rows.Next() {
		cols = append(cols, fmt.Sprint(row[0]))
		def := quoteIdent(fmt.Sprint(row[0]))
		if t := strings.ToUpper(fmt.Sprint(row[1])); t != "" && t != "<nil>" {
			def += " " + t
		}
		defs = append(defs, def)
	}
	if len(cols) == 0 {
		return fmt.Errorf("shard: cannot read the columns of %s", spec.Name)
	}
	spec.Columns, spec.ColDefs = cols, defs
	if spec.Key != "" {
		spec.KeyIdx = spec.colIndex(spec.Key)
		if spec.KeyIdx < 0 {
			return fmt.Errorf("shard: the shard key of %s was dropped", spec.Name)
		}
	}
	return nil
}

func quoteString(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// ---- statement entry points ----

func firstKeyword(sql string) string {
	lx := lexer.NewString(sql)
	for {
		t := lx.Next()
		switch t.Type {
		case lexer.EOF:
			return ""
		case lexer.COMMENT, lexer.WHITESPACE, lexer.SEMICOLON:
			continue
		}
		return strings.ToLower(string(t.Raw))
	}
}

// Exec runs a write (INSERT, REPLACE, UPDATE, DELETE) or DDL (CREATE INDEX,
// DROP, ALTER). Tables are created with CreateTable.
func (r *Router) Exec(ctx context.Context, sql string, args ...any) (cqlite.Result, error) {
	sql, args, err := normalizeParams(sql, args)
	if err != nil {
		return cqlite.Result{}, err
	}
	switch kw := firstKeyword(sql); kw {
	case "create", "drop", "alter":
		r.mu.Lock()
		defer r.mu.Unlock()
		low := strings.ToLower(sql)
		switch {
		case kw == "create" && strings.Contains(low, "index") && !strings.Contains(low, "table"):
			return r.ddl(ctx, sql, "index")
		case kw == "drop" && strings.Contains(low, "index"):
			return r.ddl(ctx, sql, "index")
		case kw == "drop" && strings.Contains(low, "table"):
			return r.ddl(ctx, sql, "drop")
		case kw == "alter":
			return r.ddl(ctx, sql, "alter")
		}
		return cqlite.Result{}, errors.New("shard: create tables with CreateTable; views and triggers are not supported through the router")
	case "insert", "replace", "update", "delete":
		r.mu.RLock()
		defer r.mu.RUnlock()
		ops, err := r.planWrite(ctx, sql, args)
		if err != nil {
			return cqlite.Result{}, err
		}
		res, err := r.run(ctx, ops)
		if err != nil {
			return cqlite.Result{}, err
		}
		return sumResults(res), nil
	default:
		return cqlite.Result{}, fmt.Errorf("shard: Exec does not take %q statements (use Query for reads)", kw)
	}
}

func sumResults(rs []cqlite.Result) cqlite.Result {
	var out cqlite.Result
	for _, r := range rs {
		out.RowsAffected += r.RowsAffected
		if r.LastInsertID != 0 {
			out.LastInsertID = r.LastInsertID
		}
	}
	return out
}
