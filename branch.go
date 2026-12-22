package cqlite

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/oarkflow/cqlite/internal/catalog"
)

// Branches.
//
// CreateBranch snapshots the database into an independent database (a branch)
// that can be changed freely. Diff reports what differs between two databases
// and Merge applies a branch's changes back with a three-way comparison against
// the snapshot the branch started from, so changes made on both sides are
// detected as conflicts instead of being overwritten.
//
// A branch is a full copy taken through Backup (a consistent snapshot), not a
// copy-on-write view: creating one costs a copy of the database. Tables need a
// primary key to be merged row by row.

// Branch is a database forked from another.
type Branch struct {
	Name string
	DB   *DB
	dir  string
	base string
	// baseDB caches the read-only handle on the base snapshot.
	// Opening it per Diff/Merge re-decoded every base row each time
	// (the snapshot is lazy until first read); the handle is closed
	// when Merge advances the base or the branch is dropped. A
	// snapshot through it still refreshes if the base files change.
	baseMu sync.Mutex
	baseDB *DB
}

// openBase returns the cached read-only base handle, opening it on
// first use. The caller must not close it.
func (b *Branch) openBase() (*DB, error) {
	b.baseMu.Lock()
	defer b.baseMu.Unlock()
	if b.baseDB != nil {
		return b.baseDB, nil
	}
	base, err := Open(b.base, Options{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	b.baseDB = base
	return base, nil
}

// closeBase drops the cached base handle; the next Diff/Merge
// reopens the (possibly replaced) base snapshot.
func (b *Branch) closeBase() {
	b.baseMu.Lock()
	defer b.baseMu.Unlock()
	if b.baseDB != nil {
		b.baseDB.Close()
		b.baseDB = nil
	}
}

const branchesDDL = `CREATE TABLE IF NOT EXISTS _cq_branches (name TEXT PRIMARY KEY, dir TEXT NOT NULL, created INTEGER, expires INTEGER)`

// ErrBranchExpired is returned by OpenBranch for a branch whose expiry has
// passed. The expired branch is deleted at the same time.
var ErrBranchExpired = errors.New("branch expired")

// BranchOptions refines CreateBranchWithOptions.
type BranchOptions struct {
	// TTL deletes the branch this long after creation. Zero means no expiry.
	TTL time.Duration
	// ExpiresAt deletes the branch at a fixed time. It wins over TTL.
	ExpiresAt time.Time
}

// ensureBranches creates the branch registry and upgrades one created before
// branches could expire.
func (d *DB) ensureBranches(ctx context.Context) error {
	if err := d.ensureSys(ctx, "branches", branchesDDL); err != nil {
		return err
	}
	v, _ := sysTables.LoadOrStore(d, &sysOnce{done: map[string]bool{}})
	so := v.(*sysOnce)
	so.mu.Lock()
	defer so.mu.Unlock()
	if so.done["branches_expires"] {
		return nil
	}
	if n, _, err := d.queryOne(ctx, `SELECT count(*) FROM pragma_table_info('_cq_branches') WHERE name = 'expires'`); err != nil {
		return err
	} else if toInt64(n) == 0 {
		if _, err := d.Exec(ctx, `ALTER TABLE _cq_branches ADD COLUMN expires INTEGER`); err != nil {
			return err
		}
	}
	so.done["branches_expires"] = true
	return nil
}

func (d *DB) branchRoot() string { return d.path + ".branches" }

// CreateBranch forks the database as it is now. The branch lives until it is
// dropped; see CreateBranchWithOptions for branches that expire.
func (d *DB) CreateBranch(ctx context.Context, name string) (*Branch, error) {
	return d.CreateBranchWithOptions(ctx, name, BranchOptions{})
}

// CreateBranchWithOptions forks the database as it is now. A branch with a TTL
// or an ExpiresAt is deleted, files and all, once that time passes: by
// ExpireBranches, by RunBranchJanitor, or when it is next opened.
func (d *DB) CreateBranchWithOptions(ctx context.Context, name string, opts BranchOptions) (*Branch, error) {
	if !identRe.MatchString(name) {
		return nil, fmt.Errorf("invalid branch name %q", name)
	}
	if err := d.ensureBranches(ctx); err != nil {
		return nil, err
	}
	// An expired branch of the same name is gone, so its name is free again.
	if _, err := d.ExpireBranches(ctx); err != nil {
		return nil, err
	}
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM _cq_branches WHERE name = ?`, name); toInt64(v) > 0 {
		return nil, fmt.Errorf("branch %q already exists", name)
	}
	dir := filepath.Join(d.branchRoot(), name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	b := &Branch{Name: name, dir: dir, base: filepath.Join(dir, "base")}
	cleanup := func() { os.RemoveAll(dir) }
	// The branch and its base are clones of the same snapshot: unchanged
	// segment files are hard-linked, not copied.
	main := filepath.Join(dir, "data")
	if err := d.cloneStorageTo(ctx, main); err != nil {
		cleanup()
		return nil, err
	}
	if err := b.cloneFrom(main, b.base); err != nil {
		cleanup()
		return nil, err
	}
	bdb, err := Open(main, Options{})
	if err != nil {
		cleanup()
		return nil, err
	}
	b.DB = bdb
	var expires any
	switch {
	case !opts.ExpiresAt.IsZero():
		expires = opts.ExpiresAt.UnixMicro()
	case opts.TTL > 0:
		expires = nowMicros() + opts.TTL.Microseconds()
	}
	if _, err := d.Exec(ctx, `INSERT INTO _cq_branches(name, dir, created, expires) VALUES (?, ?, ?, ?)`, name, dir, nowMicros(), expires); err != nil {
		bdb.Close()
		cleanup()
		return nil, err
	}
	return b, nil
}

// OpenBranch reopens an existing branch.
func (d *DB) OpenBranch(ctx context.Context, name string) (*Branch, error) {
	if err := d.ensureBranches(ctx); err != nil {
		return nil, err
	}
	rows, err := d.queryMaps(ctx, `SELECT dir, expires FROM _cq_branches WHERE name = ?`, name)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("no branch %q", name)
	}
	dir := fmt.Sprint(rows[0]["dir"])
	if exp := rows[0]["expires"]; exp != nil && toInt64(exp) <= nowMicros() {
		if err := d.removeBranch(ctx, name, dir); err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %q", ErrBranchExpired, name)
	}
	bdb, err := Open(filepath.Join(dir, "data"), Options{})
	if err != nil {
		return nil, err
	}
	return &Branch{Name: name, DB: bdb, dir: dir, base: filepath.Join(dir, "base")}, nil
}

// Branches lists branch names.
func (d *DB) Branches(ctx context.Context) ([]string, error) {
	if err := d.ensureBranches(ctx); err != nil {
		return nil, err
	}
	rows, err := d.queryMaps(ctx, `SELECT name FROM _cq_branches WHERE expires IS NULL OR expires > ? ORDER BY name`, nowMicros())
	if err != nil {
		return nil, err
	}
	var out []string
	for _, r := range rows {
		out = append(out, fmt.Sprint(r["name"]))
	}
	return out, nil
}

// DropBranch deletes a branch and its files.
func (d *DB) DropBranch(ctx context.Context, b *Branch) error {
	b.closeBase()
	if b.DB != nil {
		b.DB.Close()
	}
	return d.removeBranch(ctx, b.Name, b.dir)
}

// removeBranch deletes a branch's registry row and its files.
func (d *DB) removeBranch(ctx context.Context, name, dir string) error {
	if _, err := d.Exec(ctx, `DELETE FROM _cq_branches WHERE name = ?`, name); err != nil {
		return err
	}
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	// Remove the branches directory once the last branch is gone; Remove fails
	// harmlessly while other branches still live in it.
	os.Remove(filepath.Dir(dir))
	return nil
}

// BranchInfo describes a branch and when it expires.
type BranchInfo struct {
	Name    string
	Created time.Time
	// Expires is the zero time for a branch that never expires.
	Expires time.Time
	Expired bool
}

// BranchInfos lists every branch, expired ones included, with their expiry.
func (d *DB) BranchInfos(ctx context.Context) ([]BranchInfo, error) {
	if err := d.ensureBranches(ctx); err != nil {
		return nil, err
	}
	rows, err := d.queryMaps(ctx, `SELECT name, created, expires FROM _cq_branches ORDER BY name`)
	if err != nil {
		return nil, err
	}
	now := nowMicros()
	out := make([]BranchInfo, 0, len(rows))
	for _, r := range rows {
		bi := BranchInfo{Name: fmt.Sprint(r["name"]), Created: time.UnixMicro(toInt64(r["created"])).UTC()}
		if r["expires"] != nil {
			e := toInt64(r["expires"])
			bi.Expires = time.UnixMicro(e).UTC()
			bi.Expired = e <= now
		}
		out = append(out, bi)
	}
	return out, nil
}

// SetBranchExpiry changes when a branch expires; the zero time removes the
// expiry so the branch lives until dropped.
func (d *DB) SetBranchExpiry(ctx context.Context, name string, at time.Time) error {
	if err := d.ensureBranches(ctx); err != nil {
		return err
	}
	var v any
	if !at.IsZero() {
		v = at.UnixMicro()
	}
	res, err := d.Exec(ctx, `UPDATE _cq_branches SET expires = ? WHERE name = ?`, v, name)
	if err != nil {
		return err
	}
	if res.RowsAffected == 0 {
		return fmt.Errorf("no branch %q", name)
	}
	return nil
}

// ExtendBranch moves a branch's expiry to ttl from now.
func (d *DB) ExtendBranch(ctx context.Context, name string, ttl time.Duration) error {
	return d.SetBranchExpiry(ctx, name, nowTime().Add(ttl))
}

// ExpireBranches deletes every branch whose expiry has passed, files included,
// and returns their names. Only branches are deleted, never the database they
// were forked from. Close handles to a branch before it expires: deleting
// the files under an open branch makes its further use fail.
func (d *DB) ExpireBranches(ctx context.Context) ([]string, error) {
	if err := d.ensureBranches(ctx); err != nil {
		return nil, err
	}
	rows, err := d.queryMaps(ctx, `SELECT name, dir FROM _cq_branches WHERE expires IS NOT NULL AND expires <= ? ORDER BY name`, nowMicros())
	if err != nil {
		return nil, err
	}
	var removed []string
	for _, r := range rows {
		name := fmt.Sprint(r["name"])
		if err := d.removeBranch(ctx, name, fmt.Sprint(r["dir"])); err != nil {
			return removed, err
		}
		removed = append(removed, name)
	}
	return removed, nil
}

// RunBranchJanitor calls ExpireBranches every interval until ctx is cancelled,
// so expired branches disappear without the application tracking them.
func (d *DB) RunBranchJanitor(ctx context.Context, every time.Duration) error {
	if every <= 0 {
		every = time.Minute
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if _, err := d.ExpireBranches(ctx); err != nil && ctx.Err() == nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// RowChange is one row-level difference.
type RowChange struct {
	Table  string
	Op     string // insert, update, delete
	Key    string
	Before map[string]any
	After  map[string]any
}

// DiffResult summarises the differences between two databases.
type DiffResult struct {
	Changes       []RowChange
	SchemaChanges []string
}

// Counts returns inserted, updated and deleted row counts.
func (r DiffResult) Counts() (ins, upd, del int) {
	for _, c := range r.Changes {
		switch c.Op {
		case "insert":
			ins++
		case "update":
			upd++
		case "delete":
			del++
		}
	}
	return
}

// tableSnap is one table's rows keyed by primary key (or by whole-row
// identity for keyless tables). Rows stay positional ([]any aligned with
// cols), carved from one slab, and single-column primary keys are typed
// map keys: the previous form ran SELECT * (a result slice per row) and
// formatted a JSON string key per row, so Diff+Merge over a 5k-row table
// with 200 changes allocated ~97k objects, almost all for unchanged
// rows. Maps are built only for rows that actually changed
// (RowChange.Before / After and Conflict), which is the public shape,
// and the public JSON key string is formatted only for those rows.
// Composite and keyless tables keep string keys (see snapKey).
type tableSnap struct {
	sql  string
	idx  string // index signature (names, columns, uniqueness)
	sig  string // column signature: ALTER TABLE does not rewrite the stored CREATE text
	pk   []string
	rows map[any][]any
	cols []string
}

func userTables(d *DB) []string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	var out []string
	for name := range d.state.Catalog.Tables {
		if strings.HasPrefix(name, "_cq_") || strings.HasPrefix(name, "sqlite_") {
			continue
		}
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

func snapshotTable(ctx context.Context, d *DB, name string) (*tableSnap, error) {
	t, err := d.userTable(name)
	if err != nil {
		return nil, err
	}
	snap := &tableSnap{sql: normalizeSQLText(t.SQL), pk: pkColumns(t)}
	var sig strings.Builder
	snap.cols = make([]string, len(t.Columns))
	generated := false
	for i, c := range t.Columns {
		snap.cols[i] = c.Name
		if c.Generated != "" {
			generated = true
		}
		if i > 0 {
			sig.WriteByte(',')
		}
		sig.WriteString(c.Name)
		sig.WriteByte(' ')
		sig.WriteString(c.DeclType)
		sig.WriteByte(' ')
		sig.WriteString(strconv.FormatBool(c.NotNull))
	}
	snap.sig = sig.String()
	idx := make([]string, 0, len(t.Indexes))
	for _, ix := range t.Indexes {
		idx = append(idx, ix.Name+"("+strings.Join(ix.Columns, ",")+")"+strconv.FormatBool(ix.Unique))
	}
	sort.Strings(idx)
	snap.idx = strings.Join(idx, ";")
	pkPos := make([]int, len(snap.pk))
	for i, c := range snap.pk {
		pkPos[i] = -1
		for j, col := range snap.cols {
			if strings.EqualFold(col, c) {
				pkPos[i] = j
				break
			}
		}
	}
	// The direct path reads stored rows under the read lock, with the
	// same WAL refresh and runtime materialisation queryLocal does.
	// It is skipped when a SELECT would not simply return the stored
	// rows: generated columns (computed on read), a virtual table, an
	// explicit transaction (its uncommitted state), or policy
	// enforcement (row filtering / protected tables). It also bypasses
	// the query audit log and result limit, which a merge must not be
	// subject to: a truncated snapshot would merge as deletions.
	if !generated && !(d.enforcing() && !isTrusted(ctx)) {
		if ok, err := snap.fillDirect(ctx, d, name, t, pkPos); err != nil {
			return nil, err
		} else if ok {
			return snap, nil
		}
	}
	if err := snap.fillQuery(ctx, d, t, pkPos); err != nil {
		return nil, err
	}
	return snap, nil
}

// fillDirect snapshots from the row store. ok is false when the direct
// path does not apply (explicit transaction, virtual table) and the
// caller should use fillQuery.
func (snap *tableSnap) fillDirect(ctx context.Context, d *DB, name string, t *catalog.Table, pkPos []int) (bool, error) {
	if err := d.checkOpen(); err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	d.explicitMu.Lock()
	inTx := d.explicitTx != nil
	d.explicitMu.Unlock()
	if inTx {
		return false, nil
	}
	if err := d.refreshIfWALChanged(ctx); err != nil {
		return false, err
	}
	for {
		d.mu.RLock()
		if !d.state.hasDeferredRuntime() {
			break
		}
		d.mu.RUnlock()
		d.mu.Lock()
		d.state.ensureRuntime()
		d.mu.Unlock()
	}
	defer d.mu.RUnlock()
	if _, isVT := hasVirtualTables(&d.state, name); isVT {
		return false, nil
	}
	data := d.state.Tables[catalog.Normalize(name)]
	width := len(snap.cols)
	hint := 0
	if data != nil {
		for _, row := range data.Rows.All() {
			if row.Deleted == 0 {
				hint++
			}
		}
	}
	snap.rows = make(map[any][]any, hint)
	var seen map[string]int
	if len(snap.pk) == 0 {
		seen = make(map[string]int, hint)
	}
	// Rows are copied into one slab: stored Pos slices can be edited
	// in place by a later write to an owned chunk, so sharing them
	// would let a concurrent update mutate the snapshot (and race
	// with the comparison). Values themselves are shared, as they
	// were through the SELECT * result.
	slab := make([]any, hint*width)
	off := 0
	var keyBuf []byte
	if data != nil {
		for _, row := range data.Rows.All() {
			if row.Deleted != 0 {
				continue
			}
			dst := slab[off : off+width]
			off += width
			copy(dst, row.Pos)
			for i := len(row.Pos); i < width; i++ {
				dst[i] = row.value(t, snap.cols[i])
			}
			var k any
			k, keyBuf = snap.rowKey(dst, pkPos, seen, keyBuf)
			snap.rows[k] = dst
		}
	}
	return true, nil
}

// fillQuery is the SELECT * snapshot, for tables the direct path
// cannot read as stored rows.
func (snap *tableSnap) fillQuery(ctx context.Context, d *DB, t *catalog.Table, pkPos []int) error {
	rows, err := d.Query(ctx, "SELECT * FROM "+quoteIdent(t.Name))
	if err != nil {
		return err
	}
	// Map result columns onto catalog columns once; SELECT * order is the
	// catalog order in practice, but do not assume it.
	pos := make([]int, len(snap.cols))
	for i, c := range snap.cols {
		pos[i] = -1
		for j, rc := range rows.Columns {
			if strings.EqualFold(rc, c) {
				pos[i] = j
				break
			}
		}
	}
	hint := len(rows.Values)
	if rows.Width > 0 {
		hint = len(rows.Flat) / rows.Width
	}
	snap.rows = make(map[any][]any, hint)
	var seen map[string]int
	if len(snap.pk) == 0 {
		seen = make(map[string]int, hint)
	}
	identity := len(rows.Columns) == len(snap.cols)
	if identity {
		for i := range pos {
			if pos[i] != i {
				identity = false
				break
			}
		}
	}
	var keyBuf []byte
	for {
		r, ok := rows.Next()
		if !ok {
			break
		}
		row := r
		if !identity {
			row = make([]any, len(snap.cols))
			for i, j := range pos {
				if j >= 0 && j < len(r) {
					row[i] = r[j]
				}
			}
		}
		var k any
		k, keyBuf = snap.rowKey(row, pkPos, seen, keyBuf)
		snap.rows[k] = row
	}
	return nil
}

// rowKey is the map key for one row: a typed value for a
// single-column primary key, the historical JSON string for composite
// keys, and the whole-row JSON identity (numbered for duplicates) for
// keyless tables.
func (snap *tableSnap) rowKey(row []any, pkPos []int, seen map[string]int, keyBuf []byte) (any, []byte) {
	switch len(snap.pk) {
	case 0: // rows are a multiset: number identical copies
		keyBuf = appendRowJSONKey(keyBuf[:0], snap.cols, row)
		base := string(keyBuf)
		seen[base]++
		return base + "#" + strconv.Itoa(seen[base]), keyBuf
	case 1:
		var v any
		if j := pkPos[0]; j >= 0 && j < len(row) {
			v = row[j]
		}
		return snapKey(v), keyBuf
	default:
		keyBuf = keyBuf[:0]
		keyBuf = append(keyBuf, '[')
		for i, j := range pkPos {
			if i > 0 {
				keyBuf = append(keyBuf, ',')
			}
			var v any
			if j >= 0 && j < len(row) {
				v = row[j]
			}
			keyBuf = appendJSONValue(keyBuf, v)
		}
		keyBuf = append(keyBuf, ']')
		return string(keyBuf), keyBuf
	}
}

// snapJSONKey is a primary-key value whose JSON form is its identity
// (exotic types, oversized integers): a distinct type so it cannot
// collide with a text key of the same spelling.
type snapJSONKey string

// snapSpecialKey distinguishes key values whose JSON forms collide
// with ordinary values or each other: NaN and ±Inf marshal to nothing
// (key "[]"), and -0 marshals as "-0", distinct from 0.
type snapSpecialKey int

const (
	snapNaNKey snapSpecialKey = iota
	snapNegZeroKey
)

// snapKey canonicalises a single-column primary-key value to a typed
// map key with exactly the equivalence of the old JSON string key
// ("[<json>]"): INTEGER 1 and REAL 1.0 are the same key, a blob keys
// as its base64 text (colliding with that text, as JSON did), a nil
// blob is NULL, and NaN/±Inf/-0 keep their JSON identities. The
// common integer and text keys allocate nothing.
func snapKey(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case bool, string, int64:
		return v // already boxed: returning x would allocate a copy
	case int:
		return int64(x)
	case int8:
		return int64(x)
	case int16:
		return int64(x)
	case int32:
		return int64(x)
	case uint8:
		return int64(x)
	case uint16:
		return int64(x)
	case uint32:
		return int64(x)
	case uint:
		if uint64(x) <= math.MaxInt64 {
			return int64(x)
		}
	case uint64:
		if x <= math.MaxInt64 {
			return int64(x)
		}
	case float64:
		return snapFloatKey(x)
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return snapNaNKey
		}
		if f == 0 && math.Signbit(f) {
			return snapNegZeroKey
		}
		// JSON text of a float32 is its shortest float32 decimal;
		// key by that decimal's float64 value so it matches the
		// float64 key with the same JSON form.
		if g, err := strconv.ParseFloat(strconv.FormatFloat(f, 'g', -1, 32), 64); err == nil {
			return snapFloatKey(g)
		}
		return snapFloatKey(f)
	case []byte:
		if x == nil {
			return nil
		}
		return base64.StdEncoding.EncodeToString(x)
	}
	return snapJSONKey(appendJSONValue(nil, v))
}

func snapFloatKey(f float64) any {
	switch {
	case math.IsNaN(f) || math.IsInf(f, 0):
		return snapNaNKey
	case f == 0 && math.Signbit(f):
		return snapNegZeroKey
	case f == math.Trunc(f) && f >= -9223372036854775808.0 && f < 9223372036854775808.0:
		return int64(f)
	}
	return f
}

// publicKey formats the RowChange.Key string for a changed row: the
// historical JSON key. Composite and keyless map keys already are
// that string.
func (snap *tableSnap) publicKey(key any, row []any) string {
	if len(snap.pk) != 1 {
		if s, ok := key.(string); ok {
			return s
		}
		return fmt.Sprint(key)
	}
	var v any
	for j, col := range snap.cols {
		if strings.EqualFold(col, snap.pk[0]) && j < len(row) {
			v = row[j]
			break
		}
	}
	buf := appendJSONValue([]byte{'['}, v)
	return string(append(buf, ']'))
}

func normalizeSQLText(s string) string { return strings.Join(strings.Fields(s), " ") }

// appendRowJSONKey appends the JSON object encoding of a row (keys sorted,
// as encoding/json marshals a map) — the historical whole-row key format.
func appendRowJSONKey(dst []byte, cols []string, row []any) []byte {
	order := make([]int, len(cols))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(a, b int) bool { return cols[order[a]] < cols[order[b]] })
	dst = append(dst, '{')
	for n, i := range order {
		if n > 0 {
			dst = append(dst, ',')
		}
		dst = appendJSONString(dst, cols[i])
		dst = append(dst, ':')
		var v any
		if i < len(row) {
			v = row[i]
		}
		dst = appendJSONValue(dst, v)
	}
	return append(dst, '}')
}

// appendJSONValue appends v exactly as encoding/json.Marshal would for the
// value types a stored row can hold, without reflection. Exotic values
// (nested maps/slices, time.Time, NaN/Inf floats whose Marshal errors and
// yields no bytes) fall back to json.Marshal so keys stay byte-identical.
func appendJSONValue(dst []byte, v any) []byte {
	switch x := v.(type) {
	case nil:
		return append(dst, "null"...)
	case bool:
		return strconv.AppendBool(dst, x)
	case int:
		return strconv.AppendInt(dst, int64(x), 10)
	case int8:
		return strconv.AppendInt(dst, int64(x), 10)
	case int16:
		return strconv.AppendInt(dst, int64(x), 10)
	case int32:
		return strconv.AppendInt(dst, int64(x), 10)
	case int64:
		return strconv.AppendInt(dst, x, 10)
	case uint:
		return strconv.AppendUint(dst, uint64(x), 10)
	case uint8:
		return strconv.AppendUint(dst, uint64(x), 10)
	case uint16:
		return strconv.AppendUint(dst, uint64(x), 10)
	case uint32:
		return strconv.AppendUint(dst, uint64(x), 10)
	case uint64:
		return strconv.AppendUint(dst, x, 10)
	case float64:
		return appendJSONFloat(dst, x, 64)
	case float32:
		return appendJSONFloat(dst, float64(x), 32)
	case string:
		return appendJSONString(dst, x)
	case []byte:
		if x == nil {
			return append(dst, "null"...)
		}
		dst = append(dst, '"')
		dst = base64.StdEncoding.AppendEncode(dst, x)
		return append(dst, '"')
	default:
		b, _ := json.Marshal(v)
		return append(dst, b...)
	}
}

// appendJSONFloat appends f as encoding/json does (shortest form, 'f'
// inside [1e-6, 1e21), 'e' outside, exponent without a leading zero).
// NaN and Inf make json.Marshal fail and yield no bytes; so does this.
func appendJSONFloat(dst []byte, f float64, bits int) []byte {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		b, _ := json.Marshal(f)
		return append(dst, b...)
	}
	abs := math.Abs(f)
	format := byte('f')
	if abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	dst = strconv.AppendFloat(dst, f, format, -1, bits)
	if format == 'e' {
		n := len(dst)
		if n >= 4 && dst[n-4] == 'e' && dst[n-3] == '-' && dst[n-2] == '0' {
			dst[n-2] = dst[n-1]
			dst = dst[:n-1]
		}
	}
	return dst
}

const hexDigits = "0123456789abcdef"

// appendJSONString appends s as encoding/json marshals a string (HTML-safe
// escaping included), so keys match the old json.Marshal output byte for byte.
func appendJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		if c := s[i]; c < utf8.RuneSelf {
			if c >= 0x20 && c != '"' && c != '\\' && c != '<' && c != '>' && c != '&' {
				i++
				continue
			}
			dst = append(dst, s[start:i]...)
			switch c {
			case '\\', '"':
				dst = append(dst, '\\', c)
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xF])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			dst = append(dst, s[start:i]...)
			dst = append(dst, `\ufffd`...)
			i++
			start = i
			continue
		}
		if r == '\u2028' || r == '\u2029' {
			dst = append(dst, s[start:i]...)
			dst = append(dst, '\\', 'u', '2', '0', '2', hexDigits[r&0xF])
			i += size
			start = i
			continue
		}
		i += size
	}
	dst = append(dst, s[start:]...)
	return append(dst, '"')
}

// pkRowKey identifies a row by primary key; without one every row is its own key.
func pkRowKey(pk []string, r map[string]any) string {
	if len(pk) == 0 {
		cols := make([]string, 0, len(r))
		for c := range r {
			cols = append(cols, c)
		}
		sort.Strings(cols)
		row := make([]any, len(cols))
		for i, c := range cols {
			row[i] = r[c]
		}
		return string(appendRowJSONKey(nil, cols, row))
	}
	var buf []byte
	buf = append(buf, '[')
	for j, c := range pk {
		if j > 0 {
			buf = append(buf, ',')
		}
		buf = appendJSONValue(buf, r[c])
	}
	buf = append(buf, ']')
	return string(buf)
}

// rowMap materialises one positional row as the public map shape.
func rowMap(cols []string, row []any) map[string]any {
	m := make(map[string]any, len(cols))
	for i, c := range cols {
		var v any
		if i < len(row) {
			v = row[i]
		}
		m[c] = v
	}
	return m
}

// mergeColumns three-way merges one row. For every column: if only one side
// changed it, that side wins; if both changed it identically it is taken once;
// if both changed it differently the row cannot be merged and ok is false.
func mergeColumns(base, ours, theirs map[string]any) (merged map[string]any, ok bool) {
	merged = make(map[string]any, len(theirs))
	mergeOne := func(k string) bool {
		bv, ov, tv := base[k], ours[k], theirs[k]
		switch {
		case sameValue(ov, tv):
			merged[k] = ov
		case sameValue(ov, bv):
			merged[k] = tv
		case sameValue(tv, bv):
			merged[k] = ov
		default:
			return false
		}
		return true
	}
	for k := range theirs {
		if !mergeOne(k) {
			return nil, false
		}
	}
	for k := range ours {
		if _, done := theirs[k]; !done && !mergeOne(k) {
			return nil, false
		}
	}
	for k := range base {
		if _, done := theirs[k]; done {
			continue
		}
		if _, done := ours[k]; !done && !mergeOne(k) {
			return nil, false
		}
	}
	return merged, true
}

// sameValue reports whether two values are the same stored value. It keeps
// the equality the old JSON-marshal comparison gave (INTEGER 1 equals REAL
// 1.0, a nil []byte equals NULL, a blob equals the text of its base64) but
// without marshalling; exotic types fall back to the JSON comparison.
func sameValue(a, b any) bool {
	if a == nil || b == nil {
		return a == nil && b == nil || isNilBytes(a) && b == nil || isNilBytes(b) && a == nil
	}
	switch x := a.(type) {
	case string:
		switch y := b.(type) {
		case string:
			return x == y
		case []byte:
			return y != nil && x == base64.StdEncoding.EncodeToString(y)
		}
		return jsonSameValue(a, b)
	case []byte:
		switch y := b.(type) {
		case []byte:
			return bytes.Equal(x, y)
		case string:
			return x != nil && y == base64.StdEncoding.EncodeToString(x)
		}
		return jsonSameValue(a, b)
	case bool:
		y, ok := b.(bool)
		return ok && x == y
	}
	if ai, aIsInt := jsonIntValue(a); aIsInt {
		if bi, bIsInt := jsonIntValue(b); bIsInt {
			return ai == bi
		}
		if bf, ok := jsonFloatValue(b); ok {
			return intFloatJSONEqual(ai, bf)
		}
		return jsonSameValue(a, b)
	}
	if af, ok := jsonFloatValue(a); ok {
		if bi, bIsInt := jsonIntValue(b); bIsInt {
			return intFloatJSONEqual(bi, af)
		}
		if bf, ok := jsonFloatValue(b); ok {
			if math.IsNaN(af) || math.IsNaN(bf) || math.IsInf(af, 0) || math.IsInf(bf, 0) {
				return jsonSameValue(a, b) // Marshal errors: both empty, hence "equal"
			}
			// JSON text equality: -0 and 0 marshal differently.
			return af == bf && math.Signbit(af) == math.Signbit(bf)
		}
		return jsonSameValue(a, b)
	}
	return jsonSameValue(a, b)
}

func isNilBytes(v any) bool {
	b, ok := v.([]byte)
	return ok && b == nil
}

func jsonSameValue(a, b any) bool {
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	return string(ja) == string(jb)
}

func jsonIntValue(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int8:
		return int64(x), true
	case int16:
		return int64(x), true
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case uint:
		if uint64(x) <= math.MaxInt64 {
			return int64(x), true
		}
	case uint8:
		return int64(x), true
	case uint16:
		return int64(x), true
	case uint32:
		return int64(x), true
	case uint64:
		if x <= math.MaxInt64 {
			return int64(x), true
		}
	}
	return 0, false
}

func jsonFloatValue(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case float32:
		return float64(x), true
	}
	return 0, false
}

// intFloatJSONEqual: json.Marshal(1) and json.Marshal(1.0) are both "1";
// a float equals an integer in JSON text only when it is exactly that
// integer (and not -0, which marshals as "-0").
func intFloatJSONEqual(i int64, f float64) bool {
	if math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) {
		return false
	}
	if f == 0 {
		return i == 0 && !math.Signbit(f)
	}
	// Exactness: converting back must round-trip, so 2^63-ish floats that
	// merely round to i do not count.
	return f >= -9223372036854775808.0 && f < 9223372036854775808.0 && int64(f) == i && float64(int64(f)) == f
}

// columnDiff returns the columns only the target has and the columns only the
// branch has.
func columnDiff(target, branch []string) (onlyTarget, onlyBranch []string) {
	t := make(map[string]bool, len(target))
	for _, c := range target {
		t[strings.ToLower(c)] = true
	}
	b := make(map[string]bool, len(branch))
	for _, c := range branch {
		lower := strings.ToLower(c)
		b[lower] = true
		if !t[lower] {
			onlyBranch = append(onlyBranch, c)
		}
	}
	for _, c := range target {
		if !b[strings.ToLower(c)] {
			onlyTarget = append(onlyTarget, c)
		}
	}
	return
}

func sameRow(a, b map[string]any) bool {
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok || !sameValue(av, bv) {
			return false
		}
	}
	return true
}

// sameSnapRow compares two positional rows from snapshots a and b, whose
// column lists may differ after a schema change.
func sameSnapRow(a *tableSnap, ra []any, b *tableSnap, rb []any) bool {
	if slices.Equal(a.cols, b.cols) {
		if len(ra) != len(rb) {
			// Rows are aligned to cols; a short row reads as NULLs.
			for i := range a.cols {
				var av, bv any
				if i < len(ra) {
					av = ra[i]
				}
				if i < len(rb) {
					bv = rb[i]
				}
				if !sameValue(av, bv) {
					return false
				}
			}
			return true
		}
		for i := range ra {
			if !sameValue(ra[i], rb[i]) {
				return false
			}
		}
		return true
	}
	return sameRow(rowMap(a.cols, ra), rowMap(b.cols, rb))
}

// Diff compares two databases table by table (a is the older side).
func Diff(ctx context.Context, a, b *DB) (DiffResult, error) {
	var res DiffResult
	ta, tb := userTables(a), userTables(b)
	inA, inB := map[string]bool{}, map[string]bool{}
	for _, n := range ta {
		inA[n] = true
	}
	for _, n := range tb {
		inB[n] = true
	}
	all := map[string]bool{}
	for n := range inA {
		all[n] = true
	}
	for n := range inB {
		all[n] = true
	}
	names := make([]string, 0, len(all))
	for n := range all {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		switch {
		case inA[n] && !inB[n]:
			res.SchemaChanges = append(res.SchemaChanges, "table dropped: "+n)
			continue
		case !inA[n] && inB[n]:
			res.SchemaChanges = append(res.SchemaChanges, "table added: "+n)
		}
		var sa, sb *tableSnap
		var err error
		if inA[n] {
			if sa, err = snapshotTable(ctx, a, n); err != nil {
				return res, err
			}
		} else {
			sa = &tableSnap{rows: map[any][]any{}}
		}
		if sb, err = snapshotTable(ctx, b, n); err != nil {
			return res, err
		}
		if inA[n] && (sa.sql != sb.sql || sa.sig != sb.sig) {
			res.SchemaChanges = append(res.SchemaChanges, "table changed: "+n)
		} else if inA[n] && sa.idx != sb.idx {
			res.SchemaChanges = append(res.SchemaChanges, "indexes changed: "+n)
		}
		res.Changes = append(res.Changes, diffSnaps(n, sa, sb)...)
	}
	return res, nil
}

// snapChange is a RowChange plus its typed snapshot key, so Merge can
// look the row up in the target snapshot without re-deriving a string
// key. RowChange.Key carries the public JSON form.
type snapChange struct {
	key any
	ch  RowChange
}

func diffSnaps(table string, a, b *tableSnap) []RowChange {
	internal := diffSnapsInternal(table, a, b)
	if len(internal) == 0 {
		return nil
	}
	out := make([]RowChange, len(internal))
	for i, c := range internal {
		out[i] = c.ch
	}
	return out
}

// diffSnapsInternal compares two snapshots. Only changed rows are
// materialised (public key string, Before/After maps); unchanged rows
// cost one map lookup and a positional compare. Changes are sorted by
// public key, as the string-keyed form sorted all keys.
func diffSnapsInternal(table string, a, b *tableSnap) []snapChange {
	var out []snapChange
	for k, ra := range a.rows {
		rb, okb := b.rows[k]
		switch {
		case !okb:
			out = append(out, snapChange{k, RowChange{Table: table, Op: "delete", Key: a.publicKey(k, ra), Before: rowMap(a.cols, ra)}})
		case !sameSnapRow(a, ra, b, rb):
			out = append(out, snapChange{k, RowChange{Table: table, Op: "update", Key: a.publicKey(k, ra), Before: rowMap(a.cols, ra), After: rowMap(b.cols, rb)}})
		}
	}
	for k, rb := range b.rows {
		if _, oka := a.rows[k]; !oka {
			out = append(out, snapChange{k, RowChange{Table: table, Op: "insert", Key: b.publicKey(k, rb), After: rowMap(b.cols, rb)}})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ch.Key < out[j].ch.Key })
	return out
}

// Diff compares the branch with the database it was forked from at fork time
// (what the branch changed) when against is nil, or with another database.
func (b *Branch) Diff(ctx context.Context, against *DB) (DiffResult, error) {
	if against != nil {
		return Diff(ctx, against, b.DB)
	}
	base, err := b.openBase()
	if err != nil {
		return DiffResult{}, err
	}
	return Diff(ctx, base, b.DB)
}

// ConflictPolicy decides what Merge does when both sides changed a row.
type ConflictPolicy int

const (
	// ConflictManual applies nothing and returns the conflicts.
	ConflictManual ConflictPolicy = iota
	// ConflictTheirs lets the branch win.
	ConflictTheirs
	// ConflictOurs keeps the target's version.
	ConflictOurs
)

// Conflict is a row changed differently on both sides.
type Conflict struct {
	Table  string
	Key    string
	Base   map[string]any
	Ours   map[string]any // target database
	Theirs map[string]any // branch
}

// MergeResult reports what Merge did.
type MergeResult struct {
	Applied   int
	Conflicts []Conflict
	// Schema lists schema differences that were not merged (they need a
	// migration, or MergeOptions.ApplySchema); new tables are created and copied.
	Schema []string
	// SchemaApplied lists the schema changes MergeOptions.ApplySchema made.
	SchemaApplied []string
}

// Merge applies the branch's changes (relative to its starting snapshot) to
// into, atomically. With ConflictManual, any conflict aborts the merge and is
// returned; nothing is applied. After a successful merge the branch's snapshot
// is advanced, so a later merge carries only newer changes.
func (b *Branch) Merge(ctx context.Context, into *DB, policy ConflictPolicy) (MergeResult, error) {
	return b.merge(ctx, into, MergeOptions{Policy: policy})
}

// MergeRows is Merge with whole-row conflict detection: a row changed on both
// sides is a conflict even when different columns changed. Use it for tables
// whose columns depend on one another (a total derived from price and quantity),
// where combining two valid rows field by field could produce an invalid one.
func (b *Branch) MergeRows(ctx context.Context, into *DB, policy ConflictPolicy) (MergeResult, error) {
	return b.merge(ctx, into, MergeOptions{Policy: policy, RowLevel: true})
}

func (b *Branch) merge(ctx context.Context, into *DB, opts MergeOptions) (MergeResult, error) {
	policy, columnLevel := opts.Policy, !opts.RowLevel
	var res MergeResult
	var schemaStmts, afterRows, planned []string // planned: what ApplySchema will do; res.SchemaApplied only after it has
	base, err := b.openBase()
	if err != nil {
		return res, err
	}
	type pending struct {
		table string
		sql   string   // CREATE TABLE for new tables
		post  []string // statements that follow it (the new table's indexes)
		upd   []RowChange
		keys  []string
		pk    []string
		cols  []string
		stmts rowChangeStmts
	}
	var plans []pending
	for _, name := range userTables(b.DB) {
		theirs, err := snapshotTable(ctx, b.DB, name)
		if err != nil {
			return res, err
		}
		var bs *tableSnap
		if base.tableExists(name) {
			if bs, err = snapshotTable(ctx, base, name); err != nil {
				return res, err
			}
		} else {
			bs = &tableSnap{rows: map[any][]any{}}
		}
		inIntoTable := into.tableExists(name)
		p := pending{table: name, pk: theirs.pk, cols: theirs.cols}
		if !inIntoTable {
			if base.tableExists(name) {
				continue // dropped on the target: keep it dropped
			}
			p.sql = theirs.sql
			if opts.ApplySchema {
				bt, err := b.DB.userTable(name)
				if err != nil {
					return res, err
				}
				if p.post, err = newTableIndexSQL(name, bt); err != nil {
					return res, err
				}
			}
		}
		if !opts.ApplySchema {
			if bs.sql != "" && (bs.sql != theirs.sql || bs.sig != theirs.sig) {
				res.Schema = append(res.Schema, "table changed on branch: "+name)
			} else if bs.sql != "" && bs.idx != theirs.idx {
				res.Schema = append(res.Schema, "indexes changed on branch (not merged): "+name)
			}
		}
		var ours *tableSnap
		if inIntoTable {
			if ours, err = snapshotTable(ctx, into, name); err != nil {
				return res, err
			}
			// Rows are matched by primary key and applied by column name, so
			// both must agree. Otherwise rows would be deleted under one key
			// and re-inserted under another (losing them) or fail half way.
			if (bs.sql != "" && !slices.Equal(bs.pk, theirs.pk)) || !slices.Equal(ours.pk, theirs.pk) {
				return res, fmt.Errorf("table %s: the primary key differs between the branch %v, its base %v and the target %v; rows cannot be merged by key, migrate the target first", name, theirs.pk, bs.pk, ours.pk)
			}
			if opts.ApplySchema && bs.sql != "" {
				bt, err := b.DB.userTable(name)
				if err != nil {
					return res, err
				}
				ot, err := base.userTable(name)
				if err != nil {
					return res, err
				}
				tt, err := into.userTable(name)
				if err != nil {
					return res, err
				}
				pre, post, notes, err := planTableSchema(name, bt, ot, tt)
				if err != nil {
					return res, err
				}
				schemaStmts = append(schemaStmts, pre...)
				afterRows = append(afterRows, post...)
				planned = append(planned, notes...)
			} else if missing, extra := columnDiff(ours.cols, theirs.cols); len(missing)+len(extra) > 0 {
				return res, fmt.Errorf("table %s: columns differ between the branch and the target (only on the branch: %v, only on the target: %v); apply the schema change to the target first, then merge (or use MergeOptions{ApplySchema: true})", name, extra, missing)
			}
		} else {
			ours = &tableSnap{rows: map[any][]any{}}
		}
		for _, sc := range diffSnapsInternal(name, bs, theirs) {
			ch := sc.ch
			curRow, has := ours.rows[sc.key]
			var cur map[string]any
			if has {
				cur = rowMap(ours.cols, curRow)
			}
			conflict := false
			switch ch.Op {
			case "insert":
				conflict = has && !sameRow(cur, ch.After)
				if has && !conflict {
					continue
				}
			case "update":
				switch {
				case has && sameRow(cur, ch.After):
					continue
				case has && sameRow(cur, ch.Before):
				default:
					// Both sides changed the row. If they changed different
					// columns the changes combine; only a column both changed to
					// different values is a conflict.
					if columnLevel && has {
						if merged, ok := mergeColumns(ch.Before, cur, ch.After); ok {
							ch.After = merged
							break
						}
					}
					conflict = true
				}
			case "delete":
				switch {
				case !has:
					continue
				case sameRow(cur, ch.Before):
				default:
					conflict = true
				}
			}
			if conflict {
				c := Conflict{Table: name, Key: ch.Key, Base: ch.Before, Ours: cur, Theirs: ch.After}
				res.Conflicts = append(res.Conflicts, c)
				if policy != ConflictTheirs {
					continue
				}
			}
			p.upd = append(p.upd, ch)
		}
		plans = append(plans, p)
	}
	// Tables the branch dropped.
	inBranch := map[string]bool{}
	for _, n := range userTables(b.DB) {
		inBranch[n] = true
	}
	for _, name := range userTables(base) {
		if inBranch[name] || !into.tableExists(name) {
			continue
		}
		if !opts.ApplySchema {
			res.Schema = append(res.Schema, "table dropped on branch (not merged): "+name)
			continue
		}
		bs, err := snapshotTable(ctx, base, name)
		if err != nil {
			return res, err
		}
		ts, err := snapshotTable(ctx, into, name)
		if err != nil {
			return res, err
		}
		if len(diffSnaps(name, bs, ts)) > 0 || bs.sig != ts.sig {
			return res, fmt.Errorf("table %s was dropped on the branch but has changed on the target since the fork; dropping it would lose those changes, so it is not applied", name)
		}
		schemaStmts = append(schemaStmts, "DROP TABLE "+quoteIdent(name))
		planned = append(planned, "table "+name+": dropped")
	}
	if len(res.Conflicts) > 0 && policy == ConflictManual {
		return res, nil
	}
	tx, err := into.Begin(ctx, TxOptions{})
	if err != nil {
		return res, err
	}
	for _, q := range schemaStmts {
		if _, err := tx.Exec(ctx, q); err != nil {
			tx.Rollback()
			return res, fmt.Errorf("applying schema change %q: %w", q, err)
		}
	}
	for _, p := range plans {
		if p.sql != "" {
			if _, err := tx.Exec(ctx, p.sql); err != nil {
				tx.Rollback()
				return res, err
			}
			for _, q := range p.post {
				if _, err := tx.Exec(ctx, q); err != nil {
					tx.Rollback()
					return res, err
				}
			}
		}
		for _, ch := range p.upd {
			if err := applyRowChange(ctx, tx, p.table, p.pk, p.cols, ch, &p.stmts); err != nil {
				tx.Rollback()
				return res, fmt.Errorf("merging %s: %w", p.table, err)
			}
			res.Applied++
		}
	}
	for _, q := range afterRows {
		if _, err := tx.Exec(ctx, q); err != nil {
			tx.Rollback()
			return res, fmt.Errorf("applying schema change %q: %w", q, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return res, err
	}
	res.SchemaApplied = planned
	// Advance the branch's snapshot to its current state.
	if err := b.DB.Checkpoint(ctx); err != nil {
		return res, err
	}
	b.closeBase()
	if err := os.RemoveAll(b.base); err != nil {
		return res, err
	}
	return res, b.DB.cloneStorageTo(ctx, b.base)
}

// rowChangeStmts caches the two statement shapes applyRowChange uses
// for one table (insert/upsert and delete) plus its argument slice:
// rebuilding the SQL text and args per merged row allocated several
// objects per row for text that never changes within a table.
type rowChangeStmts struct {
	insert string
	del    string
	args   []any
}

func applyRowChange(ctx context.Context, x execer, table string, pk, cols []string, ch RowChange, stmts *rowChangeStmts) error {
	switch ch.Op {
	case "delete":
		// No key: delete one row with exactly these values.
		keyCols := pk
		if len(pk) == 0 {
			keyCols = cols
		}
		if stmts.del == "" {
			var q strings.Builder
			if len(pk) == 0 {
				q.WriteString("DELETE FROM ")
				q.WriteString(quoteIdent(table))
				q.WriteString(" WHERE rowid IN (SELECT rowid FROM ")
				q.WriteString(quoteIdent(table))
				q.WriteString(" WHERE ")
			} else {
				q.WriteString("DELETE FROM ")
				q.WriteString(quoteIdent(table))
				q.WriteString(" WHERE ")
			}
			for i, c := range keyCols {
				if i > 0 {
					q.WriteString(" AND ")
				}
				q.WriteString(quoteIdent(c))
				if len(pk) == 0 {
					q.WriteString(" IS ?")
				} else {
					q.WriteString(" = ?")
				}
			}
			if len(pk) == 0 {
				q.WriteString(" LIMIT 1)")
			}
			stmts.del = q.String()
		}
		if cap(stmts.args) < len(keyCols) {
			stmts.args = make([]any, len(keyCols))
		}
		args := stmts.args[:len(keyCols)]
		for i, c := range keyCols {
			args[i] = sqlArg(ch.Before[c])
		}
		_, err := x.Exec(ctx, stmts.del, args...)
		return err
	default:
		row := ch.After
		if stmts.insert == "" {
			var q strings.Builder
			q.WriteString("INSERT INTO ")
			q.WriteString(quoteIdent(table))
			q.WriteByte('(')
			for i, c := range cols {
				if i > 0 {
					q.WriteString(", ")
				}
				q.WriteString(quoteIdent(c))
			}
			q.WriteString(") VALUES (")
			for i := range cols {
				if i > 0 {
					q.WriteString(", ")
				}
				q.WriteByte('?')
			}
			q.WriteByte(')')
			if len(pk) > 0 {
				sets := 0
				for _, c := range cols {
					if !slices.Contains(pk, c) {
						sets++
					}
				}
				q.WriteString(" ON CONFLICT(")
				for i, c := range pk {
					if i > 0 {
						q.WriteString(", ")
					}
					q.WriteString(quoteIdent(c))
				}
				if sets == 0 {
					q.WriteString(") DO NOTHING")
				} else {
					q.WriteString(") DO UPDATE SET ")
					n := 0
					for _, c := range cols {
						if slices.Contains(pk, c) {
							continue
						}
						if n > 0 {
							q.WriteString(", ")
						}
						n++
						q.WriteString(quoteIdent(c))
						q.WriteString(" = excluded.")
						q.WriteString(quoteIdent(c))
					}
				}
			}
			stmts.insert = q.String()
		}
		if cap(stmts.args) < len(cols) {
			stmts.args = make([]any, len(cols))
		}
		args := stmts.args[:len(cols)]
		for i, c := range cols {
			args[i] = sqlArg(row[c])
		}
		_, err := x.Exec(ctx, stmts.insert, args...)
		return err
	}
}

var _ = errors.New

// sqlArg turns values decoded from JSON (the change log stores rows as JSON)
// into something bindable: nested arrays and objects become JSON text.
func sqlArg(v any) any {
	switch v.(type) {
	case []any, map[string]any:
		text, _ := jsonText(v)
		return text
	}
	return v
}

// ---------------------------------------------------------------------------
// File-level copy-on-write cloning
// ---------------------------------------------------------------------------

// writeOnceRe matches checkpoint segment files: <table|index>_..._<generation>.pages.
// A checkpoint never modifies such a file; changed rows go to a new generation
// file and old generations are only ever unlinked. Two databases can therefore
// share them through hard links, and each diverges by writing its own new files.
var writeOnceRe = regexp.MustCompile(`^(table|index)_.+_[0-9]+\.pages$`)

// cloneStorageTo makes dst an independent copy of the database. Immutable
// segment files are hard-linked (no data is copied, so cost does not grow with
// the amount of data); the catalog, the write-ahead log and everything else
// that changes in place is copied. If the filesystem refuses hard links the
// files are copied instead.
func (d *DB) cloneStorageTo(ctx context.Context, dst string) error {
	if err := d.checkOpen(); err != nil {
		return err
	}
	if err := d.Checkpoint(ctx); err != nil {
		return err
	}
	if err := d.acquireWriteGate(ctx); err != nil {
		return err
	}
	defer d.releaseWriteGate()
	if err := d.checkOpen(); err != nil {
		return err
	}
	if err := d.acquireWriteLock(ctx); err != nil {
		return err
	}
	defer releaseDatabaseWriteLock(d.lock)
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.refreshWALLocked(); err != nil {
		return err
	}
	if err := d.materializeAllLocked(); err != nil {
		return err
	}
	if d.applied != d.checkpointed {
		if err := d.writeCheckpointPages(d.state, d.applied); err != nil {
			return err
		}
	}
	files, err := collectStorageFiles(d.path)
	if err != nil {
		return err
	}
	tmp := dst + ".tmp"
	os.RemoveAll(tmp)
	if err := os.MkdirAll(tmp, 0o700); err != nil {
		return err
	}
	for _, rel := range files {
		if err := ctx.Err(); err != nil {
			os.RemoveAll(tmp)
			return err
		}
		from, to := filepath.Join(d.path, filepath.FromSlash(rel)), filepath.Join(tmp, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(to), 0o700); err != nil {
			os.RemoveAll(tmp)
			return err
		}
		if writeOnceRe.MatchString(filepath.Base(rel)) {
			if os.Link(from, to) == nil {
				continue
			}
		}
		if err := copyBytes(from, to); err != nil {
			os.RemoveAll(tmp)
			return err
		}
	}
	return os.Rename(tmp, dst)
}

func copyBytes(from, to string) error {
	data, err := os.ReadFile(from)
	if err != nil {
		return err
	}
	return os.WriteFile(to, data, 0o600)
}

// cloneFrom duplicates a stopped database directory (no handle is open on it),
// hard-linking its write-once segment files.
func (b *Branch) cloneFrom(src, dst string) error {
	return filepath.WalkDir(src, func(p string, e os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, p)
		to := filepath.Join(dst, rel)
		if e.IsDir() {
			return os.MkdirAll(to, 0o700)
		}
		if writeOnceRe.MatchString(e.Name()) && os.Link(p, to) == nil {
			return nil
		}
		return copyBytes(p, to)
	})
}
