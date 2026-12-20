package cqlite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"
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

type tableSnap struct {
	sql  string
	idx  string // index signature (names, columns, uniqueness)
	sig  string // column signature: ALTER TABLE does not rewrite the stored CREATE text
	pk   []string
	rows map[string]map[string]any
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
	snap := &tableSnap{sql: normalizeSQLText(t.SQL), pk: pkColumns(t), rows: map[string]map[string]any{}}
	var sig []string
	for _, c := range t.Columns {
		snap.cols = append(snap.cols, c.Name)
		sig = append(sig, fmt.Sprintf("%s %s %v", c.Name, c.DeclType, c.NotNull))
	}
	snap.sig = strings.Join(sig, ",")
	var idx []string
	for _, ix := range t.Indexes {
		idx = append(idx, fmt.Sprintf("%s(%s)%v", ix.Name, strings.Join(ix.Columns, ","), ix.Unique))
	}
	sort.Strings(idx)
	snap.idx = strings.Join(idx, ";")
	rows, err := d.queryMaps(ctx, "SELECT * FROM "+quoteIdent(t.Name))
	if err != nil {
		return nil, err
	}
	seen := map[string]int{}
	for _, r := range rows {
		k := pkRowKey(snap.pk, r)
		if len(snap.pk) == 0 { // rows are a multiset: number identical copies
			seen[k]++
			k = fmt.Sprintf("%s#%d", k, seen[k])
		}
		snap.rows[k] = r
	}
	return snap, nil
}

func normalizeSQLText(s string) string { return strings.Join(strings.Fields(s), " ") }

// pkRowKey identifies a row by primary key; without one every row is its own key.
func pkRowKey(pk []string, r map[string]any) string {
	if len(pk) == 0 {
		b, _ := json.Marshal(r)
		return string(b)
	}
	parts := make([]any, len(pk))
	for j, c := range pk {
		parts[j] = r[c]
	}
	b, _ := json.Marshal(parts)
	return string(b)
}

// mergeColumns three-way merges one row. For every column: if only one side
// changed it, that side wins; if both changed it identically it is taken once;
// if both changed it differently the row cannot be merged and ok is false.
func mergeColumns(base, ours, theirs map[string]any) (merged map[string]any, ok bool) {
	merged = make(map[string]any, len(theirs))
	keys := map[string]bool{}
	for k := range base {
		keys[k] = true
	}
	for k := range ours {
		keys[k] = true
	}
	for k := range theirs {
		keys[k] = true
	}
	for k := range keys {
		bv, ov, tv := base[k], ours[k], theirs[k]
		switch {
		case sameValue(ov, tv):
			merged[k] = ov
		case sameValue(ov, bv):
			merged[k] = tv
		case sameValue(tv, bv):
			merged[k] = ov
		default:
			return nil, false
		}
	}
	return merged, true
}

func sameValue(a, b any) bool {
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	return string(ja) == string(jb)
}

// columnDiff returns the columns only the target has and the columns only the
// branch has.
func columnDiff(target, branch []string) (onlyTarget, onlyBranch []string) {
	t := map[string]bool{}
	for _, c := range target {
		t[strings.ToLower(c)] = true
	}
	b := map[string]bool{}
	for _, c := range branch {
		b[strings.ToLower(c)] = true
		if !t[strings.ToLower(c)] {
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
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	return string(ja) == string(jb)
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
			sa = &tableSnap{rows: map[string]map[string]any{}}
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

func diffSnaps(table string, a, b *tableSnap) []RowChange {
	var out []RowChange
	keys := make([]string, 0, len(a.rows)+len(b.rows))
	seen := map[string]bool{}
	for k := range a.rows {
		keys = append(keys, k)
		seen[k] = true
	}
	for k := range b.rows {
		if !seen[k] {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		ra, oka := a.rows[k]
		rb, okb := b.rows[k]
		switch {
		case oka && !okb:
			out = append(out, RowChange{Table: table, Op: "delete", Key: k, Before: ra})
		case !oka && okb:
			out = append(out, RowChange{Table: table, Op: "insert", Key: k, After: rb})
		case !sameRow(ra, rb):
			out = append(out, RowChange{Table: table, Op: "update", Key: k, Before: ra, After: rb})
		}
	}
	return out
}

// Diff compares the branch with the database it was forked from at fork time
// (what the branch changed) when against is nil, or with another database.
func (b *Branch) Diff(ctx context.Context, against *DB) (DiffResult, error) {
	if against != nil {
		return Diff(ctx, against, b.DB)
	}
	base, err := Open(b.base, Options{ReadOnly: true})
	if err != nil {
		return DiffResult{}, err
	}
	defer base.Close()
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
	base, err := Open(b.base, Options{ReadOnly: true})
	if err != nil {
		return res, err
	}
	defer base.Close()
	type pending struct {
		table string
		sql   string   // CREATE TABLE for new tables
		post  []string // statements that follow it (the new table's indexes)
		upd   []RowChange
		keys  []string
		pk    []string
		cols  []string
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
			bs = &tableSnap{rows: map[string]map[string]any{}}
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
			ours = &tableSnap{rows: map[string]map[string]any{}}
		}
		for _, ch := range diffSnaps(name, bs, theirs) {
			cur, has := ours.rows[ch.Key]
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
			if err := applyRowChange(ctx, tx, p.table, p.pk, p.cols, ch); err != nil {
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
	if err := os.RemoveAll(b.base); err != nil {
		return res, err
	}
	return res, b.DB.cloneStorageTo(ctx, b.base)
}

func applyRowChange(ctx context.Context, x execer, table string, pk, cols []string, ch RowChange) error {
	switch ch.Op {
	case "delete":
		if len(pk) == 0 { // no key: delete one row with exactly these values
			where := make([]string, len(cols))
			args := make([]any, len(cols))
			for i, c := range cols {
				where[i] = quoteIdent(c) + " IS ?"
				args[i] = sqlArg(ch.Before[c])
			}
			_, err := x.Exec(ctx, fmt.Sprintf("DELETE FROM %s WHERE rowid IN (SELECT rowid FROM %s WHERE %s LIMIT 1)", quoteIdent(table), quoteIdent(table), strings.Join(where, " AND ")), args...)
			return err
		}
		where := make([]string, len(pk))
		args := make([]any, len(pk))
		for i, c := range pk {
			where[i] = quoteIdent(c) + " = ?"
			args[i] = sqlArg(ch.Before[c])
		}
		_, err := x.Exec(ctx, fmt.Sprintf("DELETE FROM %s WHERE %s", quoteIdent(table), strings.Join(where, " AND ")), args...)
		return err
	default:
		row := ch.After
		isPK := map[string]bool{}
		for _, c := range pk {
			isPK[c] = true
		}
		var names, ph, sets []string
		var args []any
		for _, c := range cols {
			names = append(names, quoteIdent(c))
			ph = append(ph, "?")
			args = append(args, sqlArg(row[c]))
			if !isPK[c] {
				sets = append(sets, quoteIdent(c)+" = excluded."+quoteIdent(c))
			}
		}
		pkq := make([]string, len(pk))
		for i, c := range pk {
			pkq[i] = quoteIdent(c)
		}
		q := fmt.Sprintf("INSERT INTO %s(%s) VALUES (%s)", quoteIdent(table), strings.Join(names, ", "), strings.Join(ph, ", "))
		if len(pk) > 0 {
			if len(sets) == 0 {
				q += " ON CONFLICT(" + strings.Join(pkq, ", ") + ") DO NOTHING"
			} else {
				q += " ON CONFLICT(" + strings.Join(pkq, ", ") + ") DO UPDATE SET " + strings.Join(sets, ", ")
			}
		}
		_, err := x.Exec(ctx, q, args...)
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
