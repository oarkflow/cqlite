package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
)

// Stmt is one statement of a batch or of a prepared transaction.
type Stmt struct {
	SQL  string
	Args []any
}

// ErrLocked is returned (wrapped in *SQLError) by a write that touches a table
// held by a prepared, undecided transaction. The write did not happen; retry.
var ErrLocked = errors.New("cluster: table is locked by a prepared transaction")

const txnDDL = `
CREATE TABLE IF NOT EXISTS _cluster_prepared (txid TEXT NOT NULL, seq INTEGER NOT NULL, sql TEXT NOT NULL, args TEXT NOT NULL, PRIMARY KEY (txid, seq));
CREATE TABLE IF NOT EXISTS _cluster_locks (tbl TEXT PRIMARY KEY, txid TEXT NOT NULL);
`

// txnEngine implements atomic batches and the participant side of two-phase
// commit on one database. The replicated state machine and the stand-alone
// Local participant share it.
//
// Prepare takes a lock on every table the statements touch, checks that the
// statements would succeed (running them and rolling back), and stores them.
// While the locks are held, writes to those tables are refused, so Commit
// replays exactly the validated statements on exactly the validated state.
// Prepared transactions and locks live in tables, so they survive a restart.
type txnEngine struct {
	db *cqlite.DB
	cx context.Context
	// replicated engines refuse statements whose result differs between
	// replicas (random(), now()); a stand-alone database has no such constraint.
	replicated bool

	mu    sync.Mutex
	locks int // number of rows in _cluster_locks, to skip the check when zero
}

func newTxnEngine(db *cqlite.DB, cx context.Context, replicated bool) (*txnEngine, error) {
	e := &txnEngine{db: db, cx: cx, replicated: replicated}
	for _, s := range strings.Split(strings.TrimSpace(txnDDL), ";\n") {
		if s = strings.TrimSpace(s); s == "" {
			continue
		}
		if _, err := db.Exec(cx, s); err != nil {
			return nil, err
		}
	}
	return e, e.reloadLocks()
}

func (e *txnEngine) reloadLocks() error {
	rows, err := e.db.Query(e.cx, `SELECT count(*) FROM _cluster_locks`)
	if err != nil {
		return err
	}
	if r, ok := rows.Next(); ok {
		e.locks = int(r[0].(int64))
	}
	return nil
}

// TablesOf lists the identifiers that follow FROM, JOIN, INTO, UPDATE, TABLE
// and (for CREATE INDEX) ON. It over-approximates (a subquery alias can appear),
// which only makes locking more conservative.
// rawIs reports whether raw equals word (lowercase ASCII) ignoring case,
// without allocating a lowered copy of every token.
func rawIs(raw []byte, word string) bool {
	if len(raw) != len(word) {
		return false
	}
	for i, c := range raw {
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != word[i] {
			return false
		}
	}
	return true
}

func TablesOf(sql string) []string {
	lx := lexer.NewString(sql)
	var out []string
	expect, inFrom := false, false
	isIndex := false
	first := true
	for {
		t := lx.Next()
		if t.Type == lexer.EOF {
			return out
		}
		raw := t.Raw
		if len(raw) == 1 && raw[0] == ';' {
			expect, inFrom, first, isIndex = false, false, true, false
			continue
		}
		if first {
			first = false
		}
		if rawIs(raw, "index") {
			isIndex = true
		}
		if expect {
			switch {
			case len(raw) == 1 && (raw[0] == '(' || raw[0] == '.'):
				continue // CREATE TABLE IF NOT EXISTS t; FROM (subquery)
			case rawIs(raw, "if") || rawIs(raw, "not") || rawIs(raw, "exists") || rawIs(raw, "only"):
				continue
			}
			name := strings.Trim(string(raw), "\"`[]")
			if k := strings.ToLower(name); k != "" && !keywordNotTable[k] {
				dup := false
				for _, o := range out {
					if o == k {
						dup = true
						break
					}
				}
				if !dup {
					out = append(out, k)
				}
			}
			expect = false
			continue
		}
		switch {
		case rawIs(raw, "from"):
			expect, inFrom = true, true
		case rawIs(raw, "join") || rawIs(raw, "into") || rawIs(raw, "update") || rawIs(raw, "table") || rawIs(raw, "truncate"):
			expect, inFrom = true, false
		case rawIs(raw, "on"):
			if isIndex {
				expect = true
			}
		case len(raw) == 1 && raw[0] == ',':
			if inFrom {
				expect = true
			}
		case rawIs(raw, "where") || rawIs(raw, "group") || rawIs(raw, "order") || rawIs(raw, "having") ||
			rawIs(raw, "limit") || rawIs(raw, "set") || rawIs(raw, "values") || rawIs(raw, "select") ||
			rawIs(raw, "union") || rawIs(raw, "returning") || rawIs(raw, "window"):
			inFrom = false
		}
	}
}

var keywordNotTable = map[string]bool{"select": true, "values": true, "lateral": true}

func (e *txnEngine) checkLocks(tx *cqlite.Tx, txid string, stmts []Stmt) error {
	if e.locks == 0 {
		return nil
	}
	for _, s := range stmts {
		for _, t := range TablesOf(s.SQL) {
			rows, err := tx.Query(e.cx, `SELECT txid FROM _cluster_locks WHERE tbl = ?`, t)
			if err != nil {
				return err
			}
			if r, ok := rows.Next(); ok && fmt.Sprint(r[0]) != txid {
				return &SQLError{Msg: fmt.Sprintf("%v: %s (transaction %s)", ErrLocked, t, r[0]), Locked: true}
			}
		}
	}
	return nil
}

// finish runs fn in a transaction; after (may be nil) runs inside it just
// before commit (the state machine records the applied index there).
func (e *txnEngine) finish(after func(*cqlite.Tx) error, fn func(*cqlite.Tx) (any, error)) (any, error) {
	tx, err := e.db.Begin(e.cx, cqlite.TxOptions{})
	if err != nil {
		return nil, err
	}
	v, err := fn(tx)
	if err != nil {
		tx.Rollback()
		return nil, err
	}
	if after != nil {
		if err := after(tx); err != nil {
			tx.Rollback()
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return v, nil
}

func execAll(cx context.Context, tx *cqlite.Tx, stmts []Stmt, check bool) ([]cqlite.Result, error) {
	out := make([]cqlite.Result, 0, len(stmts))
	for i, s := range stmts {
		if check {
			if err := Check(s.SQL); err != nil {
				return nil, &SQLError{Msg: err.Error()}
			}
		}
		res, err := tx.Exec(cx, s.SQL, s.Args...)
		if err != nil {
			if len(stmts) > 1 {
				return nil, &SQLError{Msg: fmt.Sprintf("statement %d: %v", i+1, err)}
			}
			return nil, &SQLError{Msg: err.Error()}
		}
		out = append(out, res)
	}
	return out, nil
}

// Batch executes the statements in one transaction: all or none.
func (e *txnEngine) batch(stmts []Stmt, after func(*cqlite.Tx) error) ([]cqlite.Result, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	v, err := e.finish(after, func(tx *cqlite.Tx) (any, error) {
		if err := e.checkLocks(tx, "", stmts); err != nil {
			return nil, err
		}
		return execAll(e.cx, tx, stmts, e.replicated)
	})
	if err != nil {
		return nil, err
	}
	return v.([]cqlite.Result), nil
}

// prepare returns what each statement will report when the transaction commits
// (the locks freeze the state, so the validation run is exactly the commit run).
func (e *txnEngine) prepare(txid string, stmts []Stmt, after func(*cqlite.Tx) error) ([]cqlite.Result, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if txid == "" {
		return nil, &SQLError{Msg: "cluster: empty transaction id"}
	}
	// Already prepared (a retry): nothing to do.
	rows, err := e.db.Query(e.cx, `SELECT 1 FROM _cluster_prepared WHERE txid = ? LIMIT 1`, txid)
	if err != nil {
		return nil, err
	}
	if _, ok := rows.Next(); ok {
		return nil, finishAfter(e, after)
	}
	var tables []string
	seen := map[string]bool{}
	for _, s := range stmts {
		if e.replicated {
			if err := Check(s.SQL); err != nil {
				return nil, &SQLError{Msg: err.Error()}
			}
		}
		for _, t := range TablesOf(s.SQL) {
			if !seen[t] {
				seen[t] = true
				tables = append(tables, t)
			}
		}
	}
	// Validate against the current state, then undo.
	vtx, err := e.db.Begin(e.cx, cqlite.TxOptions{})
	if err != nil {
		return nil, err
	}
	if err := e.checkLocks(vtx, txid, stmts); err != nil {
		vtx.Rollback()
		return nil, err
	}
	results, verr := execAll(e.cx, vtx, stmts, e.replicated)
	vtx.Rollback()
	if verr != nil {
		return nil, verr
	}
	_, err = e.finish(after, func(tx *cqlite.Tx) (any, error) {
		for _, t := range tables {
			if _, err := tx.Exec(e.cx, `INSERT INTO _cluster_locks(tbl, txid) VALUES (?, ?)`, t, txid); err != nil {
				return nil, &SQLError{Msg: fmt.Sprintf("%v: %s", ErrLocked, t), Locked: true}
			}
		}
		for i, s := range stmts {
			wa, err := encodeArgs(namedFor(s.SQL, s.Args))
			if err != nil {
				return nil, err
			}
			raw, _ := json.Marshal(wa)
			if _, err := tx.Exec(e.cx, `INSERT INTO _cluster_prepared(txid, seq, sql, args) VALUES (?, ?, ?, ?)`, txid, int64(i), s.SQL, string(raw)); err != nil {
				return nil, err
			}
		}
		return nil, nil
	})
	if err != nil {
		return nil, err
	}
	e.locks += len(tables)
	return results, nil
}

func finishAfter(e *txnEngine, after func(*cqlite.Tx) error) error {
	if after == nil {
		return nil
	}
	_, err := e.finish(after, func(*cqlite.Tx) (any, error) { return nil, nil })
	return err
}

func (e *txnEngine) commit(txid string, after func(*cqlite.Tx) error) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, err := e.finish(after, func(tx *cqlite.Tx) (any, error) {
		rows, err := tx.Query(e.cx, `SELECT sql, args FROM _cluster_prepared WHERE txid = ? ORDER BY seq`, txid)
		if err != nil {
			return nil, err
		}
		var stmts []Stmt
		for r, ok := rows.Next(); ok; r, ok = rows.Next() {
			var wa []wireArg
			if err := json.Unmarshal([]byte(fmt.Sprint(r[1])), &wa); err != nil {
				return nil, err
			}
			args, err := decodeArgs(wa)
			if err != nil {
				return nil, err
			}
			stmts = append(stmts, Stmt{SQL: fmt.Sprint(r[0]), Args: args})
		}
		if len(stmts) == 0 {
			return nil, nil // already committed or aborted: idempotent
		}
		if _, err := execAll(e.cx, tx, stmts, e.replicated); err != nil {
			return nil, &SQLError{Msg: fmt.Sprintf("cluster: prepared transaction %s failed to commit: %v", txid, err)}
		}
		return nil, release(e.cx, tx, txid)
	})
	if err == nil {
		err = e.reloadLocks()
	}
	return err
}

func (e *txnEngine) abort(txid string, after func(*cqlite.Tx) error) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, err := e.finish(after, func(tx *cqlite.Tx) (any, error) { return nil, release(e.cx, tx, txid) })
	if err == nil {
		err = e.reloadLocks()
	}
	return err
}

func release(cx context.Context, tx *cqlite.Tx, txid string) error {
	if _, err := tx.Exec(cx, `DELETE FROM _cluster_prepared WHERE txid = ?`, txid); err != nil {
		return err
	}
	_, err := tx.Exec(cx, `DELETE FROM _cluster_locks WHERE txid = ?`, txid)
	return err
}

func (e *txnEngine) prepared() ([]string, error) {
	rows, err := e.db.Query(e.cx, `SELECT DISTINCT txid FROM _cluster_prepared ORDER BY txid`)
	if err != nil {
		return nil, err
	}
	var out []string
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		out = append(out, fmt.Sprint(r[0]))
	}
	return out, nil
}

// Local is a stand-alone (not replicated) shard member: atomic batches and
// two-phase commit on one database. Writes must go through it so that prepared
// transactions' locks are honoured.
type Local struct {
	db  *cqlite.DB
	eng *txnEngine
}

// NewLocal prepares db for batches and two-phase commit.
func NewLocal(db *cqlite.DB) (*Local, error) {
	eng, err := newTxnEngine(db, cqlite.Trusted(context.Background()), false)
	if err != nil {
		return nil, err
	}
	return &Local{db: db, eng: eng}, nil
}

// DB returns the underlying database.
func (l *Local) DB() *cqlite.DB { return l.db }

// Exec runs one statement atomically, refusing it if a prepared transaction holds its tables.
func (l *Local) Exec(ctx context.Context, sql string, args ...any) (cqlite.Result, error) {
	res, err := l.eng.batch([]Stmt{{SQL: sql, Args: args}}, nil)
	if err != nil {
		return cqlite.Result{}, err
	}
	return res[0], nil
}

// Query reads the database (prepared transactions are invisible until commit).
func (l *Local) Query(ctx context.Context, sql string, args ...any) (*cqlite.Rows, error) {
	return l.db.Query(ctx, sql, args...)
}

// Batch runs the statements all-or-nothing.
func (l *Local) Batch(ctx context.Context, stmts []Stmt) ([]cqlite.Result, error) {
	return l.eng.batch(stmts, nil)
}

// Prepare validates and locks; see txnEngine. The results are what Commit will produce.
func (l *Local) Prepare(ctx context.Context, txid string, stmts []Stmt) ([]cqlite.Result, error) {
	return l.eng.prepare(txid, stmts, nil)
}

// Commit applies a prepared transaction (idempotent).
func (l *Local) Commit(ctx context.Context, txid string) error { return l.eng.commit(txid, nil) }

// Abort discards a prepared transaction (idempotent).
func (l *Local) Abort(ctx context.Context, txid string) error { return l.eng.abort(txid, nil) }

// Prepared lists transactions that are prepared but not decided.
func (l *Local) Prepared(ctx context.Context) ([]string, error) { return l.eng.prepared() }
