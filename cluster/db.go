package cluster

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/cluster/raft"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
	"github.com/oarkflow/cqlite/internal/stmtsplit"
)

// Config configures a replicated database node.
type Config struct {
	ID    string
	Peers []string // every node ID including this one

	// DB is this node's copy of the replicated database.
	DB *cqlite.DB
	// Storage holds the Raft log. Use NewDBStorage on a separate database for
	// durability, or raft.NewMemoryStorage in tests.
	Storage raft.Storage
	// Transport reaches the other nodes (HTTPTransport, or an in-memory network).
	Transport raft.Transport

	ElectionTimeout   time.Duration
	HeartbeatInterval time.Duration
	// SnapshotThreshold: entries applied between snapshots (default 1000, -1 never).
	SnapshotThreshold int
	Logf              func(format string, args ...any)
}

// Node is one replica of the database.
type Node struct {
	cfg  Config
	raft *raft.Node
	db   *cqlite.DB
	ctx  context.Context

	mu      sync.Mutex
	applied uint64 // highest log index executed against db (stored in the db too)
	eng     *txnEngine
}

// SQLError is an error the statement itself produced; every replica produced
// the same one.
type SQLError struct {
	Msg    string
	Locked bool // refused because a prepared transaction holds a table (see ErrLocked)
}

func (e *SQLError) Error() string { return e.Msg }

// Is makes errors.Is(err, ErrLocked) work.
func (e *SQLError) Is(target error) bool { return target == ErrLocked && e.Locked }

const stateDDL = `CREATE TABLE IF NOT EXISTS _cluster_state (k TEXT PRIMARY KEY, v INTEGER NOT NULL)`

// Open starts a node. It must be followed by Close.
func Open(cfg Config) (*Node, error) {
	n := &Node{cfg: cfg, db: cfg.DB, ctx: cqlite.Trusted(context.Background())}
	var err error
	if _, err = n.db.Exec(n.ctx, stateDDL); err != nil {
		return nil, err
	}
	if n.eng, err = newTxnEngine(n.db, n.ctx, true); err != nil {
		return nil, err
	}
	v, err := n.db.Query(n.ctx, `SELECT v FROM _cluster_state WHERE k = 'applied'`)
	if err != nil {
		return nil, err
	}
	if r, ok := v.Next(); ok {
		n.applied = uint64(r[0].(int64))
	}
	rn, err := raft.NewNode(raft.Config{
		ID: cfg.ID, Peers: cfg.Peers, Storage: cfg.Storage, Transport: cfg.Transport, Machine: (*machine)(n),
		ElectionTimeout: cfg.ElectionTimeout, HeartbeatInterval: cfg.HeartbeatInterval,
		SnapshotThreshold: cfg.SnapshotThreshold, Logf: cfg.Logf,
	})
	if err != nil {
		return nil, err
	}
	n.raft = rn
	return n, nil
}

// Start begins participating in the cluster.
func (n *Node) Start() { n.raft.Start() }

// Close stops the node. The databases stay open and owned by the caller.
func (n *Node) Close() { n.raft.Stop() }

// Raft exposes the underlying consensus node (status, leadership).
func (n *Node) Raft() *raft.Node { return n.raft }

// RaftHandler returns the handler a transport must deliver RPCs to.
func (n *Node) RaftHandler() raft.Handler { return n.raft }

// Status describes the node's view of the cluster.
func (n *Node) Status() raft.Status { return n.raft.Status() }

// ---- commands ----

type wireArg struct {
	N string          `json:"n,omitempty"` // parameter name (cqlite.Named)
	T string          `json:"t"`
	V json.RawMessage `json:"v,omitempty"`
}

type wireStmt struct {
	SQL  string    `json:"sql"`
	Args []wireArg `json:"args,omitempty"`
}

// command is one replicated log entry. Op is "" or "exec" (SQL, Args), "batch"
// (Stmts), "prepare" (TxID, Stmts), "commit" or "abort" (TxID).
type command struct {
	Op    string     `json:"op,omitempty"`
	SQL   string     `json:"sql,omitempty"`
	Args  []wireArg  `json:"args,omitempty"`
	Stmts []wireStmt `json:"stmts,omitempty"`
	TxID  string     `json:"txid,omitempty"`
}

func encodeStmts(stmts []Stmt) ([]wireStmt, error) {
	out := make([]wireStmt, len(stmts))
	for i, st := range stmts {
		wa, err := encodeArgs(namedFor(st.SQL, st.Args))
		if err != nil {
			return nil, err
		}
		out[i] = wireStmt{SQL: st.SQL, Args: wa}
	}
	return out, nil
}

func decodeStmts(in []wireStmt) ([]Stmt, error) {
	out := make([]Stmt, len(in))
	for i, st := range in {
		args, err := decodeArgs(st.Args)
		if err != nil {
			return nil, err
		}
		out[i] = Stmt{SQL: st.SQL, Args: args}
	}
	return out, nil
}

// namedFor expands a map or struct argument into named values when the statement has
// :name placeholders; otherwise it is a positional value and stays as it is.
func namedFor(sql string, args []any) []any {
	if len(args) == 0 || !stmtsplit.HasNamedPlaceholder(sql) {
		return args
	}
	return cqlite.ExpandNamedSources(args)
}

func encodeArgs(args []any) ([]wireArg, error) {
	out := make([]wireArg, len(args))
	for i, a := range args {
		var t string
		var v any
		name := ""
		if na, ok := a.(cqlite.NamedArg); ok {
			name, a = na.Name, na.Value
		}
		switch x := a.(type) {
		case nil:
			t = "n"
		case int:
			t, v = "i", int64(x)
		case int8:
			t, v = "i", int64(x)
		case int16:
			t, v = "i", int64(x)
		case int32:
			t, v = "i", int64(x)
		case int64:
			t, v = "i", x
		case uint8:
			t, v = "i", int64(x)
		case uint16:
			t, v = "i", int64(x)
		case uint32:
			t, v = "i", int64(x)
		case uint:
			if uint64(x) > math.MaxInt64 {
				return nil, fmt.Errorf("cluster: argument %d overflows a 64-bit integer", i+1)
			}
			t, v = "i", int64(x)
		case uint64:
			if x > math.MaxInt64 {
				return nil, fmt.Errorf("cluster: argument %d overflows a 64-bit integer", i+1)
			}
			t, v = "i", int64(x)
		case float32:
			t, v = "f", float64(x)
		case bool:
			t, v = "i", map[bool]int64{true: 1, false: 0}[x]
		case float64:
			t, v = "f", x
		case string:
			t, v = "s", x
		case []byte:
			t, v = "b", base64.StdEncoding.EncodeToString(x)
		case time.Time:
			t, v = "s", x.UTC().Format("2006-01-02 15:04:05")
		default:
			// Row payloads for INSERT ... VALUES :rows (maps, structs, slices of
			// them) travel as JSON and arrive as maps and slices.
			rv := reflect.ValueOf(a)
			switch rv.Kind() {
			case reflect.Map, reflect.Slice, reflect.Struct, reflect.Pointer, reflect.Array:
				t, v = "j", a
			default:
				return nil, fmt.Errorf("cluster: argument %d has unsupported type %T", i+1, a)
			}
		}
		out[i].N = name
		out[i].T = t
		if t != "n" {
			raw, _ := json.Marshal(v)
			out[i].V = raw
		}
	}
	return out, nil
}

// jsonValue decodes a payload keeping integers integral.
func jsonValue(raw json.RawMessage) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	var fix func(any) any
	fix = func(x any) any {
		switch y := x.(type) {
		case json.Number:
			if i, err := y.Int64(); err == nil {
				return i
			}
			f, _ := y.Float64()
			return f
		case []any:
			for i := range y {
				y[i] = fix(y[i])
			}
		case map[string]any:
			for k := range y {
				y[k] = fix(y[k])
			}
		}
		return x
	}
	return fix(v), nil
}

func decodeArgs(in []wireArg) ([]any, error) {
	out := make([]any, len(in))
	for i, a := range in {
		switch a.T {
		case "j":
			v, err := jsonValue(a.V)
			if err != nil {
				return nil, err
			}
			out[i] = v
		case "n":
		case "i":
			var v int64
			if err := json.Unmarshal(a.V, &v); err != nil {
				return nil, err
			}
			out[i] = v
		case "f":
			var v float64
			if err := json.Unmarshal(a.V, &v); err != nil {
				return nil, err
			}
			out[i] = v
		case "s":
			var v string
			if err := json.Unmarshal(a.V, &v); err != nil {
				return nil, err
			}
			out[i] = v
		case "b":
			var s string
			if err := json.Unmarshal(a.V, &s); err != nil {
				return nil, err
			}
			b, err := base64.StdEncoding.DecodeString(s)
			if err != nil {
				return nil, err
			}
			out[i] = b
		default:
			return nil, fmt.Errorf("unknown argument tag %q", a.T)
		}
	}
	for i, a := range in {
		if a.N != "" {
			out[i] = cqlite.Named(a.N, out[i])
		}
	}
	return out, nil
}

var nondeterministic = map[string]bool{
	"random": true, "randomblob": true, "uuid": true, "gen_random_uuid": true, "uuid_generate_v4": true,
	"now": true, "cq_now_us": true, "current_timestamp": true, "current_date": true, "current_time": true,
}

var notReplicable = map[string]bool{
	"pragma": true, "vacuum": true, "attach": true, "detach": true, "begin": true, "commit": true,
	"end": true, "rollback": true, "savepoint": true, "release": true,
}

// Check reports why a statement cannot be replicated, or nil.
func Check(sql string) error {
	lx := lexer.NewString(sql)
	first := true
	for {
		t := lx.Next()
		if t.Type == lexer.EOF {
			return nil
		}
		raw := strings.ToLower(string(t.Raw))
		if first && raw != ";" {
			first = false
			if notReplicable[raw] {
				return fmt.Errorf("cluster: %s cannot be replicated; run it on each node directly", strings.ToUpper(raw))
			}
		}
		switch {
		case nondeterministic[raw]:
			return fmt.Errorf("cluster: %s() is not deterministic, so replicas would diverge; compute the value in the client and pass it as an argument", raw)
		case raw == "'now'":
			return errors.New("cluster: date and time functions with 'now' are not deterministic; pass the time as an argument")
		}
	}
}

// ---- state machine ----

type machine Node

type applyResult struct {
	Res     cqlite.Result
	Results []cqlite.Result
	Err     string
	Locked  bool
}

const upsertApplied = `INSERT INTO _cluster_state(k, v) VALUES ('applied', ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v`

func (m *machine) Apply(e raft.Entry) any {
	n := (*Node)(m)
	n.mu.Lock()
	defer n.mu.Unlock()
	if e.Index <= n.applied {
		return nil // replay after a restart: the database already reflects it
	}
	fail := func(err error) any {
		var se *SQLError
		if !errors.As(err, &se) {
			panic("cluster: " + err.Error()) // not the statement's fault: continuing would diverge
		}
		n.markApplied(e.Index)
		return applyResult{Err: se.Msg, Locked: se.Locked}
	}
	var cmd command
	if err := json.Unmarshal(e.Data, &cmd); err != nil {
		return fail(&SQLError{Msg: "cluster: undecodable command: " + err.Error()})
	}
	// The statements and the applied index commit together, so a crash can
	// neither lose a statement nor run it twice.
	after := func(tx *cqlite.Tx) error {
		_, err := tx.Exec(n.ctx, upsertApplied, int64(e.Index))
		return err
	}
	var out applyResult
	var err error
	switch cmd.Op {
	case "", "exec":
		var args []any
		if args, err = decodeArgs(cmd.Args); err != nil {
			return fail(&SQLError{Msg: err.Error()})
		}
		var res []cqlite.Result
		if res, err = n.eng.batch([]Stmt{{SQL: cmd.SQL, Args: args}}, after); err == nil {
			out.Res = res[0]
		}
	case "batch", "prepare":
		var stmts []Stmt
		if stmts, err = decodeStmts(cmd.Stmts); err != nil {
			return fail(&SQLError{Msg: err.Error()})
		}
		if cmd.Op == "batch" {
			out.Results, err = n.eng.batch(stmts, after)
		} else {
			out.Results, err = n.eng.prepare(cmd.TxID, stmts, after)
		}
	case "commit":
		err = n.eng.commit(cmd.TxID, after)
	case "abort":
		err = n.eng.abort(cmd.TxID, after)
	default:
		err = &SQLError{Msg: "cluster: unknown command " + cmd.Op}
	}
	if err != nil {
		return fail(err)
	}
	n.applied = e.Index
	return out
}

func (n *Node) markApplied(idx uint64) {
	if _, err := n.db.Exec(n.ctx, upsertApplied, int64(idx)); err != nil {
		panic("cluster: cannot record applied index: " + err.Error())
	}
	n.applied = idx
}

// Snapshot: 8 bytes of applied index, then the database as SQL.
func (m *machine) Snapshot() ([]byte, error) {
	n := (*Node)(m)
	n.mu.Lock()
	defer n.mu.Unlock()
	var buf bytes.Buffer
	var hdr [8]byte
	binary.BigEndian.PutUint64(hdr[:], n.applied)
	buf.Write(hdr[:])
	if err := n.db.ExportSQL(n.ctx, &buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (m *machine) Restore(data []byte) error {
	n := (*Node)(m)
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(data) < 8 {
		return errors.New("cluster: short snapshot")
	}
	idx := binary.BigEndian.Uint64(data[:8])
	if n.applied >= idx && n.applied > 0 {
		return nil // this database is already at or beyond the snapshot
	}
	var err error
	if err = n.dropEverything(); err != nil {
		return err
	}
	if err := n.db.ImportSQL(n.ctx, bytes.NewReader(data[8:])); err != nil {
		return err
	}
	if _, err := n.db.Exec(n.ctx, stateDDL); err != nil {
		return err
	}
	if n.eng, err = newTxnEngine(n.db, n.ctx, true); err != nil {
		return err
	}
	n.markApplied(idx)
	return nil
}

func (n *Node) dropEverything() error {
	for _, kind := range []string{"trigger", "view", "table"} {
		for pass := 0; pass < 3; pass++ { // shadow tables vanish with their virtual table
			rows, err := n.db.Query(n.ctx, `SELECT name FROM sqlite_schema WHERE type = ? AND name NOT LIKE 'sqlite_%'`, kind)
			if err != nil {
				return err
			}
			any := false
			for r, ok := rows.Next(); ok; r, ok = rows.Next() {
				any = true
				n.db.Exec(n.ctx, fmt.Sprintf(`DROP %s IF EXISTS "%s"`, strings.ToUpper(kind), strings.ReplaceAll(fmt.Sprint(r[0]), `"`, `""`)))
			}
			if !any {
				break
			}
		}
	}
	return nil
}

// ---- client API ----

func (n *Node) propose(ctx context.Context, cmd command) (applyResult, error) {
	data, _ := json.Marshal(cmd)
	v, err := n.raft.Propose(ctx, data)
	if err != nil {
		return applyResult{}, err
	}
	ar, _ := v.(applyResult)
	if ar.Err != "" {
		return ar, &SQLError{Msg: ar.Err, Locked: ar.Locked}
	}
	return ar, nil
}

// Exec replicates a write. It returns once a quorum has stored the statement
// and this node has executed it. Followers return *raft.NotLeaderError naming
// the leader. A statement error (constraint violation, syntax error) is returned
// as *SQLError; it is the same on every replica.
//
// raft.ErrLeadershipLost and context errors mean the outcome is unknown:
// the statement may still be applied.
func (n *Node) Exec(ctx context.Context, sql string, args ...any) (cqlite.Result, error) {
	if err := Check(sql); err != nil {
		return cqlite.Result{}, err
	}
	wa, err := encodeArgs(namedFor(sql, args))
	if err != nil {
		return cqlite.Result{}, err
	}
	ar, err := n.propose(ctx, command{SQL: sql, Args: wa})
	if err != nil {
		return cqlite.Result{}, err
	}
	return ar.Res, nil
}

func (n *Node) proposeStmts(ctx context.Context, op, txid string, stmts []Stmt) (applyResult, error) {
	for _, s := range stmts {
		if err := Check(s.SQL); err != nil {
			return applyResult{}, err
		}
	}
	ws, err := encodeStmts(stmts)
	if err != nil {
		return applyResult{}, err
	}
	return n.propose(ctx, command{Op: op, TxID: txid, Stmts: ws})
}

// Batch replicates the statements as one log entry and runs them in a single
// transaction: all take effect or none do.
func (n *Node) Batch(ctx context.Context, stmts []Stmt) ([]cqlite.Result, error) {
	ar, err := n.proposeStmts(ctx, "batch", "", stmts)
	return ar.Results, err
}

// Prepare is phase one of two-phase commit: it locks the tables the statements
// touch, checks the statements would succeed and stores them durably (on a
// quorum) and returns what each statement will report on commit. Writers to
// those tables get ErrLocked until Commit or Abort.
func (n *Node) Prepare(ctx context.Context, txid string, stmts []Stmt) ([]cqlite.Result, error) {
	ar, err := n.proposeStmts(ctx, "prepare", txid, stmts)
	return ar.Results, err
}

// Commit applies a prepared transaction. It is idempotent.
func (n *Node) Commit(ctx context.Context, txid string) error {
	_, err := n.propose(ctx, command{Op: "commit", TxID: txid})
	return err
}

// Abort discards a prepared transaction. It is idempotent.
func (n *Node) Abort(ctx context.Context, txid string) error {
	_, err := n.propose(ctx, command{Op: "abort", TxID: txid})
	return err
}

// Prepared lists the transactions this group has prepared and not yet decided.
func (n *Node) Prepared(ctx context.Context) ([]string, error) {
	if err := n.raft.Barrier(ctx); err != nil {
		return nil, err
	}
	return n.eng.prepared()
}

// Consistency selects how fresh a read must be.
type Consistency int

const (
	// Linearizable reads see every write acknowledged before the read began. They
	// run on the leader, after it confirms it still is the leader.
	Linearizable Consistency = iota
	// Stale reads run on this node whatever its role and may lag the leader.
	Stale
)

// Query reads from this node's copy of the database.
func (n *Node) Query(ctx context.Context, c Consistency, sql string, args ...any) (*cqlite.Rows, error) {
	if c == Linearizable {
		if err := n.raft.Barrier(ctx); err != nil {
			return nil, err
		}
	}
	return n.db.Query(ctx, sql, args...)
}

// TransferLeadership moves leadership of this group to the node with the given
// ID. It must be called on the leader.
func (n *Node) TransferLeadership(ctx context.Context, id string) error {
	return n.raft.TransferLeadership(ctx, id)
}
