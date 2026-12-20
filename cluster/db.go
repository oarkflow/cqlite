package cluster

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/cluster/raft"
	"github.com/oarkflow/cqlite/internal/sqlparser/lexer"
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
}

// SQLError is an error the statement itself produced; every replica produced
// the same one.
type SQLError struct{ Msg string }

func (e *SQLError) Error() string { return e.Msg }

const stateDDL = `CREATE TABLE IF NOT EXISTS _cluster_state (k TEXT PRIMARY KEY, v INTEGER NOT NULL)`

// Open starts a node. It must be followed by Close.
func Open(cfg Config) (*Node, error) {
	n := &Node{cfg: cfg, db: cfg.DB, ctx: cqlite.Trusted(context.Background())}
	if _, err := n.db.Exec(n.ctx, stateDDL); err != nil {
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
	T string          `json:"t"`
	V json.RawMessage `json:"v,omitempty"`
}

type command struct {
	SQL  string    `json:"sql"`
	Args []wireArg `json:"args,omitempty"`
}

func encodeArgs(args []any) ([]wireArg, error) {
	out := make([]wireArg, len(args))
	for i, a := range args {
		var t string
		var v any
		switch x := a.(type) {
		case nil:
			t = "n"
		case int:
			t, v = "i", int64(x)
		case int32:
			t, v = "i", int64(x)
		case int64:
			t, v = "i", x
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
			return nil, fmt.Errorf("cluster: argument %d has unsupported type %T", i+1, a)
		}
		out[i].T = t
		if t != "n" {
			raw, _ := json.Marshal(v)
			out[i].V = raw
		}
	}
	return out, nil
}

func decodeArgs(in []wireArg) ([]any, error) {
	out := make([]any, len(in))
	for i, a := range in {
		switch a.T {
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
	Res cqlite.Result
	Err string
}

func (m *machine) Apply(e raft.Entry) any {
	n := (*Node)(m)
	n.mu.Lock()
	defer n.mu.Unlock()
	if e.Index <= n.applied {
		return nil // replay after a restart: the database already reflects it
	}
	var cmd command
	if err := json.Unmarshal(e.Data, &cmd); err != nil {
		n.markApplied(e.Index)
		return applyResult{Err: "cluster: undecodable command: " + err.Error()}
	}
	args, err := decodeArgs(cmd.Args)
	if err != nil {
		n.markApplied(e.Index)
		return applyResult{Err: err.Error()}
	}
	// The statement and the applied index commit together, so a crash can
	// neither lose a statement nor run it twice.
	tx, err := n.db.Begin(n.ctx, cqlite.TxOptions{})
	if err != nil {
		panic("cluster: cannot begin: " + err.Error())
	}
	res, err := tx.Exec(n.ctx, cmd.SQL, args...)
	if err != nil {
		tx.Rollback()
		n.markApplied(e.Index)
		return applyResult{Err: err.Error()}
	}
	if _, err := tx.Exec(n.ctx, `INSERT INTO _cluster_state(k, v) VALUES ('applied', ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v`, int64(e.Index)); err != nil {
		tx.Rollback()
		panic("cluster: cannot record applied index: " + err.Error())
	}
	if err := tx.Commit(); err != nil {
		panic("cluster: cannot commit: " + err.Error())
	}
	n.applied = e.Index
	return applyResult{Res: res}
}

func (n *Node) markApplied(idx uint64) {
	if _, err := n.db.Exec(n.ctx, `INSERT INTO _cluster_state(k, v) VALUES ('applied', ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v`, int64(idx)); err != nil {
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
	if err := n.dropEverything(); err != nil {
		return err
	}
	if err := n.db.ImportSQL(n.ctx, bytes.NewReader(data[8:])); err != nil {
		return err
	}
	if _, err := n.db.Exec(n.ctx, stateDDL); err != nil {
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
	wa, err := encodeArgs(args)
	if err != nil {
		return cqlite.Result{}, err
	}
	data, _ := json.Marshal(command{SQL: sql, Args: wa})
	v, err := n.raft.Propose(ctx, data)
	if err != nil {
		return cqlite.Result{}, err
	}
	ar, _ := v.(applyResult)
	if ar.Err != "" {
		return cqlite.Result{}, &SQLError{Msg: ar.Err}
	}
	return ar.Res, nil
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
