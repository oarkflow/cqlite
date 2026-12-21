package cluster

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	cqlite "github.com/oarkflow/cqlite"
)

func TestTablesOf(t *testing.T) {
	cases := []struct {
		sql  string
		want []string
	}{
		{"SELECT * FROM a", []string{"a"}},
		{"SELECT * FROM a, b WHERE a.x = b.x", []string{"a", "b"}},
		{"SELECT * FROM a JOIN b ON a.x = b.x LEFT JOIN c USING (y)", []string{"a", "b", "c"}},
		{"INSERT INTO t(a) VALUES (1)", []string{"t"}},
		{"UPDATE t SET a = 1", []string{"t"}},
		{"DELETE FROM t WHERE a IN (SELECT a FROM u)", []string{"t", "u"}},
		{"CREATE TABLE IF NOT EXISTS t (a)", []string{"t"}},
		{"CREATE UNIQUE INDEX i ON t(a)", []string{"t"}},
		{`INSERT INTO "Quoted" VALUES (1)`, []string{"quoted"}},
		{"DROP TABLE t", []string{"t"}},
	}
	for _, c := range cases {
		if got := TablesOf(c.sql); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: got %v want %v", c.sql, got, c.want)
		}
	}
}

func newLocal(t *testing.T) *Local {
	t.Helper()
	db, err := cqlite.Open(":memory:", cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	l, err := NewLocal(db)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func count(t *testing.T, q interface {
	Query(context.Context, string, ...any) (*cqlite.Rows, error)
}, sql string) int64 {
	t.Helper()
	rows, err := q.Query(context.Background(), sql)
	if err != nil {
		t.Fatal(err)
	}
	r, _ := rows.Next()
	return r[0].(int64)
}

// A participant, local or replicated, honours the same contract.
type participant interface {
	Exec(context.Context, string, ...any) (cqlite.Result, error)
	Query(context.Context, string, ...any) (*cqlite.Rows, error)
	Batch(context.Context, []Stmt) ([]cqlite.Result, error)
	Prepare(context.Context, string, []Stmt) ([]cqlite.Result, error)
	Commit(context.Context, string) error
	Abort(context.Context, string) error
	Prepared(context.Context) ([]string, error)
}

type nodeParticipant struct{ n *Node }

func (p nodeParticipant) Exec(ctx context.Context, s string, a ...any) (cqlite.Result, error) {
	return p.n.Exec(ctx, s, a...)
}
func (p nodeParticipant) Query(ctx context.Context, s string, a ...any) (*cqlite.Rows, error) {
	return p.n.Query(ctx, Linearizable, s, a...)
}
func (p nodeParticipant) Batch(ctx context.Context, s []Stmt) ([]cqlite.Result, error) {
	return p.n.Batch(ctx, s)
}
func (p nodeParticipant) Prepare(ctx context.Context, id string, s []Stmt) ([]cqlite.Result, error) {
	return p.n.Prepare(ctx, id, s)
}
func (p nodeParticipant) Commit(ctx context.Context, id string) error { return p.n.Commit(ctx, id) }
func (p nodeParticipant) Abort(ctx context.Context, id string) error  { return p.n.Abort(ctx, id) }
func (p nodeParticipant) Prepared(ctx context.Context) ([]string, error) {
	return p.n.Prepared(ctx)
}

func participantContract(t *testing.T, p participant) {
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE acct (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL CHECK (bal >= 0))",
		"CREATE TABLE other (id INTEGER PRIMARY KEY)",
		"INSERT INTO acct VALUES (1, 100), (2, 50)",
	} {
		if _, err := p.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}

	// Batch: all or nothing.
	_, err := p.Batch(ctx, []Stmt{
		{SQL: "UPDATE acct SET bal = bal - ? WHERE id = 1", Args: []any{30}},
		{SQL: "UPDATE acct SET bal = bal - ? WHERE id = 2", Args: []any{80}}, // violates CHECK
	})
	var se *SQLError
	if !errors.As(err, &se) {
		t.Fatalf("batch error = %v, want *SQLError", err)
	}
	if got := count(t, p, "SELECT bal FROM acct WHERE id = 1"); got != 100 {
		t.Fatalf("failed batch leaked a write: bal = %d", got)
	}
	if _, err := p.Batch(ctx, []Stmt{
		{SQL: "UPDATE acct SET bal = bal - ? WHERE id = 1", Args: []any{30}},
		{SQL: "UPDATE acct SET bal = bal + ? WHERE id = 2", Args: []any{30}},
	}); err != nil {
		t.Fatal(err)
	}
	if got := count(t, p, "SELECT sum(bal) FROM acct"); got != 150 {
		t.Fatalf("sum = %d", got)
	}

	// Prepare locks the tables, validates, and hides the change until commit.
	pres, err := p.Prepare(ctx, "tx1", []Stmt{{SQL: "UPDATE acct SET bal = bal + 5 WHERE id = 1"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(pres) != 1 || pres[0].RowsAffected != 1 {
		t.Fatalf("prepare must report what commit will do: %+v", pres)
	}
	if got := count(t, p, "SELECT bal FROM acct WHERE id = 1"); got != 70 {
		t.Fatalf("prepared change visible before commit: %d", got)
	}
	if ids, err := p.Prepared(ctx); err != nil || !reflect.DeepEqual(ids, []string{"tx1"}) {
		t.Fatalf("prepared = %v, %v", ids, err)
	}
	if _, err := p.Exec(ctx, "UPDATE acct SET bal = 0 WHERE id = 2"); !errors.Is(err, ErrLocked) {
		t.Fatalf("write to a locked table: %v, want ErrLocked", err)
	}
	if _, err := p.Exec(ctx, "INSERT INTO other VALUES (1)"); err != nil {
		t.Fatalf("an unrelated table must stay writable: %v", err)
	}
	if _, err := p.Prepare(ctx, "tx2", []Stmt{{SQL: "UPDATE acct SET bal = 1 WHERE id = 1"}}); !errors.Is(err, ErrLocked) {
		t.Fatalf("conflicting prepare: %v, want ErrLocked", err)
	}
	// A transaction that cannot succeed is refused at prepare.
	if _, err := p.Prepare(ctx, "tx3", []Stmt{{SQL: "INSERT INTO other VALUES (1)"}}); err == nil {
		t.Fatal("prepare must reject a statement that would fail")
	}

	if err := p.Commit(ctx, "tx1"); err != nil {
		t.Fatal(err)
	}
	if err := p.Commit(ctx, "tx1"); err != nil {
		t.Fatalf("commit must be idempotent: %v", err)
	}
	if got := count(t, p, "SELECT bal FROM acct WHERE id = 1"); got != 75 {
		t.Fatalf("after commit bal = %d, want 75", got)
	}
	if _, err := p.Exec(ctx, "UPDATE acct SET bal = bal WHERE id = 2"); err != nil {
		t.Fatalf("table must be writable after commit: %v", err)
	}

	// Abort releases the locks and discards the change.
	if _, err := p.Prepare(ctx, "tx4", []Stmt{{SQL: "UPDATE acct SET bal = 0"}}); err != nil {
		t.Fatal(err)
	}
	if err := p.Abort(ctx, "tx4"); err != nil {
		t.Fatal(err)
	}
	if got := count(t, p, "SELECT sum(bal) FROM acct"); got != 155 {
		t.Fatalf("abort changed data: sum = %d", got)
	}
	if ids, _ := p.Prepared(ctx); len(ids) != 0 {
		t.Fatalf("still prepared: %v", ids)
	}
	if _, err := p.Exec(ctx, "UPDATE acct SET bal = bal WHERE id = 1"); err != nil {
		t.Fatalf("locks not released by abort: %v", err)
	}
}

func TestLocalParticipantContract(t *testing.T) { participantContract(t, newLocal(t)) }

func TestReplicatedParticipantContract(t *testing.T) {
	g := newGroup(t, 3, 0)
	participantContract(t, nodeParticipant{g.leader()})
}

// Prepared transactions and their locks are replicated state: after a leader
// change the new leader still refuses writes and can commit.
func TestPreparedTransactionSurvivesFailover(t *testing.T) {
	g := newGroup(t, 3, 0)
	ctx := context.Background()
	l := g.leader()
	if _, err := l.Exec(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)"); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Prepare(ctx, "x", []Stmt{{SQL: "INSERT INTO t VALUES (1, 10)"}}); err != nil {
		t.Fatal(err)
	}
	var old string
	for id, tn := range g.nodes {
		if tn.n == l {
			old = id
		}
	}
	g.stop(old)
	nl := g.leader()
	if _, err := nl.Exec(ctx, "INSERT INTO t VALUES (2, 20)"); !errors.Is(err, ErrLocked) {
		t.Fatalf("new leader lost the lock: %v", err)
	}
	if err := nl.Commit(ctx, "x"); err != nil {
		t.Fatal(err)
	}
	rows, err := nl.Query(ctx, Linearizable, "SELECT id, v FROM t")
	if err != nil {
		t.Fatal(err)
	}
	r, _ := rows.Next()
	if fmt.Sprint(r) != "[1 10]" {
		t.Fatalf("row = %v", r)
	}
}

// A stand-alone participant has no replicas to keep identical, so it accepts
// statements a replicated one refuses.
func TestLocalAllowsNonDeterministicStatements(t *testing.T) {
	l := newLocal(t)
	ctx := context.Background()
	if _, err := l.Exec(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, at TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Exec(ctx, "INSERT INTO t VALUES (1, datetime('now'))"); err != nil {
		t.Fatalf("local participant refused now(): %v", err)
	}
	if _, err := l.Prepare(ctx, "x", []Stmt{{SQL: "INSERT INTO t VALUES (2, datetime('now'))"}}); err != nil {
		t.Fatalf("local prepare refused now(): %v", err)
	}
	if err := l.Commit(ctx, "x"); err != nil {
		t.Fatal(err)
	}
}

func TestTransferLeadership(t *testing.T) {
	g := newGroup(t, 3, 0)
	ctx := context.Background()
	l := g.leader()
	if _, err := l.Exec(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	var target string
	for id, tn := range g.nodes {
		if tn.n != l {
			target = id
			break
		}
	}
	for i := 1; i <= 20; i++ {
		l.Exec(ctx, "INSERT INTO t VALUES (?)", i)
	}
	if err := l.TransferLeadership(ctx, target); err != nil {
		t.Fatal(err)
	}
	nl := g.leader()
	if nl != g.nodes[target].n {
		t.Fatalf("leader is not %s", target)
	}
	for i := 21; i <= 40; i++ {
		if _, err := nl.Exec(ctx, "INSERT INTO t VALUES (?)", i); err != nil {
			t.Fatal(err)
		}
	}
	rows, _ := nl.Query(ctx, Linearizable, "SELECT count(*) FROM t")
	if r, _ := rows.Next(); r[0] != int64(40) {
		t.Fatalf("count %v", r)
	}
	if err := l.TransferLeadership(ctx, target); err == nil {
		t.Fatal("a follower cannot transfer leadership")
	}
}

// Named parameters and row payloads (INSERT ... VALUES :rows) replicate.
func TestReplicatedNamedAndPayloadArguments(t *testing.T) {
	g := newGroup(t, 3, 0)
	ctx := context.Background()
	l := g.leader()
	if _, err := l.Exec(ctx, "CREATE TABLE u (id INTEGER PRIMARY KEY, name TEXT, score REAL)"); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Exec(ctx, "INSERT INTO u VALUES (:id, :name, :score)", cqlite.Named("id", 1), cqlite.Named("name", "a"), cqlite.Named("score", 1.5)); err != nil {
		t.Fatal(err)
	}
	rows := []map[string]any{{"id": 2, "name": "b", "score": 2.0}, {"id": 3, "name": "c", "score": 3.25}}
	if _, err := l.Exec(ctx, "INSERT INTO u VALUES :rows", cqlite.Named("rows", rows)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Exec(ctx, "INSERT INTO u VALUES :row", cqlite.Named("row", struct {
		ID    int     `json:"id"`
		Name  string  `json:"name"`
		Score float64 `json:"score"`
	}{4, "d", 4})); err != nil {
		t.Fatal(err)
	}
	for id, tn := range g.nodes { // every replica applied them identically
		deadline := time.Now().Add(2 * time.Second)
		for {
			r, _ := tn.n.Query(ctx, Stale, "SELECT count(*), sum(id), typeof(min(id)) FROM u")
			row, _ := r.Next()
			if fmt.Sprint(row) == "[4 10 integer]" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: %v", id, row)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}
