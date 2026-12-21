package shard

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/cluster"
)

func newLocals(t testing.TB, n int) []Backend {
	t.Helper()
	var out []Backend
	for i := 0; i < n; i++ {
		db, err := cqlite.Open(":memory:", cqlite.Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		l, err := cluster.NewLocal(db)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, l)
	}
	return out
}

const (
	customersDDL = `CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT NOT NULL, region TEXT)`
	ordersDDL    = `CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER NOT NULL, amount INTEGER, status TEXT)`
	regionsDDL   = `CREATE TABLE regions (code TEXT PRIMARY KEY, label TEXT)`
)

func newRouter(t testing.TB, shards []Backend) *Router {
	t.Helper()
	ctx := context.Background()
	r, err := Open(ctx, Config{Shards: shards, Buckets: 64})
	if err != nil {
		t.Fatal(err)
	}
	for ddl, spec := range map[string]TableSpec{
		customersDDL: {Key: "id"},
		ordersDDL:    {Key: "customer_id"},
		regionsDDL:   {Reference: true},
	} {
		if err := r.CreateTable(ctx, ddl, spec); err != nil {
			t.Fatal(err)
		}
	}
	return r
}

func rowsOf(t testing.TB, rows *cqlite.Rows, err error) [][]any {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	var out [][]any
	for row, ok := rows.Next(); ok; row, ok = rows.Next() {
		out = append(out, append([]any(nil), row...))
	}
	return out
}

func q(t testing.TB, r *Router, sql string, args ...any) [][]any {
	t.Helper()
	rows, err := r.Query(context.Background(), sql, args...)
	return rowsOf(t, rows, err)
}

func mustExec(t testing.TB, r *Router, sql string, args ...any) cqlite.Result {
	t.Helper()
	res, err := r.Exec(context.Background(), sql, args...)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return res
}

func TestRoutingAndQueries(t *testing.T) {
	shards := newLocals(t, 3)
	r := newRouter(t, shards)
	ctx := context.Background()
	mustExec(t, r, `INSERT INTO regions VALUES ('eu', 'Europe'), ('us', 'United States')`)
	var vals []string
	for i := 1; i <= 60; i++ {
		region := []string{"eu", "us"}[i%2]
		vals = append(vals, fmt.Sprintf("(%d, 'c%d', '%s')", i, i, region))
	}
	res := mustExec(t, r, `INSERT INTO customers VALUES `+strings.Join(vals, ", "))
	if res.RowsAffected != 60 {
		t.Fatalf("affected = %d", res.RowsAffected)
	}
	vals = nil
	for i := 1; i <= 300; i++ {
		vals = append(vals, fmt.Sprintf("(%d, %d, %d, '%s')", i, 1+i%60, i%50, []string{"open", "paid", "void"}[i%3]))
	}
	mustExec(t, r, `INSERT INTO orders VALUES `+strings.Join(vals, ", "))

	// Rows are spread over the shards.
	for i, s := range shards {
		rows, _ := s.Query(ctx, `SELECT count(*) FROM customers`)
		row, _ := rows.Next()
		if row[0].(int64) == 0 {
			t.Errorf("shard %d holds no customers", i)
		}
	}
	// Reference table is on every shard.
	for i, s := range shards {
		rows, _ := s.Query(ctx, `SELECT count(*) FROM regions`)
		if row, _ := rows.Next(); row[0].(int64) != 2 {
			t.Errorf("shard %d: reference rows = %v", i, row)
		}
	}

	explain := func(sql string, args ...any) string {
		s, err := r.Explain(sql, args...)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	cases := []struct {
		sql     string
		args    []any
		explain string
		want    string
	}{
		{`SELECT name FROM customers WHERE id = 7`, nil, "single shard", "[[c7]]"},
		{`SELECT name FROM customers WHERE id = ?`, []any{int64(8)}, "single shard", "[[c8]]"},
		{`SELECT count(*) FROM customers`, nil, "aggregate over 3", "[[60]]"},
		{`SELECT count(*), sum(amount), min(amount), max(amount) FROM orders`, nil, "aggregate over 3", ""},
		{`SELECT status, count(*) FROM orders GROUP BY status ORDER BY status`, nil, "aggregate over 3 shards, merge order", "[[open 100] [paid 100] [void 100]]"},
		{`SELECT id FROM customers ORDER BY id DESC LIMIT 3`, nil, "scatter over 3 shards, merge order, limit", "[[60] [59] [58]]"},
		{`SELECT id FROM customers ORDER BY id LIMIT 2 OFFSET 3`, nil, "scatter", "[[4] [5]]"},
		{`SELECT c.name, o.amount FROM customers c JOIN orders o ON o.customer_id = c.id WHERE c.id = 5 ORDER BY o.id LIMIT 2`, nil, "single shard", ""},
		{`SELECT count(*) FROM customers c JOIN orders o ON o.customer_id = c.id`, nil, "aggregate over 3", "[[300]]"},
		{`SELECT c.region, count(*) FROM customers c JOIN orders o ON o.customer_id = c.id GROUP BY c.region ORDER BY 1`, nil, "aggregate over 3", ""},
		{`SELECT o.id, g.label FROM orders o JOIN customers c ON c.id = o.customer_id JOIN regions g ON g.code = c.region WHERE c.id = 3`, nil, "single shard", ""},
		{`SELECT count(*) FROM customers c JOIN regions g ON g.code = c.region WHERE g.code = 'eu'`, nil, "aggregate over 3", "[[30]]"},
		{`SELECT avg(amount) FROM orders`, nil, "aggregate over 3", ""},
		{`SELECT DISTINCT status FROM orders ORDER BY status`, nil, "scatter over 3 shards, merge order, distinct", "[[open] [paid] [void]]"},
		// fallbacks are still correct
		{`SELECT count(*) FROM customers WHERE id IN (SELECT customer_id FROM orders WHERE amount > 45)`, nil, "gather", ""},
		{`SELECT c.id FROM customers c LEFT JOIN orders o ON o.amount = c.id WHERE o.id IS NULL AND c.id < 5 ORDER BY 1`, nil, "gather", ""},
		{`WITH t AS (SELECT customer_id, sum(amount) s FROM orders GROUP BY customer_id) SELECT count(*) FROM t WHERE s > 100`, nil, "gather", ""},
		{`SELECT status, count(*) FROM orders GROUP BY status HAVING count(*) > 50 ORDER BY 1`, nil, "gather", ""},
	}
	for _, c := range cases {
		if got := explain(c.sql, c.args...); !strings.HasPrefix(got, c.explain) {
			t.Errorf("%s\n  explain %q, want prefix %q", c.sql, got, c.explain)
		}
		got := fmt.Sprint(q(t, r, c.sql, c.args...))
		if c.want != "" && got != c.want {
			t.Errorf("%s\n  got  %s\n  want %s", c.sql, got, c.want)
		}
	}
}

func sortedRows(rows [][]any) []string {
	var out []string
	for _, r := range rows {
		out = append(out, fmt.Sprint(r...))
	}
	sort.Strings(out)
	return out
}

// faulty wraps a Backend and fails chosen calls.
type faulty struct {
	Backend
	failPrepare bool
	failCommit  bool
	commits     int
}

func (f *faulty) Prepare(ctx context.Context, id string, s []cluster.Stmt) ([]cqlite.Result, error) {
	if f.failPrepare {
		return nil, fmt.Errorf("injected prepare failure")
	}
	return f.Backend.Prepare(ctx, id, s)
}

func (f *faulty) Commit(ctx context.Context, id string) error {
	if f.failCommit {
		return fmt.Errorf("injected commit failure")
	}
	f.commits++
	return f.Backend.Commit(ctx, id)
}

func countOn(t testing.TB, b Backend, table string) int64 {
	t.Helper()
	rows, err := b.Query(context.Background(), "SELECT count(*) FROM "+table)
	if err != nil {
		t.Fatal(err)
	}
	row, _ := rows.Next()
	return row[0].(int64)
}

func TestMultiShardWriteIsAtomic(t *testing.T) {
	locals := newLocals(t, 3)
	f := &faulty{Backend: locals[2]}
	r := newRouter(t, []Backend{locals[0], locals[1], f})
	ctx := context.Background()

	var vals []string
	var args []any
	for i := 1; i <= 30; i++ {
		vals = append(vals, "(?, ?, ?)")
		args = append(args, i, fmt.Sprint("c", i), "eu")
	}
	// One shard refuses to prepare: nothing may be written anywhere.
	f.failPrepare = true
	if _, err := r.Exec(ctx, `INSERT INTO customers VALUES `+strings.Join(vals, ", "), args...); err == nil {
		t.Fatal("expected the injected failure")
	}
	for i, b := range []Backend{locals[0], locals[1], locals[2]} {
		if n := countOn(t, b, "customers"); n != 0 {
			t.Fatalf("shard %d kept %d rows of an aborted transaction", i, n)
		}
	}
	// Locks are released: the same write now succeeds.
	f.failPrepare = false
	res, err := r.Exec(ctx, `INSERT INTO customers VALUES `+strings.Join(vals, ", "), args...)
	if err != nil || res.RowsAffected != 30 {
		t.Fatalf("retry: %v, affected %d", err, res.RowsAffected)
	}

	// A shard that cannot be told to commit: the decision is durable, the writer
	// is told, and Recover finishes the job.
	f.failCommit = true
	_, err = r.Exec(ctx, `UPDATE customers SET region = 'us'`)
	if err == nil || !strings.Contains(err.Error(), ErrInDoubt.Error()) {
		t.Fatalf("expected ErrInDoubt, got %v", err)
	}
	rows := q(t, r, `SELECT count(*) FROM customers WHERE region = 'us'`)
	if got := rows[0][0].(int64); got == 30 {
		t.Fatalf("the failed shard should still hold the old values, got all %d updated", got)
	}
	// While the shard holds the transaction prepared, other writes to the table wait on its lock.
	f.failCommit = false
	if err := r.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if got := q(t, r, `SELECT count(*) FROM customers WHERE region = 'us'`)[0][0].(int64); got != 30 {
		t.Fatalf("after recovery %d of 30 rows are updated", got)
	}
	ids, _ := f.Prepared(ctx)
	if len(ids) != 0 {
		t.Fatalf("still prepared: %v", ids)
	}
}

func TestAtomicTransactions(t *testing.T) {
	r := newRouter(t, newLocals(t, 3))
	ctx := context.Background()
	for i := 1; i <= 10; i++ {
		mustExec(t, r, `INSERT INTO customers VALUES (?, ?, 'eu')`, i, fmt.Sprint("c", i))
		mustExec(t, r, `INSERT INTO orders VALUES (?, ?, 100, 'open')`, i, i)
	}
	// Move 40 from customer 1's order to customer 2's: two shards, one transaction.
	err := r.Atomic(ctx, func(tx *Tx) error {
		if err := tx.Exec(ctx, `UPDATE orders SET amount = amount - 40 WHERE customer_id = 1`); err != nil {
			return err
		}
		return tx.Exec(ctx, `UPDATE orders SET amount = amount + 40 WHERE customer_id = 2`)
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(q(t, r, `SELECT customer_id, amount FROM orders WHERE customer_id <= 2 ORDER BY 1`)); got != "[[1 60] [2 140]]" {
		t.Fatalf("got %s", got)
	}
	// An error inside the function discards everything recorded so far.
	err = r.Atomic(ctx, func(tx *Tx) error {
		if err := tx.Exec(ctx, `DELETE FROM orders WHERE customer_id = 3`); err != nil {
			return err
		}
		return fmt.Errorf("changed my mind")
	})
	if err == nil || countOn(t, r.shards[0], "orders")+countOn(t, r.shards[1], "orders")+countOn(t, r.shards[2], "orders") != 10 {
		t.Fatalf("abandoned transaction leaked: %v", err)
	}
	// A constraint failure on one shard rolls back the other.
	err = r.Atomic(ctx, func(tx *Tx) error {
		if err := tx.Exec(ctx, `UPDATE orders SET amount = 0 WHERE customer_id = 5`); err != nil {
			return err
		}
		return tx.Exec(ctx, `INSERT INTO customers VALUES (6, 'dup', 'eu')`) // id 6 exists
	})
	if err == nil {
		t.Fatal("expected a constraint error")
	}
	if got := fmt.Sprint(q(t, r, `SELECT amount FROM orders WHERE customer_id = 5`)); got != "[[100]]" {
		t.Fatalf("a failed transaction changed data: %s", got)
	}
}

func TestShardKeyRules(t *testing.T) {
	r := newRouter(t, newLocals(t, 2))
	ctx := context.Background()
	mustExec(t, r, `INSERT INTO customers VALUES (1, 'a', 'eu')`)
	for _, c := range []struct{ sql, want string }{
		{`UPDATE customers SET id = 5 WHERE id = 1`, "shard key"},
		{`INSERT INTO customers (name, region) VALUES ('x', 'eu')`, "shard key"},
		{`INSERT INTO customers VALUES (NULL, 'x', 'eu')`, "NULL"},
		{`DELETE FROM customers WHERE id IN (SELECT customer_id FROM orders)`, "subquery"},
		{`CREATE TABLE t (a)`, "CreateTable"},
	} {
		if _, err := r.Exec(ctx, c.sql); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want error containing %q", c.sql, err, c.want)
		}
	}
	// '1' and 1.0 reach the same shard as 1 (affinity applied to the key).
	if got := fmt.Sprint(q(t, r, `SELECT name FROM customers WHERE id = '1'`)); got != "[[a]]" {
		t.Errorf("text key: %s", got)
	}
	if got := fmt.Sprint(q(t, r, `SELECT name FROM customers WHERE id = 1.0`)); got != "[[a]]" {
		t.Errorf("real key: %s", got)
	}
}

func TestRangeSharding(t *testing.T) {
	locals := newLocals(t, 3)
	ctx := context.Background()
	r, err := Open(ctx, Config{Shards: locals})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.CreateTable(ctx, `CREATE TABLE events (id INTEGER PRIMARY KEY, v TEXT)`, TableSpec{Key: "id", Bounds: []int64{100, 200}}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int{5, 99, 100, 150, 199, 200, 5000} {
		mustExec(t, r, `INSERT INTO events VALUES (?, 'x')`, id)
	}
	want := []int64{3, 3, 1}[:0]
	_ = want
	got := []int64{countOn(t, locals[0], "events"), countOn(t, locals[1], "events"), countOn(t, locals[2], "events")}
	if fmt.Sprint(got) != "[2 3 2]" {
		t.Fatalf("range placement = %v, want [2 3 2]", got)
	}
	if s, _ := r.Explain(`SELECT * FROM events WHERE id = 150`); s != "single shard 1" {
		t.Fatalf("explain %q", s)
	}
	if got := fmt.Sprint(q(t, r, `SELECT id FROM events WHERE id BETWEEN 99 AND 200 ORDER BY id`)); got != "[[99] [100] [150] [199] [200]]" {
		t.Fatalf("got %s", got)
	}
}

// A coordinator that died after preparing but before deciding leaves locks
// behind; once the transaction is old enough, recovery aborts it.
func TestRecoveryAbortsAbandonedTransactions(t *testing.T) {
	ctx := context.Background()
	locals := newLocals(t, 2)
	r := newRouter(t, locals)
	mustExec(t, r, `INSERT INTO customers VALUES (1, 'a', 'eu')`)
	s, _ := r.ShardFor("customers", 1)

	// Simulate the dead coordinator by hand.
	if _, err := r.meta.Exec(ctx, `INSERT INTO _shard_txlog(txid, state) VALUES ('dead', ?)`, fmt.Sprintf("preparing:%d", time.Now().Unix())); err != nil {
		t.Fatal(err)
	}
	if _, err := locals[s].Prepare(ctx, "dead", []cluster.Stmt{{SQL: `UPDATE customers SET name = 'zombie'`}}); err != nil {
		t.Fatal(err)
	}
	// The table is locked for everyone, so writes wait and eventually fail.
	old := RecoverAfter
	defer func() { RecoverAfter = old }()
	RecoverAfter = time.Hour
	if err := r.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if ids, _ := locals[s].Prepared(ctx); len(ids) != 1 {
		t.Fatal("a young transaction must not be aborted")
	}
	RecoverAfter = time.Second
	r.meta.Exec(ctx, `UPDATE _shard_txlog SET state = 'preparing:1' WHERE txid = 'dead'`) // the coordinator died long ago
	if err := r.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if ids, _ := locals[s].Prepared(ctx); len(ids) != 0 {
		t.Fatalf("abandoned transaction survived recovery: %v", ids)
	}
	if got := fmt.Sprint(q(t, r, `SELECT name FROM customers WHERE id = 1`)); got != "[[a]]" {
		t.Fatalf("aborted transaction changed data: %s", got)
	}
	mustExec(t, r, `UPDATE customers SET name = 'b' WHERE id = 1`)
}

// Many multi-shard transactions on the same tables contend for table locks. They
// back off and retry; the invariant (the total never changes) must hold.
func TestConcurrentTransfersKeepTheTotal(t *testing.T) {
	ctx := context.Background()
	r := newRouter(t, newLocals(t, 3))
	for i := 1; i <= 12; i++ {
		mustExec(t, r, `INSERT INTO customers VALUES (?, ?, 'eu')`, i, fmt.Sprint("c", i))
		mustExec(t, r, `INSERT INTO orders VALUES (?, ?, 1000, 'open')`, i, i)
	}
	var wg sync.WaitGroup
	var done atomic.Int64
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				a, b := 1+(w*5+i)%12, 1+(w*7+i*3+1)%12
				if a == b {
					continue
				}
				err := r.Atomic(ctx, func(tx *Tx) error {
					if err := tx.Exec(ctx, `UPDATE orders SET amount = amount - 10 WHERE customer_id = ?`, a); err != nil {
						return err
					}
					return tx.Exec(ctx, `UPDATE orders SET amount = amount + 10 WHERE customer_id = ?`, b)
				})
				if err != nil {
					t.Errorf("transfer: %v", err)
					return
				}
				done.Add(1)
			}
		}(w)
	}
	wg.Wait()
	if got := q(t, r, `SELECT sum(amount) FROM orders`)[0][0].(int64); got != 12000 {
		t.Fatalf("total = %d after %d transfers, want 12000", got, done.Load())
	}
	for _, s := range r.shards {
		if ids, _ := s.Prepared(ctx); len(ids) != 0 {
			t.Fatalf("transactions left prepared: %v", ids)
		}
	}
}

func TestNamedAndNumberedParameters(t *testing.T) {
	r := newRouter(t, newLocals(t, 3))
	ctx := context.Background()
	// Multi-row INSERT with named parameters is split across shards like a positional one.
	_, err := r.Exec(ctx, `INSERT INTO customers VALUES (:a, :n1, 'eu'), (:b, :n2, 'us'), (:c, :n1, 'eu')`,
		cqlite.Named("a", 1), cqlite.Named("b", 2), cqlite.Named("c", 3), cqlite.Named("n1", "x"), cqlite.Named("n2", "y"))
	if err != nil {
		t.Fatal(err)
	}
	if n := q(t, r, `SELECT count(*) FROM customers`)[0][0]; n != int64(3) {
		t.Fatalf("count %v", n)
	}
	plan, _ := r.Explain(`SELECT name FROM customers WHERE id = :id`, cqlite.Named("id", 2))
	if !strings.HasPrefix(plan, "single shard") {
		t.Fatalf("named key lookup not routed: %s", plan)
	}
	if got := fmt.Sprint(q(t, r, `SELECT name FROM customers WHERE id = :id`, cqlite.Named("id", 2))); got != "[[y]]" {
		t.Fatalf("got %s", got)
	}
	if got := fmt.Sprint(q(t, r, `SELECT name FROM customers WHERE id = $1 OR id = $2 ORDER BY id`, int64(1), int64(3))); got != "[[x] [x]]" {
		t.Fatalf("numbered: %s", got)
	}
	// Mixed ? and :name; aggregates keep working through the rewrite.
	if got := fmt.Sprint(q(t, r, `SELECT count(*) FROM customers WHERE region = :r AND id > ?`, int64(0), cqlite.Named("r", "eu"))); got != "[[2]]" {
		t.Fatalf("mixed: %s", got)
	}
	if err := r.Atomic(ctx, func(tx *Tx) error {
		return tx.Exec(ctx, `UPDATE customers SET name = :n WHERE id = :id`, cqlite.Named("n", "z"), cqlite.Named("id", 1))
	}); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(q(t, r, `SELECT name FROM customers WHERE id = 1`)); got != "[[z]]" {
		t.Fatalf("atomic named: %s", got)
	}
	if _, err := r.Query(ctx, `SELECT 1 FROM customers WHERE id = :missing`); err == nil {
		t.Fatal("a missing named parameter must be an error")
	}
}

type userRow struct {
	ID     int    `db:"id" json:"id"`
	Name   string `db:"name" json:"name"`
	Region string `db:"region" json:"region"`
}

// INSERT ... VALUES :rows takes a slice of maps or structs, or one of either.
func TestInsertWithRowPayloads(t *testing.T) {
	ctx := context.Background()
	for name, mk := range map[string]func(t *testing.T) *Router{
		"local": func(t *testing.T) *Router { return newRouter(t, newLocals(t, 3)) },
		"replicated": func(t *testing.T) *Router {
			var bs []Backend
			for i := 0; i < 2; i++ {
				g, _ := newReplicatedShard(t, fmt.Sprint("p", i), 3)
				bs = append(bs, g)
			}
			return newRouter(t, bs)
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := mk(t)
			var maps []map[string]any
			for i := 1; i <= 20; i++ {
				maps = append(maps, map[string]any{"id": i, "name": fmt.Sprint("m", i), "region": "eu"})
			}
			res, err := r.Exec(ctx, `INSERT INTO customers VALUES :rows`, cqlite.Named("rows", maps))
			if err != nil || res.RowsAffected != 20 {
				t.Fatalf("slice of maps: %v affected %d", err, res.RowsAffected)
			}
			structs := []userRow{{21, "s21", "us"}, {22, "s22", "us"}, {23, "s23", "us"}}
			if _, err := r.Exec(ctx, `INSERT INTO customers VALUES :rows`, cqlite.Named("rows", structs)); err != nil {
				t.Fatalf("slice of structs: %v", err)
			}
			if _, err := r.Exec(ctx, `INSERT INTO customers VALUES :row`, cqlite.Named("row", map[string]any{"id": 24, "name": "one", "region": "ap"})); err != nil {
				t.Fatalf("single object: %v", err)
			}
			if _, err := r.Exec(ctx, `INSERT INTO customers VALUES ?`, &userRow{25, "ptr", "ap"}); err != nil {
				t.Fatalf("positional payload: %v", err)
			}
			if _, err := r.Exec(ctx, `INSERT INTO customers (id, name, region) VALUES :rows ON CONFLICT(id) DO UPDATE SET name = :suffix`,
				cqlite.Named("rows", []map[string]any{{"id": 1, "name": "x", "region": "eu"}, {"id": 26, "name": "new", "region": "eu"}}), cqlite.Named("suffix", "upserted")); err != nil {
				t.Fatalf("payload with upsert tail: %v", err)
			}
			if got := q(t, r, `SELECT count(*) FROM customers`)[0][0]; got != int64(26) {
				t.Fatalf("count %v", got)
			}
			if got := fmt.Sprint(q(t, r, `SELECT name FROM customers WHERE id IN (1, 22, 24, 25, 26) ORDER BY id`)); got != "[[upserted] [s22] [one] [ptr] [new]]" {
				t.Fatalf("rows: %s", got)
			}
			// Missing shard key column and NULL keys are refused, not misrouted.
			if _, err := r.Exec(ctx, `INSERT INTO customers (name, region) VALUES :rows`, []map[string]any{{"name": "a", "region": "b"}}); err == nil {
				t.Fatal("a payload insert without the shard key must fail")
			}
			if _, err := r.Exec(ctx, `INSERT INTO customers VALUES :rows`, []map[string]any{{"id": nil, "name": "a", "region": "b"}}); err == nil {
				t.Fatal("a NULL shard key must fail")
			}
			// A payload that fails the table's constraints writes nothing anywhere.
			_, err = r.Exec(ctx, `INSERT INTO customers VALUES :rows`, []map[string]any{{"id": 100, "name": "ok", "region": "eu"}, {"id": 101, "name": nil, "region": "eu"}, {"id": 102, "name": "ok", "region": "eu"}})
			if err == nil {
				t.Fatal("NOT NULL violation expected")
			}
			if got := q(t, r, `SELECT count(*) FROM customers WHERE id >= 100`)[0][0]; got != int64(0) {
				t.Fatalf("partial payload insert left %v rows", got)
			}
		})
	}
}

// A map or a struct binds :name through the router exactly as it does on one database,
// including for the shard key the router reads to choose where a statement goes.
func TestRouterBindsNamedParametersFromMapsAndStructs(t *testing.T) {
	ctx := context.Background()
	r := newRouter(t, newLocals(t, 3))
	type customer struct {
		ID     int    `db:"id"`
		Name   string `db:"name"`
		Region string `db:"region"`
	}
	for _, c := range []customer{{1, "Ann", "eu"}, {2, "Bob", "ap"}, {3, "Cy", "eu"}} {
		if _, err := r.Exec(ctx, `INSERT INTO customers VALUES (:id, :name, :region)`, c); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.Exec(ctx, `INSERT INTO customers VALUES (:id, :name, :region)`, map[string]any{"id": 4, "name": "Di", "region": "ap"}); err != nil {
		t.Fatal(err)
	}
	// a point lookup by the shard key, bound from a map, goes to one shard
	rows, err := r.Query(ctx, `SELECT name FROM customers WHERE id = :id`, map[string]any{"id": 2})
	got := rowsOf(t, rows, err)
	if len(got) != 1 || got[0][0] != "Bob" {
		t.Fatalf("%v", got)
	}
	// a struct pointer, mixed with a positional value
	rows, err = r.Query(ctx, `SELECT name FROM customers WHERE region = :region AND id > ? ORDER BY id`, &customer{Region: "eu"}, 1)
	got = rowsOf(t, rows, err)
	if len(got) != 1 || got[0][0] != "Cy" {
		t.Fatalf("%v", got)
	}
	// a named argument still works
	rows, err = r.Query(ctx, `SELECT COUNT(*) FROM customers WHERE region = :region`, cqlite.Named("region", "ap"))
	if got := rowsOf(t, rows, err); got[0][0] != int64(2) {
		t.Fatalf("%v", got)
	}
}
