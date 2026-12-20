package cqlite

import (
	"context"
	"errors"
	"fmt"
	"github.com/oarkflow/cqlite/internal/txn"
	"sync"
	"sync/atomic"
	"testing"
)

func conflictDB(t *testing.T) (*DB, context.Context) {
	t.Helper()
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	for _, q := range []string{
		`CREATE TABLE stock (sku TEXT PRIMARY KEY, qty INTEGER NOT NULL CHECK (qty >= 0))`,
		`INSERT INTO stock VALUES ('x', 8), ('y', 8)`,
		`CREATE TABLE orders (id INTEGER PRIMARY KEY, sku TEXT, qty INTEGER)`,
	} {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	return d, ctx
}

func qty(t *testing.T, d *DB, ctx context.Context, sku string) int64 {
	t.Helper()
	rows, err := d.Query(ctx, `SELECT qty FROM stock WHERE sku = ?`, sku)
	if err != nil {
		t.Fatal(err)
	}
	r, _ := rows.Next()
	return r[0].(int64)
}

// Two transactions that change the same row cannot both commit: the second used
// to replay its statements on the new state, overwriting or double-applying.
func TestConcurrentTransactionsOnTheSameRowConflict(t *testing.T) {
	for name, upd := range map[string]string{
		"conditional update": `UPDATE stock SET qty = qty - 5 WHERE sku = 'x' AND qty >= 5`,
		"plain update":       `UPDATE stock SET qty = qty - 3 WHERE sku = 'x'`,
		"constant update":    `UPDATE stock SET qty = 1 WHERE sku = 'x'`,
		"delete":             `DELETE FROM stock WHERE sku = 'x'`,
	} {
		t.Run(name, func(t *testing.T) {
			d, ctx := conflictDB(t)
			t1, _ := d.Begin(ctx, TxOptions{})
			t2, _ := d.Begin(ctx, TxOptions{})
			if _, err := t1.Exec(ctx, upd); err != nil {
				t.Fatal(err)
			}
			if _, err := t2.Exec(ctx, upd); err != nil {
				t.Fatal(err)
			}
			if err := t1.Commit(); err != nil {
				t.Fatalf("first committer: %v", err)
			}
			if err := t2.Commit(); !errors.Is(err, ErrConflict) {
				t.Fatalf("second committer = %v, want ErrConflict", err)
			}
			// A retry sees the new state.
			t3, _ := d.Begin(ctx, TxOptions{})
			t3.Exec(ctx, `UPDATE stock SET qty = qty + 0 WHERE sku = 'y'`)
			if err := t3.Commit(); err != nil {
				t.Fatalf("an unrelated retry: %v", err)
			}
		})
	}
}

func TestTransactionConflictsWithAnAutocommitWrite(t *testing.T) {
	d, ctx := conflictDB(t)
	tx, _ := d.Begin(ctx, TxOptions{})
	if _, err := tx.Exec(ctx, `UPDATE stock SET qty = qty - 5 WHERE sku = 'x'`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `UPDATE stock SET qty = qty - 4 WHERE sku = 'x'`); err != nil { // outside any transaction
		t.Fatal(err)
	}
	if err := tx.Commit(); !errors.Is(err, ErrConflict) {
		t.Fatalf("commit = %v, want ErrConflict", err)
	}
	if got := qty(t, d, ctx, "x"); got != 4 {
		t.Fatalf("qty = %d, want 4: the autocommit write must stand", got)
	}
}

// Transactions that touch different rows, or only insert, still commit side by
// side without conflicts.
func TestDisjointTransactionsDoNotConflict(t *testing.T) {
	d, ctx := conflictDB(t)
	t1, _ := d.Begin(ctx, TxOptions{})
	t2, _ := d.Begin(ctx, TxOptions{})
	t3, _ := d.Begin(ctx, TxOptions{})
	t1.Exec(ctx, `UPDATE stock SET qty = qty - 1 WHERE sku = 'x'`)
	t2.Exec(ctx, `UPDATE stock SET qty = qty - 2 WHERE sku = 'y'`)
	t3.Exec(ctx, `INSERT INTO orders(sku, qty) VALUES ('x', 1)`)
	for i, tx := range []*Tx{t1, t2, t3} {
		if err := tx.Commit(); err != nil {
			t.Fatalf("transaction %d: %v", i+1, err)
		}
	}
	if qty(t, d, ctx, "x") != 7 || qty(t, d, ctx, "y") != 6 {
		t.Fatalf("x=%d y=%d, want 7 and 6", qty(t, d, ctx, "x"), qty(t, d, ctx, "y"))
	}
}

// Inserters that name their own ids never collide, so they never conflict.
// Inserters that take the automatic id can pick the same one from the same
// snapshot; the loser gets ErrConflict and succeeds on a retry with a fresh id.
func TestConcurrentInsertingTransactions(t *testing.T) {
	run := func(t *testing.T, explicit bool) (conflicts int64) {
		d, ctx := conflictDB(t)
		var wg sync.WaitGroup
		var retried atomic.Int64
		for i := 0; i < 20; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				for {
					tx, _ := d.Begin(ctx, TxOptions{})
					var err error
					if explicit {
						_, err = tx.Exec(ctx, `INSERT INTO orders(id, sku, qty) VALUES (?, 'x', ?)`, 1000+i, i)
					} else {
						_, err = tx.Exec(ctx, `INSERT INTO orders(sku, qty) VALUES ('x', ?)`, i)
					}
					if err != nil {
						t.Error(err)
						return
					}
					err = tx.Commit()
					if err == nil {
						return
					}
					if !errors.Is(err, ErrConflict) {
						t.Error(err)
						return
					}
					retried.Add(1)
				}
			}(i)
		}
		wg.Wait()
		rows, _ := d.Query(ctx, `SELECT count(*), count(DISTINCT id) FROM orders`)
		r, _ := rows.Next()
		if r[0] != int64(20) || r[1] != int64(20) {
			t.Fatalf("orders = %v distinct ids = %v, want 20 and 20", r[0], r[1])
		}
		return retried.Load()
	}
	t.Run("explicit ids", func(t *testing.T) {
		if n := run(t, true); n != 0 {
			t.Fatalf("%d conflicts between inserts that cannot collide", n)
		}
	})
	t.Run("automatic ids", func(t *testing.T) { run(t, false) })
}

// A transaction that inserts a parent row and then children referring to its
// generated id must keep them together even when other transactions commit in
// between. Replaying the statements used to renumber the parent and leave the
// children pointing at someone else's row.
func TestParentAndChildInOneTransactionStayTogether(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	d.Exec(ctx, `CREATE TABLE orders (id INTEGER PRIMARY KEY, who INTEGER)`)
	d.Exec(ctx, `CREATE TABLE items (id INTEGER PRIMARY KEY, order_id INTEGER, who INTEGER)`)
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for {
				tx, _ := d.Begin(ctx, TxOptions{})
				res, err := tx.Exec(ctx, `INSERT INTO orders(who) VALUES (?)`, i)
				if err != nil {
					t.Error(err)
					return
				}
				for k := 0; k < 3; k++ {
					tx.Exec(ctx, `INSERT INTO items(order_id, who) VALUES (?, ?)`, res.LastInsertID, i)
				}
				err = tx.Commit()
				if err == nil {
					return
				}
				if !errors.Is(err, ErrConflict) {
					t.Error(err)
					return
				}
			}
		}(i)
	}
	wg.Wait()
	rows, _ := d.Query(ctx, `SELECT count(*) FROM items i JOIN orders o ON o.id = i.order_id WHERE o.who = i.who`)
	r, _ := rows.Next()
	if r[0] != int64(60) {
		t.Fatalf("%v of 60 items point at their own order", r[0])
	}
	rows, _ = d.Query(ctx, `SELECT count(*) FROM orders`)
	r, _ = rows.Next()
	if r[0] != int64(20) {
		t.Fatalf("orders = %v, want 20", r[0])
	}
}

// The oversell scenario: many buyers, one stock row, a retry loop on conflict.
func TestNoOversellingUnderContention(t *testing.T) {
	for _, mode := range []string{"conditional", "read-modify-write"} {
		t.Run(mode, func(t *testing.T) {
			d, ctx := conflictDB(t)
			d.Exec(ctx, `UPDATE stock SET qty = 40 WHERE sku = 'x'`)
			var sold, refused, retries atomic.Int64
			var wg sync.WaitGroup
			queue := make(chan int)
			for w := 0; w < 10; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for buyer := range queue {
						want := 1 + buyer%3
						for {
							tx, _ := d.Begin(ctx, TxOptions{})
							var ok bool
							if mode == "conditional" {
								res, err := tx.Exec(ctx, `UPDATE stock SET qty = qty - ? WHERE sku = 'x' AND qty >= ?`, want, want)
								if err != nil {
									t.Error(err)
									return
								}
								ok = res.RowsAffected == 1
							} else {
								rows, _ := tx.Query(ctx, `SELECT qty FROM stock WHERE sku = 'x'`)
								r, _ := rows.Next()
								left := r[0].(int64)
								ok = left >= int64(want)
								if ok {
									tx.Exec(ctx, `UPDATE stock SET qty = ? WHERE sku = 'x'`, left-int64(want))
								}
							}
							if !ok {
								tx.Rollback()
								refused.Add(1)
								break
							}
							tx.Exec(ctx, `INSERT INTO orders(sku, qty) VALUES ('x', ?)`, want)
							if err := tx.Commit(); err != nil {
								if errors.Is(err, ErrConflict) {
									retries.Add(1)
									continue
								}
								t.Error(err)
								return
							}
							sold.Add(int64(want))
							break
						}
					}
				}()
			}
			for b := 0; b < 120; b++ {
				queue <- b
			}
			close(queue)
			wg.Wait()
			left := qty(t, d, ctx, "x")
			rows, _ := d.Query(ctx, `SELECT COALESCE(sum(qty), 0) FROM orders`)
			r, _ := rows.Next()
			inOrders := r[0].(int64)
			fmt.Printf("%s: sold=%d left=%d orders=%d refused=%d retries=%d\n", mode, sold.Load(), left, inOrders, refused.Load(), retries.Load())
			if left < 0 || sold.Load()+left != 40 || inOrders != sold.Load() {
				t.Fatalf("books do not balance: sold %d + left %d (want 40), orders sum %d", sold.Load(), left, inOrders)
			}
		})
	}
}

// Write skew: two on-call doctors each check that someone else is still on call
// and then go off call. Under snapshot isolation both commit and nobody is
// left; under serializable isolation the second is refused and retries.
func TestSerializableIsolationPreventsWriteSkew(t *testing.T) {
	for _, iso := range []struct {
		name  string
		level txn.Isolation
		skew  bool
	}{
		{"snapshot", txn.SnapshotIsolation, true},
		{"serializable", txn.SerializableIsolation, false},
	} {
		t.Run(iso.name, func(t *testing.T) {
			ctx := context.Background()
			d, err := Open(":memory:", Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			d.Exec(ctx, `CREATE TABLE oncall (doctor TEXT PRIMARY KEY, on_call INTEGER NOT NULL)`)
			d.Exec(ctx, `INSERT INTO oncall VALUES ('ann', 1), ('bob', 1)`)
			goOff := func(who string) *Tx {
				tx, _ := d.Begin(ctx, TxOptions{Isolation: iso.level})
				rows, _ := tx.Query(ctx, `SELECT count(*) FROM oncall WHERE on_call = 1`)
				r, _ := rows.Next()
				if r[0].(int64) < 2 {
					t.Fatalf("%s saw fewer than two on call", who)
				}
				tx.Exec(ctx, `UPDATE oncall SET on_call = 0 WHERE doctor = ?`, who)
				return tx
			}
			a, b := goOff("ann"), goOff("bob") // both check, then both write different rows
			errA, errB := a.Commit(), b.Commit()
			rows, _ := d.Query(ctx, `SELECT count(*) FROM oncall WHERE on_call = 1`)
			left, _ := rows.Next()
			if iso.skew {
				if errA != nil || errB != nil || left[0] != int64(0) {
					t.Fatalf("snapshot: errA=%v errB=%v left=%v; expected the classic write skew (both commit, none left)", errA, errB, left[0])
				}
				return
			}
			if errA != nil || !errors.Is(errB, ErrConflict) || left[0] != int64(1) {
				t.Fatalf("serializable: errA=%v errB=%v left=%v; the second must be refused and one doctor stay on call", errA, errB, left[0])
			}
		})
	}
}
