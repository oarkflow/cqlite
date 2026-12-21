package shard

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
)

// The router must answer exactly like one database holding all the rows. A
// random workload of writes and reads runs on both and every result is compared.

type diffHarness struct {
	t      *testing.T
	r      *Router
	ref    *cqlite.DB
	rnd    *rand.Rand
	nextID int
}

func fmtVal(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case float64:
		return strconv.FormatFloat(x, 'g', 9, 64)
	case []byte:
		return fmt.Sprintf("x'%x'", x)
	}
	return fmt.Sprint(v)
}

func rowsToStrings(rows *cqlite.Rows) []string {
	var out []string
	for row, ok := rows.Next(); ok; row, ok = rows.Next() {
		parts := make([]string, len(row))
		for i, v := range row {
			parts[i] = fmtVal(v)
		}
		out = append(out, strings.Join(parts, "|"))
	}
	return out
}

func (h *diffHarness) write(sql string, args ...any) {
	h.t.Helper()
	ctx := context.Background()
	_, rerr := h.r.Exec(ctx, sql, args...)
	_, serr := h.ref.Exec(ctx, sql, args...)
	if (rerr == nil) != (serr == nil) {
		h.t.Fatalf("%s %v\n  router: %v\n  single: %v", sql, args, rerr, serr)
	}
	h.state(sql)
}

// state compares every table after a write, so a divergence is blamed on the
// write that caused it.
func (h *diffHarness) state(after string) {
	h.t.Helper()
	ctx := context.Background()
	for _, q := range []string{`SELECT * FROM customers ORDER BY id`, `SELECT * FROM orders ORDER BY id`, `SELECT * FROM regions ORDER BY code`} {
		rr, _ := h.r.Query(ctx, q)
		sr, _ := h.ref.Query(ctx, q)
		got, want := strings.Join(rowsToStrings(rr), "\n"), strings.Join(rowsToStrings(sr), "\n")
		if got != want {
			h.t.Fatalf("after %q: %s differs\n--- router\n%s\n--- single\n%s", after, q, got, want)
		}
	}
}

func (h *diffHarness) read(sql string, ordered bool, args ...any) {
	h.t.Helper()
	ctx := context.Background()
	rrows, rerr := h.r.Query(ctx, sql, args...)
	srows, serr := h.ref.Query(ctx, sql, args...)
	if (rerr == nil) != (serr == nil) {
		h.t.Fatalf("%s %v\n  router: %v\n  single: %v", sql, args, rerr, serr)
	}
	if rerr != nil {
		return
	}
	got, want := rowsToStrings(rrows), rowsToStrings(srows)
	if !ordered {
		sort.Strings(got)
		sort.Strings(want)
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		plan, _ := h.r.Explain(sql, args...)
		if os.Getenv("CQ_SHARD_DEBUG") != "" {
			for _, dq := range []string{`SELECT count(*) FROM orders WHERE customer_id = 1`, `SELECT c.id, count(o.id) FROM customers c LEFT JOIN orders o ON o.customer_id = c.id WHERE c.id = 1 GROUP BY c.id`, `SELECT count(*) FROM orders`} {
				a, _ := h.ref.Query(ctx, dq)
				b, _ := h.r.Query(ctx, dq)
				h.t.Logf("%s\n   single=%v router=%v", dq, rowsToStrings(a), rowsToStrings(b))
			}
		}
		h.t.Fatalf("%s %v\n  plan: %s\n--- router (%d rows)\n%s\n--- single (%d rows)\n%s", sql, args, plan, len(got), strings.Join(got, "\n"), len(want), strings.Join(want, "\n"))
	}
}

func (h *diffHarness) id() int { h.nextID++; return h.nextID }

func (h *diffHarness) randWrite() {
	rnd := h.rnd
	switch rnd.Intn(14) {
	case 0, 1:
		var vals []string
		var args []any
		for i := 0; i < 1+rnd.Intn(5); i++ {
			cid := 1 + rnd.Intn(40)
			vals = append(vals, "(?, ?, ?, ?)")
			args = append(args, h.id(), cid, rnd.Intn(100), []string{"open", "paid", "void"}[rnd.Intn(3)])
		}
		h.write(`INSERT INTO orders VALUES `+strings.Join(vals, ", "), args...)
	case 2:
		h.write(fmt.Sprintf(`INSERT INTO customers VALUES (%d, 'c%d', '%s')`, 1+rnd.Intn(60), rnd.Intn(1000), []string{"eu", "us", "ap"}[rnd.Intn(3)]))
	case 3:
		h.write(`INSERT OR REPLACE INTO customers VALUES (?, ?, ?)`, 1+rnd.Intn(40), fmt.Sprint("n", rnd.Intn(50)), []string{"eu", "us", "ap"}[rnd.Intn(3)])
	case 4:
		h.write(`UPDATE orders SET amount = amount + ? WHERE customer_id = ?`, rnd.Intn(10), 1+rnd.Intn(40))
	case 5:
		h.write(`UPDATE orders SET status = ? WHERE customer_id IN (?, ?, ?)`, []string{"open", "paid", "void"}[rnd.Intn(3)], 1+rnd.Intn(40), 1+rnd.Intn(40), 1+rnd.Intn(40))
	case 6:
		h.write(fmt.Sprintf(`UPDATE orders SET amount = amount * 2 WHERE amount < %d`, rnd.Intn(30)))
	case 7:
		h.write(`DELETE FROM orders WHERE customer_id = ? AND status = 'void'`, 1+rnd.Intn(40))
	case 8:
		h.write(fmt.Sprintf(`DELETE FROM orders WHERE amount > %d`, 90+rnd.Intn(10)))
	case 9:
		h.write(`UPDATE customers SET region = ? WHERE id = ?`, []string{"eu", "us", "ap"}[rnd.Intn(3)], 1+rnd.Intn(40))
	case 10:
		h.write(`DELETE FROM customers WHERE id = ?`, 1+rnd.Intn(40))
	case 11:
		h.write(`INSERT OR REPLACE INTO regions VALUES (?, ?)`, []string{"eu", "us", "ap"}[rnd.Intn(3)], fmt.Sprint("label", rnd.Intn(5)))
	case 12:
		// A constraint failure must fail both.
		h.write(`INSERT INTO customers VALUES (?, NULL, 'eu')`, 1+rnd.Intn(40))
	default:
		a := 1 + rnd.Intn(40)
		b := 1 + rnd.Intn(40)
		// A transfer across two customers' orders: atomic in the router.
		ctx := context.Background()
		ref := func() error {
			tx, err := h.ref.Begin(ctx, cqlite.TxOptions{})
			if err != nil {
				return err
			}
			for _, st := range [][]any{{`UPDATE orders SET amount = amount - 1 WHERE customer_id = ?`, a}, {`UPDATE orders SET amount = amount + 1 WHERE customer_id = ?`, b}} {
				if _, err := tx.Exec(ctx, st[0].(string), st[1]); err != nil {
					tx.Rollback()
					return err
				}
			}
			return tx.Commit()
		}()
		rerr := h.r.Atomic(ctx, func(tx *Tx) error {
			if err := tx.Exec(ctx, `UPDATE orders SET amount = amount - 1 WHERE customer_id = ?`, a); err != nil {
				return err
			}
			return tx.Exec(ctx, `UPDATE orders SET amount = amount + 1 WHERE customer_id = ?`, b)
		})
		if (ref == nil) != (rerr == nil) {
			h.t.Fatalf("atomic: router %v single %v", rerr, ref)
		}
		h.state("atomic transfer")
	}
}

func (h *diffHarness) randRead() {
	rnd := h.rnd
	cid := 1 + rnd.Intn(45)
	lim := 1 + rnd.Intn(15)
	off := rnd.Intn(8)
	switch rnd.Intn(30) {
	case 0:
		h.read(`SELECT * FROM customers WHERE id = ?`, false, cid)
	case 1:
		h.read(`SELECT id, amount, status FROM orders WHERE customer_id = ? ORDER BY id`, true, cid)
	case 2:
		h.read(`SELECT count(*), sum(amount), min(amount), max(amount) FROM orders`, false)
	case 3:
		h.read(`SELECT status, count(*), sum(amount), avg(amount) FROM orders GROUP BY status ORDER BY status`, true)
	case 4:
		h.read(`SELECT customer_id, count(*) FROM orders GROUP BY customer_id ORDER BY customer_id`, true)
	case 5:
		h.read(fmt.Sprintf(`SELECT id, customer_id FROM orders ORDER BY amount DESC, id LIMIT %d OFFSET %d`, lim, off), true)
	case 6:
		h.read(fmt.Sprintf(`SELECT id FROM orders WHERE status = 'open' ORDER BY id LIMIT %d`, lim), true)
	case 7:
		h.read(`SELECT c.id, o.id, o.amount FROM customers c JOIN orders o ON o.customer_id = c.id ORDER BY c.id, o.id`, true)
	case 8:
		h.read(`SELECT c.id, count(o.id) FROM customers c LEFT JOIN orders o ON o.customer_id = c.id GROUP BY c.id ORDER BY c.id`, true)
	case 9:
		h.read(`SELECT c.id, c.name, r.label FROM customers c JOIN regions r ON r.code = c.region ORDER BY c.id`, true)
	case 10:
		h.read(`SELECT r.label, count(*) FROM customers c JOIN regions r ON r.code = c.region GROUP BY r.label ORDER BY 1`, true)
	case 11:
		h.read(`SELECT c.region, sum(o.amount) FROM customers c JOIN orders o ON o.customer_id = c.id GROUP BY c.region ORDER BY 1`, true)
	case 12:
		h.read(`SELECT DISTINCT status FROM orders ORDER BY status`, true)
	case 13:
		h.read(`SELECT DISTINCT customer_id FROM orders`, false)
	case 14: // fallbacks
		h.read(`SELECT id FROM customers WHERE id IN (SELECT customer_id FROM orders WHERE amount > 50) ORDER BY id`, true)
	case 15:
		h.read(`SELECT c.id FROM customers c WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id) ORDER BY c.id`, true)
	case 16:
		h.read(`SELECT status, count(*) FROM orders GROUP BY status HAVING count(*) > 2 ORDER BY status`, true)
	case 17:
		h.read(`WITH t AS (SELECT customer_id, sum(amount) s FROM orders GROUP BY customer_id) SELECT customer_id FROM t WHERE s > 80 ORDER BY 1`, true)
	case 18:
		h.read(`SELECT o.id, c.name FROM orders o JOIN customers c ON c.region = (SELECT region FROM customers WHERE id = o.customer_id) AND c.id = 1 ORDER BY o.id`, true)
	case 19:
		h.read(`SELECT a.id, b.id FROM orders a JOIN orders b ON a.amount = b.amount AND a.id < b.id ORDER BY a.id, b.id`, true)
	case 20:
		h.read(`SELECT id, amount, row_number() OVER (PARTITION BY customer_id ORDER BY amount, id) FROM orders ORDER BY id`, true)
	case 21:
		h.read(`SELECT count(*) FROM orders WHERE customer_id IN (?, ?, ?)`, false, cid, cid+1, cid+2)
	case 22:
		h.read(`SELECT customer_id, max(amount) - min(amount) FROM orders GROUP BY customer_id ORDER BY 1`, true)
	case 23:
		h.read(`SELECT count(*) FROM customers c, orders o WHERE o.customer_id = c.id AND o.amount > 10`, false)
	case 24:
		h.read(`SELECT region, count(*) FROM customers GROUP BY region ORDER BY region`, true)
	case 25:
		h.read(`SELECT total(amount), count(amount) FROM orders WHERE status <> 'void'`, false)
	case 26:
		h.read(`SELECT * FROM regions ORDER BY code`, true)
	case 27:
		h.read(fmt.Sprintf(`SELECT id, name FROM customers ORDER BY name, id LIMIT %d`, lim), true)
	case 28:
		h.read(`SELECT o.id FROM orders o WHERE o.customer_id = ? AND o.amount >= (SELECT avg(amount) FROM orders WHERE customer_id = ?) ORDER BY o.id`, true, cid, cid)
	default:
		h.read(`SELECT min(id), max(id), count(*) FROM orders WHERE amount BETWEEN 10 AND 60`, false)
	}
}

func TestDifferentialAgainstSingleDatabase(t *testing.T) {
	seeds := 12
	if testing.Short() {
		seeds = 3
	}
	if v, err := strconv.Atoi(os.Getenv("CQ_SHARD_SEEDS")); err == nil && v > 0 {
		seeds = v
	}
	for seed := 1; seed <= seeds; seed++ {
		rnd := rand.New(rand.NewSource(int64(seed)))
		shards := newLocals(t, 2+seed%3)
		r := newRouter(t, shards)
		ref, err := cqlite.Open(":memory:", cqlite.Options{})
		if err != nil {
			t.Fatal(err)
		}
		for _, ddl := range []string{customersDDL, ordersDDL, regionsDDL} {
			if _, err := ref.Exec(context.Background(), ddl); err != nil {
				t.Fatal(err)
			}
		}
		h := &diffHarness{t: t, r: r, ref: ref, rnd: rnd}
		for i := 1; i <= 40; i++ {
			h.write(`INSERT INTO customers VALUES (?, ?, ?)`, i, fmt.Sprint("c", i), []string{"eu", "us", "ap"}[i%3])
		}
		for _, c := range []string{"eu", "us"} {
			h.write(`INSERT INTO regions VALUES (?, ?)`, c, "label-"+c)
		}
		for step := 0; step < 150; step++ {
			func() {
				defer func() {
					if e := recover(); e != nil {
						t.Fatalf("seed %d step %d: panic %v", seed, step, e)
					}
				}()
				if rnd.Intn(3) == 0 {
					h.randWrite()
				} else {
					h.randRead()
				}
			}()
			if t.Failed() {
				t.Fatalf("seed %d step %d failed", seed, step)
			}
		}
		// Final state check of every table.
		h.read(`SELECT * FROM customers ORDER BY id`, true)
		h.read(`SELECT * FROM orders ORDER BY id`, true)
		ref.Close()
	}
}
