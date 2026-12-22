package cqlite

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Random concurrent transactions against invariants that any lost, doubled or
// half-applied write breaks:
//   - money only moves between accounts, so the total never changes
//   - every worker counts its own successful commits in the same transaction
//   - a read transaction sees one unchanging state
//   - lookups through every index agree with a full scan
//   - reopening the database returns what was there when it closed
//
// CQLITE_STRESS=30s runs longer; CQLITE_STRESS_SEED replays a seed.
const (
	stressAccounts = 600 // more than two row chunks
	stressTotal    = stressAccounts * 100
	stressWorkers  = 6
)

func TestStressConcurrentTransactions(t *testing.T) {
	dur := 700 * time.Millisecond
	if v := os.Getenv("CQLITE_STRESS"); v != "" {
		parsed, err := time.ParseDuration(v)
		if err != nil {
			t.Fatal(err)
		}
		dur = parsed
	}
	seed := time.Now().UnixNano()
	if v := os.Getenv("CQLITE_STRESS_SEED"); v != "" {
		seed, _ = strconv.ParseInt(v, 10, 64)
	}
	t.Logf("seed %d", seed)
	for name, opts := range map[string]Options{
		"memory": {},
		"file":   {SyncPolicy: SyncOff, CheckpointIntervalBytes: 64 << 10},
		"spill":  {SyncPolicy: SyncOff, CheckpointIntervalBytes: 128 << 10, MemoryLimit: 64 << 10},
	} {
		t.Run(name, func(t *testing.T) {
			path := ":memory:"
			if name != "memory" {
				path = filepath.Join(t.TempDir(), "s.db")
			}
			stressRun(t, path, opts, seed, dur)
		})
	}
}

func stressRun(t *testing.T, path string, opts Options, seed int64, dur time.Duration) {
	ctx := context.Background()
	d, err := Open(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { d.Close() }()
	for _, q := range []string{
		`CREATE TABLE acct (id INTEGER PRIMARY KEY, k TEXT UNIQUE, grp INTEGER, bal INTEGER)`,
		`CREATE INDEX acct_grp ON acct (grp)`,
		`CREATE TABLE done (worker INTEGER PRIMARY KEY, n INTEGER)`,
	} {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for i := 1; i <= stressAccounts; i++ {
		if _, err := d.Exec(ctx, `INSERT INTO acct VALUES (?, ?, ?, 100)`, i, fmt.Sprintf("k%d", i), i%7); err != nil {
			t.Fatal(err)
		}
	}
	for w := range stressWorkers {
		d.Exec(ctx, `INSERT INTO done VALUES (?, 0)`, w)
	}

	var wg sync.WaitGroup
	var failed atomic.Bool
	var commits [stressWorkers]int64
	var keys atomic.Int64 // fresh ids and names
	keys.Store(10_000)
	deadline := time.Now().Add(dur)
	fail := func(format string, args ...any) {
		if !failed.Swap(true) {
			t.Errorf(format, args...)
		}
	}
	for w := range stressWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed + int64(w)))
			for !failed.Load() && time.Now().Before(deadline) {
				tx, err := d.Begin(ctx, TxOptions{})
				if err != nil {
					fail("begin: %v", err)
					return
				}
				err = stressOps(ctx, tx, rng, &keys)
				if err == nil {
					_, err = tx.Exec(ctx, `UPDATE done SET n = n + 1 WHERE worker = ?`, w)
				}
				if err != nil || rng.Intn(10) == 0 {
					tx.Rollback()
					if err != nil && !errors.Is(err, ErrConflict) && !strings.Contains(err.Error(), "unique constraint") {
						fail("statement: %v", err)
					}
					continue
				}
				switch err := tx.Commit(); {
				case err == nil:
					commits[w]++
				case errors.Is(err, ErrConflict) || strings.Contains(err.Error(), "unique constraint"):
				default:
					fail("commit: %v", err)
				}
			}
		}()
	}
	// Autocommit writers share the database with the transactions.
	wg.Add(1)
	go func() {
		defer wg.Done()
		rng := rand.New(rand.NewSource(seed - 1))
		for !failed.Load() && time.Now().Before(deadline) {
			if _, err := d.Exec(ctx, `UPDATE acct SET grp = ? WHERE id = ?`, rng.Intn(7), rng.Intn(stressAccounts)+1); err != nil && !errors.Is(err, ErrConflict) {
				fail("autocommit: %v", err)
			}
		}
	}()
	// Readers: a snapshot is consistent and stays put.
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !failed.Load() && time.Now().Before(deadline) {
				tx, err := d.Begin(ctx, TxOptions{ReadOnly: true})
				if err != nil {
					fail("begin read: %v", err)
					return
				}
				first, err := stressCheck(ctx, tx)
				if err != nil {
					fail("snapshot: %v", err)
				}
				time.Sleep(3 * time.Millisecond)
				second, err := stressCheck(ctx, tx)
				if err != nil {
					fail("snapshot later: %v", err)
				} else if first != second {
					fail("a snapshot changed while it was open")
				}
				tx.Rollback()
			}
		}()
	}
	wg.Wait()
	if failed.Load() {
		return
	}
	final, err := stressCheck(ctx, d)
	if err != nil {
		t.Fatalf("final: %v", err)
	}
	total := int64(0)
	for w := range stressWorkers {
		got := stressRows(t, d, `SELECT n FROM done WHERE worker = ?`, w)
		if want := fmt.Sprintf("[%d]", commits[w]); got != want {
			t.Fatalf("worker %d counted %s commits, %s succeeded", w, got, want)
		}
		total += commits[w]
	}
	if total == 0 {
		t.Fatal("no transaction committed")
	}
	t.Logf("%d commits", total)
	if path == ":memory:" {
		return
	}
	if err := d.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if d, err = Open(path, opts); err != nil {
		t.Fatalf("reopen: %v", err)
	}
	reopened, err := stressCheck(ctx, d)
	if err != nil {
		t.Fatalf("reopened: %v", err)
	}
	if reopened != final {
		t.Fatal("reopening changed the data")
	}
}

func stressOps(ctx context.Context, tx *Tx, rng *rand.Rand, keys *atomic.Int64) error {
	exec := func(q string, args ...any) error {
		_, err := tx.Exec(ctx, q, args...)
		return err
	}
	pick := func() (int64, int64, bool, error) {
		rows, err := tx.Query(ctx, `SELECT id, bal FROM acct WHERE id >= ? ORDER BY id LIMIT 1`, rng.Intn(stressAccounts)+1)
		if err != nil {
			return 0, 0, false, err
		}
		r, ok := rows.Next()
		if !ok {
			return 0, 0, false, nil
		}
		return r[0].(int64), r[1].(int64), true, nil
	}
	for range rng.Intn(4) + 1 {
		a, abal, ok, err := pick()
		if err != nil || !ok {
			return err
		}
		b, bbal, ok, err := pick()
		if err != nil || !ok {
			return err
		}
		switch op := rng.Intn(9); {
		case op < 3 && a != b: // transfer
			amount := int64(rng.Intn(20))
			if err := exec(`UPDATE acct SET bal = ? WHERE id = ?`, abal-amount, a); err != nil {
				return err
			}
			err = exec(`UPDATE acct SET bal = ? WHERE id = ?`, bbal+amount, b)
		case op == 3: // open an account with another's money
			n := keys.Add(1)
			if err := exec(`UPDATE acct SET bal = bal - 5 WHERE id = ?`, a); err != nil {
				return err
			}
			err = exec(`INSERT INTO acct VALUES (?, ?, ?, 5)`, n, fmt.Sprintf("k%d", n), n%7)
		case op == 4 && a != b: // close an account
			if err := exec(`UPDATE acct SET bal = bal + ? WHERE id = ?`, abal, b); err != nil {
				return err
			}
			err = exec(`DELETE FROM acct WHERE id = ?`, a)
		case op == 5: // move to a new primary key
			err = exec(`UPDATE acct SET id = ? WHERE id = ?`, keys.Add(1), a)
		case op == 6: // rename and regroup
			err = exec(`UPDATE acct SET k = ?, grp = ? WHERE id = ?`, fmt.Sprintf("r%d", keys.Add(1)), rng.Intn(7), a)
		case op == 7: // bulk update, many chunks
			err = exec(`UPDATE acct SET grp = (grp + 1) % 7 WHERE id % 11 = ?`, rng.Intn(11))
		case op == 8: // changes a savepoint throws away
			if err := exec(`SAVEPOINT s`); err != nil {
				return err
			}
			if err := exec(`UPDATE acct SET bal = bal + 1000000, id = ? WHERE id = ?`, keys.Add(1), a); err != nil {
				return err
			}
			if err := exec(`DELETE FROM acct WHERE id = ?`, b); err != nil {
				return err
			}
			n := keys.Add(1)
			if err := exec(`INSERT INTO acct VALUES (?, ?, 0, 7)`, n, fmt.Sprintf("k%d", n)); err != nil {
				return err
			}
			if err := exec(`ROLLBACK TO s`); err != nil {
				return err
			}
			err = exec(`RELEASE s`)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

type stressQuerier interface {
	Query(context.Context, string, ...any) (*Rows, error)
}

func stressRows(t *testing.T, q stressQuerier, sql string, args ...any) string {
	t.Helper()
	rows, err := q.Query(context.Background(), sql, args...)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	var out []any
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		out = append(out, r...)
	}
	return fmt.Sprint(out)
}

// stressCheck verifies the invariants and returns a fingerprint of the table.
func stressCheck(ctx context.Context, q stressQuerier) (string, error) {
	collect := func(sql string, args ...any) ([]string, [][]any, error) {
		rows, err := q.Query(ctx, sql, args...)
		if err != nil {
			return nil, nil, fmt.Errorf("%s: %w", sql, err)
		}
		var text []string
		var raw [][]any
		for r, ok := rows.Next(); ok; r, ok = rows.Next() {
			text = append(text, fmt.Sprint(r))
			raw = append(raw, slices.Clone(r))
		}
		return text, raw, nil
	}
	text, rows, err := collect(`SELECT id, k, grp, bal FROM acct`)
	if err != nil {
		return "", err
	}
	var sum int64
	ids, names := map[any]bool{}, map[any]bool{}
	groups := map[int64][]string{}
	for i, r := range rows {
		if ids[r[0]] || names[r[1]] {
			return "", fmt.Errorf("duplicate key in scan: %v", r)
		}
		ids[r[0]], names[r[1]] = true, true
		sum += r[3].(int64)
		groups[r[2].(int64)] = append(groups[r[2].(int64)], text[i])
	}
	if sum != stressTotal {
		return "", fmt.Errorf("balances total %d, want %d (%d rows)", sum, stressTotal, len(rows))
	}
	_, agg, err := collect(`SELECT sum(bal), count(*) FROM acct`)
	if err != nil {
		return "", err
	}
	if fmt.Sprint(agg[0]) != fmt.Sprintf("[%d %d]", stressTotal, len(rows)) {
		return "", fmt.Errorf("sum, count = %v, scan found %d, %d", agg[0], stressTotal, len(rows))
	}
	for g := range int64(7) {
		got, _, err := collect(`SELECT id, k, grp, bal FROM acct WHERE grp = ?`, g)
		if err != nil {
			return "", err
		}
		want := slices.Clone(groups[g])
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			return "", fmt.Errorf("index on grp = %d returns %d rows, scan has %d", g, len(got), len(want))
		}
	}
	for i := 0; i < len(rows); i += 7 {
		for col, sql := range map[int]string{0: `SELECT id, k, grp, bal FROM acct WHERE id = ?`, 1: `SELECT id, k, grp, bal FROM acct WHERE k = ?`} {
			got, _, err := collect(sql, rows[i][col])
			if err != nil {
				return "", err
			}
			if len(got) != 1 || got[0] != text[i] {
				return "", fmt.Errorf("%s with %v returns %v, scan has %s", sql, rows[i][col], got, text[i])
			}
		}
	}
	slices.Sort(text)
	return strings.Join(text, "\n"), nil
}
