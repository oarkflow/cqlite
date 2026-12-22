package cqlite

import (
	"bufio"
	"context"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// A child process commits transactions and is killed without warning. After
// every kill the database must open, hold every commit the child reported,
// show no half of any transaction, and have indexes that match its rows.
//
// CQLITE_CRASH_ROUNDS sets the kills per configuration (default 4).

const crashAccounts = 300

var crashConfigs = map[string]Options{
	"plain":      {},
	"checkpoint": {CheckpointIntervalBytes: 16 << 10},
	"spill":      {CheckpointIntervalBytes: 32 << 10, MemoryLimit: 48 << 10},
	"encrypted":  {CheckpointIntervalBytes: 32 << 10, Passphrase: "crash-test", Compression: CompressionFlate},
}

func TestKillDuringWrites(t *testing.T) {
	if name := os.Getenv("CQLITE_CRASH_CHILD"); name != "" {
		crashChild(os.Getenv("CQLITE_CRASH_DB"), crashConfigs[name])
		return
	}
	if testing.Short() {
		t.Skip("kills processes")
	}
	rounds := 4
	if v, err := strconv.Atoi(os.Getenv("CQLITE_CRASH_ROUNDS")); err == nil {
		rounds = v
	}
	for name, opts := range crashConfigs {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "c.db")
			crashSetup(t, path, opts)
			var acked int64
			for round := range rounds {
				cmd := exec.Command(os.Args[0], "-test.run=^TestKillDuringWrites$")
				cmd.Env = append(os.Environ(), "CQLITE_CRASH_CHILD="+name, "CQLITE_CRASH_DB="+path)
				out, err := cmd.StdoutPipe()
				if err != nil {
					t.Fatal(err)
				}
				if err := cmd.Start(); err != nil {
					t.Fatal(err)
				}
				// Kill after a random number of commits, so the signal lands
				// inside the next ones.
				stop := 1 + rand.Intn(150)
				timer := time.AfterFunc(60*time.Second, func() { cmd.Process.Kill() })
				lines := bufio.NewScanner(out)
				if lines.Err() != nil {
					t.Fatal(lines.Err())
				}
				seen := 0
				var last []string
				for lines.Scan() {
					var seq int64
					if _, err := fmt.Sscanf(lines.Text(), "ack %d", &seq); err != nil {
						last = append(last, lines.Text())
						continue
					}
					acked = max(acked, seq)
					if seen++; seen == stop {
						time.Sleep(time.Duration(rand.Intn(3000)) * time.Microsecond)
						cmd.Process.Kill()
					}
				}
				timer.Stop()
				cmd.Wait()
				if seen < stop {
					t.Fatalf("round %d: child ended after %d of %d commits: %q", round, seen, stop, last)
				}
				acked = crashVerify(t, path, opts, acked, round)
			}
		})
	}
}

func crashSetup(t *testing.T, path string, opts Options) {
	t.Helper()
	ctx := context.Background()
	d, err := Open(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for _, q := range []string{
		`CREATE TABLE acct (id INTEGER PRIMARY KEY, grp INTEGER, bal INTEGER)`,
		`CREATE INDEX acct_grp ON acct (grp)`,
		`CREATE TABLE log (seq INTEGER PRIMARY KEY, a INTEGER, note TEXT)`,
	} {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= crashAccounts; i++ {
		if _, err := d.Exec(ctx, `INSERT INTO acct VALUES (?, ?, 100)`, i, i%5); err != nil {
			t.Fatal(err)
		}
	}
}

// crashChild commits until it is killed, reporting each commit only after
// Commit returned.
func crashChild(path string, opts Options) {
	ctx := context.Background()
	die := func(err error) {
		if err != nil {
			fmt.Println("child:", err)
			os.Exit(1)
		}
	}
	d, err := Open(path, opts)
	die(err)
	rows, err := d.Query(ctx, `SELECT COALESCE(max(seq), 0) FROM log`)
	die(err)
	r, _ := rows.Next()
	for seq := r[0].(int64) + 1; ; seq++ {
		a, b := rand.Intn(crashAccounts)+1, rand.Intn(crashAccounts)+1
		tx, err := d.Begin(ctx, TxOptions{})
		die(err)
		_, err = tx.Exec(ctx, `UPDATE acct SET bal = bal - 3, grp = ? WHERE id = ?`, rand.Intn(5), a)
		die(err)
		_, err = tx.Exec(ctx, `UPDATE acct SET bal = bal + 3 WHERE id = ?`, b)
		die(err)
		_, err = tx.Exec(ctx, `INSERT INTO log VALUES (?, ?, ?)`, seq, a, fmt.Sprintf("transfer %d", seq))
		die(err)
		die(tx.Commit())
		fmt.Println("ack", seq)
		if seq%37 == 0 { // autocommit writes between transactions
			_, err = d.Exec(ctx, `UPDATE acct SET grp = ? WHERE id = ?`, rand.Intn(5), a)
			die(err)
		}
	}
}

// crashVerify reopens the database and returns the last committed sequence.
func crashVerify(t *testing.T, path string, opts Options, acked int64, round int) int64 {
	t.Helper()
	d, err := Open(path, opts)
	if err != nil {
		t.Fatalf("round %d: reopen: %v", round, err)
	}
	defer d.Close()
	one := func(q string, args ...any) string {
		rows, err := d.Query(context.Background(), q, args...)
		if err != nil {
			t.Fatalf("round %d: %s: %v", round, q, err)
		}
		var out []any
		for r, ok := rows.Next(); ok; r, ok = rows.Next() {
			out = append(out, r...)
		}
		return fmt.Sprint(out)
	}
	var n, last int64
	if _, err := fmt.Sscanf(one(`SELECT count(*), COALESCE(max(seq), 0) FROM log`), "[%d %d]", &n, &last); err != nil {
		t.Fatal(err)
	}
	if last < acked || n != last {
		t.Fatalf("round %d: log holds %d rows up to %d, %d were acknowledged", round, n, last, acked)
	}
	if got, want := one(`SELECT sum(bal), count(*) FROM acct`), fmt.Sprintf("[%d %d]", crashAccounts*100, crashAccounts); got != want {
		t.Fatalf("round %d: sum, count = %s, want %s", round, got, want)
	}
	for g := range 5 {
		indexed := one(`SELECT id FROM acct WHERE grp = ? ORDER BY id`, g)
		scanned := one(`SELECT id FROM acct WHERE grp + 0 = ? ORDER BY id`, g)
		if indexed != scanned {
			t.Fatalf("round %d (acked %d last %d): index on grp = %d\nindex %s\nscan  %s", round, acked, last, g, indexed, scanned)
		}
	}
	if got := one(`PRAGMA integrity_check`); got != "[ok]" {
		t.Fatalf("round %d: integrity_check = %s", round, got)
	}
	return last
}
