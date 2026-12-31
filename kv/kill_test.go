package kv_test

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/oarkflow/cqlite/kv"
)

// TestKillDuringWrite kills a writing process and checks that every write it
// had reported as done is there.
func TestKillDuringWrite(t *testing.T) {
	if dir := os.Getenv("KV_KILL_DIR"); dir != "" {
		db, err := kv.Open(dir, kv.Options{})
		if err != nil {
			os.Exit(1)
		}
		for i := 0; ; i++ {
			if db.Set("k"+strconv.Itoa(i), []byte(strconv.Itoa(i))) != nil {
				os.Exit(1)
			}
			fmt.Println(i)
		}
	}
	for _, run := range []time.Duration{20 * time.Millisecond, 150 * time.Millisecond} {
		dir := t.TempDir()
		cmd := exec.Command(os.Args[0], "-test.run=^TestKillDuringWrite$")
		cmd.Env = append(os.Environ(), "KV_KILL_DIR="+dir)
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		lines := bufio.NewScanner(out)
		if !lines.Scan() {
			t.Fatal("writer did not start")
		}
		timer := time.AfterFunc(run, func() { cmd.Process.Kill() })
		acked := 0
		for lines.Scan() {
			if n, err := strconv.Atoi(lines.Text()); err == nil && n == acked+1 {
				acked = n
			}
		}
		timer.Stop()
		cmd.Wait()
		db, err := kv.Open(dir, kv.Options{})
		if err != nil {
			t.Fatal("reopen after kill:", err)
		}
		for i := 0; i <= acked; i++ {
			if v, err := db.Get("k" + strconv.Itoa(i)); err != nil || string(v) != strconv.Itoa(i) {
				t.Fatalf("lost acknowledged write %d of %d: %q %v", i, acked, v, err)
			}
		}
		db.Close()
		t.Logf("%d writes survived a kill", acked+1)
	}
}
