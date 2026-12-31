// Command openscale measures open time and resident memory against row count,
// the baseline for the disk-resident storage work (Tasks.md P9.1).
//
//	go run ./openscale -rows 100000,1000000
//
// Each size runs in a fresh child process so RSS is not polluted by the load.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"strconv"
	"strings"
	"time"

	db "github.com/oarkflow/cqlite"
)

var memLimit int64

func main() {
	rows := flag.String("rows", "100000,1000000", "comma-separated row counts")
	child := flag.String("child", "", "internal: load|open")
	path := flag.String("path", "", "internal")
	n := flag.Int("n", 0, "internal")
	limitMB := flag.Int64("memory-limit-mb", 0, "Options.MemoryLimit for the open phase (0 = unlimited)")
	flag.Parse()
	if *child != "" {
		memLimit = *limitMB << 20
		runChild(*child, *path, *n)
		return
	}
	memLimit = *limitMB << 20
	dir, _ := os.MkdirTemp("", "openscale")
	defer os.RemoveAll(dir)
	fmt.Println("| Rows | Load | Open | First query | Peak RSS | RSS | Heap | Disk |")
	fmt.Println("|---:|---:|---:|---:|---:|---:|---:|---:|")
	for _, s := range strings.Split(*rows, ",") {
		rn, _ := strconv.Atoi(strings.TrimSpace(s))
		p := fmt.Sprintf("%s/db%d", dir, rn)
		load := self("load", p, rn)
		open := self("open", p, rn)
		fmt.Printf("| %d | %s | %s |\n", rn, load, open)
	}
}

func self(mode, p string, n int) string {
	out, err := exec.Command(os.Args[0], "-child", mode, "-path", p, "-n", strconv.Itoa(n), "-memory-limit-mb", strconv.FormatInt(memLimit>>20, 10)).CombinedOutput()
	if err != nil {
		return "error: " + strings.TrimSpace(string(out))
	}
	return strings.TrimSpace(string(out))
}

func runChild(mode, p string, n int) {
	ctx := context.Background()
	switch mode {
	case "load":
		d, err := db.Open(p, db.Options{})
		check(err)
		_, err = d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT, v INTEGER, pad TEXT)`)
		check(err)
		_, err = d.Exec(ctx, `CREATE INDEX t_k ON t(k)`)
		check(err)
		t0 := time.Now()
		const batch = 5000
		for i := 0; i < n; i += batch {
			tx, err := d.Begin(ctx, db.TxOptions{})
			check(err)
			for j := i; j < i+batch && j < n; j++ {
				_, err = tx.Exec(ctx, `INSERT INTO t VALUES (?,?,?,?)`, int64(j), "key"+strconv.Itoa(j), int64(j%1000), "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")
				check(err)
			}
			check(tx.Commit())
		}
		check(d.Close())
		fmt.Printf("%s", time.Since(t0).Round(time.Millisecond))
	case "open":
		if pf := os.Getenv("OPENSCALE_CPUPROFILE"); pf != "" {
			f, _ := os.Create(pf)
			pprof.StartCPUProfile(f)
			defer pprof.StopCPUProfile()
		}
		if pf := os.Getenv("OPENSCALE_PEAKPROFILE"); pf != "" {
			go func() {
				var best uint64
				for {
					var m runtime.MemStats
					runtime.ReadMemStats(&m)
					if m.HeapInuse > best+(16<<20) && m.HeapInuse > 150<<20 {
						best = m.HeapInuse
						f, _ := os.Create(pf)
						pprof.Lookup("heap").WriteTo(f, 0)
						f.Close()
						fmt.Fprintf(os.Stderr, "new heap peak %d MiB\n", best>>20)
					}
					time.Sleep(3 * time.Millisecond)
				}
			}()
		}
		t0 := time.Now()
		d, err := db.Open(p, db.Options{MemoryLimit: memLimit})
		check(err)
		el := time.Since(t0)
		if pf := os.Getenv("OPENSCALE_HEAPPROFILE_OPEN"); pf != "" {
			f, _ := os.Create(pf)
			pprof.Lookup("heap").WriteTo(f, 0) // no GC first: what is live at the end of Open, garbage included
			f.Close()
		}
		if os.Getenv("OPENSCALE_PHASES") != "" {
			cur, pk := rssKB()
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			fmt.Fprintf(os.Stderr, "after Open: rss %d MiB, peak %d MiB, heapInuse %d MiB, heapSys %d MiB\n", cur/1024, pk/1024, m.HeapInuse>>20, m.HeapSys>>20)
		}
		q0 := time.Now()
		rows, err := d.Query(ctx, `SELECT count(*) FROM t WHERE k = 'key7'`)
		check(err)
		_, _ = rows.Next()
		q1 := time.Since(q0)
		if os.Getenv("OPENSCALE_FREE") != "" {
			debug.FreeOSMemory()
		}
		runtime.GC()
		if pf := os.Getenv("OPENSCALE_HEAPPROFILE"); pf != "" {
			f, _ := os.Create(pf)
			pprof.Lookup("heap").WriteTo(f, 0)
			f.Close()
		}
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		kb, peakkb := rssKB()
		du, _ := exec.Command("du", "-sk", p).Output()
		dk, _ := strconv.Atoi(strings.Fields(string(du) + " 0")[0])
		fmt.Printf("%s | %s | %d MiB | %d MiB | %d MiB | %d MiB"+rssSplit(), el.Round(time.Millisecond), q1.Round(time.Millisecond), peakkb/1024, kb/1024, ms.HeapAlloc>>20, dk/1024)
		d.Close()
	}
}

func check(err error) {
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
}

// rssKB returns current and peak resident set size in KiB. Linux reads
// /proc, where it is accurate; elsewhere it falls back to ps (current only),
// which on macOS overstates memory the runtime has already released.
func rssSplit() string {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return ""
	}
	var anon, file string
	for _, ln := range strings.Split(string(b), "\n") {
		f := strings.Fields(ln)
		if len(f) >= 2 && f[0] == "RssAnon:" {
			anon = f[1]
		}
		if len(f) >= 2 && f[0] == "RssFile:" {
			file = f[1]
		}
	}
	a, _ := strconv.Atoi(anon)
	fl, _ := strconv.Atoi(file)
	return fmt.Sprintf(" (anon %d MiB, file %d MiB)", a/1024, fl/1024)
}

func rssKB() (cur, peak int) {
	if b, err := os.ReadFile("/proc/self/status"); err == nil {
		for _, ln := range strings.Split(string(b), "\n") {
			f := strings.Fields(ln)
			if len(f) >= 2 && f[0] == "VmRSS:" {
				cur, _ = strconv.Atoi(f[1])
			}
			if len(f) >= 2 && f[0] == "VmHWM:" {
				peak, _ = strconv.Atoi(f[1])
			}
		}
		return
	}
	b, _ := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(os.Getpid())).Output()
	cur, _ = strconv.Atoi(strings.TrimSpace(string(b)))
	return cur, cur
}
