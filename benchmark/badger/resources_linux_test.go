package badgerbench

import (
	"bufio"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestResources reports CPU, memory and storage for one engine (ENGINE). Run it
// in a fresh process per engine, so nothing one engine allocates is charged to
// another:
//
//	ENGINE=badger RECORDS=1000000 go test -run Resources -v .
func TestResources(t *testing.T) {
	name := os.Getenv("ENGINE")
	var open func(string, bool) (store, error)
	for _, e := range engines {
		if e.name == name {
			open = e.open
		}
	}
	if open == nil {
		t.Skip("set ENGINE")
	}
	dir := t.TempDir()
	ops := env("OPS", 200_000)
	s, err := open(dir, false)
	if err != nil {
		t.Fatal(err)
	}

	// phase runs f and prints what it cost. Peak RSS is reset before each one.
	phase := func(label string, f func() error) {
		if err := os.WriteFile("/proc/self/clear_refs", []byte("5"), 0); err != nil {
			t.Fatal("cannot reset peak RSS: ", err)
		}
		start, cpu := time.Now(), cpuTime()
		if err := f(); err != nil {
			t.Fatal(label, ": ", err)
		}
		wall, used := time.Since(start), cpuTime()-cpu
		st := procStatus()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		fmt.Printf("RES|%s|%s|%.2f|%.2f|%.0f|%.0f|%.0f|%.0f|%.1f\n", name, label,
			wall.Seconds(), used.Seconds(), st["VmHWM"]/1024, st["VmRSS"]/1024,
			st["RssAnon"]/1024, float64(m.HeapInuse)/1e6, float64(size(dir))/1e6)
	}

	phase("load", func() error {
		v := make([][]byte, 1000)
		for at := 0; at < records; at += len(v) {
			keys := make([][]byte, min(len(v), records-at))
			for i := range keys {
				keys[i], v[i] = key(at+i), value()
			}
			if err := s.PutBatch(keys, v[:len(keys)]); err != nil {
				return err
			}
		}
		return nil
	})
	// Reopen so later phases start from what is on disk, not from load leftovers.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	phase("open+idle", func() (err error) {
		if s, err = open(dir, false); err != nil {
			return err
		}
		_, err = s.Get(key(0))
		return err
	})
	phase("reads", func() error {
		for range ops {
			if _, err := s.Get(key(rand.IntN(records))); err != nil {
				return err
			}
		}
		return nil
	})
	phase("updates", func() error {
		v := value()
		for range ops {
			if err := s.Put(key(rand.IntN(records)), v); err != nil {
				return err
			}
		}
		return nil
	})
	phase("fullscan", func() error {
		_, err := s.Scan(nil, 0)
		return err
	})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	phase("closed", func() error { return nil })
}

func cpuTime() time.Duration {
	var u syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &u)
	return time.Duration(u.Utime.Nano() + u.Stime.Nano())
}

// procStatus returns the kB fields of /proc/self/status.
func procStatus() map[string]float64 {
	out := map[string]float64{}
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return out
	}
	defer f.Close()
	for sc := bufio.NewScanner(f); sc.Scan(); {
		if k, v, ok := strings.Cut(sc.Text(), ":"); ok {
			if fields := strings.Fields(v); len(fields) > 0 {
				out[k], _ = strconv.ParseFloat(fields[0], 64)
			}
		}
	}
	return out
}
