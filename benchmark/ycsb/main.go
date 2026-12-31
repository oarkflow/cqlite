// Command ycsb runs YCSB-style key-value workloads against cQlite (embedded
// kv package and its Redis API), SQLite and a real redis-server, and prints a
// markdown table of throughput and tail latency.
//
//	go run ./ycsb -records 100000 -ops 200000 -threads 8 -tier fsync
//
// Durability tiers keep the comparison fair:
//
//	process  a write survives a process crash (not power loss)
//	fsync    a write is fsynced before it is acknowledged
package main

import (
	"flag"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

// Store is the minimal key-value surface every engine adapts to.
type Store interface {
	Read(key string) ([]byte, bool, error)
	Update(key string, val []byte) error
	Close() error
}

type workload struct {
	name   string
	read   float64 // fraction of reads
	rmw    bool    // update is a read-modify-write
	update string
}

var workloads = []workload{
	{"A 50r/50u", 0.5, false, ""},
	{"B 95r/5u", 0.95, false, ""},
	{"C 100r", 1.0, false, ""},
	{"F 50r/50rmw", 0.5, true, ""},
}

type result struct {
	engine, work string
	ops          int
	elapsed      time.Duration
	p50, p99     time.Duration
	p999         time.Duration
	errs         int
}

func key(i int) string { return fmt.Sprintf("user%012d", i) }

// zipf returns a skewed index generator per worker (YCSB's default shape).
func zipf(r *rand.Rand, n int) func() int {
	z := rand.NewZipf(r, 1.1, 1, uint64(n-1))
	return func() int { return int(z.Uint64()) }
}

func run(name string, st Store, w workload, records, ops, threads, valSize int) result {
	lat := make([][]time.Duration, threads)
	errs := make([]int, threads)
	var wg sync.WaitGroup
	start := time.Now()
	for t := 0; t < threads; t++ {
		wg.Add(1)
		go func(t int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(t) + 1))
			next := zipf(r, records)
			val := make([]byte, valSize)
			n := ops / threads
			lat[t] = make([]time.Duration, 0, n)
			for i := 0; i < n; i++ {
				k := key(next())
				s := time.Now()
				var err error
				if r.Float64() < w.read {
					_, _, err = st.Read(k)
				} else {
					if w.rmw {
						_, _, err = st.Read(k)
					}
					if err == nil {
						r.Read(val)
						err = st.Update(k, val)
					}
				}
				lat[t] = append(lat[t], time.Since(s))
				if err != nil {
					errs[t]++
				}
			}
		}(t)
	}
	wg.Wait()
	elapsed := time.Since(start)
	var all []time.Duration
	e := 0
	for t := range lat {
		all = append(all, lat[t]...)
		e += errs[t]
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	pct := func(p float64) time.Duration { return all[int(float64(len(all)-1)*p)] }
	return result{name, w.name, len(all), elapsed, pct(.5), pct(.99), pct(.999), e}
}

func load(st Store, records, valSize int) error {
	val := make([]byte, valSize)
	rand.New(rand.NewSource(99)).Read(val)
	for i := 0; i < records; i++ {
		if err := st.Update(key(i), val); err != nil {
			return err
		}
	}
	return nil
}

func main() {
	records := flag.Int("records", 100000, "keys loaded before measuring")
	ops := flag.Int("ops", 200000, "operations per workload")
	threads := flag.Int("threads", 8, "concurrent clients")
	valSize := flag.Int("value", 100, "value bytes")
	tier := flag.String("tier", "fsync", "durability tier: process | fsync")
	engines := flag.String("engines", "cqlite-kv,sqlite,redis,cqlite-resp", "comma-separated engines")
	flag.Parse()
	if *tier != "process" && *tier != "fsync" {
		fmt.Fprintln(os.Stderr, "tier must be process or fsync")
		os.Exit(2)
	}
	dir, err := os.MkdirTemp("", "ycsb")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	var results []result
	for _, name := range strings.Split(*engines, ",") {
		st, cleanup, err := openEngine(strings.TrimSpace(name), dir, *tier)
		if err != nil {
			fmt.Fprintf(os.Stderr, "skip %s: %v\n", name, err)
			continue
		}
		fmt.Fprintf(os.Stderr, "loading %s...\n", name)
		t0 := time.Now()
		if err := load(st, *records, *valSize); err != nil {
			fmt.Fprintf(os.Stderr, "skip %s: load: %v\n", name, err)
			cleanup()
			continue
		}
		fmt.Fprintf(os.Stderr, "  loaded %d in %s\n", *records, time.Since(t0).Round(time.Millisecond))
		for _, w := range workloads {
			results = append(results, run(name, st, w, *records, *ops, *threads, *valSize))
		}
		cleanup()
	}

	fmt.Printf("records=%d ops=%d threads=%d value=%dB tier=%s\n\n", *records, *ops, *threads, *valSize, *tier)
	fmt.Println("| Workload | Engine | ops/s | p50 | p99 | p99.9 | errors |")
	fmt.Println("|---|---|---:|---:|---:|---:|---:|")
	for _, w := range workloads {
		for _, r := range results {
			if r.work != w.name {
				continue
			}
			fmt.Printf("| %s | %s | %.0f | %s | %s | %s | %d |\n", r.work, r.engine,
				float64(r.ops)/r.elapsed.Seconds(), r.p50, r.p99, r.p999, r.errs)
		}
	}
}
