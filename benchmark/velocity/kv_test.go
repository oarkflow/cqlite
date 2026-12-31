package velocitybench

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"sync/atomic"
	"testing"

	cqkv "github.com/oarkflow/cqlite/kv"
	cqlsm "github.com/oarkflow/cqlite/lsm"
	"github.com/oarkflow/cqlite/objectstore"
	"github.com/oarkflow/cqlite/platform"
	v1 "github.com/oarkflow/velocity"
	"github.com/oarkflow/velocity/v2/api"
)

type kvEngine interface {
	Put(k, v []byte) error
	Get(k []byte) ([]byte, bool, error)
	Close() error
}

type batcher interface {
	Batch(keys, vals [][]byte) error
}
type scanner interface {
	Scan(prefix []byte) (int, error)
}

// cqlite lsm package.
type cqLSM struct{ d *cqlsm.DB }

func (e cqLSM) Put(k, v []byte) error              { return e.d.Put(k, v) }
func (e cqLSM) Get(k []byte) ([]byte, bool, error) { return e.d.Get(k) }
func (e cqLSM) Close() error                       { return e.d.Close() }
func (e cqLSM) Batch(keys, vals [][]byte) error {
	var b cqlsm.Batch
	for i := range keys {
		b.Put(keys[i], vals[i])
	}
	return e.d.Write(&b)
}
func (e cqLSM) Scan(prefix []byte) (int, error) {
	hi := append([]byte(nil), prefix...)
	hi[len(hi)-1]++
	it := e.d.NewIterator(prefix, hi)
	defer it.Close()
	n := 0
	for it.Next() {
		n++
	}
	return n, it.Err()
}

// cqlite kv package.
type cqKV struct{ d *cqkv.DB }

func (e cqKV) Put(k, v []byte) error { return e.d.Set(string(k), v) }
func (e cqKV) Get(k []byte) ([]byte, bool, error) {
	v, err := e.d.Get(string(k))
	if errors.Is(err, cqkv.ErrNotFound) {
		return nil, false, nil
	}
	return v, err == nil, err
}
func (e cqKV) Close() error { return e.d.Close() }
func (e cqKV) Batch(keys, vals [][]byte) error {
	pairs := make([]cqkv.Pair, len(keys))
	for i := range keys {
		pairs[i] = cqkv.Pair{Key: string(keys[i]), Value: vals[i]}
	}
	return e.d.SetMany(pairs)
}
func (e cqKV) Scan(prefix []byte) (int, error) {
	n := 0
	err := e.d.Scan(string(prefix), "", func(string, []byte) bool { n++; return true })
	return n, err
}

func openCQKV(o cqkv.Options) func(testing.TB, string) kvEngine {
	return func(tb testing.TB, dir string) kvEngine {
		d, err := cqkv.Open(dir, o)
		must(tb, err)
		return cqKV{d}
	}
}

// cqlite platform KV (the KV the storage server exposes; SQL-table backed).
type cqPlat struct {
	p *platform.Platform
	s *objectstore.Store
}

func (e cqPlat) Put(k, v []byte) error { return e.p.KVSet(ctx, "ns", string(k), v, 0) }
func (e cqPlat) Get(k []byte) ([]byte, bool, error) {
	v, err := e.p.KVGet(ctx, "ns", string(k))
	if err == platform.ErrNotFound {
		return nil, false, nil
	}
	return v, err == nil, err
}
func (e cqPlat) Close() error { err := e.p.Close(); e.s.Close(); return err }

// velocity v1 root DB.
type velV1 struct{ d *v1.DB }

func (e velV1) Put(k, v []byte) error { return e.d.Put(k, v) }
func (e velV1) Get(k []byte) ([]byte, bool, error) {
	v, err := e.d.Get(k)
	if err != nil {
		return nil, false, nil
	}
	return v, true, nil
}
func (e velV1) Close() error { return e.d.Close() }
func (e velV1) Batch(keys, vals [][]byte) error {
	bw := e.d.NewBatchWriter(len(keys) + 1)
	for i := range keys {
		if err := bw.Put(keys[i], vals[i]); err != nil {
			return err
		}
	}
	return bw.Flush()
}
func (e velV1) Scan(prefix []byte) (int, error) {
	n := 0
	err := e.d.Scan(prefix, func(_, _ []byte) bool { n++; return true })
	return n, err
}

// velocity v2 kv plugin over storage-lsm.
type velV2 struct {
	svc   api.KVService
	store api.StorageBackend
	stop  func() error
}

func (e velV2) Put(k, v []byte) error              { return e.svc.Put(ctx, string(k), v) }
func (e velV2) Get(k []byte) ([]byte, bool, error) { return e.svc.Get(ctx, string(k)) }
func (e velV2) Close() error                       { return e.stop() }
func (e velV2) Batch(keys, vals [][]byte) error {
	ops := make([]api.BatchOp, len(keys))
	for i := range keys {
		ops[i] = api.BatchOp{Entry: api.Entry{Key: keys[i], Value: vals[i]}}
	}
	return e.store.Batch(ctx, ops)
}
func (e velV2) Scan(prefix []byte) (int, error) {
	items, _, err := e.svc.Scan(ctx, string(prefix), 1000, "")
	return len(items), err
}

type kvSpec struct {
	name, class string
	open        func(tb testing.TB, dir string) kvEngine
}

func openCQLSM(sync bool) func(testing.TB, string) kvEngine {
	return func(tb testing.TB, dir string) kvEngine {
		d, err := cqlsm.Open(dir, cqlsm.Options{SyncWrites: sync})
		must(tb, err)
		return cqLSM{d}
	}
}

func openV1(sync bool) func(testing.TB, string) kvEngine {
	return func(tb testing.TB, dir string) kvEngine {
		d, err := v1.New(dir)
		must(tb, err)
		d.GetWAL().SetSyncOnWrite(sync)
		return velV1{d}
	}
}

func openV2(class string) func(testing.TB, string) kvEngine {
	return func(tb testing.TB, dir string) kvEngine {
		k := bootV2(tb, dir, class)
		return velV2{
			svc:   lookup[api.KVService](tb, k, "kv"),
			store: lookup[api.StorageBackend](tb, k, "storage"),
			stop:  func() error { return k.Shutdown(ctx) },
		}
	}
}

var kvSpecs = []kvSpec{
	{"cq-lsm", powerloss, openCQLSM(true)},
	{"vel-v1", powerloss, openV1(true)},
	{"vel-v2", powerloss, openV2(powerloss)},
	{"cq-platform", fsync, func(tb testing.TB, dir string) kvEngine {
		s, err := objectstore.Open(dir+"/obj", objectstore.Options{})
		must(tb, err)
		p, err := platform.Open(dir+"/plat", s)
		must(tb, err)
		return cqPlat{p, s}
	}},
	{"vel-v2", fsync, openV2(fsync)},
	{"cq-lsm", nosync, openCQLSM(false)},
	{"vel-v1", nosync, openV1(false)},
	{"vel-v2", nosync, openV2(nosync)},
	{"cq-kv", powerloss, openCQKV(cqkv.Options{Sync: cqkv.SyncFull})},
	{"cq-kv", fsync, openCQKV(cqkv.Options{Sync: cqkv.SyncData})},
	// Buffered in the process, as both Velocity versions are without sync.
	{"cq-kv", nosync, openCQKV(cqkv.Options{Buffered: true})},
}

func BenchmarkKVPut(b *testing.B) {
	v := value(1, 100)
	for _, s := range kvSpecs {
		b.Run(fmt.Sprintf("class=%s/engine=%s", s.class, s.name), func(b *testing.B) {
			e := s.open(b, b.TempDir())
			defer e.Close()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := e.Put(key(i), v); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
		})
	}
}

// 64 goroutines writing durably: measures group commit.
func BenchmarkKVPutParallel(b *testing.B) {
	v := value(1, 100)
	for _, s := range kvSpecs {
		if s.class == nosync {
			continue
		}
		b.Run(fmt.Sprintf("class=%s/engine=%s", s.class, s.name), func(b *testing.B) {
			e := s.open(b, b.TempDir())
			defer e.Close()
			var n atomic.Int64
			b.SetParallelism(7)
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if err := e.Put(key(int(n.Add(1))), v); err != nil {
						b.Error(err)
						return
					}
				}
			})
			b.StopTimer()
		})
	}
}

func BenchmarkKVBatch100(b *testing.B) {
	for _, s := range kvSpecs {
		b.Run(fmt.Sprintf("class=%s/engine=%s", s.class, s.name), func(b *testing.B) {
			e := s.open(b, b.TempDir())
			defer e.Close()
			bt, ok := e.(batcher)
			if !ok {
				b.Skip("no batch API")
			}
			v := value(1, 100)
			keys, vals := make([][]byte, 100), make([][]byte, 100)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for j := range keys {
					keys[j], vals[j] = key(i*100+j), v
				}
				if err := bt.Batch(keys, vals); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
		})
	}
}

// reads: one engine per implementation, preloaded without per-write sync and
// then reopened, so both serve data recovered from disk.
var readSpecs = []struct {
	name       string
	load, open func(testing.TB, string) kvEngine
}{
	{"cq-lsm", openCQLSM(false), openCQLSM(false)},
	{"cq-platform", kvSpecs[3].open, kvSpecs[3].open},
	{"vel-v1", openV1(false), openV1(false)},
	{"vel-v2", openV2(nosync), openV2(nosync)},
	{"cq-kv", openCQKV(cqkv.Options{Buffered: true}), openCQKV(cqkv.Options{})},
}

func loadKV(tb testing.TB, i, n int) kvEngine {
	dir := tb.TempDir()
	e := readSpecs[i].load(tb, dir)
	for j := 0; j < n; j++ {
		must(tb, e.Put(key(j), value(j, 100)))
	}
	must(tb, e.Close())
	return readSpecs[i].open(tb, dir)
}

func TestKVSameResults(t *testing.T) {
	const n = 5000
	for i, s := range readSpecs {
		e := loadKV(t, i, n)
		for j := 0; j < n; j++ {
			v, ok, err := e.Get(key(j))
			must(t, err)
			if !ok || !bytes.Equal(v, value(j, 100)) {
				t.Fatalf("%s: wrong value for key %d (found=%v)", s.name, j, ok)
			}
		}
		if _, ok, _ := e.Get([]byte("absent")); ok {
			t.Fatalf("%s: found absent key", s.name)
		}
		if sc, ok := e.(scanner); ok {
			c, err := sc.Scan([]byte("user:000012"))
			must(t, err)
			if c != 100 {
				t.Fatalf("%s: scan returned %d, want 100", s.name, c)
			}
		}
		must(t, e.Close())
	}
}

func BenchmarkKVRead(b *testing.B) {
	const n = 100_000
	for i, s := range readSpecs {
		var e kvEngine
		open := func(b *testing.B) {
			if e == nil {
				// b.TempDir would be removed when this sub-benchmark returns.
				e = loadKV(keepTB{b, b.Name()}, i, n)
			}
		}
		keys := make([][]byte, 4096)
		r := rand.New(rand.NewSource(7))
		for j := range keys {
			keys[j] = key(r.Intn(n))
		}
		b.Run("op=get/engine="+s.name, func(b *testing.B) {
			open(b)
			b.ReportAllocs()
			b.ResetTimer()
			for j := 0; j < b.N; j++ {
				if _, ok, err := e.Get(keys[j&4095]); err != nil || !ok {
					b.Fatal(ok, err)
				}
			}
		})
		b.Run("op=getparallel/engine="+s.name, func(b *testing.B) {
			open(b)
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				j := rand.Intn(4096)
				for pb.Next() {
					j++
					if _, ok, err := e.Get(keys[j&4095]); err != nil || !ok {
						b.Error(ok, err)
						return
					}
				}
			})
		})
		b.Run("op=miss/engine="+s.name, func(b *testing.B) {
			open(b)
			miss := []byte("user:zzzz")
			b.ResetTimer()
			for j := 0; j < b.N; j++ {
				if _, ok, _ := e.Get(miss); ok {
					b.Fatal("found")
				}
			}
		})
		b.Run("op=scan100/engine="+s.name, func(b *testing.B) {
			open(b)
			sc, ok := e.(scanner)
			if !ok {
				b.Skip("no scan API")
			}
			b.ReportAllocs()
			b.ResetTimer()
			for j := 0; j < b.N; j++ {
				if c, err := sc.Scan([]byte(fmt.Sprintf("user:%06d", j%1000))); err != nil || c != 100 {
					b.Fatal(c, err)
				}
			}
		})
		if e != nil {
			e.Close()
		}
	}
}
