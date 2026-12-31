package velocitybench

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"testing"

	"github.com/oarkflow/cqlite/objectstore"
	"github.com/oarkflow/velocity/v2/api"
)

type objEngine interface {
	Put(key string, data []byte) error
	Get(key string) ([]byte, error)
	List(prefix string) (int, error)
	Close()
}

type cqObj struct{ s *objectstore.Store }

func (e cqObj) Put(k string, data []byte) error {
	_, err := e.s.PutObject(ctx, "bench", k, bytes.NewReader(data), int64(len(data)), objectstore.PutOptions{})
	return err
}
func (e cqObj) Get(k string) ([]byte, error) {
	_, data, err := e.s.GetObjectBytes(ctx, "bench", k, "")
	return data, err
}
func (e cqObj) List(prefix string) (int, error) {
	r, err := e.s.ListObjects(ctx, "bench", objectstore.ListOptions{Prefix: prefix, MaxKeys: 10000})
	return len(r.Objects), err
}
func (e cqObj) Close() { e.s.Close() }

type velObj struct {
	s    api.ObjectService
	stop func() error
}

func (e velObj) Put(k string, data []byte) error {
	_, err := e.s.PutObject(ctx, "bench", k, bytes.NewReader(data), api.ObjectMeta{})
	return err
}
func (e velObj) Get(k string) ([]byte, error) {
	rc, _, err := e.s.GetObject(ctx, "bench", k, "")
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return io.ReadAll(rc)
}
func (e velObj) List(prefix string) (int, error) {
	l, err := e.s.ListObjects(ctx, "bench", prefix)
	return len(l), err
}
func (e velObj) Close() { e.stop() }

var objSpecs = []struct {
	name, class string
	open        func(tb testing.TB, dir string) objEngine
}{
	// Sync: chunk files use F_FULLFSYNC; the metadata commit uses fdatasync.
	{"cqlite-sync", powerloss, openCQObj(true)},
	{"vel-v2", powerloss, openVelObj(powerloss)},
	{"vel-v2", fsync, openVelObj(fsync)},
}

func openCQObj(sync bool) func(testing.TB, string) objEngine {
	return func(tb testing.TB, dir string) objEngine {
		// CacheBytes -1: no chunk cache, so reads come from storage.
		s, err := objectstore.Open(dir, objectstore.Options{Sync: sync, CacheBytes: -1})
		must(tb, err)
		err = s.CreateBucket(ctx, "bench")
		must(tb, err)
		return cqObj{s}
	}
}

func openVelObj(class string) func(testing.TB, string) objEngine {
	return func(tb testing.TB, dir string) objEngine {
		k := bootV2(tb, dir, class, "object")
		s := lookup[api.ObjectService](tb, k, "object")
		must(tb, s.CreateBucket(ctx, "bench"))
		return velObj{s, func() error { return k.Shutdown(ctx) }}
	}
}

var sizes = []struct {
	name string
	n    int
}{{"1KB", 1 << 10}, {"64KB", 64 << 10}, {"1MB", 1 << 20}, {"16MB", 16 << 20}}

// stamp makes every chunk of data unique so deduplication cannot skip work.
func stamp(data []byte, n int) {
	for off := 0; off < len(data); off += 64 << 10 {
		binary.LittleEndian.PutUint64(data[off:], uint64(n)<<20|uint64(off>>10))
	}
}

func TestObjectSameResults(t *testing.T) {
	for _, s := range objSpecs {
		e := s.open(t, t.TempDir())
		for i, sz := range sizes {
			data := value(i, sz.n)
			must(t, e.Put("o/"+sz.name, data))
			got, err := e.Get("o/" + sz.name)
			must(t, err)
			if !bytes.Equal(got, data) {
				t.Fatalf("%s: %s read back differs", s.name, sz.name)
			}
		}
		n, err := e.List("o/")
		must(t, err)
		if n != len(sizes) {
			t.Fatalf("%s: listed %d", s.name, n)
		}
		e.Close()
	}
}

func BenchmarkObjectPut(b *testing.B) {
	for _, sz := range sizes {
		for _, s := range objSpecs {
			b.Run(fmt.Sprintf("size=%s/class=%s/engine=%s", sz.name, s.class, s.name), func(b *testing.B) {
				e := s.open(b, b.TempDir())
				defer e.Close()
				data := value(1, sz.n)
				b.SetBytes(int64(sz.n))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					stamp(data, i)
					if err := e.Put(fmt.Sprintf("k%08d", i), data); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
			})
		}
	}
}

func BenchmarkObjectGet(b *testing.B) {
	for _, sz := range sizes {
		for _, s := range []int{0, 2} {
			spec := objSpecs[s]
			b.Run("size="+sz.name+"/engine="+spec.name, func(b *testing.B) {
				e := spec.open(b, b.TempDir())
				defer e.Close()
				data := value(1, sz.n)
				must(b, e.Put("k", data))
				b.SetBytes(int64(sz.n))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					got, err := e.Get("k")
					if err != nil || len(got) != sz.n {
						b.Fatal(len(got), err)
					}
				}
				b.StopTimer()
			})
		}
	}
}

func BenchmarkObjectList1000(b *testing.B) {
	for _, s := range []int{0, 2} {
		spec := objSpecs[s]
		b.Run("engine="+spec.name, func(b *testing.B) {
			e := spec.open(b, b.TempDir())
			defer e.Close()
			for i := 0; i < 1000; i++ {
				must(b, e.Put(fmt.Sprintf("p/%06d", i), []byte("x")))
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if n, err := e.List("p/"); err != nil || n != 1000 {
					b.Fatal(n, err)
				}
			}
			b.StopTimer()
		})
	}
}
