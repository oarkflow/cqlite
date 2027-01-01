package badgerbench

import (
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"syscall"
	"testing"
)

func env(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return def
}

var (
	records   = env("RECORDS", 100_000)
	valueSize = env("VALUE_SIZE", 128)
)

func key(i int) []byte { return fmt.Appendf(nil, "user%012d", i) }

// value returns incompressible bytes, so Badger's compression gains nothing.
func value() []byte {
	v := make([]byte, valueSize)
	r := rand.NewChaCha8([32]byte{byte(rand.IntN(256)), byte(rand.IntN(256))})
	r.Read(v)
	return v
}

func check(b *testing.B, err error) {
	if err != nil {
		b.Helper()
		b.Fatal(err)
	}
}

func load(b *testing.B, s store, from, n int) {
	const chunk = 1000
	for at := 0; at < n; at += chunk {
		m := min(chunk, n-at)
		keys, vals := make([][]byte, m), make([][]byte, m)
		for i := range keys {
			keys[i], vals[i] = key(from+at+i), value()
		}
		check(b, s.PutBatch(keys, vals))
	}
}

func size(dir string) (bytes int64) {
	filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if info, err := d.Info(); err == nil {
				bytes += info.Sys().(*syscall.Stat_t).Blocks * 512
			}
		}
		return nil
	})
	return bytes
}

// BenchmarkKV runs with the process-crash durability level on a loaded store.
func BenchmarkKV(b *testing.B) {
	for _, e := range engines {
		b.Run(e.name, func(b *testing.B) {
			dir := b.TempDir()
			s, err := e.open(dir, false)
			check(b, err)
			defer func() { s.Close() }()
			load(b, s, 0, records)
			check(b, s.Close())
			diskMB := float64(size(dir)) / 1e6
			s, err = e.open(dir, false)
			check(b, err)

			// Close and reopen first: measures open time and on-disk size of
			// exactly the loaded dataset.
			b.Run("Reopen", func(b *testing.B) {
				for b.Loop() {
					check(b, s.Close())
					s, err = e.open(dir, false)
					check(b, err)
					if ok, err := s.Get(key(records / 2)); !ok || err != nil {
						b.Fatal("lost key", err)
					}
				}
				b.ReportMetric(diskMB, "disk-MB")
			})
			b.Run("Get", func(b *testing.B) {
				for b.Loop() {
					ok, err := s.Get(key(rand.IntN(records)))
					if !ok || err != nil {
						b.Fatal("miss", err)
					}
				}
			})
			b.Run("GetMissing", func(b *testing.B) {
				for b.Loop() {
					ok, err := s.Get(append(key(rand.IntN(records)), 'x'))
					if ok || err != nil {
						b.Fatal("unexpected hit", err)
					}
				}
			})
			b.Run("GetParallel", func(b *testing.B) {
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						if ok, err := s.Get(key(rand.IntN(records))); !ok || err != nil {
							b.Error("miss", err)
							return
						}
					}
				})
			})
			b.Run("Scan100", func(b *testing.B) {
				for b.Loop() {
					n, err := s.Scan(key(rand.IntN(records-100)), 100)
					if n != 100 || err != nil {
						b.Fatal(n, err)
					}
				}
			})
			b.Run("ScanAll", func(b *testing.B) {
				for b.Loop() {
					n, err := s.Scan(nil, 0)
					if n != records || err != nil {
						b.Fatal(n, err)
					}
				}
			})
			v := value()
			b.Run("Update", func(b *testing.B) {
				for b.Loop() {
					check(b, s.Put(key(rand.IntN(records)), v))
				}
			})
			b.Run("ReadModifyWrite", func(b *testing.B) {
				for b.Loop() {
					check(b, s.ReadModifyWrite(key(rand.IntN(records)), v))
				}
			})
			b.Run("UpdateParallel", func(b *testing.B) {
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						if err := s.Put(key(rand.IntN(records)), v); err != nil {
							b.Error(err)
							return
						}
					}
				})
			})
			b.Run("Mixed90Read10Write", func(b *testing.B) {
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						var err error
						if rand.IntN(10) == 0 {
							err = s.Put(key(rand.IntN(records)), v)
						} else {
							_, err = s.Get(key(rand.IntN(records)))
						}
						if err != nil {
							b.Error(err)
							return
						}
					}
				})
			})
			// Keys added by the write benchmarks start above the loaded range.
			var next atomic.Int64
			next.Store(int64(records))
			b.Run("Insert", func(b *testing.B) {
				for b.Loop() {
					check(b, s.Put(key(int(next.Add(1))), v))
				}
			})
			b.Run("InsertBatch100", func(b *testing.B) {
				keys, vals := make([][]byte, 100), make([][]byte, 100)
				for b.Loop() {
					for i := range keys {
						keys[i], vals[i] = key(int(next.Add(1))), v
					}
					check(b, s.PutBatch(keys, vals))
				}
			})
			b.Run("Delete", func(b *testing.B) {
				from := int(next.Add(int64(b.N))) - b.N + 1
				load(b, s, from, b.N)
				b.ResetTimer()
				for i := range b.N {
					check(b, s.Delete(key(from+i)))
				}
			})
		})
	}
}

// BenchmarkDurable syncs on every commit.
func BenchmarkDurable(b *testing.B) {
	all := append(engines[:len(engines):len(engines)], engine{"sqlite-fullfsync", openSQLiteFullFsync})
	for _, e := range all {
		b.Run(e.name, func(b *testing.B) {
			s, err := e.open(b.TempDir(), true)
			check(b, err)
			defer s.Close()
			v := value()
			var next atomic.Int64
			b.Run("Insert", func(b *testing.B) {
				for b.Loop() {
					check(b, s.Put(key(int(next.Add(1))), v))
				}
			})
			b.Run("InsertParallel", func(b *testing.B) {
				b.SetParallelism(2)
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						if err := s.Put(key(int(next.Add(1))), v); err != nil {
							b.Error(err)
							return
						}
					}
				})
			})
			b.Run("InsertBatch100", func(b *testing.B) {
				keys, vals := make([][]byte, 100), make([][]byte, 100)
				for b.Loop() {
					for i := range keys {
						keys[i], vals[i] = key(int(next.Add(1))), v
					}
					check(b, s.PutBatch(keys, vals))
				}
			})
		})
	}
}
