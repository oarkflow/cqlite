package objectstore

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"testing"
)

func benchStore(b *testing.B) *Store { return benchStoreOpts(b, Options{}) }

func benchStoreOpts(b *testing.B, opts Options) *Store {
	b.Helper()
	s, err := Open(b.TempDir(), opts)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { s.Close() })
	if err := s.CreateBucket(context.Background(), "bench"); err != nil {
		b.Fatal(err)
	}
	return s
}

func benchData(b *testing.B, n int) []byte {
	b.Helper()
	data := make([]byte, n)
	if _, err := rand.Read(data); err != nil {
		b.Fatal(err)
	}
	return data
}

func benchmarkPut(b *testing.B, size int) { benchmarkPutOpts(b, size, Options{}) }

func benchmarkPutOpts(b *testing.B, size int, opts Options) {
	s := benchStoreOpts(b, opts)
	ctx := context.Background()
	data := benchData(b, size)
	b.SetBytes(int64(size))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Mutate a few bytes so chunk dedup does not shortcut the write.
		data[0] = byte(i)
		if size > 1 {
			data[size/2] = byte(i >> 8)
		}
		if _, err := s.PutObject(ctx, "bench", "obj", bytes.NewReader(data), int64(size), PutOptions{}); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkGet(b *testing.B, size int) {
	s := benchStore(b)
	ctx := context.Background()
	data := benchData(b, size)
	if _, err := s.PutObject(ctx, "bench", "obj", bytes.NewReader(data), int64(size), PutOptions{}); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(size))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, rc, err := s.GetObject(ctx, "bench", "obj", "", 0, -1)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, rc); err != nil {
			b.Fatal(err)
		}
		rc.Close()
	}
}

func BenchmarkPut1KB(b *testing.B) { benchmarkPut(b, 1<<10) } // inline (default)
func BenchmarkPut1KBInline(b *testing.B) {
	benchmarkPutOpts(b, 1<<10, Options{InlineBytes: 4096})
}
func BenchmarkPut1KBNoInline(b *testing.B) {
	benchmarkPutOpts(b, 1<<10, Options{InlineBytes: -1})
}
func BenchmarkPut1MB(b *testing.B)  { benchmarkPut(b, 1<<20) }
func BenchmarkPut16MB(b *testing.B) { benchmarkPut(b, 16<<20) }
func BenchmarkGet1KB(b *testing.B)  { benchmarkGet(b, 1<<10) }
func BenchmarkGet1MB(b *testing.B)  { benchmarkGet(b, 1<<20) }
func BenchmarkGet16MB(b *testing.B) { benchmarkGet(b, 16<<20) }

// BenchmarkPutDedup measures re-putting identical content (all chunks
// already stored): metadata publish only.
func BenchmarkPutDedup1MB(b *testing.B) {
	s := benchStore(b)
	ctx := context.Background()
	data := benchData(b, 1<<20)
	if _, err := s.PutObject(ctx, "bench", "obj", bytes.NewReader(data), int64(len(data)), PutOptions{}); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := s.PutObject(ctx, "bench", "obj", bytes.NewReader(data), int64(len(data)), PutOptions{}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkList10k(b *testing.B) {
	s := benchStore(b)
	ctx := context.Background()
	payload := []byte("x")
	for i := 0; i < 10000; i++ {
		key := fmt.Sprintf("dir/%05d.txt", i)
		if _, err := s.PutObject(ctx, "bench", key, bytes.NewReader(payload), 1, PutOptions{}); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := s.ListObjects(ctx, "bench", ListOptions{MaxKeys: 10000})
		if err != nil {
			b.Fatal(err)
		}
		if len(res.Objects) != 10000 {
			b.Fatalf("listed %d", len(res.Objects))
		}
	}
}
