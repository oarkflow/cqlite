package lsm

import (
	"fmt"
	"math/rand"
	"testing"
)

func benchDB(b *testing.B, n int) *DB {
	d, err := Open(b.TempDir(), Options{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { d.Close() })
	var batch Batch
	for i := 0; i < n; i++ {
		batch.Put([]byte(fmt.Sprintf("key-%09d", i)), []byte(fmt.Sprintf("value-%09d-0123456789abcdef0123456789abcdef", i)))
		if batch.Len() == 1000 {
			d.Write(&batch)
			batch = Batch{}
		}
	}
	d.Write(&batch)
	d.Flush()
	return d
}

func BenchmarkPutSequential(b *testing.B) {
	d, _ := Open(b.TempDir(), Options{})
	defer d.Close()
	val := []byte("value-0123456789abcdef0123456789abcdef")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.Put([]byte(fmt.Sprintf("key-%012d", i)), val)
	}
}

func BenchmarkPutRandom(b *testing.B) {
	d, _ := Open(b.TempDir(), Options{})
	defer d.Close()
	rnd := rand.New(rand.NewSource(1))
	val := []byte("value-0123456789abcdef0123456789abcdef")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.Put([]byte(fmt.Sprintf("key-%012d", rnd.Intn(1<<30))), val)
	}
}

func BenchmarkPutBatch1000(b *testing.B) {
	d, _ := Open(b.TempDir(), Options{})
	defer d.Close()
	val := []byte("value-0123456789abcdef0123456789abcdef")
	b.ResetTimer()
	n := 0
	for i := 0; i < b.N; i++ {
		var batch Batch
		for k := 0; k < 1000; k++ {
			n++
			batch.Put([]byte(fmt.Sprintf("key-%012d", n)), val)
		}
		d.Write(&batch)
	}
	b.ReportMetric(float64(b.N*1000)/b.Elapsed().Seconds(), "puts/s")
}

func BenchmarkGetHit(b *testing.B) {
	const n = 300000
	d := benchDB(b, n)
	rnd := rand.New(rand.NewSource(2))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok, _ := d.Get([]byte(fmt.Sprintf("key-%09d", rnd.Intn(n)))); !ok {
			b.Fatal("missing")
		}
	}
}

func BenchmarkGetMiss(b *testing.B) {
	d := benchDB(b, 300000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.Get([]byte(fmt.Sprintf("absent-%09d", i)))
	}
	b.ReportMetric(float64(d.Stats().BloomSkips)/float64(b.N), "bloom-skips/op")
}

func BenchmarkScan1000(b *testing.B) {
	const n = 300000
	d := benchDB(b, n)
	rnd := rand.New(rand.NewSource(3))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lo := rnd.Intn(n - 1000)
		it := d.NewIterator([]byte(fmt.Sprintf("key-%09d", lo)), []byte(fmt.Sprintf("key-%09d", lo+1000)))
		c := 0
		for it.Next() {
			c++
		}
		it.Close()
		if c != 1000 {
			b.Fatalf("scanned %d", c)
		}
	}
}
