package btree

import (
	"fmt"
	"testing"
)

// BenchmarkDelete100k guards the former O(N) rebuild-on-every-delete path.
// Tree construction is outside the timer so the result measures deletes.
func BenchmarkDelete100k(b *testing.B) {
	const n = 100_000
	b.ReportAllocs()
	for run := 0; run < b.N; run++ {
		b.StopTimer()
		tree := New()
		keys := make([][]byte, n)
		for i := 0; i < n; i++ {
			keys[i] = []byte(fmt.Sprintf("%08d", i))
			tree.Put(keys[i], []byte("v"))
		}
		b.StartTimer()
		for i := 0; i < n; i++ {
			if !tree.Delete(keys[i]) {
				b.Fatalf("delete %d failed", i)
			}
		}
	}
	b.ReportMetric(float64(n), "deletes/run")
}
