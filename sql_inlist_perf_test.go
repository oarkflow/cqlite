package cqlite

import (
	"fmt"
	"strings"
	"testing"
)

// Benchmarks for WHERE pk IN (...) with mostly-absent values: the shape
// replication/sync loads hit. Table has 10000 rows; the list has 128 ids.

func inListSQL(ids []int64) string {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = fmt.Sprint(id)
	}
	return "SELECT id, v FROM t WHERE id IN (" + strings.Join(parts, ",") + ")"
}

func benchInList(b *testing.B, ids []int64) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 10000)
	q := inListSQL(ids)
	rows, err := d.Query(ctx, q)
	if err != nil {
		b.Fatal(err)
	}
	want := drain(rows)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, q)
		if err != nil {
			b.Fatal(err)
		}
		if n := drain(rows); n != want {
			b.Fatalf("got %d rows, want %d", n, want)
		}
	}
}

func BenchmarkInListPKAbsent128(b *testing.B) {
	ids := make([]int64, 128)
	for i := range ids {
		ids[i] = int64(100000 + i)
	}
	benchInList(b, ids)
}

func BenchmarkInListPKMixed128(b *testing.B) {
	ids := make([]int64, 128)
	for i := range ids {
		if i%2 == 0 {
			ids[i] = int64(i*37 + 1) // present (<= 10000)
		} else {
			ids[i] = int64(100000 + i) // absent
		}
	}
	benchInList(b, ids)
}

func BenchmarkInListPKParamsAbsent128(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 10000)
	ph := make([]string, 128)
	args := make([]any, 128)
	for i := range ph {
		ph[i] = "?"
		args[i] = int64(100000 + i)
	}
	q := "SELECT id, v FROM t WHERE id IN (" + strings.Join(ph, ",") + ")"
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, q, args...)
		if err != nil {
			b.Fatal(err)
		}
		if n := drain(rows); n != 0 {
			b.Fatalf("got %d rows, want 0", n)
		}
	}
}

// IN-subquery scan over 24k rows: the shard final-gather shape.
func benchInSubquery(b *testing.B, q string) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 24000)
	rows, err := d.Query(ctx, q)
	if err != nil {
		b.Fatal(err)
	}
	want := drain(rows)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, q)
		if err != nil {
			b.Fatal(err)
		}
		if n := drain(rows); n != want {
			b.Fatalf("got %d rows, want %d", n, want)
		}
	}
}

func BenchmarkInSubqueryScan24k(b *testing.B) {
	benchInSubquery(b, "SELECT id, v FROM t WHERE id IN (SELECT id FROM t WHERE grp < 50)")
}
func BenchmarkInSubqueryScanOrder24k(b *testing.B) {
	benchInSubquery(b, "SELECT id, v FROM t WHERE id IN (SELECT id FROM t WHERE grp < 50) ORDER BY id")
}
func BenchmarkInSubqueryScanStar24k(b *testing.B) {
	benchInSubquery(b, "SELECT * FROM t WHERE id IN (SELECT id FROM t WHERE grp < 50)")
}
