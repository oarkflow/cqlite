package benchmark

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"testing"

	db "github.com/oarkflow/cqlite"
)

// BenchmarkV2Features measures the v2 additions: encryption/compression
// overhead on writes, HNSW vector search vs brute-force SQL scan, and
// backup throughput.
func BenchmarkV2Features(b *testing.B) {
	b.Run("insert_plain", func(b *testing.B) { benchV2Insert(b, db.Options{SyncPolicy: db.SyncOff}) })
	b.Run("insert_encrypted", func(b *testing.B) {
		benchV2Insert(b, db.Options{SyncPolicy: db.SyncOff, EncryptionKey: make([]byte, 32)})
	})
	b.Run("insert_compressed", func(b *testing.B) {
		benchV2Insert(b, db.Options{SyncPolicy: db.SyncOff, Compression: db.CompressionFlate})
	})
	b.Run("vector_hnsw_search", benchV2VectorHNSW)
	b.Run("vector_sql_scan", benchV2VectorSQLScan)
	b.Run("backup_10k_rows", benchV2Backup)
}

func benchV2Insert(b *testing.B, opts db.Options) {
	ctx := context.Background()
	d, err := db.Open(filepath.Join(b.TempDir(), "db"), opts)
	if err != nil {
		b.Fatal(err)
	}
	defer d.Close()
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		b.Fatal(err)
	}
	payload := strings.Repeat("payload-", 32)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := d.Exec(ctx, `INSERT INTO t VALUES (?, ?)`, int64(i+1), payload); err != nil {
			b.Fatal(err)
		}
	}
}

func seedVectors(b *testing.B) (*db.DB, []float32) {
	b.Helper()
	ctx := context.Background()
	d, err := db.Open(filepath.Join(b.TempDir(), "db"), db.Options{SyncPolicy: db.SyncOff})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := d.Exec(ctx, `CREATE TABLE docs (id INTEGER PRIMARY KEY, emb TEXT)`); err != nil {
		b.Fatal(err)
	}
	rng := rand.New(rand.NewSource(42))
	tx, err := d.Begin(ctx, db.TxOptions{})
	if err != nil {
		b.Fatal(err)
	}
	for i := 1; i <= 10000; i++ {
		parts := make([]string, 32)
		for j := range parts {
			parts[j] = fmt.Sprintf("%.4f", rng.NormFloat64())
		}
		if _, err := tx.Exec(ctx, `INSERT INTO docs VALUES (?, ?)`, int64(i), "["+strings.Join(parts, ",")+"]"); err != nil {
			b.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
	query := make([]float32, 32)
	for j := range query {
		query[j] = float32(rng.NormFloat64())
	}
	return d, query
}

func benchV2VectorHNSW(b *testing.B) {
	ctx := context.Background()
	d, query := seedVectors(b)
	defer d.Close()
	if err := d.BuildVectorIndex(ctx, "docs_emb", "docs", "emb", "cosine"); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		hits, err := d.SearchVector("docs_emb", query, 10)
		if err != nil || len(hits) != 10 {
			b.Fatalf("hits=%v err=%v", hits, err)
		}
	}
}

func benchV2VectorSQLScan(b *testing.B) {
	ctx := context.Background()
	d, query := seedVectors(b)
	defer d.Close()
	parts := make([]string, len(query))
	for j, v := range query {
		parts[j] = fmt.Sprintf("%.4f", v)
	}
	q := "[" + strings.Join(parts, ",") + "]"
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx,
			`SELECT id FROM docs ORDER BY vector_distance_cosine(emb, ?) LIMIT 10`, q)
		if err != nil {
			b.Fatal(err)
		}
		n := 0
		for {
			_, ok := rows.Next()
			if !ok {
				break
			}
			n++
		}
		if n != 10 {
			b.Fatalf("rows=%d", n)
		}
	}
}

func benchV2Backup(b *testing.B) {
	ctx := context.Background()
	d, _ := seedVectors(b)
	defer d.Close()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dest := filepath.Join(b.TempDir(), fmt.Sprintf("backup-%d.cqb", i))
		if err := d.Backup(ctx, dest); err != nil {
			b.Fatal(err)
		}
	}
}
