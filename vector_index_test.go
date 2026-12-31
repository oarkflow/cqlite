package cqlite_test

import (
	"context"
	"path/filepath"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
)

func TestVectorIndexUpdateAndReload(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := cqlite.Open(filepath.Join(dir, "v.cq"), cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for _, q := range []string{
		"CREATE TABLE v (id INTEGER PRIMARY KEY, emb TEXT)",
		"INSERT INTO v VALUES (1, '[1,0,0]'), (2, '[0,1,0]'), (3, NULL)",
	} {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.BuildVectorIndexWith(ctx, "ix", "v", "emb", cqlite.VectorOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := d.UpsertVector("ix", 4, []float32{0, 0, 1}); err != nil {
		t.Fatal(err)
	}
	if err := d.DeleteVector("ix", 1); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "ix.hnsw")
	for range 2 { // saving over an existing file works
		if err := d.SaveVectorIndex("ix", path); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.LoadVectorIndex("again", path); err != nil {
		t.Fatal(err)
	}
	hits, err := d.SearchVector("again", []float32{0.1, 0, 1}, 3)
	if err != nil || len(hits) != 2 || hits[0].RowID != 4 || hits[1].RowID != 2 {
		t.Fatalf("hits %v %v", hits, err)
	}
	if files, _ := filepath.Glob(filepath.Join(dir, ".vector-*")); len(files) != 0 {
		t.Fatalf("temporary files left: %v", files)
	}
}
