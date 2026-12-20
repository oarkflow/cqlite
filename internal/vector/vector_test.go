package vector

import (
	"errors"
	"math"
	"math/rand"
	"sort"
	"sync"
	"testing"
)

func TestParseFormatRoundTrip(t *testing.T) {
	v, err := Parse("[0.1, -2, 3e-4, 1]")
	if err != nil {
		t.Fatal(err)
	}
	if len(v) != 4 || v[1] != -2 || v[3] != 1 {
		t.Fatalf("parsed %v", v)
	}
	back, err := Parse(Format(v))
	if err != nil {
		t.Fatal(err)
	}
	for i := range v {
		if back[i] != v[i] {
			t.Fatalf("round trip %v -> %v", v, back)
		}
	}
	for _, bad := range []string{"", "[]", "[1,]", "[a]", "1,2", "[NaN]", "[+Inf]"} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("Parse(%q) succeeded, want error", bad)
		}
	}
}

func TestDistances(t *testing.T) {
	a := []float32{1, 0}
	b := []float32{0, 1}
	if d, _ := CosineDistance(a, b); math.Abs(float64(d-1)) > 1e-6 {
		t.Errorf("cosine orthogonal = %v, want 1", d)
	}
	if d, _ := CosineDistance(a, a); d != 0 {
		t.Errorf("cosine identical = %v, want 0", d)
	}
	if d, _ := L2Distance([]float32{0, 0}, []float32{3, 4}); d != 5 {
		t.Errorf("l2 = %v, want 5", d)
	}
	if d, _ := Dot([]float32{1, 2}, []float32{3, 4}); d != 11 {
		t.Errorf("dot = %v, want 11", d)
	}
	if d, _ := InnerProductDistance([]float32{1, 2}, []float32{3, 4}); d != -11 {
		t.Errorf("ip distance = %v, want -11", d)
	}
	if _, err := Dot([]float32{1}, []float32{1, 2}); !errors.Is(err, ErrDimensionMismatch) {
		t.Errorf("dim mismatch err = %v", err)
	}
	if _, err := CosineDistance([]float32{0, 0}, a); err == nil {
		t.Error("cosine of zero vector should error")
	}
}

func bruteForce(data map[int64][]float32, query []float32, k int, metric Metric) []Result {
	var all []Result
	for id, v := range data {
		d, err := Distance(metric, query, v)
		if err != nil {
			panic(err)
		}
		all = append(all, Result{ID: id, Distance: d})
	}
	sort.Slice(all, func(i, j int) bool { return all[i].Distance < all[j].Distance })
	return all[:k]
}

func TestHNSWRecall(t *testing.T) {
	const n, dim, k, queries = 2000, 32, 10, 50
	rng := rand.New(rand.NewSource(42))
	idx, err := NewHNSW(dim, Options{Metric: MetricCosine, M: 16, EfConstruction: 200, Seed: 7})
	if err != nil {
		t.Fatal(err)
	}
	data := make(map[int64][]float32, n)
	for i := 0; i < n; i++ {
		v := make([]float32, dim)
		for j := range v {
			v[j] = float32(rng.NormFloat64())
		}
		data[int64(i)] = v
		if err := idx.Insert(int64(i), v); err != nil {
			t.Fatal(err)
		}
	}
	if idx.Len() != n {
		t.Fatalf("Len = %d, want %d", idx.Len(), n)
	}
	totalRecall := 0.0
	for q := 0; q < queries; q++ {
		query := make([]float32, dim)
		for j := range query {
			query[j] = float32(rng.NormFloat64())
		}
		want := bruteForce(data, query, k, MetricCosine)
		wantSet := make(map[int64]bool, k)
		for _, r := range want {
			wantSet[r.ID] = true
		}
		got, err := idx.Search(query, k, 64)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != k {
			t.Fatalf("Search returned %d, want %d", len(got), k)
		}
		hits := 0
		for _, r := range got {
			if wantSet[r.ID] {
				hits++
			}
		}
		totalRecall += float64(hits) / k
		// Results must be sorted nearest-first.
		for i := 1; i < len(got); i++ {
			if got[i].Distance < got[i-1].Distance {
				t.Fatalf("results not sorted: %v", got)
			}
		}
	}
	recall := totalRecall / queries
	t.Logf("recall@%d = %.3f", k, recall)
	if recall < 0.9 {
		t.Fatalf("recall@%d = %.3f, want >= 0.9", k, recall)
	}
}

func TestHNSWL2AndInnerProduct(t *testing.T) {
	for _, metric := range []Metric{MetricL2, MetricInnerProduct} {
		idx, err := NewHNSW(2, Options{Metric: metric, Seed: 3})
		if err != nil {
			t.Fatal(err)
		}
		points := map[int64][]float32{1: {0, 0}, 2: {1, 0}, 3: {5, 5}, 4: {0, 2}}
		for id, v := range points {
			if err := idx.Insert(id, v); err != nil {
				t.Fatal(err)
			}
		}
		got, err := idx.Search([]float32{0, 0}, 2, 16)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 2 {
			t.Fatalf("metric %v: got %v", metric, got)
		}
		if metric == MetricL2 && got[0].ID != 1 {
			t.Errorf("L2 nearest = %d, want 1", got[0].ID)
		}
	}
}

func TestHNSWDeleteAndReplace(t *testing.T) {
	idx, _ := NewHNSW(2, Options{Metric: MetricL2, Seed: 1})
	for i := int64(0); i < 100; i++ {
		if err := idx.Insert(i, []float32{float32(i), 0}); err != nil {
			t.Fatal(err)
		}
	}
	if !idx.Delete(0) || idx.Delete(0) || idx.Delete(9999) {
		t.Fatal("Delete return values wrong")
	}
	if idx.Len() != 99 {
		t.Fatalf("Len after delete = %d", idx.Len())
	}
	got, err := idx.Search([]float32{0, 0}, 5, 32)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range got {
		if r.ID == 0 {
			t.Fatal("deleted id returned")
		}
	}
	// Revive with a new vector; replace a live one.
	if err := idx.Insert(0, []float32{0, 0}); err != nil {
		t.Fatal(err)
	}
	if idx.Len() != 100 {
		t.Fatalf("Len after revive = %d", idx.Len())
	}
	got, _ = idx.Search([]float32{0, 0}, 1, 32)
	if len(got) != 1 || got[0].ID != 0 {
		t.Fatalf("nearest after revive = %v", got)
	}
}

func TestHNSWDimensionMismatch(t *testing.T) {
	if _, err := NewHNSW(0, Options{}); !errors.Is(err, ErrInvalidDimension) {
		t.Errorf("NewHNSW(0) err = %v", err)
	}
	idx, _ := NewHNSW(3, Options{})
	if err := idx.Insert(1, []float32{1, 2}); !errors.Is(err, ErrDimensionMismatch) {
		t.Errorf("Insert dim err = %v", err)
	}
	if err := idx.Insert(1, []float32{1, 2, float32(math.NaN())}); err == nil {
		t.Error("Insert NaN should error")
	}
	if err := idx.Insert(1, []float32{0, 0, 0}); err == nil {
		t.Error("Insert zero vector into cosine index should error")
	}
	if _, err := idx.Search([]float32{1}, 5, 10); !errors.Is(err, ErrDimensionMismatch) {
		t.Errorf("Search dim err = %v", err)
	}
	// Empty index search is not an error.
	got, err := idx.Search([]float32{1, 0, 0}, 5, 10)
	if err != nil || len(got) != 0 {
		t.Errorf("empty search = %v, %v", got, err)
	}
}

func TestHNSWDeterministicSeed(t *testing.T) {
	build := func() []Result {
		rng := rand.New(rand.NewSource(9))
		idx, _ := NewHNSW(8, Options{Seed: 123})
		for i := 0; i < 500; i++ {
			v := make([]float32, 8)
			for j := range v {
				v[j] = float32(rng.NormFloat64())
			}
			_ = idx.Insert(int64(i), v)
		}
		got, _ := idx.Search([]float32{1, 0, 0, 0, 0, 0, 0, 0}, 10, 64)
		return got
	}
	a, b := build(), build()
	if len(a) != len(b) {
		t.Fatal("length mismatch")
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("nondeterministic: %v vs %v", a, b)
		}
	}
}

func TestHNSWConcurrentSearch(t *testing.T) {
	idx, _ := NewHNSW(4, Options{Seed: 5})
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 200; i++ {
		v := []float32{float32(rng.NormFloat64()), float32(rng.NormFloat64()),
			float32(rng.NormFloat64()), float32(rng.NormFloat64())}
		_ = idx.Insert(int64(i), v)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				if _, err := idx.Search([]float32{1, 0, 0, 0}, 5, 32); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
}
