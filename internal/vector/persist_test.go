package vector

import (
	"bytes"
	"errors"
	"math"
	"math/rand"
	"reflect"
	"testing"
)

func TestSaveLoad(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	random := func() []float32 {
		v := make([]float32, 37)
		for i := range v {
			v[i] = float32(rng.NormFloat64())
		}
		return v
	}
	h, _ := NewHNSW(37, Options{})
	for i := range int64(500) {
		if err := h.Insert(i*3, random()); err != nil {
			t.Fatal(err)
		}
	}
	h.Delete(9)
	var b bytes.Buffer
	if err := h.Save(&b); err != nil {
		t.Fatal(err)
	}
	got, err := Load(bytes.NewReader(b.Bytes()))
	if err != nil || got.Len() != h.Len() {
		t.Fatal(err)
	}
	for range 20 {
		q := random()
		a, _ := h.Search(q, 5, 0)
		c, _ := got.Search(q, 5, 0)
		if !reflect.DeepEqual(a, c) {
			t.Fatalf("results differ: %v %v", a, c)
		}
	}
	for _, cut := range []int{0, 7, 60, b.Len() / 2, b.Len() - 1} {
		if _, err := Load(bytes.NewReader(b.Bytes()[:cut])); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("truncated at %d: %v", cut, err)
		}
	}
	bad := bytes.Clone(b.Bytes())
	bad[len(bad)/2] ^= 1
	if _, err := Load(bytes.NewReader(bad)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("flipped bit: %v", err)
	}
}

func TestDot32MatchesScalar(t *testing.T) {
	rng := rand.New(rand.NewSource(5))
	for n := range 70 {
		a, b := make([]float32, n), make([]float32, n)
		var want float64
		for i := range a {
			a[i], b[i] = float32(rng.NormFloat64()), float32(rng.NormFloat64())
			want += float64(a[i]) * float64(b[i])
		}
		if got := dot32(a, b); math.Abs(float64(got)-want) > 1e-4 {
			t.Fatalf("len %d: %v, want %v", n, got, want)
		}
	}
}
