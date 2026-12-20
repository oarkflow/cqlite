package bloom

import (
	"errors"
	"fmt"
	"testing"
)

func TestNoFalseNegativesAndFPRate(t *testing.T) {
	const n = 10000
	f, err := New(n, 0.01)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		f.AddString(fmt.Sprintf("item-%d", i))
	}
	for i := 0; i < n; i++ {
		if !f.TestString(fmt.Sprintf("item-%d", i)) {
			t.Fatalf("false negative for item-%d", i)
		}
	}
	falsePositives := 0
	for i := 0; i < n; i++ {
		if f.TestString(fmt.Sprintf("absent-%d", i)) {
			falsePositives++
		}
	}
	rate := float64(falsePositives) / n
	t.Logf("false positive rate = %.4f (target 0.01), m=%d k=%d fill=%.3f",
		rate, f.NumBits(), f.NumHashes(), f.FillRatio())
	if rate > 0.02 {
		t.Fatalf("FP rate %.4f too high for 0.01 target", rate)
	}
	est := f.EstimateCount()
	t.Logf("estimated count = %d (actual %d)", est, n)
	if est < n*85/100 || est > n*115/100 {
		t.Fatalf("EstimateCount = %d, want within 15%% of %d", est, n)
	}
}

func TestMarshalRoundTrip(t *testing.T) {
	f, err := New(1000, 0.001)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 500; i++ {
		f.AddString(fmt.Sprintf("key/%d", i))
	}
	data, err := f.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	g, err := Unmarshal(data)
	if err != nil {
		t.Fatal(err)
	}
	if g.NumBits() != f.NumBits() || g.NumHashes() != f.NumHashes() || g.Added() != f.Added() {
		t.Fatal("metadata mismatch after round trip")
	}
	for i := 0; i < 500; i++ {
		if !g.TestString(fmt.Sprintf("key/%d", i)) {
			t.Fatalf("lost key/%d after round trip", i)
		}
	}
	// UnmarshalBinary into a zero Filter.
	var h Filter
	if err := h.UnmarshalBinary(data); err != nil {
		t.Fatal(err)
	}
	if !h.TestString("key/42") {
		t.Fatal("zero-value UnmarshalBinary lost data")
	}
	// Corrupt inputs.
	for _, bad := range [][]byte{
		nil,
		[]byte("XXXX"),
		data[:len(data)-1],
		append(append([]byte{}, data...), 0),
	} {
		if _, err := Unmarshal(bad); !errors.Is(err, ErrCorruptData) {
			t.Errorf("Unmarshal(corrupt) err = %v", err)
		}
	}
	tampered := append([]byte{}, data...)
	tampered[4] = 99 // version
	if _, err := Unmarshal(tampered); !errors.Is(err, ErrCorruptData) {
		t.Errorf("Unmarshal(bad version) err = %v", err)
	}
}

func TestUnionIntersect(t *testing.T) {
	a, _ := New(1000, 0.01)
	b, _ := New(1000, 0.01)
	for i := 0; i < 500; i++ {
		a.AddString(fmt.Sprintf("a-%d", i))
		b.AddString(fmt.Sprintf("b-%d", i))
	}
	// Shared items.
	for i := 0; i < 100; i++ {
		a.AddString(fmt.Sprintf("shared-%d", i))
		b.AddString(fmt.Sprintf("shared-%d", i))
	}
	union, err := a.Union(b)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 500; i++ {
		if !union.TestString(fmt.Sprintf("a-%d", i)) || !union.TestString(fmt.Sprintf("b-%d", i)) {
			t.Fatalf("union missing item %d", i)
		}
	}
	if est := union.EstimateCount(); est < 900 || est > 1300 {
		t.Errorf("union EstimateCount = %d, want ~1100", est)
	}
	inter, err := a.Intersect(b)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		if !inter.TestString(fmt.Sprintf("shared-%d", i)) {
			t.Fatalf("intersect false negative shared-%d", i)
		}
	}
	// Inputs unmodified: a still lacks b-only items (probabilistically;
	// check the estimate did not grow to union size).
	if est := a.EstimateCount(); est > 750 {
		t.Errorf("a modified by Union: estimate %d", est)
	}
	// Incompatible filters.
	c, _ := New(5000, 0.01)
	if _, err := a.Union(c); !errors.Is(err, ErrIncompatible) {
		t.Errorf("Union incompatible err = %v", err)
	}
	if _, err := a.Intersect(c); !errors.Is(err, ErrIncompatible) {
		t.Errorf("Intersect incompatible err = %v", err)
	}
	// Self-union must not deadlock.
	if _, err := a.Union(a); err != nil {
		t.Fatal(err)
	}
}

func TestInvalidParams(t *testing.T) {
	for _, tc := range []struct {
		n  int
		fp float64
	}{{0, 0.01}, {-1, 0.01}, {100, 0}, {100, 1}, {100, -0.5}, {100, 1.5}} {
		if _, err := New(tc.n, tc.fp); !errors.Is(err, ErrInvalidParams) {
			t.Errorf("New(%d, %v) err = %v", tc.n, tc.fp, err)
		}
	}
	if _, err := NewWithParams(0, 3); err == nil {
		t.Error("NewWithParams(0,3) should error")
	}
	if _, err := NewWithParams(1024, 0); err == nil {
		t.Error("NewWithParams(1024,0) should error")
	}
	// Empty filter: nothing tests positive, estimate is zero.
	f, _ := New(100, 0.01)
	if f.TestString("anything") || f.EstimateCount() != 0 || f.FillRatio() != 0 {
		t.Error("empty filter should be all-negative")
	}
}
