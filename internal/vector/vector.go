// Package vector provides float32 vector helpers and an HNSW approximate
// nearest-neighbor index. It has no dependencies outside the standard library.
package vector

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// Errors returned by this package.
var (
	ErrDimensionMismatch = errors.New("vector: dimension mismatch")
	ErrEmptyVector       = errors.New("vector: empty vector")
	ErrInvalidVector     = errors.New("vector: invalid vector")
	ErrInvalidDimension  = errors.New("vector: dimension must be positive")
)

// Metric selects the distance function used by an index. Smaller distances
// always mean "more similar", for every metric.
type Metric int

const (
	// MetricCosine is cosine distance: 1 - cosine similarity, in [0, 2].
	MetricCosine Metric = iota
	// MetricL2 is Euclidean (L2) distance.
	MetricL2
	// MetricInnerProduct is negative inner product: -dot(a, b). It is the
	// right choice for maximum-inner-product search over normalized vectors.
	MetricInnerProduct
)

func (m Metric) String() string {
	switch m {
	case MetricCosine:
		return "cosine"
	case MetricL2:
		return "l2"
	case MetricInnerProduct:
		return "inner_product"
	default:
		return fmt.Sprintf("metric(%d)", int(m))
	}
}

// ParseMetric parses "cosine", "l2"/"euclidean", or
// "inner_product"/"ip"/"dot" (case-insensitive).
func ParseMetric(s string) (Metric, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "cosine", "cos":
		return MetricCosine, nil
	case "l2", "euclidean", "euclid":
		return MetricL2, nil
	case "inner_product", "innerproduct", "ip", "dot":
		return MetricInnerProduct, nil
	default:
		return 0, fmt.Errorf("%w: unknown metric %q", ErrInvalidVector, s)
	}
}

// Validate reports whether v is a usable vector: non-empty and all finite.
func Validate(v []float32) error {
	if len(v) == 0 {
		return ErrEmptyVector
	}
	for _, x := range v {
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return fmt.Errorf("%w: non-finite component", ErrInvalidVector)
		}
	}
	return nil
}

func checkPair(a, b []float32) error {
	if len(a) == 0 || len(b) == 0 {
		return ErrEmptyVector
	}
	if len(a) != len(b) {
		return fmt.Errorf("%w: %d vs %d", ErrDimensionMismatch, len(a), len(b))
	}
	return nil
}

// Parse parses a JSON-style array of numbers, e.g. "[0.1, -2, 3e-4]".
// Surrounding whitespace is allowed; an empty array is an error.
func Parse(s string) ([]float32, error) {
	s = strings.TrimSpace(s)
	if len(s) < 2 || s[0] != '[' || s[len(s)-1] != ']' {
		return nil, fmt.Errorf("%w: expected [..] array", ErrInvalidVector)
	}
	inner := strings.TrimSpace(s[1 : len(s)-1])
	if inner == "" {
		return nil, ErrEmptyVector
	}
	parts := strings.Split(inner, ",")
	out := make([]float32, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			return nil, fmt.Errorf("%w: empty component", ErrInvalidVector)
		}
		f, err := strconv.ParseFloat(p, 32)
		if err != nil {
			return nil, fmt.Errorf("%w: %q", ErrInvalidVector, p)
		}
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, fmt.Errorf("%w: non-finite component", ErrInvalidVector)
		}
		out = append(out, float32(f))
	}
	return out, nil
}

// Format renders v as a JSON-style array that Parse can read back exactly
// (shortest round-trip float32 representation).
func Format(v []float32) string {
	var b strings.Builder
	b.Grow(len(v) * 8)
	b.WriteByte('[')
	for i, x := range v {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatFloat(float64(x), 'g', -1, 32))
	}
	b.WriteByte(']')
	return b.String()
}

// Dot returns the inner product of a and b.
func Dot(a, b []float32) (float32, error) {
	if err := checkPair(a, b); err != nil {
		return 0, err
	}
	return float32(dot64(a, b)), nil
}

func dot64(a, b []float32) float64 {
	var s float64
	for i := range a {
		s += float64(a[i]) * float64(b[i])
	}
	return s
}

// Norm returns the L2 norm of v.
func Norm(v []float32) float32 {
	return float32(math.Sqrt(dot64(v, v)))
}

// Normalize returns a unit-length copy of v. A zero vector is an error.
func Normalize(v []float32) ([]float32, error) {
	if err := Validate(v); err != nil {
		return nil, err
	}
	n := math.Sqrt(dot64(v, v))
	if n == 0 {
		return nil, fmt.Errorf("%w: zero vector has no direction", ErrInvalidVector)
	}
	out := make([]float32, len(v))
	inv := float32(1 / n)
	for i, x := range v {
		out[i] = x * inv
	}
	return out, nil
}

// CosineSimilarity returns dot(a,b)/(|a||b|) in [-1, 1].
func CosineSimilarity(a, b []float32) (float32, error) {
	if err := checkPair(a, b); err != nil {
		return 0, err
	}
	na, nb := dot64(a, a), dot64(b, b)
	if na == 0 || nb == 0 {
		return 0, fmt.Errorf("%w: cosine of zero vector", ErrInvalidVector)
	}
	s := dot64(a, b) / math.Sqrt(na*nb)
	if s > 1 {
		s = 1
	} else if s < -1 {
		s = -1
	}
	return float32(s), nil
}

// CosineDistance returns 1 - CosineSimilarity(a, b), in [0, 2].
func CosineDistance(a, b []float32) (float32, error) {
	s, err := CosineSimilarity(a, b)
	if err != nil {
		return 0, err
	}
	return 1 - s, nil
}

// L2Squared returns the squared Euclidean distance between a and b.
func L2Squared(a, b []float32) (float32, error) {
	if err := checkPair(a, b); err != nil {
		return 0, err
	}
	return float32(l2Squared64(a, b)), nil
}

func l2Squared64(a, b []float32) float64 {
	var s float64
	for i := range a {
		d := float64(a[i]) - float64(b[i])
		s += d * d
	}
	return s
}

// L2Distance returns the Euclidean distance between a and b.
func L2Distance(a, b []float32) (float32, error) {
	if err := checkPair(a, b); err != nil {
		return 0, err
	}
	return float32(math.Sqrt(l2Squared64(a, b))), nil
}

// InnerProductDistance returns -dot(a, b); smaller is more similar.
func InnerProductDistance(a, b []float32) (float32, error) {
	d, err := Dot(a, b)
	return -d, err
}

// Distance returns the distance between a and b under metric m.
func Distance(m Metric, a, b []float32) (float32, error) {
	switch m {
	case MetricCosine:
		return CosineDistance(a, b)
	case MetricL2:
		return L2Distance(a, b)
	case MetricInnerProduct:
		return InnerProductDistance(a, b)
	default:
		return 0, fmt.Errorf("%w: unknown metric %d", ErrInvalidVector, int(m))
	}
}
