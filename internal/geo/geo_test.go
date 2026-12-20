package geo

import (
	"math"
	"math/rand"
	"sort"
	"testing"
)

func TestHaversine(t *testing.T) {
	// Kathmandu -> Pokhara is roughly 142 km.
	ktm := Point{Lat: 27.7172, Lon: 85.3240}
	pkr := Point{Lat: 28.2096, Lon: 83.9856}
	d := HaversineMeters(ktm, pkr)
	if d < 135_000 || d > 150_000 {
		t.Errorf("Kathmandu-Pokhara = %.0f m, want ~142 km", d)
	}
	if d := HaversineMeters(ktm, ktm); d != 0 {
		t.Errorf("self distance = %v", d)
	}
	// One degree of latitude ~ 111.2 km.
	d = HaversineMeters(Point{0, 0}, Point{1, 0})
	if math.Abs(d-111195) > 500 {
		t.Errorf("1 degree lat = %.0f m", d)
	}
}

func TestPointInPolygon(t *testing.T) {
	square := []Point{{0, 0}, {0, 10}, {10, 10}, {10, 0}}
	cases := []struct {
		p    Point
		want bool
	}{
		{Point{5, 5}, true},
		{Point{15, 5}, false},
		{Point{-1, 5}, false},
		{Point{0, 5}, true},   // on edge
		{Point{0, 0}, true},   // vertex
		{Point{10, 10}, true}, // vertex
		{Point{5, 15}, false},
	}
	for _, c := range cases {
		if got := PointInPolygon(c.p, square); got != c.want {
			t.Errorf("PointInPolygon(%v) = %v, want %v", c.p, got, c.want)
		}
	}
	// Closed ring form and a concave polygon.
	closed := append(append([]Point{}, square...), square[0])
	if !PointInPolygon(Point{5, 5}, closed) {
		t.Error("closed ring should contain center")
	}
	concave := []Point{{0, 0}, {0, 10}, {5, 5}, {10, 10}, {10, 0}}
	if PointInPolygon(Point{5, 8}, concave) {
		t.Error("notch point should be outside concave polygon")
	}
	if !PointInPolygon(Point{2, 5}, concave) {
		t.Error("lower point should be inside concave polygon")
	}
	if PointInPolygon(Point{0, 0}, []Point{{0, 0}, {1, 1}}) {
		t.Error("degenerate polygon contains nothing")
	}
}

func TestBBox(t *testing.T) {
	b := BBox{MinLat: 0, MinLon: 0, MaxLat: 10, MaxLon: 20}
	if !b.Valid() || b.Area() != 200 {
		t.Fatal("bbox basics")
	}
	if !b.ContainsPoint(Point{10, 20}) || b.ContainsPoint(Point{11, 0}) {
		t.Error("ContainsPoint")
	}
	if !b.Intersects(BBox{10, 20, 30, 30}) || b.Intersects(BBox{11, 0, 12, 1}) {
		t.Error("Intersects")
	}
	if got := b.Expand(BBox{-5, 5, 5, 25}); got != (BBox{-5, 0, 10, 25}) {
		t.Errorf("Expand = %+v", got)
	}
	if (BBox{5, 0, 4, 1}).Valid() || (BBox{0, 0, 91, 1}).Valid() {
		t.Error("invalid boxes reported valid")
	}
}

func randomBox(rng *rand.Rand) BBox {
	lat := -80 + rng.Float64()*160
	lon := -170 + rng.Float64()*340
	h := rng.Float64() * 5
	w := rng.Float64() * 5
	return BBox{MinLat: lat, MinLon: lon, MaxLat: math.Min(90, lat+h), MaxLon: math.Min(180, lon+w)}
}

func TestRTreeVsBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	tree, err := NewRTree(Options{MaxEntries: 8})
	if err != nil {
		t.Fatal(err)
	}
	data := make(map[int64]BBox)
	const n = 3000
	for i := 0; i < n; i++ {
		box := randomBox(rng)
		data[int64(i)] = box
		if err := tree.Insert(int64(i), box); err != nil {
			t.Fatal(err)
		}
	}
	if tree.Len() != n {
		t.Fatalf("Len = %d", tree.Len())
	}
	checkSearch := func() {
		for q := 0; q < 100; q++ {
			query := randomBox(rng)
			got, err := tree.Search(query)
			if err != nil {
				t.Fatal(err)
			}
			var want []int64
			for id, box := range data {
				if box.Intersects(query) {
					want = append(want, id)
				}
			}
			sort.Slice(want, func(i, j int) bool { return want[i] < want[j] })
			if len(got) != len(want) {
				t.Fatalf("search %v: got %d ids, want %d", query, len(got), len(want))
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("search %v mismatch at %d: %d vs %d", query, i, got[i], want[i])
				}
			}
		}
	}
	checkSearch()

	// Delete half, verify again.
	for i := int64(0); i < n; i += 2 {
		if !tree.Delete(i) {
			t.Fatalf("Delete(%d) = false", i)
		}
		delete(data, i)
	}
	if tree.Delete(0) {
		t.Fatal("double delete reported true")
	}
	if tree.Len() != len(data) {
		t.Fatalf("Len after deletes = %d, want %d", tree.Len(), len(data))
	}
	checkSearch()

	// Replace an existing ID's box.
	replacement := BBox{MinLat: 0, MinLon: 0, MaxLat: 1, MaxLon: 1}
	if err := tree.Insert(1, replacement); err != nil {
		t.Fatal(err)
	}
	data[1] = replacement
	if tree.Len() != len(data) {
		t.Fatalf("Len after replace = %d", tree.Len())
	}
	checkSearch()
}

func TestRTreeNearestVsBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	tree, _ := NewRTree(Options{})
	data := make(map[int64]BBox)
	for i := 0; i < 2000; i++ {
		lat := -60 + rng.Float64()*120
		lon := -170 + rng.Float64()*340
		box := PointBBox(Point{Lat: lat, Lon: lon})
		data[int64(i)] = box
		if err := tree.Insert(int64(i), box); err != nil {
			t.Fatal(err)
		}
	}
	for q := 0; q < 50; q++ {
		p := Point{Lat: -60 + rng.Float64()*120, Lon: -170 + rng.Float64()*340}
		const k = 10
		got, err := tree.Nearest(p, k)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != k {
			t.Fatalf("Nearest returned %d", len(got))
		}
		var want []NearestResult
		for id, box := range data {
			want = append(want, NearestResult{ID: id, DistanceMeters: box.minDistMeters(p)})
		}
		sort.Slice(want, func(i, j int) bool {
			if want[i].DistanceMeters != want[j].DistanceMeters {
				return want[i].DistanceMeters < want[j].DistanceMeters
			}
			return want[i].ID < want[j].ID
		})
		for i := 0; i < k; i++ {
			if math.Abs(got[i].DistanceMeters-want[i].DistanceMeters) > 1e-6 {
				t.Fatalf("nearest[%d] dist %.2f, want %.2f (ids %d vs %d)",
					i, got[i].DistanceMeters, want[i].DistanceMeters, got[i].ID, want[i].ID)
			}
		}
	}
}

func TestRTreeValidationAndEmpty(t *testing.T) {
	if _, err := NewRTree(Options{MaxEntries: 3}); err == nil {
		t.Error("MaxEntries 3 should error")
	}
	tree, _ := NewRTree(Options{})
	if err := tree.Insert(1, BBox{5, 0, 4, 1}); err == nil {
		t.Error("invalid box insert should error")
	}
	got, err := tree.Search(BBox{-10, -10, 10, 10})
	if err != nil || len(got) != 0 {
		t.Errorf("empty search = %v, %v", got, err)
	}
	near, err := tree.Nearest(Point{0, 0}, 5)
	if err != nil || len(near) != 0 {
		t.Errorf("empty nearest = %v, %v", near, err)
	}
	if _, err := tree.Nearest(Point{91, 0}, 5); err == nil {
		t.Error("invalid point should error")
	}
	// Insert then delete everything; tree must stay usable.
	for i := int64(0); i < 500; i++ {
		_ = tree.Insert(i, PointBBox(Point{Lat: float64(i%80) - 40, Lon: float64(i%170) - 85}))
	}
	for i := int64(0); i < 500; i++ {
		if !tree.Delete(i) {
			t.Fatalf("Delete(%d) failed", i)
		}
	}
	if tree.Len() != 0 {
		t.Fatalf("Len = %d after deleting all", tree.Len())
	}
	if err := tree.Insert(1, PointBBox(Point{1, 1})); err != nil {
		t.Fatal(err)
	}
	got, _ = tree.Search(BBox{0, 0, 2, 2})
	if len(got) != 1 || got[0] != 1 {
		t.Fatalf("search after refill = %v", got)
	}
}
