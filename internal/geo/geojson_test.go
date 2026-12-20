package geo

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"testing"
)

const square = `{"type":"Polygon","coordinates":[[[0,0],[10,0],[10,10],[0,10],[0,0]]]}`
const holed = `{"type":"Polygon","coordinates":[[[0,0],[10,0],[10,10],[0,10],[0,0]],[[4,4],[6,4],[6,6],[4,6],[4,4]]]}`
const multi = `{"type":"MultiPolygon","coordinates":[[[[0,0],[1,0],[1,1],[0,1],[0,0]]],[[[5,5],[6,5],[6,6],[5,6],[5,5]]]]}`

func TestParseAndContains(t *testing.T) {
	cases := []struct {
		name, gj string
		in, out  []Point // Point{Lat, Lon}
	}{
		{"square", square, []Point{{5, 5}, {0, 0}, {10, 5}}, []Point{{11, 5}, {-1, 5}}},
		{"hole", holed, []Point{{1, 1}, {4, 4}, {5, 4}}, []Point{{5, 5}, {4.5, 5.5}}},
		{"multi", multi, []Point{{0.5, 0.5}, {5.5, 5.5}}, []Point{{3, 3}}},
	}
	for _, c := range cases {
		g, err := ParseGeoJSON([]byte(c.gj))
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		for _, p := range c.in {
			if !g.Contains(p) {
				t.Errorf("%s: %v should be inside", c.name, p)
			}
		}
		for _, p := range c.out {
			if g.Contains(p) {
				t.Errorf("%s: %v should be outside", c.name, p)
			}
		}
	}
}

func TestLonLatOrder(t *testing.T) {
	// [lon=85.3, lat=27.7] must be Lat 27.7.
	g, err := ParseGeoJSON([]byte(`{"type":"Point","coordinates":[85.3,27.7,1400]}`))
	if err != nil {
		t.Fatal(err)
	}
	if g.Points[0].Lat != 27.7 || g.Points[0].Lon != 85.3 {
		t.Fatalf("got %+v", g.Points[0])
	}
	// Swapped order is out of range for latitude and must be rejected.
	if _, err := ParseGeoJSON([]byte(`{"type":"Point","coordinates":[27.7,185.3]}`)); !errors.Is(err, ErrInvalidGeoJSON) {
		t.Fatalf("expected invalid GeoJSON, got %v", err)
	}
}

func TestValidationErrors(t *testing.T) {
	bad := map[string]string{
		"unclosed ring":  `{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1]]]}`,
		"short ring":     `{"type":"Polygon","coordinates":[[[0,0],[1,0],[0,0]]]}`,
		"short line":     `{"type":"LineString","coordinates":[[0,0]]}`,
		"one number":     `{"type":"Point","coordinates":[1]}`,
		"string coord":   `{"type":"Point","coordinates":["a","b"]}`,
		"lat range":      `{"type":"Point","coordinates":[0,91]}`,
		"unknown type":   `{"type":"Circle","coordinates":[0,0]}`,
		"collection":     `{"type":"FeatureCollection","features":[]}`,
		"not json":       `{"type":`,
		"missing coords": `{"type":"Point"}`,
		"truncated":      `{"type":"Polygon","coordinates":[[[0,0],[1,0]`,
	}
	for name, gj := range bad {
		if _, err := ParseGeoJSON([]byte(gj)); err == nil {
			t.Errorf("%s: expected error", name)
		} else if !errors.Is(err, ErrInvalidGeoJSON) {
			t.Errorf("%s: error not wrapped: %v", name, err)
		}
	}
}

func TestFeatureAndGeometryCollection(t *testing.T) {
	f := `{"type":"Feature","properties":{"n":1},"geometry":` + square + `}`
	g, err := ParseGeoJSON([]byte(f))
	if err != nil || !g.Contains(Point{5, 5}) {
		t.Fatalf("feature: %v", err)
	}
	gc := `{"type":"GeometryCollection","geometries":[` + square + `,{"type":"Point","coordinates":[50,50]}]}`
	g, err = ParseGeoJSON([]byte(gc))
	if err != nil || !g.Contains(Point{5, 5}) || !g.Contains(Point{50, 50}) || g.Contains(Point{20, 20}) {
		t.Fatalf("collection: %v", err)
	}
	recs, err := ParseFeatureCollection([]byte(`{"type":"FeatureCollection","features":[` + f + `,{"type":"Feature","id":7,"properties":null,"geometry":` + multi + `}]}`))
	if err != nil || len(recs) != 2 || string(recs[1].ID) != "7" || recs[1].Properties != nil || string(recs[0].Properties) != `{"n":1}` {
		t.Fatalf("collection records: %v %+v", err, recs)
	}
	// RFC 7946 allows "unlocated" features with a null geometry.
	un, err := ParseFeatureCollection([]byte(`{"type":"FeatureCollection","features":[{"type":"Feature","properties":{"a":1},"geometry":null},{"type":"Feature","properties":null}]}`))
	if err != nil || len(un) != 2 || un[0].Parsed != nil || un[0].Geometry != nil || string(un[0].Properties) != `{"a":1}` {
		t.Fatalf("null geometry: %v %+v", err, un)
	}
}

// The slab index must agree with the naive ray-casting reference.
func TestSlabIndexMatchesNaive(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	const n = 5000
	pts := make([]Point, 0, n+1)
	for i := 0; i < n; i++ {
		ang := 2 * math.Pi * float64(i) / n
		r := 5 + 3*math.Sin(13*ang) + rng.Float64()*0.5 // wiggly star-ish ring
		pts = append(pts, Point{Lat: 20 + r*math.Sin(ang), Lon: 80 + r*math.Cos(ang)})
	}
	pts = append(pts, pts[0])
	ring := newRing(pts)
	if ring.slabs == nil {
		t.Fatal("expected slab index for a large ring")
	}
	for i := 0; i < 20000; i++ {
		p := Point{Lat: 10 + rng.Float64()*20, Lon: 70 + rng.Float64()*20}
		want := PointInPolygon(p, pts)
		if got := ring.locate(p) != locOutside; got != want {
			t.Fatalf("p=%v slab=%v naive=%v", p, got, want)
		}
	}
	// Vertices and edge midpoints are boundary hits.
	for i := 0; i < 200; i++ {
		a, b := pts[i], pts[i+1]
		mid := Point{Lat: (a.Lat + b.Lat) / 2, Lon: (a.Lon + b.Lon) / 2}
		if ring.locate(a) == locOutside || ring.locate(mid) == locOutside {
			t.Fatalf("boundary point %d reported outside", i)
		}
	}
}

func TestAreaAndCentroid(t *testing.T) {
	// 1°x1° at the equator is ~12,364 km².
	g, _ := ParseGeoJSON([]byte(`{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1],[0,0]]]}`))
	if a := g.AreaKm2(); a < 12300 || a > 12430 {
		t.Fatalf("area = %v", a)
	}
	g, _ = ParseGeoJSON([]byte(holed))
	full, _ := ParseGeoJSON([]byte(square))
	if !(g.AreaKm2() < full.AreaKm2()) {
		t.Fatal("hole should reduce area")
	}
	c := full.Centroid()
	if math.Abs(c.Lat-5) > 1e-9 || math.Abs(c.Lon-5) > 1e-9 {
		t.Fatalf("centroid = %+v", c)
	}
	pg, _ := ParseGeoJSON([]byte(`{"type":"Point","coordinates":[3,4]}`))
	if c := pg.Centroid(); c.Lon != 3 || c.Lat != 4 {
		t.Fatalf("point centroid = %+v", c)
	}
}

func TestCacheBehaviour(t *testing.T) {
	c := NewCache(100)
	s := square
	g1, err := c.Get(s)
	if err != nil {
		t.Fatal(err)
	}
	g2, _ := c.Get(s) // same backing string: pointer hit
	copyOfS := strings.Clone(s)
	g3, _ := c.Get(copyOfS) // different pointer, same content: hash hit
	if g1 != g2 || g1 != g3 {
		t.Fatal("expected identical cached geometry")
	}
	if h, m, _ := c.Stats(); h != 2 || m != 1 {
		t.Fatalf("hits=%d misses=%d", h, m)
	}
	if _, err := c.Get(`{"type":"Point"}`); err == nil {
		t.Fatal("errors must propagate")
	}
	// Eviction under the vertex budget (each square has 5 vertices).
	for i := 0; i < 60; i++ {
		c.Get(fmt.Sprintf(`{"type":"Polygon","coordinates":[[[0,0],[%d,0],[%d,%d],[0,%d],[0,0]]]}`, i+1, i+1, i+1, i+1))
	}
	if _, _, v := c.Stats(); v > 100 {
		t.Fatalf("cache exceeded budget: %d", v)
	}
}

func BenchmarkContainsBigRing(b *testing.B) {
	const n = 30000
	pts := make([]Point, 0, n+1)
	for i := 0; i < n; i++ {
		ang := 2 * math.Pi * float64(i) / n
		r := 5 + math.Sin(40*ang)
		pts = append(pts, Point{Lat: 20 + r*math.Sin(ang), Lon: 80 + r*math.Cos(ang)})
	}
	pts = append(pts, pts[0])
	ring := newRing(pts)
	b.Run("slab", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			ring.locate(Point{Lat: 20 + float64(i%7)*0.3, Lon: 80 + float64(i%5)*0.3})
		}
	})
	b.Run("naive", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			PointInPolygon(Point{Lat: 20 + float64(i%7)*0.3, Lon: 80 + float64(i%5)*0.3}, pts)
		}
	})
}

func TestEmptyGeometries(t *testing.T) {
	for _, gj := range []string{
		`{"type":"Point","coordinates":[]}`,
		`{"type":"MultiPoint","coordinates":[]}`,
		`{"type":"LineString","coordinates":[]}`,
		`{"type":"Polygon","coordinates":[]}`,
		`{"type":"MultiPolygon","coordinates":[]}`,
		`{"type":"MultiPolygon","coordinates":[[]]}`,
		`{"type":"GeometryCollection","geometries":[]}`,
	} {
		g, err := ParseGeoJSON([]byte(gj))
		if gj == `{"type":"LineString","coordinates":[]}` {
			if err == nil {
				t.Errorf("an empty LineString has fewer than 2 positions; got %v", g)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", gj, err)
			continue
		}
		if !g.Empty() {
			t.Errorf("%s: not empty", gj)
		}
		p := Point{Lat: 1, Lon: 1}
		if g.Contains(p) || !math.IsInf(g.DistanceMeters(p), 1) {
			t.Errorf("%s: empty geometry must contain nothing and be infinitely far", gj)
		}
		sq := mustGeom(t, `{"type":"Polygon","coordinates":[[[0,0],[2,0],[2,2],[0,2],[0,0]]]}`)
		if g.Intersects(sq) || sq.Intersects(g) || g.Within(sq) || sq.Within(g) {
			t.Errorf("%s: an empty geometry relates to nothing", gj)
		}
	}
}

// A place near the antimeridian must be found from the other side.
func TestAntimeridianDistanceAndRadius(t *testing.T) {
	east := mustGeom(t, `{"type":"Polygon","coordinates":[[[-179.95,10],[-179.5,10],[-179.5,11],[-179.95,11],[-179.95,10]]]}`)
	p := Point{Lat: 10.5, Lon: 179.95} // 0.1 degrees of longitude west of the polygon
	d := east.DistanceMeters(p)
	want := HaversineMeters(p, Point{Lat: 10.5, Lon: -179.95})
	if d > want*1.01 || d < want*0.99 {
		t.Errorf("distance across the antimeridian = %v, want ~%v", d, want)
	}
	boxes := RadiusBoxes(p, 50_000)
	if len(boxes) != 2 {
		t.Fatalf("expected a window split at the antimeridian, got %v", boxes)
	}
	covered := false
	for _, b := range boxes {
		if b.ContainsPoint(Point{Lat: 10.5, Lon: -179.9}) {
			covered = true
		}
	}
	if !covered {
		t.Errorf("windows %v do not reach the far side", boxes)
	}
	if got := RadiusBoxes(Point{Lat: 10, Lon: 0}, 50_000); len(got) != 1 {
		t.Errorf("no split expected away from the antimeridian: %v", got)
	}
}
