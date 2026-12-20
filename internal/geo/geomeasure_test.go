package geo

import (
	"math"
	"math/rand"
	"strconv"
	"testing"
)

func mustGeom(t *testing.T, s string) *Geometry {
	t.Helper()
	g, err := ParseGeoJSON([]byte(s))
	if err != nil {
		t.Fatalf("%s: %v", s, err)
	}
	return g
}

func near(got, want, tol float64) bool { return math.Abs(got-want) <= tol }

func TestDistanceToPlaces(t *testing.T) {
	sq := mustGeom(t, `{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1],[0,0]]]}`)
	// Inside and on the boundary: zero.
	for _, p := range []Point{{0.5, 0.5}, {0, 0}, {0.5, 1}} {
		if d := sq.DistanceMeters(p); d != 0 {
			t.Errorf("inside %v: %v", p, d)
		}
	}
	// 1 degree of latitude north of the top edge: ~111.19 km.
	if d := sq.DistanceMeters(Point{Lat: 2, Lon: 0.5}); !near(d, 111195, 300) {
		t.Errorf("north: %v", d)
	}
	// Corner: haversine to the vertex.
	want := HaversineMeters(Point{Lat: 2, Lon: 2}, Point{Lat: 1, Lon: 1})
	if d := sq.DistanceMeters(Point{Lat: 2, Lon: 2}); !near(d, want, want*0.005) {
		t.Errorf("corner: %v want %v", d, want)
	}
	// A point place is just haversine.
	pt := mustGeom(t, `{"type":"Point","coordinates":[85.3,27.7]}`)
	if d, w := pt.DistanceMeters(Point{Lat: 28, Lon: 85}), HaversineMeters(Point{Lat: 28, Lon: 85}, Point{Lat: 27.7, Lon: 85.3}); d != w {
		t.Errorf("point: %v vs %v", d, w)
	}
	// Inside a hole: distance to the hole's boundary, not zero.
	holed := mustGeom(t, `{"type":"Polygon","coordinates":[[[0,0],[10,0],[10,10],[0,10],[0,0]],[[4,4],[6,4],[6,6],[4,6],[4,4]]]}`)
	if d := holed.DistanceMeters(Point{Lat: 5, Lon: 5}); !near(d, 111195, 1500) {
		t.Errorf("in hole: %v", d)
	}
	// Multi-part and line places.
	multi := mustGeom(t, `{"type":"MultiPolygon","coordinates":[[[[0,0],[1,0],[1,1],[0,1],[0,0]]],[[[10,10],[11,10],[11,11],[10,11],[10,10]]]]}`)
	if d := multi.DistanceMeters(Point{Lat: 10.5, Lon: 10.5}); d != 0 {
		t.Errorf("second part: %v", d)
	}
	line := mustGeom(t, `{"type":"LineString","coordinates":[[0,0],[2,0]]}`)
	if d := line.DistanceMeters(Point{Lat: 1, Lon: 1}); !near(d, 111195, 300) {
		t.Errorf("line: %v", d)
	}
}

// DistanceMeters must agree with brute-force sampling of the boundary.
func TestDistanceMatchesSampledBoundary(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	poly := mustGeom(t, `{"type":"Polygon","coordinates":[[[84.0,27.0],[86.0,27.2],[86.4,28.4],[85.2,28.9],[84.1,28.1],[84.0,27.0]]]}`)
	ring := poly.Polys[0].Outer.Pts
	for i := 0; i < 300; i++ {
		p := Point{Lat: 25 + rng.Float64()*6, Lon: 82 + rng.Float64()*7}
		if poly.Contains(p) {
			continue
		}
		best := math.Inf(1)
		for j := 0; j < len(ring)-1; j++ {
			for k := 0; k <= 400; k++ {
				f := float64(k) / 400
				q := Point{Lat: ring[j].Lat + f*(ring[j+1].Lat-ring[j].Lat), Lon: ring[j].Lon + f*(ring[j+1].Lon-ring[j].Lon)}
				if d := HaversineMeters(p, q); d < best {
					best = d
				}
			}
		}
		got := poly.DistanceMeters(p)
		if got > best*1.001 || got < best*0.99 {
			t.Fatalf("p=%v got %v sampled %v", p, got, best)
		}
	}
}

func TestIntersectsAndWithin(t *testing.T) {
	sq := func(x0, y0, x1, y1 float64) *Geometry {
		return mustGeom(t, `{"type":"Polygon","coordinates":[[[`+f(x0)+`,`+f(y0)+`],[`+f(x1)+`,`+f(y0)+`],[`+f(x1)+`,`+f(y1)+`],[`+f(x0)+`,`+f(y1)+`],[`+f(x0)+`,`+f(y0)+`]]]}`)
	}
	big := sq(0, 0, 10, 10)
	cases := []struct {
		name       string
		a, b       *Geometry
		intersects bool
		aWithinB   bool
	}{
		{"overlap", sq(5, 5, 15, 15), big, true, false},
		{"a inside b", sq(2, 2, 3, 3), big, true, true},
		{"b inside a", big, sq(2, 2, 3, 3), true, false},
		{"disjoint", sq(20, 20, 30, 30), big, false, false},
		{"touch edge", sq(10, 0, 20, 10), big, true, false},
		{"touch corner", sq(10, 10, 12, 12), big, true, false},
		{"shares boundary, inside", sq(0, 0, 5, 5), big, true, true},
		{"cross like a plus", sq(-5, 4, 15, 6), big, true, false},
	}
	for _, c := range cases {
		if got := c.a.Intersects(c.b); got != c.intersects {
			t.Errorf("%s: Intersects = %v", c.name, got)
		}
		if got := c.b.Intersects(c.a); got != c.intersects {
			t.Errorf("%s: Intersects (swapped) = %v", c.name, got)
		}
		if got := c.a.Within(c.b); got != c.aWithinB {
			t.Errorf("%s: Within = %v", c.name, got)
		}
	}
	// Holes.
	holed := mustGeom(t, `{"type":"Polygon","coordinates":[[[0,0],[10,0],[10,10],[0,10],[0,0]],[[4,4],[6,4],[6,6],[4,6],[4,4]]]}`)
	if sq(4.5, 4.5, 5.5, 5.5).Intersects(holed) {
		t.Error("polygon in a hole must not intersect")
	}
	if sq(4.5, 4.5, 5.5, 5.5).Within(holed) {
		t.Error("polygon in a hole is not within")
	}
	if sq(3, 3, 7, 7).Within(holed) {
		t.Error("polygon covering a hole is not within")
	}
	if !sq(3, 3, 7, 7).Intersects(holed) {
		t.Error("polygon covering a hole intersects")
	}
	if !sq(1, 1, 3, 3).Within(holed) {
		t.Error("polygon beside the hole is within")
	}
	// Lines and points.
	line := mustGeom(t, `{"type":"LineString","coordinates":[[-5,5],[15,5]]}`)
	if !line.Intersects(big) || line.Within(big) {
		t.Error("line crossing the polygon: intersects, not within")
	}
	inner := mustGeom(t, `{"type":"LineString","coordinates":[[1,1],[9,9]]}`)
	if !inner.Within(big) {
		t.Error("inner line should be within")
	}
	pt := mustGeom(t, `{"type":"Point","coordinates":[5,5]}`)
	if !pt.Within(big) || !pt.Intersects(big) || !big.Intersects(pt) {
		t.Error("point in polygon")
	}
	far := mustGeom(t, `{"type":"Point","coordinates":[50,50]}`)
	if far.Intersects(big) || far.Within(big) {
		t.Error("far point")
	}
}

func f(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

func TestRadiusBoxContainsEverythingInRadius(t *testing.T) {
	rng := rand.New(rand.NewSource(9))
	for i := 0; i < 400; i++ {
		c := Point{Lat: -80 + rng.Float64()*160, Lon: -170 + rng.Float64()*340}
		r := 1000 + rng.Float64()*400000
		box := RadiusBox(c, r)
		for k := 0; k < 40; k++ {
			ang := rng.Float64() * 2 * math.Pi
			dist := rng.Float64() * r
			dLat := dist * math.Cos(ang) / metersPerDegreeLat
			dLon := dist * math.Sin(ang) / (metersPerDegreeLat * math.Cos(c.Lat*math.Pi/180))
			q := Point{Lat: c.Lat + dLat, Lon: c.Lon + dLon}
			if !q.Valid() || HaversineMeters(c, q) > r {
				continue
			}
			if !box.ContainsPoint(q) {
				t.Fatalf("centre %v r=%v: %v inside radius but outside box %+v", c, r, q, box)
			}
		}
	}
}
