package geo

import (
	"math"
	"math/rand"
	"testing"
)

func TestPolygonAcrossAntimeridian(t *testing.T) {
	// Edges run 170 -> -170 the short way, across +/-180.
	g := mustGeom(t, `{"type":"Polygon","coordinates":[[[170,0],[-170,0],[-170,10],[170,10],[170,0]]]}`)
	for _, c := range []struct {
		lat, lon float64
		in       bool
	}{
		{5, 175, true}, {5, 179.9, true}, {5, -179.9, true}, {5, -175, true}, {5, 180, true},
		{5, 0, false}, {5, 160, false}, {5, -160, false}, {15, 180, false}, {-1, 180, false},
	} {
		if got := g.Contains(Point{Lat: c.lat, Lon: c.lon}); got != c.in {
			t.Errorf("Contains(%v,%v) = %v, want %v", c.lat, c.lon, got, c.in)
		}
	}
	if g.Box.MinLon < -180 || g.Box.MaxLon > 180 {
		t.Errorf("box leaves the world: %+v", g.Box)
	}
	// Distance is measured across the seam, not the long way round.
	d := g.DistanceMeters(Point{Lat: 5, Lon: 160})
	if want := 10 * math.Cos(5*math.Pi/180) * metersPerDegreeLat; math.Abs(d-want)/want > 0.01 {
		t.Errorf("distance from the east: %v, want about %v", d, want)
	}
	if d := g.DistanceMeters(Point{Lat: 5, Lon: -160}); math.Abs(d-10*math.Cos(5*math.Pi/180)*metersPerDegreeLat)/d > 0.01 {
		t.Errorf("distance from the west: %v", d)
	}
	// Area is the sum of both pieces: 20 x 10 degrees.
	if a, want := g.AreaKm2(), 20*10*metersPerDegreeLat*metersPerDegreeLat*math.Cos(5*math.Pi/180)/1e6; math.Abs(a-want)/want > 0.02 {
		t.Errorf("area %v, want about %v", a, want)
	}
}

func TestAntimeridianPolygonWithHoleAndMulti(t *testing.T) {
	g := mustGeom(t, `{"type":"Polygon","coordinates":[
		[[170,0],[-170,0],[-170,20],[170,20],[170,0]],
		[[178,5],[-178,5],[-178,15],[178,15],[178,5]]]}`)
	if g.Contains(Point{Lat: 10, Lon: 180}) || g.Contains(Point{Lat: 10, Lon: 179}) || g.Contains(Point{Lat: 10, Lon: -179}) {
		t.Error("points inside the hole must be outside the polygon")
	}
	if !g.Contains(Point{Lat: 2, Lon: 180}) || !g.Contains(Point{Lat: 10, Lon: 172}) || !g.Contains(Point{Lat: 10, Lon: -172}) {
		t.Error("points between outer ring and hole must be inside")
	}
	if d := g.DistanceMeters(Point{Lat: 10, Lon: 180}); d < 100e3 || d > 300e3 {
		t.Errorf("distance from the middle of the hole: %v", d)
	}
	m := mustGeom(t, `{"type":"MultiPolygon","coordinates":[
		[[[170,0],[-170,0],[-170,10],[170,10],[170,0]]],
		[[[0,0],[1,0],[1,1],[0,1],[0,0]]]]}`)
	if !m.Contains(Point{Lat: 5, Lon: -179}) || !m.Contains(Point{Lat: 0.5, Lon: 0.5}) || m.Contains(Point{Lat: 5, Lon: 90}) {
		t.Error("multipolygon with a seam-crossing member")
	}
}

func TestEdgeDistanceNearPoles(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	poly := mustGeom(t, `{"type":"Polygon","coordinates":[[[-20,88.5],[40,89.2],[100,88.8],[170,89.4],[-120,88.6],[-20,88.5]]]}`)
	ring := poly.Polys[0].Outer.Pts
	for i := 0; i < 200; i++ {
		p := Point{Lat: 80 + rng.Float64()*8, Lon: -180 + rng.Float64()*360}
		if poly.Contains(p) {
			continue
		}
		best := math.Inf(1)
		for j := 0; j < len(ring)-1; j++ {
			dLon := wrapLon(ring[j+1].Lon - ring[j].Lon)
			for k := 0; k <= 4000; k++ {
				f := float64(k) / 4000
				q := Point{Lat: ring[j].Lat + f*(ring[j+1].Lat-ring[j].Lat), Lon: ring[j].Lon + f*dLon}
				if d := HaversineMeters(p, q); d < best {
					best = d
				}
			}
		}
		got := poly.DistanceMeters(p)
		if got > best*1.0005 || got < best*0.9995 {
			t.Fatalf("p=%v got %v sampled %v", p, got, best)
		}
	}
}

func TestAntimeridianRelations(t *testing.T) {
	big := mustGeom(t, `{"type":"Polygon","coordinates":[[[160,-10],[-160,-10],[-160,10],[160,10],[160,-10]]]}`)
	across := mustGeom(t, `{"type":"Polygon","coordinates":[[[175,-2],[-175,-2],[-175,2],[175,2],[175,-2]]]}`)
	west := mustGeom(t, `{"type":"Polygon","coordinates":[[[170,-2],[178,-2],[178,2],[170,2],[170,-2]]]}`)
	far := mustGeom(t, `{"type":"Polygon","coordinates":[[[0,-2],[5,-2],[5,2],[0,2],[0,-2]]]}`)
	if !across.Within(big) {
		t.Error("a seam-crossing polygon inside a bigger seam-crossing polygon must be within it")
	}
	if !west.Within(big) {
		t.Error("a polygon on one side of the seam inside a seam-crossing polygon must be within it")
	}
	if big.Within(across) {
		t.Error("the big polygon is not within the small one")
	}
	if !across.Intersects(big) || !west.Intersects(across) {
		t.Error("overlapping polygons must intersect across the seam")
	}
	if far.Intersects(big) || far.Within(big) {
		t.Error("a distant polygon neither intersects nor is within")
	}
	line := mustGeom(t, `{"type":"LineString","coordinates":[[179,0],[-179,0]]}`)
	if d := line.DistanceMeters(Point{Lat: 1, Lon: 180}); math.Abs(d-metersPerDegreeLat) > 500 {
		t.Errorf("line across the seam: %v", d)
	}
}
