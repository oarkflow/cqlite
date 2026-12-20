package geo

import (
	"math"
	"testing"
)

// FuzzParseGeoJSON: arbitrary input must never panic, and anything that parses
// must behave sanely (finite box for non-empty geometries, no panics in the
// measures).
func FuzzParseGeoJSON(f *testing.F) {
	for _, seed := range []string{
		`{"type":"Point","coordinates":[1,2]}`,
		`{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1],[0,0]]]}`,
		`{"type":"MultiPolygon","coordinates":[[[[0,0],[1,0],[1,1],[0,0]]]]}`,
		`{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,2]}]}`,
		`{"type":"Feature","geometry":{"type":"LineString","coordinates":[[0,0],[1,1]]}}`,
		`{"type":"Polygon","coordinates":[]}`,
		`{"type":"Point","coordinates":[]}`,
		`{"type":"Point","coordinates":[1e999,2]}`,
		`{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1]]]}`,
		`[[[[[[[[[[`,
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		g, err := ParseGeoJSON(data)
		if err != nil {
			return
		}
		p := Point{Lat: 10, Lon: 20}
		_ = g.Contains(p)
		d := g.DistanceMeters(p)
		if math.IsNaN(d) || d < 0 {
			t.Fatalf("bad distance %v for %s", d, data)
		}
		if !g.Empty() {
			b := g.Box
			if math.IsInf(b.MinLat, 0) || math.IsInf(b.MaxLon, 0) || b.MinLat > b.MaxLat || b.MinLon > b.MaxLon {
				t.Fatalf("bad box %+v for %s", b, data)
			}
			if a := g.AreaKm2(); math.IsNaN(a) {
				t.Fatalf("NaN area for %s", data)
			}
			c := g.Centroid()
			if math.IsNaN(c.Lat) || math.IsNaN(c.Lon) {
				t.Fatalf("NaN centroid for %s", data)
			}
		}
		_ = g.Intersects(g)
		_ = g.Within(g)
	})
}

func FuzzParseFeatureCollection(f *testing.F) {
	f.Add([]byte(`{"type":"FeatureCollection","features":[{"type":"Feature","id":1,"properties":{"a":1},"geometry":{"type":"Point","coordinates":[1,2]}}]}`))
	f.Add([]byte(`{"type":"Feature","properties":null,"geometry":null}`))
	f.Add([]byte(`{"type":"FeatureCollection","features":[null]}`))
	f.Fuzz(func(t *testing.T, data []byte) {
		recs, err := ParseFeatureCollection(data)
		if err != nil {
			return
		}
		for _, r := range recs {
			if (r.Parsed == nil) != (r.Geometry == nil) {
				t.Fatalf("Parsed/Geometry disagree for %s", data)
			}
		}
	})
}

// Two segments are reported as touching/crossing consistently in both
// argument orders.
func FuzzSegmentsHit(f *testing.F) {
	f.Add(0.0, 0.0, 1.0, 1.0, 0.0, 1.0, 1.0, 0.0)
	f.Fuzz(func(t *testing.T, a, b, c, d, e, g, h, i float64) {
		for _, v := range []float64{a, b, c, d, e, g, h, i} {
			if math.IsNaN(v) || math.IsInf(v, 0) || math.Abs(v) > 1e6 {
				return
			}
		}
		p1, p2, q1, q2 := Point{Lat: a, Lon: b}, Point{Lat: c, Lon: d}, Point{Lat: e, Lon: g}, Point{Lat: h, Lon: i}
		if segmentsHit(p1, p2, q1, q2, false) != segmentsHit(q1, q2, p1, p2, false) {
			t.Fatalf("asymmetric: %v %v %v %v", p1, p2, q1, q2)
		}
		if segmentsHit(p1, p2, q1, q2, true) && !segmentsHit(p1, p2, q1, q2, false) {
			t.Fatalf("a proper crossing must also count as touching")
		}
	})
}
