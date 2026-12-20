package geo

import (
	"math/rand"
	"strconv"
	"testing"
)

const benchPoly = `{"type":"Polygon","coordinates":[[[84.0,27.0],[86.0,27.2],[86.4,28.4],[85.2,28.9],[84.1,28.1],[84.0,27.0]]]}`

func benchGeom(b *testing.B, src string) *Geometry {
	g, err := ParseGeoJSON([]byte(src))
	if err != nil {
		b.Fatal(err)
	}
	return g
}

func BenchmarkGeoParsePolygon(b *testing.B) {
	for i := 0; i < b.N; i++ {
		benchGeom(b, benchPoly)
	}
}

func BenchmarkGeoContainsPolygon(b *testing.B) {
	g := benchGeom(b, benchPoly)
	rng := rand.New(rand.NewSource(1))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		g.Contains(Point{Lat: 26 + rng.Float64()*4, Lon: 83 + rng.Float64()*4})
	}
}

func BenchmarkGeoDistanceOutsidePolygon(b *testing.B) {
	g := benchGeom(b, benchPoly)
	rng := rand.New(rand.NewSource(2))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		g.DistanceMeters(Point{Lat: 29 + rng.Float64()*5, Lon: 88 + rng.Float64()*5})
	}
}

func BenchmarkGeoDistanceLargeRing(b *testing.B) {
	// a 5,000-vertex ring, the case the per-edge bounding-box pruning exists for
	pts := ""
	const n = 5000
	for i := 0; i < n; i++ {
		ang := float64(i) / n * 6.283185307
		x, y := 85+1.5*cosApprox(ang), 28+1.0*sinApprox(ang)
		pts += "[" + ftoa(x) + "," + ftoa(y) + "],"
	}
	first := "[" + ftoa(85+1.5) + "," + ftoa(28) + "]"
	g := benchGeom(b, `{"type":"Polygon","coordinates":[[`+pts+first+`]]}`)
	rng := rand.New(rand.NewSource(3))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		g.DistanceMeters(Point{Lat: 30 + rng.Float64()*4, Lon: 88 + rng.Float64()*4})
	}
}

func BenchmarkGeoDistanceNearPole(b *testing.B) {
	g := benchGeom(b, `{"type":"Polygon","coordinates":[[[-20,88.5],[40,89.2],[100,88.8],[170,89.4],[-120,88.6],[-20,88.5]]]}`)
	rng := rand.New(rand.NewSource(4))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		g.DistanceMeters(Point{Lat: 80 + rng.Float64()*6, Lon: -180 + rng.Float64()*360})
	}
}

func cosApprox(x float64) float64 { return sinApprox(x + 1.5707963267948966) }
func sinApprox(x float64) float64 {
	for x > 3.141592653589793 {
		x -= 6.283185307179586
	}
	for x < -3.141592653589793 {
		x += 6.283185307179586
	}
	x2 := x * x
	return x * (1 - x2/6*(1-x2/20*(1-x2/42*(1-x2/72*(1-x2/110)))))
}
func ftoa(f float64) string {
	return strconv.FormatFloat(f, 'f', 6, 64)
}

func BenchmarkGeoAntimeridianParse(b *testing.B) {
	for i := 0; i < b.N; i++ {
		benchGeom(b, `{"type":"Polygon","coordinates":[[[170,0],[-170,0],[-170,10],[170,10],[170,0]]]}`)
	}
}

func BenchmarkGeoAntimeridianContains(b *testing.B) {
	g := benchGeom(b, `{"type":"Polygon","coordinates":[[[170,0],[-170,0],[-170,10],[170,10],[170,0]]]}`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		g.Contains(Point{Lat: 5, Lon: 179 + float64(i%2)*2})
	}
}
