package geo

import (
	"math"
	"sync/atomic"
)

var seamSeq atomic.Int64

// Polygons whose edges cross the antimeridian.
//
// A ring such as 178,0 -> -178,0 -> -178,5 -> 178,5 has edges that jump from
// longitude 178 to -178. Read literally that is a 356-degree-wide band; the
// intended meaning (and the convention of GDAL, PostGIS and most data sources)
// is that each edge takes the short way round, across +/-180. newPolygons
// recognises such rings, unwraps them onto a continuous longitude axis and
// cuts the result at +/-180, so every stored polygon lies inside [-180, 180].
// Point-in-polygon, bounding boxes, the R-tree, areas and distances then work
// on the pieces without knowing about the seam.

// newPolygons builds the polygon for rings (outer first, then holes), splitting
// it at the antimeridian when an edge of any ring crosses it.
func newPolygons(rings [][]Point) ([]*Polygon, error) {
	if !crossesAntimeridian(rings) {
		pg, err := newPolygon(rings)
		if err != nil {
			return nil, err
		}
		return []*Polygon{pg}, nil
	}
	// Validate shape (closed, enough vertices) on the literal rings first.
	for _, pts := range rings {
		if len(pts) < 4 {
			return nil, geoErr("linear ring needs at least 4 positions, got %d", len(pts))
		}
		if pts[0] != pts[len(pts)-1] {
			return nil, geoErr("linear ring is not closed")
		}
	}
	unwrapped := make([][]Point, len(rings))
	for i, pts := range rings {
		u, ok := unwrapRing(pts)
		if !ok {
			// The ring winds around a pole: its seam crossing cannot be cut.
			pg, err := newPolygon(rings)
			if err != nil {
				return nil, err
			}
			return []*Polygon{pg}, nil
		}
		unwrapped[i] = u
	}
	// Bring every hole onto the same 360-degree copy as the outer ring.
	omin, omax := lonRange(unwrapped[0])
	for i := 1; i < len(unwrapped); i++ {
		best, bestOverlap := 0.0, -1.0
		hmin, hmax := lonRange(unwrapped[i])
		for _, k := range []float64{-360, 0, 360} {
			ov := math.Min(omax, hmax+k) - math.Max(omin, hmin+k)
			if ov > bestOverlap {
				best, bestOverlap = k, ov
			}
		}
		if best != 0 {
			for j := range unwrapped[i] {
				unwrapped[i][j].Lon += best
			}
		}
	}
	var out []*Polygon
	for k := -1; k <= 1; k++ {
		lo, hi := float64(-180+360*k), float64(180+360*k)
		outer := clipRingToStrip(unwrapped[0], lo, hi)
		if outer == nil {
			continue
		}
		shiftRing(outer, float64(-360*k))
		pg := &Polygon{Outer: newRing(outer), seam: int(seamSeq.Add(1))}
		for _, h := range unwrapped[1:] {
			if piece := clipRingToStrip(h, lo, hi); piece != nil {
				shiftRing(piece, float64(-360*k))
				pg.Holes = append(pg.Holes, newRing(piece))
			}
		}
		out = append(out, pg)
	}
	if len(out) == 0 {
		return nil, geoErr("polygon crossing the antimeridian has no area")
	}
	id := out[0].seam
	for _, pg := range out {
		pg.seam = id // one id for all pieces of this polygon
	}
	return out, nil
}

func crossesAntimeridian(rings [][]Point) bool {
	for _, r := range rings {
		for i := 0; i+1 < len(r); i++ {
			if math.Abs(r[i+1].Lon-r[i].Lon) > 180 {
				return true
			}
		}
	}
	return false
}

// unwrapRing makes the longitudes of a ring continuous (each edge takes the
// short way). ok is false when the ring does not close up again, i.e. it
// encircles a pole.
func unwrapRing(pts []Point) ([]Point, bool) {
	out := make([]Point, len(pts))
	out[0] = pts[0]
	for i := 1; i < len(pts); i++ {
		out[i] = pts[i]
		out[i].Lon = out[i-1].Lon + wrapLon(pts[i].Lon-pts[i-1].Lon)
	}
	if math.Abs(out[len(out)-1].Lon-out[0].Lon) > 1e-9 {
		return nil, false
	}
	return out, true
}

func lonRange(pts []Point) (lo, hi float64) {
	lo, hi = math.Inf(1), math.Inf(-1)
	for _, p := range pts {
		lo, hi = math.Min(lo, p.Lon), math.Max(hi, p.Lon)
	}
	return lo, hi
}

func shiftRing(pts []Point, dLon float64) {
	if dLon == 0 {
		return
	}
	for i := range pts {
		pts[i].Lon += dLon
	}
}

// clipRingToStrip clips a closed ring to lo <= lon <= hi (Sutherland-Hodgman)
// and returns the closed result, or nil when nothing with area remains.
func clipRingToStrip(ring []Point, lo, hi float64) []Point {
	pts := ring[:len(ring)-1]
	pts = clipHalf(pts, func(p Point) float64 { return p.Lon - lo })
	pts = clipHalf(pts, func(p Point) float64 { return hi - p.Lon })
	if len(pts) < 3 {
		return nil
	}
	out := append(append([]Point(nil), pts...), pts[0])
	// Pieces that only touch the strip along its edge have no area.
	area := 0.0
	for i := 0; i+1 < len(out); i++ {
		area += out[i].Lon*out[i+1].Lat - out[i+1].Lon*out[i].Lat
	}
	if math.Abs(area) < 1e-12 {
		return nil
	}
	return out
}

// clipHalf keeps the part of the open ring where side(p) >= 0.
func clipHalf(pts []Point, side func(Point) float64) []Point {
	var out []Point
	for i := range pts {
		a, b := pts[i], pts[(i+1)%len(pts)]
		sa, sb := side(a), side(b)
		if sa >= 0 {
			out = append(out, a)
		}
		if (sa > 0 && sb < 0) || (sa < 0 && sb > 0) {
			t := sa / (sa - sb)
			out = append(out, Point{Lat: a.Lat + t*(b.Lat-a.Lat), Lon: a.Lon + t*(b.Lon-a.Lon)})
		}
	}
	return out
}

// containsOnSeam answers Contains for a point exactly on longitude +/-180 for
// the pieces of polygons cut at the antimeridian. The seam is not a real
// boundary: a point on it is inside when it is inside the polygon's outer ring
// on either side and not inside (or on the edge of) a hole piece on either side.
func containsOnSeam(polys []*Polygon, p Point) bool {
	east, west := p, p
	east.Lon, west.Lon = 180, -180
	for i := 0; i < len(polys); {
		pg := polys[i]
		if pg.seam == 0 {
			i++
			continue
		}
		j := i
		for j < len(polys) && polys[j].seam == pg.seam {
			j++
		}
		inOuter, inHole := false, false
		for _, piece := range polys[i:j] {
			for _, q := range []Point{east, west} {
				if piece.Outer.locate(q) != locOutside {
					inOuter = true
				}
				for _, h := range piece.Holes {
					if h.locate(q) != locOutside {
						inHole = true
					}
				}
			}
		}
		if inOuter && !inHole {
			return true
		}
		i = j
	}
	return false
}
