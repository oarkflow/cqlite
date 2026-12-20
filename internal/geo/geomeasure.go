package geo

import (
	"math"
)

// ---- distance from a point to any geometry ---------------------------------
//
// A "place" is any GeoJSON geometry: a Point, a Polygon (a district, a park,
// a building footprint), a MultiPolygon (an island chain), a LineString (a
// road)... The measures below treat them uniformly.

const metersPerDegreeLat = 111194.92664455873 // EarthRadiusMeters * pi / 180

// DistanceMeters returns the shortest distance from p to g in metres: 0 when
// p is inside a polygon (or on any boundary), otherwise the distance to the
// nearest vertex or edge. Edge distances project p onto each segment in a
// local equirectangular frame, so they are accurate to well under 1% for
// edges up to a few hundred kilometres and for places away from the poles.
func (g *Geometry) DistanceMeters(p Point) float64 {
	best := math.Inf(1)
	g.distanceInto(p, &best)
	return best
}

func (g *Geometry) distanceInto(p Point, best *float64) {
	for _, q := range g.Points {
		if d := HaversineMeters(p, q); d < *best {
			*best = d
		}
	}
	for _, line := range g.Lines {
		polylineDistance(p, line, best, false)
	}
	if len(g.Polys) > 0 && g.Contains(p) {
		*best = 0
		return
	}
	for _, pg := range g.Polys {
		if *best == 0 {
			return
		}
		// Outside the area (or inside a hole): distance to the nearest ring
		// edge. Rings whose box is already farther than the best are skipped.
		if pg.Outer.Box.minDistMeters(p)*0.9 <= *best {
			polylineDistance(p, pg.Outer.Pts, best, pg.seam != 0)
		}
		for _, h := range pg.Holes {
			if h.Box.minDistMeters(p)*0.9 <= *best {
				polylineDistance(p, h.Pts, best, pg.seam != 0)
			}
		}
	}
	for _, part := range g.Parts {
		part.distanceInto(p, best)
	}
}

// wrapLon folds a longitude difference into [-180, 180] so a point at 179.9
// sees a place at -179.9 as 0.2 degrees away, not 359.8.
func wrapLon(d float64) float64 {
	for d > 180 {
		d -= 360
	}
	for d < -180 {
		d += 360
	}
	return d
}

// polylineDistance lowers *best to the distance from p to the polyline pts.
//
// Edges are straight in longitude/latitude, as RFC 7946 defines them (and as
// Contains treats them). A planar pass in a frame centred on p finds a
// candidate quickly; because that frame is only approximate at high latitudes
// and for long edges, every edge that could still beat the candidate is then
// refined on the sphere, so the result is exact to numerical precision
// everywhere, including near the poles and across the antimeridian.
func polylineDistance(p Point, pts []Point, best *float64, skipSeam bool) {
	if len(pts) == 0 {
		return
	}
	if len(pts) == 1 {
		if d := HaversineMeters(p, pts[0]); d < *best {
			*best = d
		}
		return
	}
	cosLat, sinLat := math.Cos(p.Lat*math.Pi/180), math.Sin(p.Lat*math.Pi/180)
	// Pass 1: planar distance to every edge, in a frame centred on p. It seeds
	// *best with a true (haversine) upper bound and finds the smallest planar
	// squared distance.
	bestSq := math.Inf(1)
	var bestPt Point
	for i := 0; i < len(pts)-1; i++ {
		a, b := pts[i], pts[i+1]
		if skipSeam && isSeamEdge(a, b) {
			continue
		}
		sq, t := planarEdge(p, a, b, cosLat, sinLat)
		if sq < bestSq {
			bestSq = sq
			bestPt = Point{Lat: a.Lat + t*(b.Lat-a.Lat), Lon: a.Lon + t*wrapLon(b.Lon-a.Lon)}
		}
	}
	if math.IsInf(bestSq, 1) {
		return
	}
	if d := HaversineMeters(p, bestPt); d < *best {
		*best = d
	}
	// Pass 2: refine on the sphere only the edges that can still win. The
	// planar frame is accurate for short edges away from the poles, so an edge
	// whose planar distance is clearly worse than the best cannot beat it;
	// near the poles or for long edges the frame says little, so all of those
	// are refined.
	nearPole := math.Abs(p.Lat) > 60
	for i := 0; i < len(pts)-1; i++ {
		a, b := pts[i], pts[i+1]
		if skipSeam && isSeamEdge(a, b) {
			continue
		}
		sq, t0 := planarEdge(p, a, b, cosLat, sinLat)
		short := !nearPole && math.Abs(wrapLon(b.Lon-a.Lon)) < 3 && math.Abs(b.Lat-a.Lat) < 3
		if short && sq > bestSq*1.006+1e-12 { // 0.6% on the squared distance = 0.3% on the distance
			continue
		}
		var d float64
		if short {
			d = refineSegment(p, a, b, t0)
		} else {
			d = segmentDistanceMeters(p, a, b)
		}
		if d < *best {
			*best = d
		}
	}
}

// planarEdge returns the squared planar distance (degrees, longitude scaled by
// cos latitude) from p to the segment a-b and the parameter of the nearest point.
//
// Longitude is scaled by cos of the latitude midway between p and the edge
// (a second-order expansion around p), which keeps the frame accurate for edges
// at a different latitude than p.
func planarEdge(p, a, b Point, cosLat, sinLat float64) (sq, t float64) {
	dLon := wrapLon(b.Lon - a.Lon)
	dl := ((a.Lat+b.Lat)/2 - p.Lat) / 2 * (math.Pi / 180)
	cl := cosLat - sinLat*dl - 0.5*cosLat*dl*dl
	ax, ay := wrapLon(a.Lon-p.Lon)*cl, a.Lat-p.Lat
	dx, dy := dLon*cl, b.Lat-a.Lat
	if l2 := dx*dx + dy*dy; l2 > 0 {
		t = -(ax*dx + ay*dy) / l2
		if t < 0 {
			t = 0
		} else if t > 1 {
			t = 1
		}
	}
	cx, cy := ax+t*dx, ay+t*dy
	return cx*cx + cy*cy, t
}

// refineSegment minimises the haversine distance on a short segment in a
// narrow bracket around the planar solution t0 (golden section, ~14 steps).
func refineSegment(p, a, b Point, t0 float64) float64 {
	dLat, dLon := b.Lat-a.Lat, wrapLon(b.Lon-a.Lon)
	at := func(t float64) float64 {
		return HaversineMeters(p, Point{Lat: a.Lat + t*dLat, Lon: a.Lon + t*dLon})
	}
	lo, hi := math.Max(0, t0-0.25), math.Min(1, t0+0.25)
	const phi = 0.6180339887498949
	x1, x2 := hi-phi*(hi-lo), lo+phi*(hi-lo)
	f1, f2 := at(x1), at(x2)
	for it := 0; it < 14; it++ {
		if f1 < f2 {
			hi, x2, f2 = x2, x1, f1
			x1 = hi - phi*(hi-lo)
			f1 = at(x1)
		} else {
			lo, x1, f1 = x1, x2, f2
			x2 = lo + phi*(hi-lo)
			f2 = at(x2)
		}
	}
	// The ends of the bracket are candidates too (the minimum may sit on a vertex).
	return math.Min(math.Min(f1, f2), math.Min(at(math.Max(0, t0-0.25)), at(math.Min(1, t0+0.25))))
}

// segmentDistanceMeters minimises the haversine distance from p along the
// lon/lat-linear segment a-b: a coarse scan locates the basin and a golden
// section search refines it.
func segmentDistanceMeters(p, a, b Point) float64 {
	dLat, dLon := b.Lat-a.Lat, wrapLon(b.Lon-a.Lon)
	at := func(t float64) float64 {
		return HaversineMeters(p, Point{Lat: a.Lat + t*dLat, Lon: a.Lon + t*dLon})
	}
	const n = 16
	bi, bd := 0, math.Inf(1)
	for i := 0; i <= n; i++ {
		if d := at(float64(i) / n); d < bd {
			bi, bd = i, d
		}
	}
	lo, hi := math.Max(0, float64(bi-1)/n), math.Min(1, float64(bi+1)/n)
	const phi = 0.6180339887498949
	x1, x2 := hi-phi*(hi-lo), lo+phi*(hi-lo)
	f1, f2 := at(x1), at(x2)
	for it := 0; it < 40; it++ {
		if f1 < f2 {
			hi, x2, f2 = x2, x1, f1
			x1 = hi - phi*(hi-lo)
			f1 = at(x1)
		} else {
			lo, x1, f1 = x1, x2, f2
			x2 = lo + phi*(hi-lo)
			f2 = at(x2)
		}
	}
	return math.Min(bd, math.Min(f1, f2))
}

// ---- relations between geometries ------------------------------------------

// Intersects reports whether a and b share at least one point (touching
// counts). It is exact for the vertex/edge geometry stored: containment in
// either direction, any boundary crossing, or any shared vertex.
func (g *Geometry) Intersects(o *Geometry) bool {
	if g.Empty() || o.Empty() || !g.Box.Intersects(o.Box) {
		return false
	}
	for _, ga := range g.leaves() {
		for _, gb := range o.leaves() {
			if leafIntersects(ga, gb) {
				return true
			}
		}
	}
	return false
}

// Within reports whether every point of g lies inside o (o's boundary
// included). Holes of o and boundary crossings are honoured: a polygon that
// pokes out of o, or covers one of o's holes, is not within it.
func (g *Geometry) Within(o *Geometry) bool {
	if g.Empty() || o.Empty() || !o.Box.Contains(g.Box) {
		return false
	}
	for _, ga := range g.leaves() {
		if !leafWithin(ga, o) {
			return false
		}
	}
	return len(g.leaves()) > 0
}

// leaves flattens GeometryCollections.
func (g *Geometry) leaves() []*Geometry {
	if g.Type != TypeGeometryCollection {
		return []*Geometry{g}
	}
	var out []*Geometry
	for _, p := range g.Parts {
		out = append(out, p.leaves()...)
	}
	return out
}

func leafIntersects(a, b *Geometry) bool {
	if !a.Box.Intersects(b.Box) {
		return false
	}
	// Points.
	for _, p := range a.Points {
		if b.Contains(p) || b.onLine(p) {
			return true
		}
	}
	for _, p := range b.Points {
		if a.Contains(p) || a.onLine(p) {
			return true
		}
	}
	// One area inside the other: test a representative vertex each way.
	for _, rep := range a.representatives() {
		if len(b.Polys) > 0 && b.Contains(rep) {
			return true
		}
	}
	for _, rep := range b.representatives() {
		if len(a.Polys) > 0 && a.Contains(rep) {
			return true
		}
	}
	// Boundary / line crossings.
	for _, ea := range a.edgeSets() {
		for _, eb := range b.edgeSets() {
			if edgeSetsIntersect(ea, eb) {
				return true
			}
		}
	}
	return false
}

func leafWithin(a, o *Geometry) bool {
	// Every vertex must be inside o.
	ok := true
	a.eachAllVertex(func(p Point) {
		if ok && !o.Contains(p) {
			ok = false
		}
	})
	if !ok {
		return false
	}
	// No boundary of a may properly cross a boundary of o.
	for _, ea := range a.edgeSets() {
		for _, eo := range o.edgeSets() {
			if edgeSetsCross(ea, eo) {
				return false
			}
		}
	}
	// o's holes must not sit inside a polygon of a.
	for _, pg := range o.allPolys() {
		for _, h := range pg.Holes {
			if len(a.Polys) > 0 && a.Contains(h.Pts[0]) && !onAnyRing(a, h.Pts[0]) {
				return false
			}
		}
	}
	return true
}

func (g *Geometry) allPolys() []*Polygon {
	out := append([]*Polygon(nil), g.Polys...)
	for _, p := range g.Parts {
		out = append(out, p.allPolys()...)
	}
	return out
}

func onAnyRing(g *Geometry, p Point) bool {
	for _, pg := range g.allPolys() {
		if pg.Outer.locate(p) == locBoundary {
			return true
		}
		for _, h := range pg.Holes {
			if h.locate(p) == locBoundary {
				return true
			}
		}
	}
	return false
}

func (g *Geometry) eachAllVertex(fn func(Point)) {
	for _, p := range g.Points {
		fn(p)
	}
	for _, l := range g.Lines {
		for _, p := range l {
			fn(p)
		}
	}
	for _, pg := range g.Polys {
		for _, p := range pg.Outer.Pts {
			fn(p)
		}
		for _, h := range pg.Holes {
			for _, p := range h.Pts {
				fn(p)
			}
		}
	}
	for _, part := range g.Parts {
		part.eachAllVertex(fn)
	}
}

// onLine reports whether p lies on one of g's lines.
func (g *Geometry) onLine(p Point) bool {
	for _, l := range g.Lines {
		for i := 0; i < len(l)-1; i++ {
			if onSegment(p, l[i], l[i+1]) {
				return true
			}
		}
	}
	return false
}

// representatives returns one vertex per polygon and line, used to detect
// whole-geometry containment.
func (g *Geometry) representatives() []Point {
	var out []Point
	for _, pg := range g.Polys {
		out = append(out, pg.Outer.Pts[0])
	}
	for _, l := range g.Lines {
		out = append(out, l[0])
	}
	return out
}

// edgeSet is one boundary or line to test for crossings.
type edgeSet struct {
	pts  []Point
	ring *Ring // non-nil for polygon rings: carries the slab index
	box  BBox
}

func (g *Geometry) edgeSets() []edgeSet {
	var out []edgeSet
	for _, l := range g.Lines {
		out = append(out, edgeSet{pts: l, box: boxOf(l)})
	}
	for _, pg := range g.Polys {
		out = append(out, edgeSet{pts: pg.Outer.Pts, ring: pg.Outer, box: pg.Outer.Box})
		for _, h := range pg.Holes {
			out = append(out, edgeSet{pts: h.Pts, ring: h, box: h.Box})
		}
	}
	return out
}

// edgeSetsIntersect: any segment of a touches or crosses any segment of b.
func edgeSetsIntersect(a, b edgeSet) bool { return edgeSetsTest(a, b, false) }

// edgeSetsCross: any segment of a properly crosses a segment of b (interiors
// intersect at a single point where they switch sides).
func edgeSetsCross(a, b edgeSet) bool { return edgeSetsTest(a, b, true) }

func edgeSetsTest(a, b edgeSet, properOnly bool) bool {
	if !a.box.Intersects(b.box) {
		return false
	}
	// Walk the set with fewer edges; probe the other (slab-indexed if it is
	// a large ring).
	if len(a.pts) > len(b.pts) {
		a, b = b, a
	}
	for i := 0; i < len(a.pts)-1; i++ {
		p1, p2 := a.pts[i], a.pts[i+1]
		seg := BBox{
			MinLat: math.Min(p1.Lat, p2.Lat), MaxLat: math.Max(p1.Lat, p2.Lat),
			MinLon: math.Min(p1.Lon, p2.Lon), MaxLon: math.Max(p1.Lon, p2.Lon),
		}
		if !seg.Intersects(b.box) {
			continue
		}
		if b.ring != nil && b.ring.slabs != nil {
			for s := b.ring.slab(seg.MinLat); s <= b.ring.slab(seg.MaxLat); s++ {
				for _, j := range b.ring.slabs[s] {
					if segmentsHit(p1, p2, b.pts[j], b.pts[j+1], properOnly) {
						return true
					}
				}
			}
			continue
		}
		for j := 0; j < len(b.pts)-1; j++ {
			if segmentsHit(p1, p2, b.pts[j], b.pts[j+1], properOnly) {
				return true
			}
		}
	}
	return false
}

func orient(a, b, c Point) float64 {
	return (b.Lon-a.Lon)*(c.Lat-a.Lat) - (b.Lat-a.Lat)*(c.Lon-a.Lon)
}

func segmentsHit(p1, p2, q1, q2 Point, properOnly bool) bool {
	d1, d2 := orient(q1, q2, p1), orient(q1, q2, p2)
	d3, d4 := orient(p1, p2, q1), orient(p1, p2, q2)
	if ((d1 > 0 && d2 < 0) || (d1 < 0 && d2 > 0)) && ((d3 > 0 && d4 < 0) || (d3 < 0 && d4 > 0)) {
		return true
	}
	if properOnly {
		return false
	}
	return (d1 == 0 && onSegment(p1, q1, q2)) || (d2 == 0 && onSegment(p2, q1, q2)) ||
		(d3 == 0 && onSegment(q1, p1, p2)) || (d4 == 0 && onSegment(q2, p1, p2))
}

// ---- radius search window --------------------------------------------------

// RadiusBoxes is RadiusBox that also handles windows crossing the
// antimeridian: a circle around longitude 179.9 reaches -179.9, so the window
// is split into up to two boxes whose union covers the circle.
func RadiusBoxes(p Point, radius float64) []BBox {
	b := RadiusBox(p, radius)
	if b.MinLon == -180 && b.MaxLon == 180 {
		return []BBox{b}
	}
	worst := math.Max(math.Abs(b.MinLat), math.Abs(b.MaxLat))
	dLon := radius / (metersPerDegreeLat * math.Cos(worst*math.Pi/180))
	lo, hi := p.Lon-dLon, p.Lon+dLon
	switch {
	case lo < -180:
		west := b
		west.MinLon, west.MaxLon = lo+360, 180
		east := b
		east.MinLon, east.MaxLon = -180, hi
		return []BBox{east, west}
	case hi > 180:
		east := b
		east.MinLon, east.MaxLon = lo, 180
		west := b
		west.MinLon, west.MaxLon = -180, hi-360
		return []BBox{east, west}
	}
	return []BBox{b}
}

// RadiusBox returns a lat/lon box that contains every point within radius
// metres of p (clamped to valid coordinates; whole longitude range near the
// poles).
func RadiusBox(p Point, radius float64) BBox {
	dLat := radius / metersPerDegreeLat
	b := BBox{
		MinLat: math.Max(-90, p.Lat-dLat), MaxLat: math.Min(90, p.Lat+dLat),
		MinLon: -180, MaxLon: 180,
	}
	worst := math.Max(math.Abs(b.MinLat), math.Abs(b.MaxLat))
	if worst < 89.5 {
		dLon := radius / (metersPerDegreeLat * math.Cos(worst*math.Pi/180))
		if dLon < 180 {
			b.MinLon, b.MaxLon = math.Max(-180, p.Lon-dLon), math.Min(180, p.Lon+dLon)
		}
	}
	return b
}

// isSeamEdge reports an edge lying on the antimeridian: the cut that splitting
// a polygon there introduces. It is not part of the real boundary.
func isSeamEdge(a, b Point) bool {
	return a.Lon == b.Lon && math.Abs(a.Lon) == 180
}
