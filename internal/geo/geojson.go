package geo

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"unsafe"
)

// GeoJSON geometry type names.
const (
	TypePoint              = "Point"
	TypeMultiPoint         = "MultiPoint"
	TypeLineString         = "LineString"
	TypeMultiLineString    = "MultiLineString"
	TypePolygon            = "Polygon"
	TypeMultiPolygon       = "MultiPolygon"
	TypeGeometryCollection = "GeometryCollection"
)

// ErrInvalidGeoJSON wraps every GeoJSON parse/validation failure.
var ErrInvalidGeoJSON = errors.New("geo: invalid GeoJSON")

func geoErr(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidGeoJSON, fmt.Sprintf(format, a...))
}

// Geometry is a parsed, validated GeoJSON geometry. Positions are stored as
// Points (GeoJSON order is [lon, lat]; Point is {Lat, Lon}). A Geometry is
// immutable after parsing and safe for concurrent use.
type Geometry struct {
	Type   string
	Points []Point    // Point, MultiPoint
	Lines  [][]Point  // LineString, MultiLineString
	Polys  []*Polygon // Polygon, MultiPolygon
	Parts  []*Geometry
	Box    BBox
	// Vertices is the total vertex count, used for cache accounting.
	Vertices int
}

// Empty reports whether the geometry has no coordinates at all (an RFC 7946
// "empty" geometry such as {"type":"MultiPolygon","coordinates":[]}). Empty
// geometries contain nothing, intersect nothing and have no bounding box.
func (g *Geometry) Empty() bool { return g.Vertices == 0 }

// Polygon is an outer ring with optional holes.
type Polygon struct {
	Outer *Ring
	Holes []*Ring
	// seam is non-zero for the pieces of one polygon that was cut at the
	// antimeridian; pieces of the same polygon share the value.
	seam int
}

// Ring is a closed linear ring with a bounding box and a slab index that
// makes point location cost O(edges in one latitude band), not O(edges).
type Ring struct {
	Pts   []Point // closed: first == last
	Box   BBox
	y0    float64
	invH  float64
	slabs [][]int32 // edge indexes per latitude band; nil for tiny rings
}

const slabMinEdges = 24

func newRing(pts []Point) *Ring {
	r := &Ring{Pts: pts, Box: boxOf(pts)}
	n := len(pts) - 1
	if n < slabMinEdges {
		return r
	}
	ns := n / 6
	if ns < 4 {
		ns = 4
	}
	if ns > 4096 {
		ns = 4096
	}
	h := r.Box.MaxLat - r.Box.MinLat
	if h <= 0 {
		return r
	}
	r.y0, r.invH = r.Box.MinLat, float64(ns)/h
	r.slabs = make([][]int32, ns)
	for i := 0; i < n; i++ {
		lo, hi := pts[i].Lat, pts[i+1].Lat
		if lo > hi {
			lo, hi = hi, lo
		}
		for s := r.slab(lo); s <= r.slab(hi); s++ {
			r.slabs[s] = append(r.slabs[s], int32(i))
		}
	}
	return r
}

func (r *Ring) slab(lat float64) int {
	s := int((lat - r.y0) * r.invH)
	if s < 0 {
		return 0
	}
	if s >= len(r.slabs) {
		return len(r.slabs) - 1
	}
	return s
}

// Point-location results.
const (
	locOutside  = 0
	locInside   = 1
	locBoundary = 2
)

func (r *Ring) locate(p Point) int {
	if !r.Box.ContainsPoint(p) {
		return locOutside
	}
	inside := false
	test := func(i int) bool {
		a, b := r.Pts[i], r.Pts[i+1]
		if onSegment(p, a, b) {
			return true
		}
		if (a.Lat > p.Lat) != (b.Lat > p.Lat) {
			if p.Lon < a.Lon+(p.Lat-a.Lat)/(b.Lat-a.Lat)*(b.Lon-a.Lon) {
				inside = !inside
			}
		}
		return false
	}
	if r.slabs != nil {
		for _, i := range r.slabs[r.slab(p.Lat)] {
			if test(int(i)) {
				return locBoundary
			}
		}
	} else {
		for i := 0; i < len(r.Pts)-1; i++ {
			if test(i) {
				return locBoundary
			}
		}
	}
	if inside {
		return locInside
	}
	return locOutside
}

// Contains reports whether p lies in the polygon (boundary included, holes
// excluded except on their boundary).
func (pg *Polygon) Contains(p Point) bool {
	switch pg.Outer.locate(p) {
	case locOutside:
		return false
	case locBoundary:
		return true
	}
	for _, h := range pg.Holes {
		switch h.locate(p) {
		case locInside:
			return false
		case locBoundary:
			return true
		}
	}
	return true
}

// Contains reports whether p lies in any polygon of g. Point geometries
// contain only an identical point; lines contain nothing.
func (g *Geometry) Contains(p Point) bool {
	if !g.Box.ContainsPoint(p) {
		return false
	}
	switch g.Type {
	case TypePolygon, TypeMultiPolygon:
		onSeam := math.Abs(p.Lon) == 180
		if onSeam && containsOnSeam(g.Polys, p) {
			return true
		}
		for _, pg := range g.Polys {
			if onSeam && pg.seam != 0 {
				continue // answered by containsOnSeam
			}
			if pg.Outer.Box.ContainsPoint(p) && pg.Contains(p) {
				return true
			}
		}
	case TypePoint, TypeMultiPoint:
		for _, q := range g.Points {
			if q == p {
				return true
			}
		}
	case TypeGeometryCollection:
		for _, part := range g.Parts {
			if part.Contains(p) {
				return true
			}
		}
	}
	return false
}

func boxOf(pts []Point) BBox {
	b := BBox{MinLat: math.Inf(1), MinLon: math.Inf(1), MaxLat: math.Inf(-1), MaxLon: math.Inf(-1)}
	for _, p := range pts {
		b.MinLat, b.MaxLat = math.Min(b.MinLat, p.Lat), math.Max(b.MaxLat, p.Lat)
		b.MinLon, b.MaxLon = math.Min(b.MinLon, p.Lon), math.Max(b.MaxLon, p.Lon)
	}
	return b
}

func unionBox(a, b BBox) BBox {
	return BBox{
		MinLat: math.Min(a.MinLat, b.MinLat), MinLon: math.Min(a.MinLon, b.MinLon),
		MaxLat: math.Max(a.MaxLat, b.MaxLat), MaxLon: math.Max(a.MaxLon, b.MaxLon),
	}
}

func emptyBox() BBox {
	return BBox{MinLat: math.Inf(1), MinLon: math.Inf(1), MaxLat: math.Inf(-1), MaxLon: math.Inf(-1)}
}

// ---- parsing ----------------------------------------------------------

type rawGeometry struct {
	Type        string            `json:"type"`
	Coordinates json.RawMessage   `json:"coordinates"`
	Geometries  []json.RawMessage `json:"geometries"`
	Geometry    json.RawMessage   `json:"geometry"` // when data is a Feature
}

// ParseGeoJSON parses a GeoJSON geometry object. A Feature is accepted and
// its geometry used; a FeatureCollection is rejected (use
// ParseFeatureCollection). Coordinates are validated: finite numbers,
// longitude in [-180,180], latitude in [-90,90], closed rings of at least
// four positions, lines of at least two.
func ParseGeoJSON(data []byte) (*Geometry, error) {
	var rg rawGeometry
	if err := json.Unmarshal(data, &rg); err != nil {
		return nil, geoErr("%v", err)
	}
	return buildGeometry(&rg, 0)
}

func buildGeometry(rg *rawGeometry, depth int) (*Geometry, error) {
	if depth > 8 {
		return nil, geoErr("GeometryCollection nested too deeply")
	}
	g := &Geometry{Type: rg.Type, Box: emptyBox()}
	sc := &coordScanner{}
	switch rg.Type {
	case "Feature":
		if len(bytes.TrimSpace(rg.Geometry)) == 0 || string(bytes.TrimSpace(rg.Geometry)) == "null" {
			return nil, geoErr("Feature has no geometry")
		}
		return ParseGeoJSON(rg.Geometry)
	case TypePoint:
		if isEmptyArray(rg.Coordinates) {
			break // an empty Point
		}
		sc.reset(rg.Coordinates)
		p, err := sc.position()
		if err != nil {
			return nil, err
		}
		g.Points, g.Vertices = []Point{p}, 1
	case TypeMultiPoint:
		sc.reset(rg.Coordinates)
		pts, err := sc.positions()
		if err != nil {
			return nil, err
		}
		g.Points, g.Vertices = pts, len(pts)
	case TypeLineString:
		sc.reset(rg.Coordinates)
		pts, err := sc.positions()
		if err != nil {
			return nil, err
		}
		if len(pts) < 2 {
			return nil, geoErr("LineString needs at least 2 positions")
		}
		g.Lines, g.Vertices = [][]Point{pts}, len(pts)
	case TypeMultiLineString:
		sc.reset(rg.Coordinates)
		lines, err := sc.lines()
		if err != nil {
			return nil, err
		}
		for _, l := range lines {
			if len(l) < 2 {
				return nil, geoErr("LineString needs at least 2 positions")
			}
			g.Vertices += len(l)
		}
		g.Lines = lines
	case TypePolygon:
		sc.reset(rg.Coordinates)
		rings, err := sc.lines()
		if err != nil {
			return nil, err
		}
		if len(rings) == 0 {
			break // an empty Polygon
		}
		pgs, err := newPolygons(rings)
		if err != nil {
			return nil, err
		}
		g.Polys = pgs
		g.Vertices = ringVertices(rings)
	case TypeMultiPolygon:
		sc.reset(rg.Coordinates)
		polys, err := sc.polygons()
		if err != nil {
			return nil, err
		}
		for _, rings := range polys {
			if len(rings) == 0 {
				continue // an empty member polygon
			}
			pgs, err := newPolygons(rings)
			if err != nil {
				return nil, err
			}
			g.Polys = append(g.Polys, pgs...)
			g.Vertices += ringVertices(rings)
		}
	case TypeGeometryCollection:
		for _, raw := range rg.Geometries {
			var sub rawGeometry
			if err := json.Unmarshal(raw, &sub); err != nil {
				return nil, geoErr("%v", err)
			}
			part, err := buildGeometry(&sub, depth+1)
			if err != nil {
				return nil, err
			}
			g.Parts = append(g.Parts, part)
			g.Vertices += part.Vertices
		}
	case "FeatureCollection":
		return nil, geoErr("FeatureCollection is not a geometry")
	default:
		return nil, geoErr("unsupported type %q", rg.Type)
	}
	g.computeBox()
	return g, nil
}

func isEmptyArray(raw []byte) bool {
	b := bytes.TrimSpace(raw)
	if len(b) < 2 || b[0] != '[' || b[len(b)-1] != ']' {
		return false
	}
	return len(bytes.TrimSpace(b[1:len(b)-1])) == 0
}

func ringVertices(rings [][]Point) int {
	n := 0
	for _, r := range rings {
		n += len(r)
	}
	return n
}

func newPolygon(rings [][]Point) (*Polygon, error) {
	if len(rings) == 0 {
		return nil, geoErr("Polygon has no rings")
	}
	pg := &Polygon{}
	for i, pts := range rings {
		if len(pts) < 4 {
			return nil, geoErr("linear ring needs at least 4 positions, got %d", len(pts))
		}
		if pts[0] != pts[len(pts)-1] {
			return nil, geoErr("linear ring is not closed")
		}
		r := newRing(pts)
		if i == 0 {
			pg.Outer = r
		} else {
			pg.Holes = append(pg.Holes, r)
		}
	}
	return pg, nil
}

func (g *Geometry) computeBox() {
	b := emptyBox()
	if len(g.Points) > 0 {
		b = unionBox(b, boxOf(g.Points))
	}
	for _, l := range g.Lines {
		b = unionBox(b, boxOf(l))
	}
	for _, p := range g.Polys {
		b = unionBox(b, p.Outer.Box)
	}
	for _, part := range g.Parts {
		b = unionBox(b, part.Box)
	}
	g.Box = b
}

// FeatureRecord is one Feature of a collection with its raw JSON parts, so
// callers can store geometry and properties verbatim.
type FeatureRecord struct {
	ID         json.RawMessage // nil when absent
	Properties json.RawMessage // nil when absent or null
	Geometry   json.RawMessage // compact JSON of the geometry; nil when the geometry is null
	Parsed     *Geometry       // nil when the geometry is null
}

// ParseFeatureCollection parses a FeatureCollection (or a single Feature or
// bare geometry, returned as one record). Every geometry is validated. A
// Feature whose geometry is null is kept with Parsed == nil.
func ParseFeatureCollection(data []byte) ([]FeatureRecord, error) {
	var top struct {
		Type     string            `json:"type"`
		Features []json.RawMessage `json:"features"`
	}
	if err := json.Unmarshal(data, &top); err != nil {
		return nil, geoErr("%v", err)
	}
	switch top.Type {
	case "FeatureCollection":
		out := make([]FeatureRecord, 0, len(top.Features))
		for i, raw := range top.Features {
			rec, err := parseFeature(raw)
			if err != nil {
				return nil, fmt.Errorf("feature %d: %w", i, err)
			}
			out = append(out, rec)
		}
		return out, nil
	case "Feature":
		rec, err := parseFeature(data)
		return []FeatureRecord{rec}, err
	default:
		g, err := ParseGeoJSON(data)
		if err != nil {
			return nil, err
		}
		var buf bytes.Buffer
		if err := json.Compact(&buf, data); err != nil {
			return nil, geoErr("%v", err)
		}
		return []FeatureRecord{{Geometry: buf.Bytes(), Parsed: g}}, nil
	}
}

func parseFeature(raw []byte) (FeatureRecord, error) {
	var f struct {
		Type       string          `json:"type"`
		ID         json.RawMessage `json:"id"`
		Properties json.RawMessage `json:"properties"`
		Geometry   json.RawMessage `json:"geometry"`
	}
	if err := json.Unmarshal(raw, &f); err != nil {
		return FeatureRecord{}, geoErr("%v", err)
	}
	if f.Type != "Feature" {
		return FeatureRecord{}, geoErr("expected Feature, got %q", f.Type)
	}
	rec := FeatureRecord{ID: f.ID}
	if gtext := bytes.TrimSpace(f.Geometry); len(gtext) > 0 && string(gtext) != "null" {
		g, err := ParseGeoJSON(f.Geometry)
		if err != nil {
			return FeatureRecord{}, err
		}
		var geom bytes.Buffer
		if err := json.Compact(&geom, f.Geometry); err != nil {
			return FeatureRecord{}, geoErr("%v", err)
		}
		rec.Geometry, rec.Parsed = geom.Bytes(), g
	} // else: an "unlocated" Feature (geometry null) is legal GeoJSON
	if p := bytes.TrimSpace(f.Properties); len(p) > 0 && string(p) != "null" {
		var props bytes.Buffer
		if err := json.Compact(&props, p); err != nil {
			return FeatureRecord{}, geoErr("%v", err)
		}
		rec.Properties = props.Bytes()
	}
	return rec, nil
}

// ---- coordinate scanner ----------------------------------------------

// coordScanner reads nested JSON number arrays without building
// intermediate []any values. It enforces GeoJSON coordinate ranges.
type coordScanner struct {
	b []byte
	i int
}

func (s *coordScanner) reset(b []byte) { s.b, s.i = b, 0 }

func (s *coordScanner) ws() {
	for s.i < len(s.b) {
		switch s.b[s.i] {
		case ' ', '\t', '\n', '\r':
			s.i++
		default:
			return
		}
	}
}

func (s *coordScanner) expect(c byte) error {
	s.ws()
	if s.i >= len(s.b) || s.b[s.i] != c {
		return geoErr("malformed coordinates: expected %q at offset %d", c, s.i)
	}
	s.i++
	return nil
}

func (s *coordScanner) peek(c byte) bool {
	s.ws()
	return s.i < len(s.b) && s.b[s.i] == c
}

func (s *coordScanner) number() (float64, error) {
	s.ws()
	st := s.i
	for s.i < len(s.b) {
		c := s.b[s.i]
		if c >= '0' && c <= '9' || c == '-' || c == '+' || c == '.' || c == 'e' || c == 'E' {
			s.i++
			continue
		}
		break
	}
	if st == s.i {
		return 0, geoErr("malformed coordinates: expected number at offset %d", st)
	}
	f, err := strconv.ParseFloat(unsafe.String(&s.b[st], s.i-st), 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, geoErr("bad number %q", s.b[st:s.i])
	}
	return f, nil
}

// position reads [lon, lat(, extra...)].
func (s *coordScanner) position() (Point, error) {
	if err := s.expect('['); err != nil {
		return Point{}, err
	}
	lon, err := s.number()
	if err != nil {
		return Point{}, err
	}
	if err := s.expect(','); err != nil {
		return Point{}, geoErr("position needs at least [lon, lat]")
	}
	lat, err := s.number()
	if err != nil {
		return Point{}, err
	}
	for s.peek(',') { // altitude / extra members are ignored
		s.i++
		if _, err := s.number(); err != nil {
			return Point{}, err
		}
	}
	if err := s.expect(']'); err != nil {
		return Point{}, err
	}
	p := Point{Lat: lat, Lon: lon}
	if !p.Valid() {
		return Point{}, geoErr("position out of range: lon=%v lat=%v (GeoJSON order is [lon, lat])", lon, lat)
	}
	return p, nil
}

// list reads '[' item (',' item)* ']' (possibly empty), calling item for each.
func (s *coordScanner) list(item func() error) error {
	if err := s.expect('['); err != nil {
		return err
	}
	if s.peek(']') {
		s.i++
		return nil
	}
	for {
		if err := item(); err != nil {
			return err
		}
		if s.peek(',') {
			s.i++
			continue
		}
		return s.expect(']')
	}
}

func (s *coordScanner) positions() ([]Point, error) {
	var pts []Point
	// A cheap capacity hint: commas / 2 is an upper bound on positions.
	pts = make([]Point, 0, bytes.Count(s.b[s.i:], []byte("],"))+1)
	err := s.list(func() error {
		p, err := s.position()
		pts = append(pts, p)
		return err
	})
	return pts, err
}

func (s *coordScanner) lines() ([][]Point, error) {
	var out [][]Point
	err := s.list(func() error {
		pts, err := s.positions()
		out = append(out, pts)
		return err
	})
	return out, err
}

func (s *coordScanner) polygons() ([][][]Point, error) {
	var out [][][]Point
	err := s.list(func() error {
		rings, err := s.lines()
		out = append(out, rings)
		return err
	})
	return out, err
}

// ---- measures ---------------------------------------------------------

// AreaKm2 returns the spherical surface area of the polygonal parts of g in
// square kilometres (outer rings minus holes). Non-polygonal geometries have
// area 0. Accurate for regions that do not cross the antimeridian.
func (g *Geometry) AreaKm2() float64 {
	total := 0.0
	for _, pg := range g.Polys {
		a := ringAreaKm2(pg.Outer.Pts)
		for _, h := range pg.Holes {
			a -= ringAreaKm2(h.Pts)
		}
		total += a
	}
	for _, part := range g.Parts {
		total += part.AreaKm2()
	}
	return total
}

func ringAreaKm2(pts []Point) float64 {
	sum := 0.0
	for i := 0; i < len(pts)-1; i++ {
		a, b := pts[i], pts[i+1]
		sum += (b.Lon - a.Lon) * math.Pi / 180 *
			(2 + math.Sin(a.Lat*math.Pi/180) + math.Sin(b.Lat*math.Pi/180))
	}
	r := EarthRadiusMeters / 1000
	return math.Abs(sum) * r * r / 2
}

// Centroid returns an area-weighted centroid for polygonal geometries, the
// vertex mean for points/lines, and the box centre as a last resort.
func (g *Geometry) Centroid() Point {
	var wx, wy, wsum float64
	g.accumulateCentroid(&wx, &wy, &wsum)
	if wsum != 0 {
		return Point{Lat: wy / wsum, Lon: wx / wsum}
	}
	var n float64
	var sx, sy float64
	g.eachVertex(func(p Point) { sx += p.Lon; sy += p.Lat; n++ })
	if n > 0 {
		return Point{Lat: sy / n, Lon: sx / n}
	}
	return g.Box.Center()
}

func (g *Geometry) eachVertex(fn func(Point)) {
	for _, p := range g.Points {
		fn(p)
	}
	for _, l := range g.Lines {
		for _, p := range l {
			fn(p)
		}
	}
	for _, pg := range g.Polys {
		for _, p := range pg.Outer.Pts[:len(pg.Outer.Pts)-1] {
			fn(p)
		}
	}
	for _, part := range g.Parts {
		part.eachVertex(fn)
	}
}

func (g *Geometry) accumulateCentroid(wx, wy, wsum *float64) {
	for _, pg := range g.Polys {
		cx, cy, a := ringCentroid(pg.Outer.Pts)
		*wx, *wy, *wsum = *wx+cx*a, *wy+cy*a, *wsum+a
		for _, h := range pg.Holes {
			cx, cy, a := ringCentroid(h.Pts)
			*wx, *wy, *wsum = *wx-cx*a, *wy-cy*a, *wsum-a
		}
	}
	for _, part := range g.Parts {
		part.accumulateCentroid(wx, wy, wsum)
	}
}

// ringCentroid returns the planar centroid and absolute area of a ring.
func ringCentroid(pts []Point) (cx, cy, area float64) {
	var a2, sx, sy float64
	// Shift to the first vertex for numerical stability.
	o := pts[0]
	for i := 0; i < len(pts)-1; i++ {
		x0, y0 := pts[i].Lon-o.Lon, pts[i].Lat-o.Lat
		x1, y1 := pts[i+1].Lon-o.Lon, pts[i+1].Lat-o.Lat
		cr := x0*y1 - x1*y0
		a2 += cr
		sx += (x0 + x1) * cr
		sy += (y0 + y1) * cr
	}
	if a2 == 0 {
		return o.Lon, o.Lat, 0
	}
	return o.Lon + sx/(3*a2), o.Lat + sy/(3*a2), math.Abs(a2 / 2)
}
