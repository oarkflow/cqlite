// Package geo provides geographic primitives (points, bounding boxes,
// haversine distance, point-in-polygon) and an R-tree spatial index.
// It has no dependencies outside the standard library.
package geo

import (
	"errors"
	"fmt"
	"math"
)

// Errors returned by this package.
var (
	ErrInvalidPoint = errors.New("geo: invalid point")
	ErrInvalidBBox  = errors.New("geo: invalid bounding box")
)

// EarthRadiusMeters is the mean Earth radius used by HaversineMeters.
const EarthRadiusMeters = 6371008.8

// Point is a geographic coordinate in degrees.
type Point struct {
	Lat float64
	Lon float64
}

// Valid reports whether p is within [-90,90] latitude and [-180,180]
// longitude and both components are finite.
func (p Point) Valid() bool {
	return !math.IsNaN(p.Lat) && !math.IsNaN(p.Lon) &&
		!math.IsInf(p.Lat, 0) && !math.IsInf(p.Lon, 0) &&
		p.Lat >= -90 && p.Lat <= 90 && p.Lon >= -180 && p.Lon <= 180
}

func (p Point) validate() error {
	if !p.Valid() {
		return fmt.Errorf("%w: lat=%v lon=%v", ErrInvalidPoint, p.Lat, p.Lon)
	}
	return nil
}

// BBox is an axis-aligned bounding box in degrees. Boxes do not wrap the
// antimeridian: MinLon <= MaxLon always.
type BBox struct {
	MinLat float64
	MinLon float64
	MaxLat float64
	MaxLon float64
}

// PointBBox returns the degenerate box containing exactly p.
func PointBBox(p Point) BBox {
	return BBox{MinLat: p.Lat, MinLon: p.Lon, MaxLat: p.Lat, MaxLon: p.Lon}
}

// Valid reports whether the box is finite, ordered, and in range.
func (b BBox) Valid() bool {
	for _, v := range []float64{b.MinLat, b.MinLon, b.MaxLat, b.MaxLon} {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return false
		}
	}
	return b.MinLat <= b.MaxLat && b.MinLon <= b.MaxLon &&
		b.MinLat >= -90 && b.MaxLat <= 90 &&
		b.MinLon >= -180 && b.MaxLon <= 180
}

func (b BBox) validate() error {
	if !b.Valid() {
		return fmt.Errorf("%w: %+v", ErrInvalidBBox, b)
	}
	return nil
}

// ContainsPoint reports whether p is inside b (boundary inclusive).
func (b BBox) ContainsPoint(p Point) bool {
	return p.Lat >= b.MinLat && p.Lat <= b.MaxLat &&
		p.Lon >= b.MinLon && p.Lon <= b.MaxLon
}

// Contains reports whether other is fully inside b.
func (b BBox) Contains(other BBox) bool {
	return other.MinLat >= b.MinLat && other.MaxLat <= b.MaxLat &&
		other.MinLon >= b.MinLon && other.MaxLon <= b.MaxLon
}

// Intersects reports whether b and other overlap (touching counts).
func (b BBox) Intersects(other BBox) bool {
	return b.MinLat <= other.MaxLat && other.MinLat <= b.MaxLat &&
		b.MinLon <= other.MaxLon && other.MinLon <= b.MaxLon
}

// Area returns the box area in square degrees.
func (b BBox) Area() float64 {
	return (b.MaxLat - b.MinLat) * (b.MaxLon - b.MinLon)
}

// Center returns the box center.
func (b BBox) Center() Point {
	return Point{Lat: (b.MinLat + b.MaxLat) / 2, Lon: (b.MinLon + b.MaxLon) / 2}
}

// Expand returns the smallest box containing both b and other.
func (b BBox) Expand(other BBox) BBox {
	return BBox{
		MinLat: math.Min(b.MinLat, other.MinLat),
		MinLon: math.Min(b.MinLon, other.MinLon),
		MaxLat: math.Max(b.MaxLat, other.MaxLat),
		MaxLon: math.Max(b.MaxLon, other.MaxLon),
	}
}

// Enlargement returns how much b's area would grow to also cover other.
func (b BBox) Enlargement(other BBox) float64 {
	return b.Expand(other).Area() - b.Area()
}

// HaversineMeters returns the great-circle distance between a and b in
// meters. Inputs are assumed valid (see Point.Valid).
func HaversineMeters(a, b Point) float64 {
	const deg = math.Pi / 180
	lat1, lat2 := a.Lat*deg, b.Lat*deg
	dLat := (b.Lat - a.Lat) * deg
	dLon := (b.Lon - a.Lon) * deg
	s := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1)*math.Cos(lat2)*math.Sin(dLon/2)*math.Sin(dLon/2)
	if s > 1 {
		s = 1
	}
	return 2 * EarthRadiusMeters * math.Asin(math.Sqrt(s))
}

// PointInPolygon reports whether p is inside polygon using ray casting in
// the lon/lat plane. Points on an edge or vertex count as inside. The
// polygon may be given open or closed (first point repeated); fewer than
// three distinct vertices contain nothing. Polygons crossing the
// antimeridian are not supported.
func PointInPolygon(p Point, polygon []Point) bool {
	n := len(polygon)
	if n > 1 && polygon[0] == polygon[n-1] {
		n--
	}
	if n < 3 {
		return false
	}
	inside := false
	for i, j := 0, n-1; i < n; j, i = i, i+1 {
		a, b := polygon[j], polygon[i] // edge a -> b
		if onSegment(p, a, b) {
			return true
		}
		// Ray toward +lon; count crossings with the half-open rule so
		// vertices are not double-counted.
		if (a.Lat > p.Lat) != (b.Lat > p.Lat) {
			lonAtLat := a.Lon + (p.Lat-a.Lat)/(b.Lat-a.Lat)*(b.Lon-a.Lon)
			if p.Lon < lonAtLat {
				inside = !inside
			}
		}
	}
	return inside
}

func onSegment(p, a, b Point) bool {
	const eps = 1e-12
	cross := (p.Lon-a.Lon)*(b.Lat-a.Lat) - (p.Lat-a.Lat)*(b.Lon-a.Lon)
	if math.Abs(cross) > eps {
		return false
	}
	return p.Lon >= math.Min(a.Lon, b.Lon)-eps && p.Lon <= math.Max(a.Lon, b.Lon)+eps &&
		p.Lat >= math.Min(a.Lat, b.Lat)-eps && p.Lat <= math.Max(a.Lat, b.Lat)+eps
}

// minDistMeters is a lower bound on the haversine distance from p to any
// point in b (distance to the clamped point). Used for nearest-neighbor
// branch and bound; exact when p is outside along one axis.
func (b BBox) minDistMeters(p Point) float64 {
	clamped := Point{
		Lat: math.Max(b.MinLat, math.Min(b.MaxLat, p.Lat)),
		Lon: math.Max(b.MinLon, math.Min(b.MaxLon, p.Lon)),
	}
	return HaversineMeters(p, clamped)
}
