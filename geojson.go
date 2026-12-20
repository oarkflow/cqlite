package cqlite

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/internal/geo"
)

// ---- SQL functions --------------------------------------------------------
//
// Coordinate arguments follow the engine's other geo functions: latitude
// first, then longitude. GeoJSON *text* is always [longitude, latitude].
//
//	geojson_valid(g)                 1 if g is a valid GeoJSON geometry/Feature
//	geo_geometry_type(g)             'Polygon', 'MultiPolygon', ...
//	geo_bbox(g)                      '[minLon,minLat,maxLon,maxLat]' (GeoJSON bbox)
//	geo_contains(g, lat, lon)        1 if the point lies in g (boundary included)
//	geo_distance_to(g, lat, lon [, unit])   metres (or unit) from the point to the
//	                                 nearest part of g; 0 inside a polygon
//	geo_intersects(a, b)             1 if the two geometries share any point
//	geo_within(a, b)                 1 if every point of a lies inside b
//	geo_intersects_bbox(g, minLat, minLon, maxLat, maxLon)
//	geo_area_km2(g)                  spherical area of polygonal parts
//	geo_centroid(g)                  GeoJSON Point text; geo_centroid_lat/_lon
//	geo_vertices(g)                  number of vertices
//
// Parsed geometries are cached, so applying these to every row of a table
// parses each stored geometry once.

func callGeoJSONFunc(name string, args []any) (any, bool, error) {
	switch name {
	case "geojson_valid", "geo_geometry_type", "geo_bbox", "geo_area_km2",
		"geo_centroid", "geo_centroid_lat", "geo_centroid_lon", "geo_vertices":
		if len(args) != 1 {
			return nil, true, fmt.Errorf("%s expects 1 argument", name)
		}
	case "geo_contains":
		if len(args) != 3 {
			return nil, true, errors.New("geo_contains expects 3 arguments (geometry, lat, lon)")
		}
	case "geo_distance_to":
		if len(args) != 3 && len(args) != 4 {
			return nil, true, errors.New("geo_distance_to expects 3 or 4 arguments (geometry, lat, lon [, unit])")
		}
	case "geo_intersects", "geo_within":
		if len(args) != 2 {
			return nil, true, fmt.Errorf("%s expects 2 arguments (geometry, geometry)", name)
		}
	case "geo_intersects_bbox":
		if len(args) != 5 {
			return nil, true, errors.New("geo_intersects_bbox expects 5 arguments (geometry, minLat, minLon, maxLat, maxLon)")
		}
	default:
		return nil, false, nil
	}
	for i, a := range args {
		if a == nil {
			if name == "geo_distance_to" && i == 3 {
				continue
			}
			return nil, true, nil
		}
	}
	g, err := geo.DefaultCache.Get(stringifySQL(args[0]))
	if name == "geojson_valid" {
		if err != nil {
			return int64(0), true, nil
		}
		return int64(1), true, nil
	}
	if err != nil {
		return nil, true, err
	}
	switch name {
	case "geo_distance_to":
		lat, ok1 := asFloat(args[1])
		lon, ok2 := asFloat(args[2])
		if !ok1 || !ok2 {
			return nil, true, errors.New("geo_distance_to: lat and lon must be numeric")
		}
		p := geo.Point{Lat: lat, Lon: lon}
		if !p.Valid() {
			return nil, true, fmt.Errorf("geo_distance_to: invalid point lat=%v lon=%v", lat, lon)
		}
		d := g.DistanceMeters(p)
		if math.IsInf(d, 1) { // an empty geometry has no distance
			return nil, true, nil
		}
		if len(args) == 4 {
			if args[3] == nil {
				return nil, true, nil
			}
			unit := strings.ToLower(strings.TrimSpace(stringifySQL(args[3])))
			m, ok := geo.UnitMeters(unit)
			if !ok {
				return nil, true, fmt.Errorf("geo_distance_to: unknown unit %q", unit)
			}
			d /= m
		}
		return d, true, nil
	case "geo_intersects", "geo_within":
		other, err := geo.DefaultCache.Get(stringifySQL(args[1]))
		if err != nil {
			return nil, true, err
		}
		var ok bool
		if name == "geo_intersects" {
			ok = g.Intersects(other)
		} else {
			ok = g.Within(other)
		}
		if ok {
			return int64(1), true, nil
		}
		return int64(0), true, nil
	case "geo_geometry_type":
		return g.Type, true, nil
	case "geo_bbox":
		if g.Empty() {
			return nil, true, nil
		}
		b := g.Box
		return fmt.Sprintf("[%s,%s,%s,%s]", fmtCoord(b.MinLon), fmtCoord(b.MinLat), fmtCoord(b.MaxLon), fmtCoord(b.MaxLat)), true, nil
	case "geo_vertices":
		return int64(g.Vertices), true, nil
	case "geo_area_km2":
		return g.AreaKm2(), true, nil
	case "geo_centroid", "geo_centroid_lat", "geo_centroid_lon":
		if g.Empty() {
			return nil, true, nil
		}
		c := g.Centroid()
		switch name {
		case "geo_centroid_lat":
			return c.Lat, true, nil
		case "geo_centroid_lon":
			return c.Lon, true, nil
		}
		return fmt.Sprintf(`{"type":"Point","coordinates":[%s,%s]}`, fmtCoord(c.Lon), fmtCoord(c.Lat)), true, nil
	case "geo_contains":
		lat, ok1 := asFloat(args[1])
		lon, ok2 := asFloat(args[2])
		if !ok1 || !ok2 {
			return nil, true, errors.New("geo_contains: lat and lon must be numeric")
		}
		if g.Contains(geo.Point{Lat: lat, Lon: lon}) {
			return int64(1), true, nil
		}
		return int64(0), true, nil
	case "geo_intersects_bbox":
		var v [4]float64
		for i := range v {
			f, ok := asFloat(args[i+1])
			if !ok {
				return nil, true, errors.New("geo_intersects_bbox: bounds must be numeric")
			}
			v[i] = f
		}
		q := geo.BBox{MinLat: v[0], MinLon: v[1], MaxLat: v[2], MaxLon: v[3]}
		if g.Box.Intersects(q) {
			return int64(1), true, nil
		}
		return int64(0), true, nil
	}
	return nil, false, nil
}

func fmtCoord(f float64) string {
	b, _ := json.Marshal(f)
	return string(b)
}

// canonicalGeoJSONColumn validates a GEOMETRY column value that looks like a
// GeoJSON object (a JSON object with a "type" member). The stored form is
// compact JSON with the numbers untouched, and the parsed geometry is
// cached so the first spatial query does not parse it again.
func canonicalGeoJSONColumn(s string) (string, bool, error) {
	if !strings.HasPrefix(s, "{") || !strings.Contains(s, `"type"`) {
		return s, false, nil
	}
	g, err := geo.DefaultCache.Get(s)
	if err != nil {
		return "", true, err
	}
	if strings.ContainsAny(s, " \t\r\n") {
		var buf bytes.Buffer
		if err := json.Compact(&buf, []byte(s)); err != nil {
			return "", true, err
		}
		s = buf.String()
		geo.DefaultCache.Put(s, g)
	}
	return s, true, nil
}

// ---- import / export --------------------------------------------------------

// GeoJSONImportOptions controls ImportGeoJSON.
type GeoJSONImportOptions struct {
	// Table is the destination table (required).
	Table string
	// Replace drops an existing table first. Without it an existing table
	// is an error.
	Replace bool
	// NameProperties lists feature property keys tried, case-insensitively and
	// in order, to fill the name column. Default: name, shapeName, NAME,
	// admin, title.
	NameProperties []string
	// MaxBytes bounds the input size. Default 512 MiB.
	MaxBytes int64
}

// GeoJSONImportResult summarises an import.
type GeoJSONImportResult struct {
	Features int
	Vertices int
	Duration time.Duration
}

// ImportGeoJSON loads a FeatureCollection (or a single Feature/geometry)
// into a new table with this layout:
//
//	id          INTEGER PRIMARY KEY   1-based feature order
//	feature_id  TEXT                  the Feature "id" member as raw JSON
//	name        TEXT                  from the first matching property
//	properties  TEXT                  compact JSON object, verbatim
//	geom        GEOMETRY              compact GeoJSON geometry, verbatim
//	                                  (NULL for a Feature whose geometry is null)
//	min_lat, min_lon, max_lat, max_lon REAL   geometry bounding box
//	vertices    INTEGER
//
// Everything runs in one transaction: a failure leaves no partial table.
// Geometry text is stored exactly as read (whitespace removed) so
// ExportGeoJSON returns identical coordinates.
func (d *DB) ImportGeoJSON(ctx context.Context, r io.Reader, opts GeoJSONImportOptions) (GeoJSONImportResult, error) {
	start := time.Now()
	if strings.TrimSpace(opts.Table) == "" {
		return GeoJSONImportResult{}, errors.New("ImportGeoJSON: Table is required")
	}
	max := opts.MaxBytes
	if max <= 0 {
		max = 512 << 20
	}
	data, err := io.ReadAll(io.LimitReader(r, max+1))
	if err != nil {
		return GeoJSONImportResult{}, err
	}
	if int64(len(data)) > max {
		return GeoJSONImportResult{}, fmt.Errorf("ImportGeoJSON: input exceeds %d bytes", max)
	}
	recs, err := geo.ParseFeatureCollection(data)
	if err != nil {
		return GeoJSONImportResult{}, err
	}
	nameKeys := opts.NameProperties
	if len(nameKeys) == 0 {
		nameKeys = []string{"name", "shapeName", "NAME", "admin", "title"}
	}

	tbl := quoteIdent(opts.Table)
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		return GeoJSONImportResult{}, err
	}
	rollback := func(e error) (GeoJSONImportResult, error) { _ = tx.Rollback(); return GeoJSONImportResult{}, e }
	if opts.Replace {
		if _, err := tx.Exec(ctx, "DROP TABLE IF EXISTS "+tbl); err != nil {
			return rollback(err)
		}
	}
	if _, err := tx.Exec(ctx, `CREATE TABLE `+tbl+` (
		id INTEGER PRIMARY KEY, feature_id TEXT, name TEXT, properties TEXT,
		geom GEOMETRY,
		min_lat REAL, min_lon REAL, max_lat REAL, max_lon REAL, vertices INTEGER)`); err != nil {
		return rollback(err)
	}
	res := GeoJSONImportResult{}
	for i, rec := range recs {
		var name, props, fid, geomVal, minLat, minLon, maxLat, maxLon any
		vertices := int64(0)
		if rec.Parsed != nil {
			geomText := string(rec.Geometry)
			geo.DefaultCache.Put(geomText, rec.Parsed) // column validation becomes a cache hit
			geomVal = geomText
			vertices = int64(rec.Parsed.Vertices)
			if !rec.Parsed.Empty() { // an empty geometry has no bounding box
				b := rec.Parsed.Box
				minLat, minLon, maxLat, maxLon = b.MinLat, b.MinLon, b.MaxLat, b.MaxLon
			}
			res.Vertices += rec.Parsed.Vertices
		}
		if rec.Properties != nil {
			props = string(rec.Properties)
			name = featureName(rec.Properties, nameKeys)
		}
		if rec.ID != nil {
			fid = string(rec.ID)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO `+tbl+` VALUES (?,?,?,?,?,?,?,?,?,?)`,
			int64(i+1), fid, name, props, geomVal, minLat, minLon, maxLat, maxLon, vertices); err != nil {
			return rollback(fmt.Errorf("feature %d: %w", i, err))
		}
		res.Features++
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`CREATE INDEX %s ON %s(name)`, quoteIdent(opts.Table+"_name"), tbl)); err != nil {
		return rollback(err)
	}
	if err := tx.CommitContext(ctx); err != nil {
		return GeoJSONImportResult{}, err
	}
	res.Duration = time.Since(start)
	return res, nil
}

func featureName(props json.RawMessage, keys []string) any {
	var m map[string]json.RawMessage
	if json.Unmarshal(props, &m) != nil {
		return nil
	}
	// Property keys are matched case-insensitively. When several keys differ
	// only by case, the lexicographically first wins so the result is stable.
	names := make([]string, 0, len(m))
	for k := range m {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, want := range keys {
		for _, k := range names {
			if !strings.EqualFold(k, want) {
				continue
			}
			var str string
			if json.Unmarshal(m[k], &str) == nil && str != "" {
				return str
			}
			var num json.Number
			if json.Unmarshal(m[k], &num) == nil && num != "" {
				return num.String() // numeric names such as "name": 42
			}
		}
	}
	return nil
}

// ExportGeoJSON writes a table created by ImportGeoJSON back out as a
// FeatureCollection. Geometry and property text is emitted exactly as
// stored, so import→export preserves every coordinate.
func (d *DB) ExportGeoJSON(ctx context.Context, w io.Writer, table string) error {
	rows, err := d.Query(ctx, "SELECT feature_id, properties, geom FROM "+quoteIdent(table)+" ORDER BY id")
	if err != nil {
		return err
	}
	bw := bufio.NewWriterSize(w, 1<<20)
	bw.WriteString(`{"type":"FeatureCollection","features":[`)
	first := true
	n := 0
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		n++
		if !first {
			bw.WriteByte(',')
		}
		first = false
		bw.WriteString(`{"type":"Feature"`)
		if row[0] != nil {
			id := stringifySQL(row[0])
			if !json.Valid([]byte(id)) { // not raw JSON: emit it as a JSON string
				enc, _ := json.Marshal(id)
				id = string(enc)
			}
			bw.WriteString(`,"id":`)
			bw.WriteString(id)
		}
		bw.WriteString(`,"properties":`)
		if row[1] == nil {
			bw.WriteString("null")
		} else {
			props := stringifySQL(row[1])
			if !json.Valid([]byte(props)) {
				return fmt.Errorf("ExportGeoJSON: row %d has invalid JSON in properties", n)
			}
			bw.WriteString(props)
		}
		bw.WriteString(`,"geometry":`)
		if row[2] == nil {
			bw.WriteString("null") // an unlocated Feature
		} else {
			bw.WriteString(stringifySQL(row[2]))
		}
		bw.WriteByte('}')
	}
	bw.WriteString(`]}`)
	return bw.Flush()
}

// ---- spatial index ----------------------------------------------------------

type geoJSONIndex struct {
	tree          *geo.RTree
	geoms         map[int64]*geo.Geometry
	table, column string // remembered so RefreshGeoJSONIndex can rebuild
}

// BuildGeoJSONIndex builds an in-memory R-tree over the bounding boxes of the
// GeoJSON geometries in table.column. Geometries are parsed once and kept,
// so SearchGeoJSONContaining is an R-tree probe plus an indexed
// point-in-polygon test, independent of the geometry cache. NULL and empty
// geometries are skipped, and an empty table yields an empty (valid) index.
// The index is a snapshot: call RefreshGeoJSONIndex after the table changes.
// It returns the number of geometries indexed.
func (d *DB) BuildGeoJSONIndex(ctx context.Context, name, table, column string) (int, error) {
	rows, err := d.Query(ctx, fmt.Sprintf("SELECT rowid, %s FROM %s", quoteIdent(column), quoteIdent(table)))
	if err != nil {
		return 0, err
	}
	tree, err := geo.NewRTree(geo.Options{})
	if err != nil {
		return 0, err
	}
	idx := &geoJSONIndex{tree: tree, geoms: make(map[int64]*geo.Geometry), table: table, column: column}
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		if row[1] == nil {
			continue // unlocated feature
		}
		rowid, _ := asInt(row[0])
		g, err := geo.DefaultCache.Get(stringifySQL(row[1]))
		if err != nil {
			return 0, fmt.Errorf("row %d: %w", rowid, err)
		}
		if g.Empty() {
			continue // an empty geometry has no extent to index
		}
		if err := tree.Insert(rowid, g.Box); err != nil {
			return 0, fmt.Errorf("row %d: %w", rowid, err)
		}
		idx.geoms[rowid] = g
	}
	set := extSetFor(d)
	set.mu.Lock()
	set.geojson[name] = idx
	set.mu.Unlock()
	return len(idx.geoms), nil
}

// RefreshGeoJSONIndex rebuilds a GeoJSON index from its table, picking up
// rows inserted, changed or deleted since it was built (indexes are in-memory
// snapshots). It returns the new number of indexed geometries.
func (d *DB) RefreshGeoJSONIndex(ctx context.Context, name string) (int, error) {
	idx, err := d.geoJSONIndex(name)
	if err != nil {
		return 0, err
	}
	return d.BuildGeoJSONIndex(ctx, name, idx.table, idx.column)
}

// DropGeoJSONIndex discards a GeoJSON index. It reports whether it existed.
func (d *DB) DropGeoJSONIndex(name string) bool {
	set := extSetFor(d)
	set.mu.Lock()
	defer set.mu.Unlock()
	_, ok := set.geojson[name]
	delete(set.geojson, name)
	return ok
}

func (d *DB) geoJSONIndex(name string) (*geoJSONIndex, error) {
	set := extSetFor(d)
	set.mu.RLock()
	idx := set.geojson[name]
	set.mu.RUnlock()
	if idx == nil {
		return nil, fmt.Errorf("geojson index %q not built", name)
	}
	return idx, nil
}

// SearchGeoJSONContaining returns the rowids (ascending) of every indexed
// geometry that contains the point.
func (d *DB) SearchGeoJSONContaining(name string, lat, lon float64) ([]int64, error) {
	idx, err := d.geoJSONIndex(name)
	if err != nil {
		return nil, err
	}
	p := geo.Point{Lat: lat, Lon: lon}
	if !p.Valid() {
		return nil, fmt.Errorf("invalid point lat=%v lon=%v", lat, lon)
	}
	cands, err := idx.tree.Search(geo.PointBBox(p))
	if err != nil {
		return nil, err
	}
	out := cands[:0]
	for _, id := range cands {
		if idx.geoms[id].Contains(p) {
			out = append(out, id)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

// SearchGeoJSONBBox returns the rowids (ascending) whose geometry bounding
// box overlaps the query box. It is a coarse filter; refine with
// geo_intersects/geo_contains if exact overlap matters.
func (d *DB) SearchGeoJSONBBox(name string, minLat, minLon, maxLat, maxLon float64) ([]int64, error) {
	idx, err := d.geoJSONIndex(name)
	if err != nil {
		return nil, err
	}
	box := geo.BBox{MinLat: minLat, MinLon: minLon, MaxLat: maxLat, MaxLon: maxLon}
	if !box.Valid() {
		return nil, errors.New("invalid bounding box")
	}
	out, err := idx.tree.Search(box)
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

// SearchGeoJSONNearest returns the k places nearest to the point, nearest
// first, with the exact distance in metres from the point to each place's
// geometry: 0 when the point is inside a polygon, otherwise the distance to its
// nearest edge or vertex. Places may be points, polygons, multi-polygons or
// lines. Ties break by rowid.
func (d *DB) SearchGeoJSONNearest(name string, lat, lon float64, k int) ([]GeoHit, error) {
	idx, err := d.geoJSONIndex(name)
	if err != nil {
		return nil, err
	}
	p := geo.Point{Lat: lat, Lon: lon}
	if !p.Valid() {
		return nil, fmt.Errorf("invalid point lat=%v lon=%v", lat, lon)
	}
	if k <= 0 {
		return nil, nil
	}
	if total := len(idx.geoms); k > total {
		k = total
	}
	// The R-tree orders by distance to each bounding box, which is only a
	// lower bound on the distance to the shape inside it. Fetch an
	// over-sized window, rank it exactly, and widen until the k-th exact
	// distance is provably no worse than anything not yet seen.
	window := k * 4
	if window < 16 {
		window = 16
	}
	for {
		cands, err := idx.tree.Nearest(p, window)
		if err != nil {
			return nil, err
		}
		hits := make([]GeoHit, len(cands))
		for i, c := range cands {
			hits[i] = GeoHit{RowID: c.ID, Meters: idx.geoms[c.ID].DistanceMeters(p)}
		}
		sort.Slice(hits, func(i, j int) bool {
			if hits[i].Meters != hits[j].Meters {
				return hits[i].Meters < hits[j].Meters
			}
			return hits[i].RowID < hits[j].RowID
		})
		exhausted := len(cands) < window || window >= len(idx.geoms)
		// 0.9 absorbs the box bound's small spherical slack.
		if exhausted || (len(hits) >= k && hits[k-1].Meters <= 0.9*cands[len(cands)-1].DistanceMeters) {
			if len(hits) > k {
				hits = hits[:k]
			}
			return hits, nil
		}
		window *= 2
	}
}

// SearchGeoJSONWithin returns every place whose geometry lies within radius
// metres of the point (distance 0 for polygons containing it), nearest first.
func (d *DB) SearchGeoJSONWithin(name string, lat, lon, radiusMeters float64) ([]GeoHit, error) {
	idx, err := d.geoJSONIndex(name)
	if err != nil {
		return nil, err
	}
	p := geo.Point{Lat: lat, Lon: lon}
	if !p.Valid() {
		return nil, fmt.Errorf("invalid point lat=%v lon=%v", lat, lon)
	}
	if radiusMeters < 0 || math.IsNaN(radiusMeters) || math.IsInf(radiusMeters, 0) {
		return nil, errors.New("radius must be a non-negative finite number of metres")
	}
	var cands []int64
	seen := map[int64]bool{}
	for _, box := range geo.RadiusBoxes(p, radiusMeters) { // two boxes across the antimeridian
		found, err := idx.tree.Search(box)
		if err != nil {
			return nil, err
		}
		for _, id := range found {
			if !seen[id] {
				seen[id] = true
				cands = append(cands, id)
			}
		}
	}
	var hits []GeoHit
	for _, id := range cands {
		if dist := idx.geoms[id].DistanceMeters(p); dist <= radiusMeters {
			hits = append(hits, GeoHit{RowID: id, Meters: dist})
		}
	}
	sort.Slice(hits, func(i, j int) bool {
		if hits[i].Meters != hits[j].Meters {
			return hits[i].Meters < hits[j].Meters
		}
		return hits[i].RowID < hits[j].RowID
	})
	return hits, nil
}

// SearchGeoJSONIntersecting returns the rowids (ascending) of every place that
// shares at least one point with the GeoJSON geometry (a Polygon region, a
// LineString route, a Point ...). Candidates come from the R-tree; the exact
// test runs on the survivors.
func (d *DB) SearchGeoJSONIntersecting(name, geometryJSON string) ([]int64, error) {
	idx, err := d.geoJSONIndex(name)
	if err != nil {
		return nil, err
	}
	q, err := geo.ParseGeoJSON([]byte(geometryJSON))
	if err != nil {
		return nil, err
	}
	cands, err := idx.tree.Search(q.Box)
	if err != nil {
		return nil, err
	}
	out := cands[:0]
	for _, id := range cands {
		if idx.geoms[id].Intersects(q) {
			out = append(out, id)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}
