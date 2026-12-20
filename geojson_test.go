package cqlite

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

const sampleFC = `{
 "type": "FeatureCollection",
 "features": [
  {"type":"Feature","id":"a","properties":{"shapeName":"Alpha","pop":1200000,"tags":["x","y"]},
   "geometry":{"type":"Polygon","coordinates":[[[85.0,27.0],[86.0,27.0],[86.0,28.0],[85.0,28.0],[85.0,27.0]]]}},
  {"type":"Feature","id":2,"properties":{"name":"Beta"},
   "geometry":{"type":"MultiPolygon","coordinates":[[[[80.123456789012,26.5],[81.0,26.5],[81.0,27.5],[80.123456789012,26.5]]],[[[83,28],[84,28],[84,29],[83,29],[83,28]]]]}},
  {"type":"Feature","properties":null,"geometry":{"type":"Point","coordinates":[84.0,28.2]}}
 ]}`

func geoDB(t *testing.T) (*DB, context.Context) {
	t.Helper()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d, context.Background()
}

func scalarQ(t *testing.T, d *DB, ctx context.Context, q string, args ...any) any {
	t.Helper()
	rows, err := d.Query(ctx, q, args...)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	r, ok := rows.Next()
	if !ok {
		return nil
	}
	return r[0]
}

func TestGeoJSONImportExportRoundTrip(t *testing.T) {
	d, ctx := geoDB(t)
	res, err := d.ImportGeoJSON(ctx, strings.NewReader(sampleFC), GeoJSONImportOptions{Table: "regions"})
	if err != nil || res.Features != 3 {
		t.Fatalf("import: %+v %v", res, err)
	}
	var out bytes.Buffer
	if err := d.ExportGeoJSON(ctx, &out, "regions"); err != nil {
		t.Fatal(err)
	}
	var want, got any
	if err := json.Unmarshal([]byte(sampleFC), &want); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatalf("export is not valid JSON: %v", err)
	}
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("round trip changed the data:\nwant %v\n got %v", want, got)
	}
	if name := scalarQ(t, d, ctx, `SELECT name FROM regions WHERE id=1`); name != "Alpha" {
		t.Fatalf("name = %v", name)
	}
	if name := scalarQ(t, d, ctx, `SELECT name FROM regions WHERE id=2`); name != "Beta" {
		t.Fatalf("name = %v", name)
	}
	// High-precision coordinates survive byte for byte.
	if g := scalarQ(t, d, ctx, `SELECT geom FROM regions WHERE id=2`); !strings.Contains(g.(string), "80.123456789012") {
		t.Fatalf("coordinate precision lost: %v", g)
	}
}

func TestGeoJSONFunctions(t *testing.T) {
	d, ctx := geoDB(t)
	if _, err := d.ImportGeoJSON(ctx, strings.NewReader(sampleFC), GeoJSONImportOptions{Table: "r"}); err != nil {
		t.Fatal(err)
	}
	checks := []struct {
		q    string
		want any
	}{
		{`SELECT geo_contains(geom, 27.5, 85.5) FROM r WHERE id=1`, int64(1)},
		{`SELECT geo_contains(geom, 29.5, 85.5) FROM r WHERE id=1`, int64(0)},
		{`SELECT geo_contains(geom, 28.5, 83.5) FROM r WHERE id=2`, int64(1)}, // second polygon
		{`SELECT geo_contains(geom, 28.5, 82.0) FROM r WHERE id=2`, int64(0)}, // gap between parts
		{`SELECT group_concat(name) FROM (SELECT name FROM r WHERE geo_contains(geom, 27.5, 85.5))`, "Alpha"},
		{`SELECT geo_geometry_type(geom) FROM r WHERE id=2`, "MultiPolygon"},
		{`SELECT geo_bbox(geom) FROM r WHERE id=1`, "[85,27,86,28]"},
		{`SELECT geojson_valid(geom) FROM r WHERE id=3`, int64(1)},
		{`SELECT geojson_valid('{"type":"Polygon"}')`, int64(0)},
		{`SELECT geojson_valid('nope')`, int64(0)},
		{`SELECT geo_vertices(geom) FROM r WHERE id=1`, int64(5)},
		{`SELECT geo_contains(NULL, 1, 1)`, nil},
		{`SELECT geo_intersects_bbox(geom, 27.2, 85.2, 27.4, 85.4) FROM r WHERE id=1`, int64(1)},
		{`SELECT geo_intersects_bbox(geom, 40, 40, 41, 41) FROM r WHERE id=1`, int64(0)},
		{`SELECT geo_centroid(geom) FROM r WHERE id=1`, `{"type":"Point","coordinates":[85.5,27.5]}`},
	}
	for _, c := range checks {
		if got := scalarQ(t, d, ctx, c.q); got != c.want {
			t.Errorf("%s = %v (%T), want %v", c.q, got, got, c.want)
		}
	}
	if a := scalarQ(t, d, ctx, `SELECT geo_area_km2(geom) FROM r WHERE id=1`).(float64); a < 10900 || a > 11050 {
		t.Errorf("area = %v", a)
	}
	// Distance to centroid composes with geo_distance units.
	if km := scalarQ(t, d, ctx, `SELECT geo_distance(27.5,85.5,geo_centroid_lat(geom),geo_centroid_lon(geom),'km') FROM r WHERE id=1`).(float64); km > 0.01 {
		t.Errorf("centroid distance = %v", km)
	}
}

func TestGeoJSONColumnRejectsBadGeometry(t *testing.T) {
	d, ctx := geoDB(t)
	if _, err := d.Exec(ctx, `CREATE TABLE g (id INTEGER PRIMARY KEY, geom GEOMETRY)`); err != nil {
		t.Fatal(err)
	}
	good := `{"type":"Polygon", "coordinates": [[[0,0],[1,0],[1,1],[0,1],[0,0]]]}`
	if _, err := d.Exec(ctx, `INSERT INTO g VALUES (1, ?)`, good); err != nil {
		t.Fatal(err)
	}
	// Stored compact.
	if v := scalarQ(t, d, ctx, `SELECT geom FROM g WHERE id=1`); strings.ContainsAny(v.(string), " \n") {
		t.Fatalf("not compacted: %v", v)
	}
	for _, bad := range []string{
		`{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1]]]}`, // unclosed
		`{"type":"Point","coordinates":[200,0]}`,                       // lon range
		`{"type":"Point","coordinates":[1]}`,
	} {
		if _, err := d.Exec(ctx, `INSERT INTO g VALUES (2, ?)`, bad); err == nil {
			t.Errorf("accepted invalid GeoJSON %s", bad)
		}
	}
	// Existing lenient forms still work.
	for _, ok := range []string{`POINT(1 2)`, `[1,2]`} {
		if _, err := d.Exec(ctx, `INSERT INTO g VALUES (NULL, ?)`, ok); err != nil {
			t.Errorf("rejected previously valid %s: %v", ok, err)
		}
	}
}

func TestGeoJSONImportIsAtomic(t *testing.T) {
	d, ctx := geoDB(t)
	bad := `{"type":"FeatureCollection","features":[
	 {"type":"Feature","properties":{},"geometry":{"type":"Point","coordinates":[1,1]}},
	 {"type":"Feature","properties":{},"geometry":{"type":"Point","coordinates":[1,999]}}]}`
	if _, err := d.ImportGeoJSON(ctx, strings.NewReader(bad), GeoJSONImportOptions{Table: "t"}); err == nil {
		t.Fatal("expected failure")
	}
	if _, err := d.Query(ctx, `SELECT * FROM t`); err == nil {
		t.Fatal("failed import left a table behind")
	}
	// Existing table: refused unless Replace.
	if _, err := d.ImportGeoJSON(ctx, strings.NewReader(sampleFC), GeoJSONImportOptions{Table: "t"}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.ImportGeoJSON(ctx, strings.NewReader(sampleFC), GeoJSONImportOptions{Table: "t"}); err == nil {
		t.Fatal("expected error importing over an existing table")
	}
	if _, err := d.ImportGeoJSON(ctx, strings.NewReader(sampleFC), GeoJSONImportOptions{Table: "t", Replace: true}); err != nil {
		t.Fatal(err)
	}
	if n := scalarQ(t, d, ctx, `SELECT count(*) FROM t`); n != int64(3) {
		t.Fatalf("rows = %v", n)
	}
}

func TestGeoJSONPersistsAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "geo.cq")
	ctx := context.Background()
	d, err := Open(path, Options{Compression: CompressionFlate})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.ImportGeoJSON(ctx, strings.NewReader(sampleFC), GeoJSONImportOptions{Table: "r"}); err != nil {
		t.Fatal(err)
	}
	var before bytes.Buffer
	if err := d.ExportGeoJSON(ctx, &before, "r"); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d, err = Open(path, Options{Compression: CompressionFlate})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	var after bytes.Buffer
	if err := d.ExportGeoJSON(ctx, &after, "r"); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before.Bytes(), after.Bytes()) {
		t.Fatal("export differs after close/reopen")
	}
	if got := scalarQ(t, d, ctx, `SELECT name FROM r WHERE geo_contains(geom, 27.5, 85.5)`); got != "Alpha" {
		t.Fatalf("query after reopen = %v", got)
	}
}

func TestGeoJSONIndex(t *testing.T) {
	d, ctx := geoDB(t)
	if _, err := d.ImportGeoJSON(ctx, strings.NewReader(sampleFC), GeoJSONImportOptions{Table: "r"}); err != nil {
		t.Fatal(err)
	}
	n, err := d.BuildGeoJSONIndex(ctx, "r_geom", "r", "geom")
	if err != nil || n != 3 {
		t.Fatalf("build: %d %v", n, err)
	}
	ids, err := d.SearchGeoJSONContaining("r_geom", 27.5, 85.5)
	if err != nil || !reflect.DeepEqual(ids, []int64{1}) {
		t.Fatalf("contains = %v %v", ids, err)
	}
	ids, _ = d.SearchGeoJSONContaining("r_geom", 28.2, 84.0) // the point feature itself
	if !reflect.DeepEqual(ids, []int64{2, 3}) && !reflect.DeepEqual(ids, []int64{3}) {
		t.Fatalf("point contains = %v", ids)
	}
	ids, _ = d.SearchGeoJSONContaining("r_geom", 10, 10)
	if len(ids) != 0 {
		t.Fatalf("expected no hits, got %v", ids)
	}
	ids, err = d.SearchGeoJSONBBox("r_geom", 27, 80, 28, 86)
	if err != nil || len(ids) < 2 {
		t.Fatalf("bbox = %v %v", ids, err)
	}
	if _, err := d.SearchGeoJSONContaining("missing", 0, 0); err == nil {
		t.Fatal("expected unknown index error")
	}
	if _, err := d.SearchGeoJSONContaining("r_geom", 95, 0); err == nil {
		t.Fatal("expected invalid point error")
	}
}

// The documented fast SQL pattern: narrow with the bbox columns in a CTE,
// then run geo_contains on the survivors. Named parameters are required
// because positional ? do not share numbering across a CTE and its query.
func TestGeoJSONBBoxNarrowedQuery(t *testing.T) {
	d, ctx := geoDB(t)
	if _, err := d.ImportGeoJSON(ctx, strings.NewReader(sampleFC), GeoJSONImportOptions{Table: "r"}); err != nil {
		t.Fatal(err)
	}
	const q = `WITH c AS (SELECT id, name, geom FROM r
			WHERE min_lat <= :lat AND max_lat >= :lat AND min_lon <= :lon AND max_lon >= :lon)
		SELECT name FROM c WHERE geo_contains(geom, :lat, :lon)`
	rows, err := d.Query(ctx, q, Named("lat", 27.5), Named("lon", 85.5))
	if err != nil {
		t.Fatal(err)
	}
	r, ok := rows.Next()
	if !ok || r[0] != "Alpha" {
		t.Fatalf("got %v ok=%v", r, ok)
	}
	rows, _ = d.Query(ctx, q, Named("lat", 10.0), Named("lon", 10.0))
	if _, ok := rows.Next(); ok {
		t.Fatal("point outside every feature matched")
	}
}
