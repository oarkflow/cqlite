package cqlite

import (
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/oarkflow/cqlite/internal/geo"
)

// Concurrent readers, index builds/refreshes/drops, imports and cache churn
// must be race-free (run with -race) and return consistent answers.
func TestGeoConcurrency(t *testing.T) {
	d, ctx, _ := placesDB(t, 150)
	var wg sync.WaitGroup
	errs := make(chan error, 256)
	fail := func(err error) {
		select {
		case errs <- err:
		default:
		}
	}
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 60; i++ {
				lat, lon := 21+float64((w*7+i)%80)/10, 81+float64((w*3+i)%80)/10
				switch i % 5 {
				case 0:
					if _, err := d.SearchGeoJSONNearest("pl", lat, lon, 3); err != nil {
						fail(err)
					}
				case 1:
					if _, err := d.SearchGeoJSONWithin("pl", lat, lon, 30_000); err != nil {
						fail(err)
					}
				case 2:
					rows, err := d.Query(ctx, `SELECT count(*) FROM places WHERE geo_contains(geom, ?, ?)`, lat, lon)
					if err != nil {
						fail(err)
					} else {
						rows.Next()
					}
				case 3:
					rows, err := d.Query(ctx, `SELECT geo_distance_to(geom, ?, ?, 'km') FROM places WHERE id = ?`, lat, lon, int64(1+i%150))
					if err != nil {
						fail(err)
					} else {
						rows.Next()
					}
				default:
					if _, err := d.SearchGeoJSONIntersecting("pl", `{"type":"Polygon","coordinates":[[[82,22],[85,22],[85,25],[82,25],[82,22]]]}`); err != nil {
						fail(err)
					}
				}
			}
		}(w)
	}
	// Writers/maintenance running alongside the readers.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 15; i++ {
			if _, err := d.RefreshGeoJSONIndex(ctx, "pl"); err != nil {
				fail(err)
			}
			if _, err := d.Exec(ctx, `INSERT INTO places VALUES (?, ?, ?)`, int64(1000+i), fmt.Sprint("new", i),
				`{"type":"Point","coordinates":[85.5,25.5]}`); err != nil {
				fail(err)
			}
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			// Cache churn from many distinct texts, including evictions.
			gj := fmt.Sprintf(`{"type":"Polygon","coordinates":[[[0,0],[%d,0],[%d,%d],[0,%d],[0,0]]]}`, i%50+1, i%50+1, i%50+1, i%50+1)
			if _, err := geo.DefaultCache.Get(strings.Clone(gj)); err != nil {
				fail(err)
			}
		}
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func TestGeoJSONIndexLifecycle(t *testing.T) {
	d, ctx := geoDB(t)
	if _, err := d.Exec(ctx, `CREATE TABLE g (id INTEGER PRIMARY KEY, geom GEOMETRY)`); err != nil {
		t.Fatal(err)
	}
	// An empty table yields a valid, empty index.
	n, err := d.BuildGeoJSONIndex(ctx, "gi", "g", "geom")
	if err != nil || n != 0 {
		t.Fatalf("empty build: %d %v", n, err)
	}
	if ids, err := d.SearchGeoJSONContaining("gi", 1, 1); err != nil || len(ids) != 0 {
		t.Fatalf("empty search: %v %v", ids, err)
	}
	if hits, err := d.SearchGeoJSONNearest("gi", 1, 1, 3); err != nil || len(hits) != 0 {
		t.Fatalf("empty nearest: %v %v", hits, err)
	}
	// NULL and empty geometries are skipped, real ones indexed.
	for i, g := range []any{nil, `{"type":"MultiPolygon","coordinates":[]}`,
		`{"type":"Polygon","coordinates":[[[0,0],[2,0],[2,2],[0,2],[0,0]]]}`} {
		if _, err := d.Exec(ctx, `INSERT INTO g VALUES (?, ?)`, int64(i+1), g); err != nil {
			t.Fatal(err)
		}
	}
	// The index is a snapshot until refreshed.
	if ids, _ := d.SearchGeoJSONContaining("gi", 1, 1); len(ids) != 0 {
		t.Fatalf("stale index should still be empty, got %v", ids)
	}
	n, err = d.RefreshGeoJSONIndex(ctx, "gi")
	if err != nil || n != 1 {
		t.Fatalf("refresh: %d %v", n, err)
	}
	if ids, _ := d.SearchGeoJSONContaining("gi", 1, 1); len(ids) != 1 || ids[0] != 3 {
		t.Fatalf("after refresh: %v", ids)
	}
	if !d.DropGeoJSONIndex("gi") || d.DropGeoJSONIndex("gi") {
		t.Fatal("drop should report existence once")
	}
	if _, err := d.RefreshGeoJSONIndex(ctx, "gi"); err == nil {
		t.Fatal("refreshing a dropped index must fail")
	}
}

func TestGeoJSONNullEmptyAndAntimeridianPlaces(t *testing.T) {
	d, ctx := geoDB(t)
	fc := `{"type":"FeatureCollection","features":[
	  {"type":"Feature","id":"a","properties":{"name":42},"geometry":{"type":"Polygon","coordinates":[[[-179.95,10],[-179.5,10],[-179.5,11],[-179.95,11],[-179.95,10]]]}},
	  {"type":"Feature","properties":{"name":"unlocated"},"geometry":null},
	  {"type":"Feature","properties":{"name":"empty"},"geometry":{"type":"MultiPolygon","coordinates":[]}},
	  {"type":"Feature","properties":{"Name":"B","name":"b-lower"},"geometry":{"type":"Point","coordinates":[179.9,10.5]}}]}`
	res, err := d.ImportGeoJSON(ctx, strings.NewReader(fc), GeoJSONImportOptions{Table: "p"})
	if err != nil || res.Features != 4 {
		t.Fatalf("import: %+v %v", res, err)
	}
	checkEdges(t, []edgeCase{
		{"numeric property becomes the name", rowsText(d, ctx, `SELECT name FROM p WHERE id = 1`), "[[42]]", false},
		{"null geometry stored as NULL", rowsText(d, ctx, `SELECT geom IS NULL, min_lat IS NULL FROM p WHERE id = 2`), "[[1 1]]", false},
		{"empty geometry has no bbox", rowsText(d, ctx, `SELECT geom IS NULL, min_lat IS NULL, vertices FROM p WHERE id = 3`), "[[0 1 0]]", false},
		{"case-variant keys: first sorted wins", rowsText(d, ctx, `SELECT name FROM p WHERE id = 4`), "[[B]]", false},
		{"functions on NULL geometry", rowsText(d, ctx, `SELECT geo_contains(geom, 1, 1), geo_distance_to(geom, 1, 1) FROM p WHERE id = 2`), "[[<nil> <nil>]]", false},
		{"functions on empty geometry", rowsText(d, ctx, `SELECT geo_contains(geom, 1, 1), geo_distance_to(geom, 1, 1), geo_bbox(geom), geo_centroid(geom), geo_area_km2(geom) FROM p WHERE id = 3`), "[[0 <nil> <nil> <nil> 0]]", false},
	})
	// Export keeps unlocated features unlocated and the document valid.
	var out strings.Builder
	if err := d.ExportGeoJSON(ctx, &out, "p"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), `"properties":{"name":"unlocated"},"geometry":null`) {
		t.Errorf("unlocated feature lost: %s", out.String())
	}
	if _, err := geo.ParseFeatureCollection([]byte(out.String())); err != nil {
		t.Errorf("export is not valid GeoJSON: %v", err)
	}
	// Antimeridian: the point at 179.9 is ~11 km from the polygon starting at -179.95.
	if _, err := d.BuildGeoJSONIndex(ctx, "pi", "p", "geom"); err != nil {
		t.Fatal(err)
	}
	hits, err := d.SearchGeoJSONWithin("pi", 10.5, 179.9, 20_000)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 2 { // the point itself (0 m) and the polygon across the antimeridian
		t.Errorf("radius search across the antimeridian = %+v", hits)
	}
	near, _ := d.SearchGeoJSONNearest("pi", 10.5, 179.99, 2)
	if len(near) != 2 || near[0].RowID != 1 || near[0].Meters < 6000 || near[0].Meters > 7200 || near[1].RowID != 4 {
		t.Errorf("nearest across the antimeridian = %+v (polygon should be ~6.6 km away, then the point)", near)
	}
	// A bad properties column is reported rather than exported as broken JSON.
	if _, err := d.Exec(ctx, `UPDATE p SET properties = '{not json' WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if err := d.ExportGeoJSON(ctx, &out, "p"); err == nil || !strings.Contains(err.Error(), "invalid JSON in properties") {
		t.Errorf("expected an invalid-properties error, got %v", err)
	}
}
