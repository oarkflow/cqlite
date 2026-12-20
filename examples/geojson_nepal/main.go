// GeoJSON end to end with real data: download Nepal's administrative
// boundaries (geoBoundaries / Survey Department of Nepal, CC BY 3.0 IGO),
// store them in cQlite, verify a lossless round trip, and query them with
// point-in-polygon, area, centroid and bounding-box SQL plus the in-memory
// R-tree index.
//
//	go run ./examples/geojson_nepal            # downloads once, then cached
//	go run ./examples/geojson_nepal -cache ./nepal-data
//
// Run:      go run ./examples/geojson_nepal
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"time"

	db "github.com/oarkflow/cqlite"
)

var levels = []struct{ code, table, label string }{
	{"ADM0", "np_adm0", "country"},
	{"ADM1", "np_adm1", "provinces"},
	{"ADM2", "np_adm2", "districts"},
	{"ADM3", "np_adm3", "municipalities"},
}

func main() {
	cacheDir := flag.String("cache", "", "download cache directory (default: user cache dir)")
	dbFile := flag.String("db", "", "database file (default: temporary)")
	flag.Parse()
	ctx := context.Background()

	if *cacheDir == "" {
		base, err := os.UserCacheDir()
		if err != nil {
			base = os.TempDir()
		}
		*cacheDir = filepath.Join(base, "cqlite-examples", "nepal-geojson")
	}
	if err := os.MkdirAll(*cacheDir, 0o755); err != nil {
		log.Fatal(err)
	}
	path := *dbFile
	if path == "" {
		dir, err := os.MkdirTemp("", "cqlite-nepal")
		check(err)
		defer os.RemoveAll(dir)
		path = filepath.Join(dir, "nepal.cq")
	}

	// ---- 1. Fetch -----------------------------------------------------------
	fmt.Println("== fetch ==")
	files := map[string]string{}
	var srcBytes int64
	for _, l := range levels {
		f, err := fetch(*cacheDir, l.code)
		check(err)
		st, _ := os.Stat(f)
		srcBytes += st.Size()
		files[l.code] = f
		fmt.Printf("  %s %-15s %6.2f MB  %s\n", l.code, l.label, float64(st.Size())/1e6, filepath.Base(f))
	}

	// ---- 2. Store -----------------------------------------------------------
	fmt.Println("\n== store ==")
	d, err := db.Open(path, db.Options{Compression: db.CompressionFlate})
	check(err)
	for _, l := range levels {
		f, err := os.Open(files[l.code])
		check(err)
		res, err := d.ImportGeoJSON(ctx, f, db.GeoJSONImportOptions{Table: l.table, Replace: true})
		f.Close()
		check(err)
		fmt.Printf("  %-9s %4d features %8d vertices  imported in %v\n", l.table, res.Features, res.Vertices, res.Duration.Round(time.Millisecond))
	}
	check(d.Checkpoint(ctx))
	check(d.Close())
	d, err = db.Open(path, db.Options{Compression: db.CompressionFlate}) // reopen: everything below reads from disk
	check(err)
	defer d.Close()
	size, _ := d.DatabaseSize()
	fmt.Printf("  database: %.2f MB on disk vs %.2f MB of GeoJSON (flate compression)\n", float64(size)/1e6, float64(srcBytes)/1e6)

	// ---- 3. Fetch it back: lossless round trip ------------------------------
	fmt.Println("\n== round trip ==")
	for _, l := range levels {
		var out bytes.Buffer
		t0 := time.Now()
		check(d.ExportGeoJSON(ctx, &out, l.table))
		same, err := sameGeoJSON(files[l.code], out.Bytes())
		check(err)
		fmt.Printf("  %-9s exported %6.2f MB in %-6v identical to source: %v\n", l.table, float64(out.Len())/1e6, time.Since(t0).Round(time.Millisecond), same)
		if !same {
			log.Fatalf("%s did not round-trip", l.table)
		}
	}

	// ---- 4. Queries ---------------------------------------------------------
	places := []struct {
		name     string
		lat, lon float64
	}{
		{"Kathmandu", 27.7172, 85.3240}, {"Pokhara", 28.2096, 83.9856}, {"Everest Base Camp", 28.0026, 86.8528},
		{"Lumbini", 27.4833, 83.2760}, {"Janakpur", 26.7288, 85.9266}, {"Biratnagar", 26.4525, 87.2718},
	}
	fmt.Println("\n== which region contains each place? (geo_contains over every level) ==")
	for _, p := range places {
		fmt.Printf("  %-18s", p.name)
		for _, l := range levels[1:] {
			rows, err := d.Query(ctx, `SELECT name FROM `+l.table+` WHERE geo_contains(geom, ?, ?) ORDER BY id`, p.lat, p.lon)
			check(err)
			r, ok := rows.Next()
			if ok {
				fmt.Printf(" %-24v", fmt.Sprintf("%s: %v", l.label[:4], r[0]))
			} else {
				fmt.Printf(" %-24s", l.label[:4]+": -")
			}
		}
		fmt.Println()
	}

	fmt.Println("\n== five largest districts by spherical area ==")
	printRows(d, ctx, `SELECT name, round(geo_area_km2(geom)) AS km2, vertices FROM np_adm2 ORDER BY km2 DESC LIMIT 5`)

	fmt.Println("\n== districts whose bounding box overlaps a window around Kathmandu valley ==")
	printRows(d, ctx, `SELECT name FROM np_adm2
		WHERE min_lat <= 27.9 AND max_lat >= 27.5 AND min_lon <= 85.6 AND max_lon >= 85.1
		  AND geo_intersects_bbox(geom, 27.5, 85.1, 27.9, 85.6) ORDER BY name`)

	fmt.Println("\n== municipalities per province (centroid-in-polygon join) ==")
	t0 := time.Now()
	printRows(d, ctx, `SELECT p.name AS province, count(*) AS municipalities
		FROM (SELECT geo_centroid_lat(geom) AS la, geo_centroid_lon(geom) AS lo FROM np_adm3) m
		JOIN np_adm1 p ON geo_contains(p.geom, m.la, m.lo)
		GROUP BY p.name ORDER BY municipalities DESC`)
	fmt.Printf("  (777 centroids x 7 provinces joined in %v)\n", time.Since(t0).Round(time.Millisecond))

	fmt.Println("\n== municipalities nearest to Kathmandu by centroid distance ==")
	printRows(d, ctx, `SELECT name, round(geo_distance(27.7172,85.3240,geo_centroid_lat(geom),geo_centroid_lon(geom),'km'),1) AS km
		FROM np_adm3 ORDER BY km LIMIT 5`)

	fmt.Println("\n== municipalities within 15km of Kathmandu's centre ==")
	printRows(d, ctx, `SELECT count(*) FROM np_adm3
		WHERE geo_distance(27.7172,85.3240,geo_centroid_lat(geom),geo_centroid_lon(geom)) < 15km`)

	// ---- 5. Places that are polygons -----------------------------------------
	// Every municipality is a polygon, not a point. Distances are measured to
	// the nearest part of its boundary and are 0 when the point is inside it.
	fmt.Println("\n== polygon places: nearest municipalities to Everest Base Camp ==")
	printRows(d, ctx, `SELECT name, round(geo_distance_to(geom, 28.0026, 86.8528, 'km'), 2) AS km
		FROM np_adm3 ORDER BY km, name LIMIT 5`)

	fmt.Println("\n== polygon places: within 10km of Kathmandu's centre (boundary distance, not centroid) ==")
	n3, err := d.BuildGeoJSONIndex(ctx, "adm3", "np_adm3", "geom")
	check(err)
	near, err := d.SearchGeoJSONWithin("adm3", 27.7172, 85.3240, 10_000)
	check(err)
	for _, h := range near {
		rows, err := d.Query(ctx, `SELECT name FROM np_adm3 WHERE id = ?`, h.RowID)
		check(err)
		r, _ := rows.Next()
		fmt.Printf("   %-22v %6.2f km\n", r[0], h.Meters/1000)
	}
	fmt.Println("  (distance is to each municipality's boundary, so large municipalities that only touch the circle are included)")

	fmt.Println("\n== polygon places: the 3 nearest districts to a point outside every district ==")
	// Everest Base Camp falls in a gap of the simplified district layer.
	_, err = d.BuildGeoJSONIndex(ctx, "adm2", "np_adm2", "geom")
	check(err)
	hits, err := d.SearchGeoJSONNearest("adm2", 28.0026, 86.8528, 3)
	check(err)
	for _, h := range hits {
		rows, err := d.Query(ctx, `SELECT name FROM np_adm2 WHERE id = ?`, h.RowID)
		check(err)
		r, _ := rows.Next()
		fmt.Printf("   %-16v %6.2f km\n", r[0], h.Meters/1000)
	}

	fmt.Println("\n== polygon places: which municipalities intersect a route/region? ==")
	const valley = `{"type":"Polygon","coordinates":[[[85.15,27.55],[85.55,27.55],[85.55,27.85],[85.15,27.85],[85.15,27.55]]]}`
	ids, err := d.SearchGeoJSONIntersecting("adm3", valley)
	check(err)
	fmt.Printf("   %d of %d municipalities intersect the Kathmandu-valley window (R-tree + exact test)\n", len(ids), n3)
	printRows(d, ctx, `WITH w AS (SELECT ? AS g)
		SELECT count(*) FROM np_adm3, w
		WHERE max_lat >= 27.55 AND min_lat <= 27.85 AND max_lon >= 85.15 AND min_lon <= 85.55
		  AND geo_intersects(geom, w.g)`, valley)
	fmt.Println("   neighbours of Kathmandu (share a boundary point):")
	printRows(d, ctx, `WITH k AS (SELECT geom, min_lat, max_lat, min_lon, max_lon FROM np_adm3 WHERE name = 'Kathmandu')
		SELECT m.name FROM np_adm3 m, k
		WHERE m.name <> 'Kathmandu'
		  AND m.max_lat >= k.min_lat AND m.min_lat <= k.max_lat AND m.max_lon >= k.min_lon AND m.min_lon <= k.max_lon
		  AND geo_intersects(m.geom, k.geom) ORDER BY m.name`)

	// ---- 6. Speed -----------------------------------------------------------
	fmt.Println("\n== speed: 20,000 random points in Nepal's bounding box -> municipality ==")
	rng := rand.New(rand.NewSource(7))
	type pt struct{ lat, lon float64 }
	pts := make([]pt, 20000)
	for i := range pts {
		pts[i] = pt{26.35 + rng.Float64()*(30.45-26.35), 80.05 + rng.Float64()*(88.2-80.05)}
	}

	// (a) Index: R-tree on bounding boxes, exact point-in-polygon on candidates.
	n, err := d.BuildGeoJSONIndex(ctx, "adm3", "np_adm3", "geom")
	check(err)
	t0 = time.Now()
	hitsIdx := 0
	for _, p := range pts {
		ids, err := d.SearchGeoJSONContaining("adm3", p.lat, p.lon)
		check(err)
		if len(ids) > 0 {
			hitsIdx++
		}
	}
	idxDur := time.Since(t0)
	fmt.Printf("  R-tree index (%d geoms): %v total, %.0f lookups/s, %d points inside a municipality\n",
		n, idxDur.Round(time.Millisecond), float64(len(pts))/idxDur.Seconds(), hitsIdx)

	// (b) Pure SQL, bbox-narrowed: the simple range predicate on the bbox
	// columns is cheap, so narrow first and run geo_contains only on the few
	// survivors. This is the fast SQL pattern.
	// (Named parameters: positional ? in a CTE and its outer query do not
	// share numbering in this engine.)
	const narrowed = `WITH c AS (SELECT id, geom FROM np_adm3
			WHERE min_lat <= :lat AND max_lat >= :lat AND min_lon <= :lon AND max_lon >= :lon)
		SELECT id FROM c WHERE geo_contains(geom, :lat, :lon)`
	sub := pts[:5000]
	t0 = time.Now()
	hitsSQL := 0
	for _, p := range sub {
		rows, err := d.Query(ctx, narrowed, db.Named("lat", p.lat), db.Named("lon", p.lon))
		check(err)
		if _, ok := rows.Next(); ok {
			hitsSQL++
		}
	}
	sqlDur := time.Since(t0)
	fmt.Printf("  SQL, bbox-narrowed CTE + geo_contains: %v for %d points, %.0f lookups/s\n",
		sqlDur.Round(time.Millisecond), len(sub), float64(len(sub))/sqlDur.Seconds())

	// (c) Naive SQL: geo_contains in WHERE over the whole table.
	naive := pts[:300]
	t0 = time.Now()
	for _, p := range naive {
		rows, err := d.Query(ctx, `SELECT id FROM np_adm3 WHERE geo_contains(geom, ?, ?)`, p.lat, p.lon)
		check(err)
		rows.Next()
	}
	naiveDur := time.Since(t0)
	fmt.Printf("  SQL, plain WHERE geo_contains:         %v for %d points, %.0f lookups/s\n",
		naiveDur.Round(time.Millisecond), len(naive), float64(len(naive))/naiveDur.Seconds())
	_ = hitsSQL

	// Nearest-polygon search: exact distance to boundaries, R-tree pruned.
	t0 = time.Now()
	for _, p := range pts[:2000] {
		_, err := d.SearchGeoJSONNearest("adm3", p.lat, p.lon, 3)
		check(err)
	}
	nnDur := time.Since(t0)
	fmt.Printf("  nearest-3 polygons (exact boundary distance): %v for 2000 points, %.0f lookups/s\n",
		nnDur.Round(time.Millisecond), 2000/nnDur.Seconds())

	// Both methods must agree.
	mismatch := 0
	for _, p := range sub[:300] {
		ids, _ := d.SearchGeoJSONContaining("adm3", p.lat, p.lon)
		rows, err := d.Query(ctx, narrowed, db.Named("lat", p.lat), db.Named("lon", p.lon))
		check(err)
		var sqlIDs []int64
		for r, ok := rows.Next(); ok; r, ok = rows.Next() {
			sqlIDs = append(sqlIDs, r[0].(int64))
		}
		if !reflect.DeepEqual(append([]int64{}, ids...), append([]int64{}, sqlIDs...)) && !(len(ids) == 0 && len(sqlIDs) == 0) {
			mismatch++
		}
	}
	fmt.Printf("  index vs SQL agreement on 300 points (same ids): %d mismatches\n", mismatch)
	if mismatch != 0 {
		log.Fatal("index and SQL disagree")
	}
}

// ---- helpers --------------------------------------------------------------

// fetch downloads the geoBoundaries gbOpen GeoJSON for Nepal at a level into
// cacheDir (once) and returns its path.
func fetch(cacheDir, level string) (string, error) {
	dest := filepath.Join(cacheDir, "NPL-"+level+".geojson")
	if st, err := os.Stat(dest); err == nil && st.Size() > 0 {
		return dest, nil
	}
	client := &http.Client{Timeout: 3 * time.Minute}
	resp, err := client.Get("https://www.geoboundaries.org/api/current/gbOpen/NPL/" + level + "/")
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var meta struct {
		GJDownloadURL string `json:"gjDownloadURL"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&meta); err != nil || meta.GJDownloadURL == "" {
		return "", fmt.Errorf("geoBoundaries metadata for %s: %v", level, err)
	}
	gj, err := client.Get(meta.GJDownloadURL)
	if err != nil {
		return "", err
	}
	defer gj.Body.Close()
	if gj.StatusCode != http.StatusOK {
		return "", fmt.Errorf("download %s: %s", level, gj.Status)
	}
	tmp := dest + ".part"
	f, err := os.Create(tmp)
	if err != nil {
		return "", err
	}
	if _, err := io.Copy(f, gj.Body); err != nil {
		f.Close()
		os.Remove(tmp)
		return "", err
	}
	if err := f.Close(); err != nil {
		return "", err
	}
	return dest, os.Rename(tmp, dest)
}

// sameGeoJSON compares the features' geometry and properties of the source
// file with exported GeoJSON, ignoring formatting.
func sameGeoJSON(srcPath string, exported []byte) (bool, error) {
	src, err := os.ReadFile(srcPath)
	if err != nil {
		return false, err
	}
	type fc struct {
		Features []struct {
			ID         any `json:"id"`
			Properties any `json:"properties"`
			Geometry   any `json:"geometry"`
		} `json:"features"`
	}
	var a, b fc
	if err := json.Unmarshal(src, &a); err != nil {
		return false, err
	}
	if err := json.Unmarshal(exported, &b); err != nil {
		return false, err
	}
	return reflect.DeepEqual(a.Features, b.Features), nil
}

func printRows(d *db.DB, ctx context.Context, q string, args ...any) {
	rows, err := d.Query(ctx, q, args...)
	check(err)
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		fmt.Println("  ", r)
	}
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
