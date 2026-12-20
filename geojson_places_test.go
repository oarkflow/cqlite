package cqlite

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/oarkflow/cqlite/internal/geo"
)

// placesDB builds a table of mixed places (points, squares, multi-polygons,
// lines) so every search can be checked against brute force.
func placesDB(t *testing.T, n int) (*DB, context.Context, map[int64]*geo.Geometry) {
	t.Helper()
	d, ctx := geoDB(t)
	if _, err := d.Exec(ctx, `CREATE TABLE places (id INTEGER PRIMARY KEY, name TEXT, geom GEOMETRY)`); err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(11))
	truth := map[int64]*geo.Geometry{}
	sq := func(lat, lon, h float64) string {
		return fmt.Sprintf(`[[%v,%v],[%v,%v],[%v,%v],[%v,%v],[%v,%v]]`, lon-h, lat-h, lon+h, lat-h, lon+h, lat+h, lon-h, lat+h, lon-h, lat-h)
	}
	for i := 1; i <= n; i++ {
		lat, lon := 20+rng.Float64()*10, 80+rng.Float64()*10
		var gj string
		switch i % 5 {
		case 0:
			gj = fmt.Sprintf(`{"type":"Point","coordinates":[%v,%v]}`, lon, lat)
		case 1, 2:
			gj = fmt.Sprintf(`{"type":"Polygon","coordinates":[%s]}`, sq(lat, lon, 0.01+rng.Float64()*0.3))
		case 3:
			gj = fmt.Sprintf(`{"type":"MultiPolygon","coordinates":[[%s],[%s]]}`, sq(lat, lon, 0.05), sq(lat+0.5, lon+0.5, 0.05))
		default:
			gj = fmt.Sprintf(`{"type":"LineString","coordinates":[[%v,%v],[%v,%v]]}`, lon, lat, lon+0.4, lat+0.2)
		}
		if _, err := d.Exec(ctx, `INSERT INTO places VALUES (?, ?, ?)`, int64(i), fmt.Sprintf("p%d", i), gj); err != nil {
			t.Fatalf("%s: %v", gj, err)
		}
		g, err := geo.ParseGeoJSON([]byte(gj))
		if err != nil {
			t.Fatal(err)
		}
		truth[int64(i)] = g
	}
	if _, err := d.BuildGeoJSONIndex(ctx, "pl", "places", "geom"); err != nil {
		t.Fatal(err)
	}
	return d, ctx, truth
}

func TestPolygonPlacesNearestMatchesBruteForce(t *testing.T) {
	d, _, truth := placesDB(t, 400)
	rng := rand.New(rand.NewSource(5))
	for q := 0; q < 150; q++ {
		lat, lon := 19+rng.Float64()*12, 79+rng.Float64()*12
		k := 1 + rng.Intn(12)
		p := geo.Point{Lat: lat, Lon: lon}
		type pair struct {
			id int64
			m  float64
		}
		var all []pair
		for id, g := range truth {
			all = append(all, pair{id, g.DistanceMeters(p)})
		}
		sort.Slice(all, func(i, j int) bool {
			if all[i].m != all[j].m {
				return all[i].m < all[j].m
			}
			return all[i].id < all[j].id
		})
		got, err := d.SearchGeoJSONNearest("pl", lat, lon, k)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != k {
			t.Fatalf("q%d: got %d hits, want %d", q, len(got), k)
		}
		for i := range got {
			if got[i].RowID != all[i].id || math.Abs(got[i].Meters-all[i].m) > 1e-6 {
				t.Fatalf("q%d rank %d: got %+v want %+v (point %v,%v)", q, i, got[i], all[i], lat, lon)
			}
		}
	}
	// k larger than the table returns everything.
	all, _ := d.SearchGeoJSONNearest("pl", 25, 85, 10_000)
	if len(all) != 400 {
		t.Errorf("k > n returned %d", len(all))
	}
	if hits, _ := d.SearchGeoJSONNearest("pl", 25, 85, 0); hits != nil {
		t.Error("k=0 should return nothing")
	}
}

func TestPolygonPlacesWithinRadiusMatchesBruteForce(t *testing.T) {
	d, _, truth := placesDB(t, 400)
	rng := rand.New(rand.NewSource(6))
	for q := 0; q < 100; q++ {
		lat, lon := 19+rng.Float64()*12, 79+rng.Float64()*12
		radius := 2000 + rng.Float64()*120000
		p := geo.Point{Lat: lat, Lon: lon}
		var want []int64
		for id, g := range truth {
			if g.DistanceMeters(p) <= radius {
				want = append(want, id)
			}
		}
		sort.Slice(want, func(i, j int) bool { return want[i] < want[j] })
		hits, err := d.SearchGeoJSONWithin("pl", lat, lon, radius)
		if err != nil {
			t.Fatal(err)
		}
		var got []int64
		for i, h := range hits {
			got = append(got, h.RowID)
			if i > 0 && hits[i-1].Meters > h.Meters {
				t.Fatalf("q%d: hits not ordered by distance", q)
			}
			if h.Meters > radius {
				t.Fatalf("q%d: hit beyond radius", q)
			}
		}
		sort.Slice(got, func(i, j int) bool { return got[i] < got[j] })
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("q%d (r=%.0f): got %v want %v", q, radius, got, want)
		}
	}
	if _, err := d.SearchGeoJSONWithin("pl", 25, 85, -1); err == nil {
		t.Error("negative radius must be rejected")
	}
}

func TestPolygonPlacesIntersectingMatchesBruteForce(t *testing.T) {
	d, _, truth := placesDB(t, 300)
	region := `{"type":"Polygon","coordinates":[[[82,22],[86,22.5],[87,26],[83,27],[82,22]]]}`
	q, _ := geo.ParseGeoJSON([]byte(region))
	var want []int64
	for id, g := range truth {
		if g.Intersects(q) {
			want = append(want, id)
		}
	}
	sort.Slice(want, func(i, j int) bool { return want[i] < want[j] })
	got, err := d.SearchGeoJSONIntersecting("pl", region)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(got) != fmt.Sprint(want) || len(got) == 0 {
		t.Fatalf("got %d ids %v\nwant %d ids %v", len(got), got, len(want), want)
	}
	if _, err := d.SearchGeoJSONIntersecting("pl", `{"type":"Polygon"}`); err == nil {
		t.Error("invalid geometry must be rejected")
	}
}

func TestPolygonPlacesSQLFunctions(t *testing.T) {
	d, ctx := geoDB(t)
	const (
		square = `{"type":"Polygon","coordinates":[[[85,27],[86,27],[86,28],[85,28],[85,27]]]}`
		pt     = `{"type":"Point","coordinates":[85.5,27.5]}`
		other  = `{"type":"Polygon","coordinates":[[[85.5,27.5],[87,27.5],[87,29],[85.5,29],[85.5,27.5]]]}`
		inner  = `{"type":"Polygon","coordinates":[[[85.2,27.2],[85.4,27.2],[85.4,27.4],[85.2,27.4],[85.2,27.2]]]}`
	)
	q := func(sql string, args ...any) any { return scalarQ(t, d, ctx, sql, args...) }
	// Inside the polygon: zero. Outside: positive, unit-aware.
	if v := q(`SELECT geo_distance_to(?, 27.5, 85.5)`, square); v != 0.0 {
		t.Errorf("inside = %v", v)
	}
	m := q(`SELECT geo_distance_to(?, 29, 85.5)`, square).(float64)
	if m < 110000 || m > 112500 {
		t.Errorf("1 degree north = %v m", m)
	}
	km := q(`SELECT geo_distance_to(?, 29, 85.5, 'km')`, square).(float64)
	if math.Abs(km-m/1000) > 1e-9 {
		t.Errorf("km = %v, m = %v", km, m)
	}
	if v := q(`SELECT geo_distance_to(?, 29, 85.5) < 120km AND geo_distance_to(?, 29, 85.5) > '100km'`, square, square); v != int64(1) {
		t.Errorf("distance literal comparison = %v", v)
	}
	if v := q(`SELECT geo_distance_to(?, 27.5, 85.5)`, pt); v != 0.0 {
		t.Errorf("point place at the point = %v", v)
	}
	// Relations.
	for _, c := range []struct {
		sql  string
		args []any
		want any
	}{
		{`SELECT geo_intersects(?, ?)`, []any{square, other}, int64(1)},
		{`SELECT geo_intersects(?, ?)`, []any{inner, other}, int64(0)},
		{`SELECT geo_within(?, ?)`, []any{inner, square}, int64(1)},
		{`SELECT geo_within(?, ?)`, []any{square, inner}, int64(0)},
		{`SELECT geo_within(?, ?)`, []any{other, square}, int64(0)},
		{`SELECT geo_within(?, ?)`, []any{pt, square}, int64(1)},
		{`SELECT geo_intersects(NULL, ?)`, []any{square}, nil},
		{`SELECT geo_distance_to(?, 27.5, 85.5, NULL)`, []any{square}, nil},
	} {
		if got := q(c.sql, c.args...); got != c.want {
			t.Errorf("%s = %v, want %v", c.sql, got, c.want)
		}
	}
	for _, bad := range []string{
		`SELECT geo_distance_to('{"type":"Point"}', 1, 1)`,
		`SELECT geo_distance_to('{"type":"Point","coordinates":[1,1]}', 91, 1)`,
		`SELECT geo_distance_to('{"type":"Point","coordinates":[1,1]}', 1, 1, 'parsec')`,
		`SELECT geo_intersects('{"type":"Point","coordinates":[1,1]}')`,
	} {
		if _, err := d.Query(ctx, bad); err == nil {
			t.Errorf("expected error: %s", bad)
		}
	}
	// Querying a table of polygon places by distance, in plain SQL.
	if _, err := d.Exec(ctx, `CREATE TABLE z (id INTEGER PRIMARY KEY, name TEXT, geom GEOMETRY)`); err != nil {
		t.Fatal(err)
	}
	for i, g := range []string{square, other, inner, pt} {
		if _, err := d.Exec(ctx, `INSERT INTO z VALUES (?, ?, ?)`, int64(i+1), fmt.Sprint("z", i+1), g); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := d.Query(ctx, `SELECT name, round(geo_distance_to(geom, 30, 86, 'km'), 1) AS km FROM z ORDER BY km, name`)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		names = append(names, fmt.Sprint(r[0]))
	}
	if strings.Join(names, ",") != "z2,z1,z4,z3" {
		t.Errorf("ordered by distance: %v", names)
	}
}
