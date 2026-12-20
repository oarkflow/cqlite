// Vector similarity and geospatial search: a travel recommender.
//
// Scenario: "show me places like this one" and "what is near me". Each place
// has an embedding (a vector describing it) and coordinates. SQL functions give
// exact answers on small tables; an in-memory HNSW index finds approximate
// nearest neighbours fast on big ones, and an R-tree index answers nearest and
// within-radius queries.
//
// Shows:    vector distance functions, BuildVectorIndex / SearchVector (HNSW),
//
//	great-circle distances, BuildGeoIndex / SearchGeoNearest (R-tree),
//	and a query that combines both.
//
// Run:      go run ./examples/vector_geo
// Expect:   the places closest in meaning and in distance, with the exact scan
//
//	and the indexes agreeing on the nearest results.
package main

import (
	"context"
	"fmt"
	"log"

	db "github.com/oarkflow/cqlite"
)

func main() {
	ctx := context.Background()
	d, err := db.Open(":memory:", db.Options{})
	check(err)
	defer d.Close()

	exec(ctx, d, `CREATE TABLE places (
		id INTEGER PRIMARY KEY, name TEXT, topic TEXT,
		emb TEXT,           -- embedding stored as a JSON array
		lat REAL, lon REAL)`)
	exec(ctx, d, `INSERT INTO places VALUES
		(1,'Kathmandu Durbar','history','[0.90,0.10,0.00]',27.7048,85.3076),
		(2,'Phewa Lake',      'nature', '[0.05,0.95,0.10]',28.2096,83.9856),
		(3,'Bhaktapur Square','history','[0.80,0.25,0.05]',27.6710,85.4298),
		(4,'Chitwan Park',    'nature', '[0.10,0.85,0.30]',27.5291,84.3542),
		(5,'Lumbini',         'history','[0.70,0.20,0.40]',27.4833,83.2760)`)

	// --- Vector SQL functions --------------------------------------------
	fmt.Println("== SQL vector search (exact scan) ==")
	q := `[1.0,0.0,0.0]`
	rows, err := d.Query(ctx, `
		SELECT name, round(vector_distance_cosine(emb, ?), 4) AS dist
		FROM places ORDER BY dist LIMIT 3`, q)
	check(err)
	for row, ok := rows.Next(); ok; row, ok = rows.Next() {
		fmt.Printf("  %-18v cosine=%v\n", row[0], row[1])
	}
	fmt.Println("dims:", scalar(ctx, d, `SELECT vector_dims(emb) FROM places WHERE id=1`),
		"| L2 norm:", scalar(ctx, d, `SELECT round(vector_norm('[3,4]'),1)`))

	// --- HNSW index --------------------------------------------------------
	fmt.Println("\n== HNSW approximate nearest neighbours ==")
	check(d.BuildVectorIndex(ctx, "places_emb", "places", "emb", "cosine"))
	hits, err := d.SearchVector("places_emb", []float32{0.0, 1.0, 0.1}, 3)
	check(err)
	for _, h := range hits {
		fmt.Printf("  rowid=%d name=%v distance=%.4f\n", h.RowID,
			scalar(ctx, d, `SELECT name FROM places WHERE id = ?`, h.RowID), h.Distance)
	}

	// --- Geo ---------------------------------------------------------------
	fmt.Println("\n== geo ==")
	fmt.Printf("Kathmandu→Pokhara: %.1f km\n", scalar(ctx, d,
		`SELECT geo_distance_km(27.7048,85.3076,28.2096,83.9856)`))

	check(d.BuildGeoIndex(ctx, "places_geo", "places", "lat", "lon"))
	near, err := d.SearchGeoNearest("places_geo", 27.70, 85.32, 3) // near Kathmandu
	check(err)
	for _, h := range near {
		fmt.Printf("  %-18v %.1f km away\n", scalar(ctx, d, `SELECT name FROM places WHERE id = ?`, h.RowID), h.Meters/1000)
	}

	// Combine: nearby AND topically similar, in plain SQL.
	fmt.Println("\n== hybrid: within 60 km of Kathmandu, most history-like first ==")
	rows, err = d.Query(ctx, `
		SELECT name, round(haversine_m(27.7048,85.3076,lat,lon)/1000.0,1) AS km
		FROM places
		WHERE haversine_m(27.7048,85.3076,lat,lon) < 60000
		ORDER BY vector_distance_cosine(emb, '[1,0,0]')`)
	check(err)
	for row, ok := rows.Next(); ok; row, ok = rows.Next() {
		fmt.Printf("  %-18v %v km\n", row[0], row[1])
	}
}

func exec(ctx context.Context, d *db.DB, q string, args ...any) {
	if _, err := d.Exec(ctx, q, args...); err != nil {
		log.Fatalf("%s: %v", q, err)
	}
}

func scalar(ctx context.Context, d *db.DB, q string, args ...any) any {
	rows, err := d.Query(ctx, q, args...)
	check(err)
	row, _ := rows.Next()
	return row[0]
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
