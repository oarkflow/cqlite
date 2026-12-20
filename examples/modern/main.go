// A one-screen tour of the newer features.
//
// Scenario: a small knowledge-base app that wants everything at once: the file
// is encrypted and compressed, writes are announced to a change feed, a custom
// audit log records activity, documents have embeddings for similarity search
// and coordinates for "near me" queries, and a verified backup is taken at the
// end. Each is a line or two; the dedicated examples go deeper.
//
// Shows:    encryption and compression at rest, CDC, UUID / DECIMAL / masking
//
//	functions, distance units, vector and geo indexes, backup and the
//	integrity check, Stats.
//
// Run:      go run ./examples/modern
// Expect:   change-feed lines, query results for each feature, "integrity
//
//	problems: []" and a summary of the database.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"

	db "github.com/oarkflow/cqlite"
)

func main() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "cqlite-modern")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	// Encrypted at rest, compressed, with WAL archiving for PITR.
	d, err := db.Open(filepath.Join(dir, "app.cq"), db.Options{
		Passphrase:  "demo-passphrase",
		Compression: db.CompressionFlate,
		ArchiveDir:  filepath.Join(dir, "archive"),
	})
	if err != nil {
		log.Fatal(err)
	}
	defer d.Close()

	// Audit log with hash chain.
	audit, err := db.NewFileAuditLogger(filepath.Join(dir, "audit.log"))
	if err != nil {
		log.Fatal(err)
	}
	d.SetAuditLogger(audit)
	defer audit.Close()

	// CDC subscription.
	sub := d.SubscribeHandle(64)
	defer sub.Close()
	go func() {
		for ev := range sub.C {
			fmt.Printf("cdc: %s %s rowid=%d\n", ev.Op, ev.Table, ev.RowID)
		}
	}()

	mustExec(ctx, d, `CREATE TABLE docs (
		id INTEGER PRIMARY KEY, title TEXT, emb TEXT, lat REAL, lon REAL)`)
	mustExec(ctx, d, `INSERT INTO docs VALUES
		(1, 'Kathmandu guide', '[0.9,0.1,0.0]', 27.7172, 85.3240),
		(2, 'Pokhara lakes',   '[0.1,0.9,0.0]', 28.2096, 83.9856),
		(3, 'Bhaktapur durbar','[0.8,0.2,0.1]', 27.6710, 85.4298)`)

	// SQL functions: uuid, exact decimal, masking, geo distance.
	rows, err := d.Query(ctx, `SELECT uuid_valid(uuid()),
		decimal_add('0.1','0.2'), mask_email('ada@example.com'),
		round(geo_distance_km(27.7172,85.3240,28.2096,83.9856),1)`)
	if err != nil {
		log.Fatal(err)
	}
	row, _ := rows.Next()
	fmt.Println("uuid_valid, decimal, mask, ktm-pokhara km:", row)

	// geo_distance: metres by default, or any unit as a 5th argument.
	// Unit literals (1km, 2.5mi, 100yd) evaluate to metres, and a quoted
	// distance such as '5km' can be compared with geo_distance(...) directly.
	rows, err = d.Query(ctx, `
		SELECT title,
		       round(geo_distance(27.7172,85.3240,lat,lon,'km'), 1) AS km,
		       round(geo_distance(27.7172,85.3240,lat,lon,'mi'), 1) AS miles
		FROM docs
		WHERE geo_distance(27.7172,85.3240,lat,lon) < 20km
		ORDER BY km`)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("within 20km of Kathmandu (title, km, miles):")
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		fmt.Println("  ", r)
	}
	row, _ = mustQuery(ctx, d, `SELECT geo_distance(27.7172,85.3240,28.2096,83.9856) < '150 km', 1.5km, 10mi`).Next()
	fmt.Println("pokhara < '150 km', 1.5km, 10mi (metres):", row)

	// HNSW vector search.
	if err := d.BuildVectorIndex(ctx, "docs_emb", "docs", "emb", "cosine"); err != nil {
		log.Fatal(err)
	}
	hits, err := d.SearchVector("docs_emb", []float32{1, 0, 0}, 2)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("vector nearest:", hits)

	// R-tree geo search.
	if err := d.BuildGeoIndex(ctx, "docs_geo", "docs", "lat", "lon"); err != nil {
		log.Fatal(err)
	}
	geoHits, err := d.SearchGeoNearest("docs_geo", 27.72, 85.32, 2)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("geo nearest:", geoHits)

	// Verified backup + integrity.
	backup := filepath.Join(dir, "backup.cqb")
	if err := d.Backup(ctx, backup); err != nil {
		log.Fatal(err)
	}
	manifest, err := db.BackupInfo(backup)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("backup tx=%d files=%d\n", manifest.AppliedTxID, len(manifest.Files))
	problems, err := d.IntegrityCheck(ctx, false)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("integrity problems:", problems)
	st := d.Stats()
	fmt.Printf("stats: %d tables, %d rows, %d transactions, encrypted=%v, page size %d\n", st.Tables, st.Rows, st.Transactions, st.Encrypted, st.PageSize)
}

func mustQuery(ctx context.Context, d *db.DB, sql string) *db.Rows {
	rows, err := d.Query(ctx, sql)
	if err != nil {
		log.Fatal(err)
	}
	return rows
}

func mustExec(ctx context.Context, d *db.DB, sql string) {
	if _, err := d.Exec(ctx, sql); err != nil {
		log.Fatal(err)
	}
}
