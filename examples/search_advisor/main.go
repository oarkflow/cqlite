// Product search for an electronics store, and keeping it fast.
//
// Scenario: a shopper searches "wireless noise cancelling headphones" under a
// budget. Keyword scoring and vector similarity are blended into one ranking,
// a typo still finds the right product, and sales are bucketed for charts. The
// database also watches real queries and recommends the index they need, and a
// result cache is invalidated by writes.
//
// Shows:    hybrid_score, text_score, similarity, fuzzy_match, time_bucket, the
//
//	index advisor (RecommendIndexes), and the query cache.
//
// Run:      go run ./examples/search_advisor
// Expect:   a ranked list, a fuzzy match, an index recommendation that is then
//
//	applied, and cache hits that turn into a miss after a write.
package main

import (
	"context"
	"fmt"
	"time"

	db "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	ctx := context.Background()
	d, err := db.Open(":memory:", db.Options{})
	must(err)
	defer d.Close()
	// `embedding` would come from a sentence-embedding model in production;
	// three dimensions keep the example readable (audio, kitchen, accessories).
	d.Exec(ctx, `CREATE TABLE products (id INTEGER PRIMARY KEY, name TEXT, description TEXT, price_cents INTEGER, embedding TEXT)`)
	d.Exec(ctx, `INSERT INTO products VALUES
		(1,'Aria ANC Headphones','wireless noise cancelling over-ear headphones',29900,'[1,0,0]'),
		(2,'Brio Wired Headphones','wired studio headphones',9900,'[0.9,0.1,0]'),
		(3,'Cato Espresso','espresso machine with milk frother',79900,'[0,1,0]'),
		(4,'Dune Studio Earbuds','premium wireless noise cancelling earbuds',249900,'[0.95,0.05,0]'),
		(5,'Eve iPhone Case','shock-proof iphone case',2000,'[0,0,1]')`)

	// A shopper types "wireless noise cancelling headphones" with a budget under 2000.
	// Keywords catch exact terms, the vector catches "meaning"; blend them 40/60.
	fmt.Println("search: \"wireless noise cancelling headphones\" under 2000.00:")
	rows, err := d.Query(ctx, `SELECT name, price_cents,
			hybrid_score(text_score(description, 'wireless noise cancelling headphones'), similarity(embedding, '[1,0,0]'), 0.4, 0.6) AS score
		FROM products WHERE price_cents < 200000 ORDER BY score DESC LIMIT 2`)
	must(err)
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		fmt.Printf("  %-24v %8.2f  score=%.3f\n", r[0], float64(r[1].(int64))/100, r[2])
	}

	// Typos are normal on a phone keyboard.
	rows, _ = d.Query(ctx, `SELECT name FROM products WHERE fuzzy_match(description, 'iphnoe', 2) = 1`)
	r, _ := rows.Next()
	fmt.Println("\nthe typo \"iphnoe\" still finds:", r)

	// Reporting buckets for the sales chart.
	rows, _ = d.Query(ctx, `SELECT time_bucket('5 minutes', '2026-03-05 14:37:12'), time_bucket('1 day', 1772000000)`)
	r, _ = rows.Next()
	fmt.Println("order timestamps bucketed for charts:", r)

	// The advisor watches real queries and recommends an index.
	d.EnableQueryStats(0)
	for i := 0; i < 50; i++ { // the "similar products under a price" widget runs on every page view
		d.Query(ctx, `SELECT * FROM products WHERE price_cents < 50000 AND name = 'Aria ANC Headphones'`)
	}
	recs, _ := d.RecommendIndexes(ctx, 10)
	fmt.Println()
	for _, rec := range recs {
		fmt.Printf("advisor suggests: %s\n  because: %s\n", rec.SQL, rec.Reason)
		must(d.ApplyIndexRecommendation(ctx, rec))
	}
	recs, _ = d.RecommendIndexes(ctx, 10)
	fmt.Println("recommendations left after applying:", len(recs))

	// The category page counts products on every request; cache the result, and
	// let a write to the table invalidate it.
	d.EnableQueryCache()
	defer d.DisableQueryCache()
	q := `SELECT count(*) FROM products`
	fmt.Println()
	for i := 1; i <= 2; i++ {
		rows, hit, _ := d.QueryCached(ctx, time.Minute, q)
		r, _ := rows.Next()
		fmt.Printf("product count, request %d -> %v (cache hit: %v)\n", i, r, hit)
	}
	d.Exec(ctx, `INSERT INTO products VALUES (6,'Fox Screen Protector','tempered glass screen protector',1200,'[0,0,1]')`)
	time.Sleep(50 * time.Millisecond)
	rows, hit, _ := d.QueryCached(ctx, time.Minute, q)
	r, _ = rows.Next()
	fmt.Printf("after a new product is added -> %v (cache hit: %v)\n", r, hit)
}
