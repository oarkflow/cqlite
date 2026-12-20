package cqlite

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestHybridSearch(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE products (id INTEGER PRIMARY KEY, name TEXT, description TEXT, price INTEGER, embedding TEXT)`)
	d.Exec(ctx, `INSERT INTO products VALUES
		(1,'Aria','wireless noise cancelling headphones',300,'[1,0,0]'),
		(2,'Brio','wired headphones',100,'[0.9,0.1,0]'),
		(3,'Cato','espresso machine',800,'[0,1,0]'),
		(4,'Dune','wireless noise cancelling earbuds premium',2500,'[0.95,0.05,0]'),
		(5,'Eve','iphone case',20,'[0,0,1]')`)
	rows := mustRows(t, d, ctx, `SELECT id, hybrid_score(text_score(description, 'wireless noise cancelling headphones'), similarity(embedding, '[1,0,0]'), 0.4, 0.6) AS score
		FROM products WHERE price < 2000 ORDER BY score DESC LIMIT 3`)
	if len(rows) != 3 || rows[0][0] != int64(1) || rows[1][0] != int64(2) {
		t.Fatalf("ranking: %v", rows)
	}
	if s := toFloat(rows[0][1]); s <= toFloat(rows[1][1]) || s > 1 {
		t.Fatalf("scores: %v", rows)
	}
	got := fmt.Sprint(mustRows(t, d, ctx, `SELECT id FROM products WHERE fuzzy_match(name || ' ' || description, 'iphnoe', 2) = 1`))
	if got != "[[5]]" {
		t.Fatalf("fuzzy: %s", got)
	}
	if v := mustRows(t, d, ctx, `SELECT levenshtein('kitten','sitting'), text_score('a b a', 'a'), hybrid_score(0.5, 1.0)`); v[0][0] != int64(3) || v[0][1] != float64(2)/3 || v[0][2] != 0.75 {
		t.Fatalf("scalars: %v", v)
	}
	if _, err := d.Query(ctx, `SELECT hybrid_score(1, 1, 0, 0)`); err == nil || !strings.Contains(err.Error(), "weights") {
		t.Fatalf("bad weights: %v", err)
	}
}

func TestIndexAdvisor(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, status TEXT, created INTEGER)`)
	d.Exec(ctx, `CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT)`)
	d.Exec(ctx, `CREATE INDEX users_email ON users(email)`)
	d.EnableQueryStats(0)
	for i := 0; i < 30; i++ {
		d.Query(ctx, `SELECT * FROM orders WHERE status = 'pending' AND created > 5`)
	}
	for i := 0; i < 10; i++ {
		d.Query(ctx, `SELECT * FROM orders WHERE customer_id = ?`, int64(i))
	}
	d.Query(ctx, `SELECT * FROM users WHERE email = 'a'`) // already indexed
	d.Query(ctx, `SELECT * FROM orders WHERE id = 3`)     // primary key
	d.Exec(ctx, `UPDATE orders SET status = 'x' WHERE customer_id = 1`)
	recs, err := d.RecommendIndexes(ctx, 5)
	if err != nil {
		t.Fatal(err)
	}
	var sqls []string
	for _, r := range recs {
		sqls = append(sqls, r.SQL)
	}
	joined := strings.Join(sqls, "\n")
	if !strings.Contains(joined, `ON "orders"("status", "created")`) || !strings.Contains(joined, `ON "orders"("customer_id")`) || strings.Contains(joined, "users") || strings.Contains(joined, `("id")`) {
		t.Fatalf("recommendations:\n%s", joined)
	}
	if recs[0].Queries < 30 {
		t.Fatalf("first recommendation should be the hot one: %+v", recs[0])
	}
	if err := d.ApplyIndexRecommendation(ctx, recs[0]); err != nil {
		t.Fatal(err)
	}
	recs2, _ := d.RecommendIndexes(ctx, 5)
	if len(recs2) != len(recs)-1 {
		t.Fatalf("applied index should no longer be recommended: %d -> %d", len(recs), len(recs2))
	}
}

func TestQueryCache(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`)
	d.Exec(ctx, `CREATE TABLE other (x INTEGER)`)
	d.Exec(ctx, `INSERT INTO t VALUES (1, 10)`)
	d.EnableQueryCache()
	defer d.DisableQueryCache()
	run := func(sql string) (string, bool) {
		rows, hit, err := d.QueryCached(ctx, time.Minute, sql)
		if err != nil {
			t.Fatal(err)
		}
		return fmt.Sprint(expandRows(rows)), hit
	}
	if v, hit := run(`SELECT sum(v) FROM t`); v != "[[10]]" || hit {
		t.Fatalf("first: %s %v", v, hit)
	}
	if v, hit := run(`SELECT sum(v) FROM t`); v != "[[10]]" || !hit {
		t.Fatalf("second: %s %v", v, hit)
	}
	d.Exec(ctx, `INSERT INTO other VALUES (1)`) // unrelated table keeps the entry
	time.Sleep(50 * time.Millisecond)
	if _, hit := run(`SELECT sum(v) FROM t`); !hit {
		t.Fatal("unrelated write invalidated the cache")
	}
	d.Exec(ctx, `INSERT INTO t VALUES (2, 5)`)
	waitFor(t, func() bool { v, hit := run(`SELECT sum(v) FROM t`); return v == "[[15]]" && !hit })
	if _, hit := run(`SELECT random()`); hit {
		t.Fatal("nondeterministic query cached")
	}
	if _, hit := run(`SELECT random()`); hit {
		t.Fatal("nondeterministic query cached")
	}
	now := time.Now()
	SetClock(func() time.Time { return now })
	defer SetClock(nil)
	run(`SELECT count(*) FROM t`)
	now = now.Add(2 * time.Minute)
	if _, hit := run(`SELECT count(*) FROM t`); hit {
		t.Fatal("expired entry served")
	}
}

func TestAutoIndexing(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE orders (id INTEGER PRIMARY KEY, customer INTEGER, status TEXT)`)
	d.Exec(ctx, `CREATE TABLE logs (id INTEGER PRIMARY KEY, level TEXT)`)
	d.EnableQueryStats(0)
	opts := AutoIndexOptions{MinCount: 10, MaxIndexes: 2, MaxPerPass: 1, Retire: 2}
	for i := 0; i < 15; i++ {
		d.Query(ctx, `SELECT * FROM orders WHERE customer = ?`, int64(i))
		d.Query(ctx, `SELECT * FROM orders WHERE status = 'x'`)
	}
	rep, err := d.AutoIndexOnce(ctx, opts)
	if err != nil || len(rep.Created) != 1 {
		t.Fatalf("pass 1: %v %+v", err, rep)
	}
	if got := d.autoIndexes(); len(got) != 1 || got[0][:8] != "cq_auto_" {
		t.Fatalf("indexes %v", got)
	}
	// Second pass: the other wanted index is created; the cap then holds.
	for i := 0; i < 15; i++ {
		d.Query(ctx, `SELECT * FROM orders WHERE customer = ?`, int64(i))
		d.Query(ctx, `SELECT * FROM orders WHERE status = 'x'`)
		d.Query(ctx, `SELECT * FROM logs WHERE level = 'e'`)
	}
	rep, _ = d.AutoIndexOnce(ctx, opts)
	if len(rep.Created) != 1 || len(d.autoIndexes()) != 2 {
		t.Fatalf("pass 2: %+v %v", rep, d.autoIndexes())
	}
	for i := 0; i < 15; i++ {
		d.Query(ctx, `SELECT * FROM logs WHERE level = 'e'`)
	}
	rep, _ = d.AutoIndexOnce(ctx, opts)
	if len(rep.Created) != 0 || len(d.autoIndexes()) != 2 {
		t.Fatalf("cap exceeded: %+v %v", rep, d.autoIndexes())
	}
	// Workload changes: orders indexes stop being wanted and are retired after 2 busy passes.
	var dropped []string
	for pass := 0; pass < 3; pass++ {
		for i := 0; i < 15; i++ {
			d.Query(ctx, `SELECT * FROM logs WHERE id = 1`)
		}
		rep, _ = d.AutoIndexOnce(ctx, opts)
		dropped = append(dropped, rep.Dropped...)
	}
	if len(dropped) == 0 || len(d.autoIndexes()) >= 2 {
		t.Fatalf("unused automatic indexes not retired: dropped=%v left=%v", dropped, d.autoIndexes())
	}
	// A manual index is never touched.
	d.Exec(ctx, `CREATE INDEX manual_idx ON orders(customer)`)
	for pass := 0; pass < 4; pass++ {
		for i := 0; i < 15; i++ {
			d.Query(ctx, `SELECT * FROM logs WHERE id = 1`)
		}
		d.AutoIndexOnce(ctx, opts)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM sqlite_schema WHERE name = 'manual_idx'`); v != int64(1) {
		t.Fatal("a manual index was dropped")
	}
}
