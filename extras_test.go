package cqlite

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestKVExpiryAndVersioning(t *testing.T) {
	d, ctx := memDB(t)
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	SetClock(func() time.Time { return now })
	defer SetClock(nil)
	kv := d.KV("sessions", time.Hour)
	if err := kv.Put(ctx, "s1", map[string]any{"user": "u1", "ok": true}); err != nil {
		t.Fatal(err)
	}
	kv.Put(ctx, "forever", "x", 0)
	var got map[string]any
	if ok, _ := kv.Get(ctx, "s1", &got); !ok || got["user"] != "u1" {
		t.Fatalf("get: %v %v", ok, got)
	}
	now = now.Add(2 * time.Hour)
	if ok, _ := kv.Get(ctx, "s1", &got); ok {
		t.Fatal("expired entry visible")
	}
	var s string
	if ok, _ := kv.Get(ctx, "forever", &s); !ok || s != "x" {
		t.Fatal("entry without expiry lost")
	}
	if n, _ := kv.Sweep(ctx); n != 1 {
		t.Fatalf("sweep %d", n)
	}
	kv.Delete(ctx, "forever")
	if ok, _ := kv.Get(ctx, "forever", &s); ok {
		t.Fatal("deleted entry visible")
	}

	d.Exec(ctx, `CREATE TABLE products (id INTEGER PRIMARY KEY, stock INTEGER, version INTEGER NOT NULL DEFAULT 1)`)
	d.Exec(ctx, `INSERT INTO products(id, stock) VALUES (7, 3)`)
	if err := d.UpdateVersioned(ctx, "products", map[string]any{"id": 7}, 1, map[string]any{"stock": 10}); err != nil {
		t.Fatal(err)
	}
	err := d.UpdateVersioned(ctx, "products", map[string]any{"id": 7}, 1, map[string]any{"stock": 99})
	var vc *VersionConflict
	if !errors.As(err, &vc) || vc.Expected != 1 || vc.Actual != 2 {
		t.Fatalf("conflict: %v", err)
	}
	if v, _, _ := d.queryOne(ctx, `SELECT stock FROM products`); v != int64(10) {
		t.Fatalf("stock %v", v)
	}
}

func TestImportExportAndTimeBucket(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE m (ts INTEGER, host TEXT, cpu REAL)`)
	n, err := d.ImportCSV(ctx, strings.NewReader("ts,host,cpu\n100,a,0.5\n359,a,0.7\n360,b,\n"), "m")
	if err != nil || n != 3 {
		t.Fatalf("csv import: %v %d", err, n)
	}
	if _, err := d.ImportCSV(ctx, strings.NewReader("ts,nope\n1,2\n"), "m"); err == nil {
		t.Fatal("unknown column must fail")
	}
	n, err = d.ImportJSONL(ctx, strings.NewReader(`{"ts":361,"host":"c","cpu":1.5}`+"\n\n"+`{"ts":362,"host":"c"}`+"\n"), "m")
	if err != nil || n != 2 {
		t.Fatalf("jsonl import: %v %d", err, n)
	}
	var buf bytes.Buffer
	if n, err := d.ExportCSV(ctx, &buf, `SELECT host, count(*) AS n FROM m GROUP BY host ORDER BY host`); err != nil || n != 3 || buf.String() != "host,n\na,2\nb,1\nc,2\n" {
		t.Fatalf("csv export: %v %d %q", err, n, buf.String())
	}
	buf.Reset()
	d.ExportJSONL(ctx, &buf, `SELECT ts, host FROM m WHERE ts = 100`)
	if buf.String() != `{"host":"a","ts":100}`+"\n" {
		t.Fatalf("jsonl: %q", buf.String())
	}
	// 100 -> 0; 359, 360, 361, 362 -> 300 (GROUP BY a select alias).
	if got := fmt.Sprint(mustRows(t, d, ctx, `SELECT time_bucket('5 minutes', ts) AS b, count(*) FROM m GROUP BY b ORDER BY b`)); got != "[[0 1] [300 4]]" {
		t.Fatalf("buckets: %s", got)
	}
	v := mustRows(t, d, ctx, `SELECT time_bucket('1 hour', '2026-03-05 14:37:12'), time_bucket('day', '2026-03-05 14:37:12')`)
	if v[0][0] != "2026-03-05 14:00:00" || v[0][1] != "2026-03-05 00:00:00" {
		t.Fatalf("text buckets: %v", v)
	}
	if _, err := d.Query(ctx, `SELECT time_bucket('5 parsecs', 1)`); err == nil {
		t.Fatal("bad unit")
	}
}
