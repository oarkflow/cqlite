package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
)

func toolDB(t *testing.T) (*cqlite.DB, string) {
	t.Helper()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "tools.cq")
	d, err := cqlite.Open(dbPath, cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	for _, q := range []string{
		`CREATE TABLE places (id INTEGER PRIMARY KEY, name TEXT, emb TEXT, lat REAL, lon REAL)`,
		`INSERT INTO places VALUES (1,'ktm','[0.9,0.1]',27.70,85.32),(2,'pkr','[0.1,0.9]',28.21,83.98),(3,'bkt','[0.8,0.2]',27.67,85.43)`,
	} {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	return d, dbPath
}

func payload(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestToolInfoAndIntegrity(t *testing.T) {
	ctx := context.Background()
	d, path := toolDB(t)
	res, err := runTool(ctx, d, "info", path, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	data := res.Data.(map[string]any)
	objs := data["objects"].([]objCount)
	if len(objs) != 1 || objs[0].Rows != 3 {
		t.Fatalf("objects = %#v", objs)
	}
	res, err = runTool(ctx, d, "integrity", path, "", 10)
	if err != nil || res.Message != "Integrity check passed" {
		t.Fatalf("integrity: %v %q", err, res.Message)
	}
	for _, a := range []string{"analyze", "vacuum", "checkpoint"} {
		if _, err := runTool(ctx, d, "maintenance", path, payload(t, toolPayload{Action: a}), 10); err != nil {
			t.Fatalf("%s: %v", a, err)
		}
	}
	if _, err := runTool(ctx, d, "maintenance", path, payload(t, toolPayload{Action: "bogus"}), 10); err == nil {
		t.Fatal("expected error for unknown action")
	}
}

func TestToolBackupRestoreAndDump(t *testing.T) {
	ctx := context.Background()
	d, path := toolDB(t)
	dir := t.TempDir()
	backup := filepath.Join(dir, "b.cqb")
	if _, err := runTool(ctx, d, "backup", path, payload(t, toolPayload{Path: backup}), 10); err != nil {
		t.Fatal(err)
	}
	if res, err := runPreOpenTool(ctx, "backupInfo", path, payload(t, toolPayload{Path: backup})); err != nil || res.Data == nil {
		t.Fatalf("backupInfo: %v", err)
	}
	restored := filepath.Join(dir, "restored")
	if _, err := runPreOpenTool(ctx, "restore", restored, payload(t, toolPayload{Backup: backup})); err != nil {
		t.Fatal(err)
	}
	r, err := cqlite.Open(restored, cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	rows, err := r.Query(ctx, `SELECT count(*) FROM places`)
	if err != nil {
		t.Fatal(err)
	}
	if row, _ := rows.Next(); row[0] != int64(3) {
		t.Fatalf("restored rows = %v", row)
	}

	dump := filepath.Join(dir, "dump.sql")
	if _, err := runTool(ctx, d, "exportSQL", path, payload(t, toolPayload{Path: dump}), 10); err != nil {
		t.Fatal(err)
	}
	if st, err := os.Stat(dump); err != nil || st.Size() == 0 {
		t.Fatalf("dump missing: %v", err)
	}
	other, err := cqlite.Open(filepath.Join(dir, "other.cq"), cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if _, err := runTool(ctx, other, "importSQL", "x", payload(t, toolPayload{Path: dump}), 10); err != nil {
		t.Fatal(err)
	}
}

func TestToolVectorAndGeoSearch(t *testing.T) {
	ctx := context.Background()
	d, path := toolDB(t)
	res, err := runTool(ctx, d, "vectorSearch", path, payload(t, toolPayload{
		Table: "places", Column: "emb", Query: []float32{1, 0}, K: 2}), 10)
	if err != nil {
		t.Fatal(err)
	}
	if res.Columns[0] != "distance" || len(res.Rows) != 2 || res.Rows[0][2] != "ktm" {
		t.Fatalf("vector result: %v %v", res.Columns, res.Rows)
	}
	res, err = runTool(ctx, d, "geoSearch", path, payload(t, toolPayload{
		Table: "places", Lat: "lat", Lon: "lon", QLat: 27.7, QLon: 85.3, K: 2}), 10)
	if err != nil {
		t.Fatal(err)
	}
	if res.Columns[0] != "distance_km" || len(res.Rows) != 2 || res.Rows[0][2] != "ktm" {
		t.Fatalf("geo result: %v %v", res.Columns, res.Rows)
	}
}

func TestEncryptedOpenRejectsWrongPassphrase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "enc.cq")
	d, err := cqlite.Open(path, cqlite.Options{Passphrase: "pw"})
	if err != nil {
		t.Fatal(err)
	}
	d.Close()
	if _, err := cqlite.Open(path, cqlite.Options{Passphrase: "bad"}); err == nil {
		t.Fatal("expected wrong key")
	}
}

func TestToolGeoSearchPolygonPlaces(t *testing.T) {
	ctx := context.Background()
	d, path := toolDB(t)
	for _, q := range []string{
		`CREATE TABLE areas (id INTEGER PRIMARY KEY, name TEXT, geom GEOMETRY)`,
		`INSERT INTO areas VALUES
			(1,'big','{"type":"Polygon","coordinates":[[[85,27],[86,27],[86,28],[85,28],[85,27]]]}'),
			(2,'far','{"type":"Polygon","coordinates":[[[80,20],[81,20],[81,21],[80,21],[80,20]]]}'),
			(3,'spot','{"type":"Point","coordinates":[85.9,27.9]}')`,
	} {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	// Inside "big": distance 0 and it ranks first.
	res, err := runTool(ctx, d, "geoSearch", path, payload(t, toolPayload{
		Table: "areas", GeomColumn: "geom", QLat: 27.5, QLon: 85.5, K: 3}), 10)
	if err != nil {
		t.Fatal(err)
	}
	if res.Columns[0] != "distance_km" || res.Rows[0][2] != "big" || res.Rows[0][0] != 0.0 {
		t.Fatalf("nearest: %v %v", res.Columns, res.Rows)
	}
	res, err = runTool(ctx, d, "geoSearch", path, payload(t, toolPayload{
		Table: "areas", GeomColumn: "geom", Mode: "containing", QLat: 27.5, QLon: 85.5}), 10)
	if err != nil || len(res.Rows) != 1 || res.Rows[0][2] != "big" {
		t.Fatalf("containing: %v %v", res.Rows, err)
	}
	// 100 km radius from a point just north of "big" finds big and spot, not far.
	res, err = runTool(ctx, d, "geoSearch", path, payload(t, toolPayload{
		Table: "areas", GeomColumn: "geom", Mode: "within", RadiusKm: 100, QLat: 28.5, QLon: 85.5, K: 10}), 10)
	if err != nil {
		t.Fatal(err)
	}
	var names []any
	for _, r := range res.Rows {
		names = append(names, r[2])
	}
	if len(names) != 2 {
		t.Fatalf("within: %v", names)
	}
	if _, err := runTool(ctx, d, "geoSearch", path, payload(t, toolPayload{
		Table: "areas", GeomColumn: "geom", Mode: "within", QLat: 28.5, QLon: 85.5}), 10); err == nil {
		t.Fatal("within without a radius must fail")
	}
	if _, err := runTool(ctx, d, "geoSearch", path, payload(t, toolPayload{
		Table: "areas", GeomColumn: "geom", Mode: "bogus", QLat: 1, QLon: 1}), 10); err == nil {
		t.Fatal("unknown mode must fail")
	}
}
