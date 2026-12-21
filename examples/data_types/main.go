// Data types: what comes back for each kind of Go value you store.
//
// Scenario: an IoT service stores sensor readings: integers, floats, booleans,
// raw bytes, timestamps, JSON documents, NULLs and whole Go structs. Knowing
// what type each comes back as (and how to bind a struct) saves surprises.
//
// Shows:    binding int64, float64, bool, []byte, time.Time, JSON text, nil and
//
//	a struct (as named columns); the Go type of each scanned value.
//
// Run:      go run ./examples/data_types
// Expect:   one line per column naming its Go type and value. Booleans come
//
//	back as integers 0/1 and timestamps as RFC 3339 text, as in SQLite.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	cqlite "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "data_types:", err)
		os.Exit(1)
	}
}

// Device is bound as a whole struct: its fields map to columns by name.
type Device struct {
	Serial   string `json:"serial"`
	Firmware string `json:"firmware"`
	Online   bool   `json:"online"`
}

func main() {
	ctx := context.Background()
	db, err := cqlite.Open(":memory:", cqlite.Options{})
	must(err)
	defer db.Close()

	_, err = db.Exec(ctx, `CREATE TABLE readings (
		id INTEGER PRIMARY KEY,
		sensor TEXT,          -- text
		celsius REAL,         -- floating point
		alarm INTEGER,        -- a Go bool is stored as 0 or 1
		raw BLOB,             -- raw bytes
		taken_at TEXT,        -- a Go time.Time is stored as RFC 3339 text
		meta TEXT,            -- a JSON document
		note TEXT)            -- NULL when you bind nil`)
	must(err)
	_, err = db.Exec(ctx, `CREATE TABLE devices (serial TEXT, firmware TEXT, online INTEGER)`)
	must(err)

	// A struct binds as a row of named columns.
	_, err = db.Exec(ctx, `INSERT INTO devices (serial, firmware, online) VALUES :device`,
		map[string]any{"device": Device{Serial: "T-1000", Firmware: "2.4.1", Online: true}})
	must(err)

	meta, err := json.Marshal(map[string]any{"room": "server-3", "calibrated": true})
	must(err)
	_, err = db.Exec(ctx, `INSERT INTO readings VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		int64(1), "temp-A", 21.75, true, []byte{0x00, 0x01, 0x02, 0xff},
		time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC), string(meta), nil)
	must(err)

	rows, err := db.Query(ctx, `SELECT id, sensor, celsius, alarm, raw, taken_at, meta, note FROM readings`)
	must(err)
	row, ok := rows.Next()
	if !ok {
		must(fmt.Errorf("expected one row"))
	}
	names := []string{"id", "sensor", "celsius", "alarm", "raw", "taken_at", "meta", "note"}
	for i, v := range row {
		fmt.Printf("  %-9s %-9T %v\n", names[i], v, v)
	}

	// JSON values can be queried in SQL without leaving the database.
	rows, err = db.Query(ctx, `SELECT json_extract(meta, '$.room'), json_extract(meta, '$.calibrated') FROM readings`)
	must(err)
	row, _ = rows.Next()
	fmt.Printf("from the JSON document: room=%v calibrated=%v\n", row[0], row[1])

	rows, err = db.Query(ctx, `SELECT serial, firmware, online FROM devices`)
	must(err)
	row, _ = rows.Next()
	fmt.Printf("struct stored as columns: serial=%v firmware=%v online=%v\n", row[0], row[1], row[2])
	if row[0] != "T-1000" {
		must(fmt.Errorf("struct round trip failed: %v", row))
	}
}
