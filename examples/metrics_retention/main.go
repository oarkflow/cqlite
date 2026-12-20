// Time-series metrics: ingest, roll up, expire.
//
// Scenario: API servers report a latency sample every minute. Raw samples are
// only useful for a few hours (debugging an incident); after that, five-minute
// summaries are enough, and those should be kept for good. Without a retention
// policy the table grows forever; with a careless one the history disappears
// with the raw rows. Here the database does both jobs on a schedule, in order:
// first it summarises finished five-minute buckets (an idempotent upsert, so
// running it twice or late is harmless), then it deletes raw samples that are
// both old and already summarised.
//
// Shows:    ScheduleJob / RunDueJobs (jobs live in the database), INSERT ...
//
//	SELECT ... GROUP BY ... ON CONFLICT DO UPDATE as a rollup,
//	time_bucket, GROUP BY column positions, retention by DELETE, and a
//	controllable clock so three hours pass in an instant.
//
// Run:      go run ./examples/metrics_retention
// Expect:   360 raw samples loaded; the rollup fills as time passes; after
//
//	retention the raw table keeps about the last hour while the rollup
//	still covers all three hours, and the dashboard query is unchanged.
package main

import (
	"context"
	"fmt"
	"math"
	"os"
	"time"

	db "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "metrics_retention:", err)
		os.Exit(1)
	}
}

func one(ctx context.Context, d *db.DB, q string, args ...any) int64 {
	rows, err := d.Query(ctx, q, args...)
	must(err)
	r, _ := rows.Next()
	n, _ := r[0].(int64)
	return n
}

func main() {
	ctx := context.Background()
	d, err := db.Open(":memory:", db.Options{})
	must(err)
	defer d.Close()

	// A clock we control: "now" starts at 09:00 and is moved by hand.
	start := time.Date(2026, 3, 10, 9, 0, 0, 0, time.UTC)
	now := start
	db.SetClock(func() time.Time { return now })
	defer db.SetClock(nil)

	for _, q := range []string{
		`CREATE TABLE metrics (ts INTEGER NOT NULL, service TEXT NOT NULL, latency_ms REAL NOT NULL)`,
		`CREATE INDEX metrics_ts ON metrics(ts)`,
		// One row per (five-minute bucket, service). Kept forever.
		`CREATE TABLE metrics_5m (bucket INTEGER NOT NULL, service TEXT NOT NULL, n INTEGER NOT NULL,
			sum_ms REAL NOT NULL, max_ms REAL NOT NULL, PRIMARY KEY (bucket, service))`,
	} {
		_, err := d.Exec(ctx, q)
		must(err)
	}

	// ---- The two scheduled jobs ----------------------------------------------------
	// 1. Summarise every finished bucket. Re-summarising the newest stored
	//    bucket too makes the job safe to run late or twice: the upsert simply
	//    overwrites a bucket with the same numbers.
	must(d.ScheduleJob(ctx, "rollup_5m", 5*time.Minute, `
		INSERT INTO metrics_5m(bucket, service, n, sum_ms, max_ms)
		SELECT (ts / 300) * 300, service, count(*), sum(latency_ms), max(latency_ms) FROM metrics
		WHERE ts < (cq_now_us() / 1000000 / 300) * 300
		  AND ts >= (SELECT COALESCE(max(bucket), 0) FROM metrics_5m)
		GROUP BY 1, 2
		ON CONFLICT(bucket, service) DO UPDATE SET n = excluded.n, sum_ms = excluded.sum_ms, max_ms = excluded.max_ms`))
	// 2. Keep one hour of raw data, but never delete a sample that is not in the
	//    rollup yet: only samples before the end of the newest stored bucket go.
	must(d.ScheduleJob(ctx, "retention_1h", 10*time.Minute, `
		DELETE FROM metrics
		WHERE ts < cq_now_us() / 1000000 - 3600
		  AND ts < (SELECT COALESCE(max(bucket), 0) + 300 FROM metrics_5m)`))

	// ---- Three hours go by: samples arrive every minute, the scheduler runs ----------
	fmt.Println("clock    raw samples   rollup rows")
	ingested := int64(0)
	for m := 0; m < 180; m++ {
		now = start.Add(time.Duration(m+1) * time.Minute) // the sample for minute m is reported at its end
		ts := start.Add(time.Duration(m) * time.Minute).Unix()
		for i, svc := range []string{"checkout", "search"} {
			// A made-up but repeatable latency curve, with a slow patch at 10:30.
			lat := 40 + 25*float64(i) + 15*math.Sin(float64(m)/9)
			if m >= 90 && m < 105 && svc == "checkout" {
				lat += 400
			}
			_, err := d.Exec(ctx, `INSERT INTO metrics VALUES (?, ?, ?)`, ts, svc, lat)
			must(err)
			ingested++
		}
		_, err := d.RunDueJobs(ctx) // whatever has come due runs now
		must(err)
		if (m+1)%30 == 0 {
			fmt.Printf("%s   %11d   %11d\n", now.Format("15:04"), one(ctx, d, `SELECT count(*) FROM metrics`), one(ctx, d, `SELECT count(*) FROM metrics_5m`))
		}
	}
	fmt.Println("samples ingested in total:", ingested)

	// ---- The results ---------------------------------------------------------------------
	raw := one(ctx, d, `SELECT count(*) FROM metrics`)
	rolled := one(ctx, d, `SELECT count(*) FROM metrics_5m`)
	oldestRaw := one(ctx, d, `SELECT min(ts) FROM metrics`)
	covered := one(ctx, d, `SELECT sum(n) FROM metrics_5m`)
	fmt.Printf("\nraw samples now start at %s; the rollup holds %d buckets summarising %d samples\n",
		time.Unix(oldestRaw, 0).UTC().Format("15:04"), rolled, covered)
	if oldestRaw < now.Unix()-3600-600 { // within one retention step of the cut-off
		must(fmt.Errorf("raw data older than the retention window survived"))
	}
	if raw < 100 || raw > 160 {
		must(fmt.Errorf("expected about an hour of raw samples (120), have %d", raw))
	}
	if covered != ingested || rolled != 72 {
		must(fmt.Errorf("the rollup lost history: %d samples in %d buckets, want %d in 72", covered, rolled, ingested))
	}

	// The dashboard asks about all three hours. It reads the rollup, so retention
	// did not change the answer. Hourly figures come straight from the buckets.
	fmt.Println("\nhourly latency from the rollup (still complete, although raw data is gone):")
	rows, err := d.Query(ctx, `
		SELECT strftime('%H:00', time_bucket('1 hour', bucket), 'unixepoch') AS hour, service, sum(n) AS samples,
		       round(sum(sum_ms) / sum(n), 1) AS avg_ms, round(max(max_ms), 1) AS worst_ms
		FROM metrics_5m GROUP BY 1, 2 ORDER BY 1, 2`)
	must(err)
	lines := 0
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		fmt.Printf("  %v  %-9v samples=%v avg=%vms worst=%vms\n", r[0], r[1], r[2], r[3], r[4])
		lines++
	}
	if lines != 6 {
		must(fmt.Errorf("expected 6 hourly lines (3 hours x 2 services), got %d", lines))
	}
	slow := one(ctx, d, `SELECT count(*) FROM metrics_5m WHERE service = 'checkout' AND max_ms > 300`)
	fmt.Printf("\nfive-minute buckets in which checkout exceeded 300 ms: %d (the 10:30 slowdown, found without any raw data)\n", slow)
	if slow == 0 {
		must(fmt.Errorf("the incident is missing from the rollup"))
	}
	fmt.Println("raw samples kept for debugging recent problems:", raw)
}
