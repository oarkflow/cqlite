package cqlite

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"testing"
)

// The tuple pipeline must give the same answers as the general join path.
func TestJoinPipelineMatchesGeneralPath(t *testing.T) {
	d, ctx := memDB(t)
	rng := rand.New(rand.NewSource(7))
	for _, q := range []string{
		`CREATE TABLE dr (id INTEGER PRIMARY KEY, name TEXT, grp INTEGER)`,
		`CREATE TABLE dg (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE hs (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE rx (id INTEGER PRIMARY KEY, dr_id INTEGER, dg_id INTEGER, hs_id INTEGER, pt INTEGER, dose REAL, note TEXT)`,
		`CREATE INDEX rx_dr ON rx(dr_id)`,
		`CREATE INDEX rx_pt ON rx(pt, dg_id)`,
		`CREATE INDEX rx_hs ON rx(hs_id, dr_id)`,
	} {
		if _, err := d.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 30; i++ {
		d.Exec(ctx, `INSERT INTO dr VALUES (?,?,?)`, i, fmt.Sprintf("dr%d", i%12), i%4)
	}
	for i := 1; i <= 9; i++ {
		d.Exec(ctx, `INSERT INTO dg VALUES (?,?)`, i, fmt.Sprintf("dg%d", i%5))
	}
	for i := 1; i <= 4; i++ {
		d.Exec(ctx, `INSERT INTO hs VALUES (?,?)`, i, fmt.Sprintf("hs%d", i))
	}
	for i := 1; i <= 600; i++ {
		var dr, dg, hs, pt, dose, note any = rng.Intn(34) + 1, rng.Intn(11) + 1, rng.Intn(5) + 1, rng.Intn(40), float64(rng.Intn(500)) / 4, fmt.Sprintf("n%d", rng.Intn(6))
		if rng.Intn(15) == 0 {
			dr = nil
		}
		if rng.Intn(20) == 0 {
			dose = nil
		}
		if rng.Intn(25) == 0 {
			hs = nil
		}
		if _, err := d.Exec(ctx, `INSERT INTO rx VALUES (?,?,?,?,?,?,?)`, i, dr, dg, hs, pt, dose, note); err != nil {
			t.Fatal(err)
		}
	}
	// some deleted rows
	d.Exec(ctx, `DELETE FROM rx WHERE id % 17 = 0`)
	queries := []string{
		`SELECT d.name, SUM(r.dose), COUNT(*), AVG(r.dose), MIN(r.dose), MAX(r.dose) FROM rx r JOIN dr d ON d.id = r.dr_id GROUP BY d.name`,
		`SELECT d.name, COUNT(r.dose), COUNT(*) FROM rx r JOIN dr d ON d.id = r.dr_id JOIN hs h ON h.id = r.hs_id WHERE h.name = 'hs2' GROUP BY d.name`,
		`SELECT g.name, h.name, SUM(r.dose) FROM rx r JOIN dg g ON g.id = r.dg_id JOIN hs h ON h.id = r.hs_id GROUP BY g.name, h.name`,
		`SELECT COUNT(*), SUM(r.dose) FROM rx r JOIN dr d ON d.id = r.dr_id WHERE d.name = 'dr3'`,
		`SELECT COUNT(*) FROM rx r JOIN dr d ON d.id = r.dr_id WHERE d.name = 'nobody'`,
		`SELECT d.name, COUNT(*) FROM rx r JOIN dr d ON d.id = r.dr_id GROUP BY d.name HAVING COUNT(*) > 30`,
		`SELECT DISTINCT g2.name FROM rx r1 JOIN dr d ON d.id = r1.dr_id JOIN rx r2 ON r2.pt = r1.pt JOIN dg g2 ON g2.id = r2.dg_id WHERE d.name = 'dr5'`,
		`SELECT DISTINCT d.grp, h.name FROM rx r JOIN dr d ON d.id = r.dr_id JOIN hs h ON h.id = r.hs_id WHERE r.dose > 40 AND d.grp IN (1,2)`,
		`SELECT d.name, r.dose, h.name FROM rx r JOIN dr d ON d.id = r.dr_id JOIN hs h ON h.id = r.hs_id WHERE h.name = 'hs1' AND r.dose BETWEEN 10 AND 30`,
		`SELECT r.pt, COUNT(*) FROM rx r JOIN rx r2 ON r2.pt = r.pt AND r2.dg_id = r.dg_id GROUP BY r.pt`,
		`SELECT d.grp, SUM(r.dose) + 1, MAX(r.note) FROM rx r JOIN dr d ON d.id = r.dr_id GROUP BY d.grp ORDER BY d.grp DESC LIMIT 3`,
		`SELECT d.name, r.note, COUNT(*) FROM rx r JOIN dr d ON d.id = r.dr_id WHERE r.note = 'n2' GROUP BY d.name, r.note`,
		// ON filters, <> residuals, computed columns and count(DISTINCT).
		`SELECT upper(d.name), r.dose * 2 + 1, coalesce(r.note, 'x') FROM rx r JOIN dr d ON d.id = r.dr_id AND d.grp IN (1, 2) WHERE r.dose > 20`,
		`SELECT DISTINCT lower(d.name), r.dose + 1 FROM rx r JOIN dr d ON d.id = r.dr_id AND r.pt = 3`,
		`SELECT json_extract('{"a":{"b":1}}', '$.a') , r.id FROM rx r JOIN dr d ON d.id = r.dr_id AND d.name = 'dr3'`,
		`SELECT count(DISTINCT r2.id) FROM rx r JOIN dr d ON d.id = r.dr_id JOIN rx r2 ON r2.pt = r.pt WHERE r.id <> r2.id AND d.name = 'dr5'`,
		`SELECT d.grp, count(DISTINCT r.pt), count(DISTINCT r.hs_id), count(*) FROM rx r JOIN dr d ON d.id = r.dr_id GROUP BY d.grp`,
		`SELECT count(DISTINCT r.pt) FROM rx r JOIN dr d ON d.id = r.dr_id AND d.name = 'nobody' WHERE r.id <> d.id`,
		`SELECT r.id, r2.id FROM rx r JOIN rx r2 ON r2.pt = r.pt AND r2.dg_id <> r.dg_id WHERE r.id = 5`,
	}
	run := func(q string) []string {
		rows, err := d.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		var out []string
		for {
			r, ok := rows.Next()
			if !ok {
				break
			}
			out = append(out, fmt.Sprint(r...))
		}
		sort.Strings(out)
		return out
	}
	for _, q := range queries {
		before := joinPipelineHits.Load()
		fast := run(q)
		if joinPipelineHits.Load() == before && q != queries[5] { // the two-table count has its own fast path
			t.Errorf("pipeline did not run: %s", q)
		}
		streamingDisabled, hashJoinsDisabled = true, true
		slow := run(q)
		streamingDisabled, hashJoinsDisabled = false, false
		if fmt.Sprint(fast) != fmt.Sprint(slow) {
			t.Errorf("%s\n pipeline: %v\n general:  %v", q, fast, slow)
		}
		if len(fast) == 0 && q != queries[4] && q != queries[17] {
			t.Logf("empty result: %s", q)
		}
	}
	_ = context.Background
}
