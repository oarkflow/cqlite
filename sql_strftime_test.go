package cqlite

import (
	"fmt"
	"os/exec"
	"strings"
	"testing"
)

// strftime() used to truncate a float Julian-day time of day, so exact
// boundaries came out one second early: 10:00:00 printed as 09:59:59 and %s
// gave one less than the epoch value. datetime() was right.
func TestStrftimeMatchesSQLiteAtSecondBoundaries(t *testing.T) {
	if _, err := exec.LookPath("sqlite3"); err != nil {
		t.Skip("sqlite3 binary not available")
	}
	epochs := []string{
		"0", "1", "59", "60", "3599", "3600", "86399", "86400", "-1", "-60", "-3600", "-86400",
		"1773133200", "1773136800", "1773140400", "1773143999", "1773144000", // exact hours around 2026-03-10
		"951782400", "951868799", "1709164800", "1709251199", // 2000-02-29 and 2024-02-29, last second of the day
		"1767225599", "1767225600", "4102444799", "4102444800", // year ends
		"1773136800.5", "1773136799.999", "1773136800.001",
	}
	formats := []string{"%Y-%m-%d %H:%M:%S", "%H:00", "%H:%M", "%s", "%j", "%w", "%d/%m/%Y", "%Y-%W", "%Y-%U", "%u", "%S"}
	var queries []string
	for _, f := range formats {
		var sel []string
		for _, e := range epochs {
			sel = append(sel, fmt.Sprintf("strftime('%s', %s, 'unixepoch')", f, e))
		}
		queries = append(queries, "SELECT "+strings.Join(sel, ", "))
	}
	got, want := runCustomDB(t, nil, queries), runSQLite(t, nil, queries)
	for i, f := range formats {
		if len(got[i]) != 1 || len(want[i]) != 1 {
			t.Fatalf("format %q: unexpected result shapes %v / %v", f, got[i], want[i])
		}
		unsupported := true
		for _, value := range want[i][0] {
			if value != "NULL" {
				unsupported = false
				break
			}
		}
		if unsupported {
			t.Logf("sqlite3 oracle does not support strftime format %q; skipping this format", f)
			continue
		}
		for j, e := range epochs {
			if got[i][0][j] != want[i][0][j] {
				t.Errorf("strftime(%q, %s, 'unixepoch') = %q, sqlite says %q", f, e, got[i][0][j], want[i][0][j])
			}
		}
	}
}
