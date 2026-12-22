package cqlite

import (
	"os"
	"strconv"
	"testing"
)

// CQLITE_TEST_MEMLIMIT=<bytes> runs every test in this package with that row
// memory limit, so chunks spill and reload constantly:
//
//	CQLITE_TEST_MEMLIMIT=1 go test .
func TestMain(m *testing.M) {
	if v := os.Getenv("CQLITE_TEST_MEMLIMIT"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			defaultMemoryLimit = n
		}
	}
	os.Exit(m.Run())
}
