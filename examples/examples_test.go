// Package examples holds runnable programs; this test builds and runs every
// one of them and checks that it exits cleanly with output. Each example checks
// its own results and exits non-zero if something is wrong, so a passing run
// means the documented behaviour still holds.
//
//	go test ./examples/            run them all (about a minute)
//	go test -short ./examples/     skip them
//
// geojson_nepal downloads data the first time it runs, so it is only run when
// CQLITE_EXAMPLES_NETWORK=1.
package examples

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestExamplesRun(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping the example programs in -short mode")
	}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	// Build everything once into a scratch directory, then run the binaries.
	bin := t.TempDir()
	var names []string
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		if _, err := os.Stat(filepath.Join(e.Name(), "main.go")); err != nil {
			continue
		}
		names = append(names, e.Name())
	}
	if len(names) < 20 {
		t.Fatalf("found only %d examples", len(names))
	}
	for _, name := range names {
		name := name
		if name == "geojson_nepal" && os.Getenv("CQLITE_EXAMPLES_NETWORK") != "1" {
			continue
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			exe := filepath.Join(bin, name)
			build := exec.Command("go", "build", "-o", exe, "./examples/"+name)
			build.Dir = ".."
			if out, err := build.CombinedOutput(); err != nil {
				t.Fatalf("build: %v\n%s", err, out)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			run := exec.CommandContext(ctx, exe)
			run.Dir = ".." // some examples write beside the repository root
			var out bytes.Buffer
			run.Stdout, run.Stderr = &out, &out
			if err := run.Run(); err != nil {
				t.Fatalf("run: %v\n%s", err, out.String())
			}
			text := out.String()
			if strings.TrimSpace(text) == "" {
				t.Fatal("printed nothing")
			}
			for _, bad := range []string{"panic:", "unexpected result", "fatal error"} {
				if strings.Contains(text, bad) {
					t.Fatalf("output contains %q:\n%s", bad, text)
				}
			}
		})
	}
}

// Every example explains itself: a header comment naming the scenario, what it
// shows, how to run it and what to expect.
func TestExamplesAreDocumented(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		src, err := os.ReadFile(filepath.Join(e.Name(), "main.go"))
		if err != nil {
			continue
		}
		text := string(src)
		header := text[:strings.Index(text, "package main")]
		for _, want := range []string{"Run:"} {
			if !strings.Contains(header, want) {
				t.Errorf("%s: header comment has no %q line", e.Name(), want)
			}
		}
		if strings.Count(header, "\n") < 6 {
			t.Errorf("%s: the header comment (%d lines) is too short to explain the example", e.Name(), strings.Count(header, "\n"))
		}
		readme, _ := os.ReadFile("README.md")
		if !strings.Contains(string(readme), "examples/"+e.Name()) {
			t.Errorf("%s: not listed in examples/README.md", e.Name())
		}
	}
}

// Named parameters (:name bound from a map or a struct) are part of the API surface, so
// the examples that show the main entry points must keep using them: a regression in how
// a layer (the router, a server) treats them would then fail a run.
func TestExamplesUseNamedParameters(t *testing.T) {
	for _, name := range []string{"quickstart", "database_sql", "sharding", "multiregion", "graph", "lsm_columnar"} {
		src, err := os.ReadFile(filepath.Join(name, "main.go"))
		if err != nil {
			t.Fatal(err)
		}
		text := string(src)
		if !strings.Contains(text, "map[string]any{") && !strings.Contains(text, "sql.Named") {
			t.Errorf("%s: no named parameter bound from a map or struct", name)
		}
	}
}

// Examples bind :name from plain maps and structs. A cqlite.Named wrapper is never needed and
// never shown: it only adds noise to what the API does by itself.
func TestExamplesNeverWrapNamedParameters(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		src, err := os.ReadFile(filepath.Join(e.Name(), "main.go"))
		if err != nil {
			continue
		}
		for _, banned := range []string{"cqlite.Named(", "db.Named("} {
			if strings.Contains(string(src), banned) {
				t.Errorf("%s: uses %s; bind a map or a struct instead", e.Name(), banned)
			}
		}
	}
}
