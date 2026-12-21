// Command sambandha is a small REPL / script runner for the relationship-first
// language. Usage:
//
//	sambandha [dbfile] [scriptfile]
//
// With no script it reads statements from stdin. A statement may span many
// lines and ends at ';', at the closing brace of a thing/relation declaration,
// or where the next line starts a new statement (INSERT, SELECT, WITH, ...), so
// scripts written without semicolons keep working. For SQL tables, named
// parameters, output modes and scripts see the cqlite command (-lang sambandha).
package main

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"

	"github.com/oarkflow/cqlite/internal/stmtsplit"
	"github.com/oarkflow/cqlite/sambandha"
)

func main() {
	dbPath := ":memory:"
	var input io.Reader = os.Stdin
	args := os.Args[1:]
	if len(args) > 0 {
		dbPath = args[0]
	}
	if len(args) > 1 {
		f, err := os.Open(args[1])
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		defer f.Close()
		input = f
	}
	db, err := sambandha.Open(dbPath, sambandha.Options{Passphrase: os.Getenv("SAMBANDHA_PASSPHRASE")})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer db.Close()
	fmt.Printf("sambandha %s  db=%s\n", sambandha.Version, dbPath)

	failed := 0
	run := func(stmt string) {
		res, err := db.Exec(stmt)
		if err != nil {
			fmt.Println("error:", err)
			failed++
			return
		}
		if res.Plan != "" {
			fmt.Println(res.Plan)
		}
		for _, r := range res.Rows {
			fmt.Println(formatRow(res.Columns, r))
		}
		if res.Affected > 0 && len(res.Rows) == 0 {
			fmt.Printf("affected: %d\n", res.Affected)
		}
	}

	opts := stmtsplit.Options{Sambandha: true}
	sc := bufio.NewScanner(input)
	sc.Buffer(make([]byte, 1024*1024), 16*1024*1024)
	var pending strings.Builder
	for sc.Scan() {
		pending.WriteString(sc.Text())
		pending.WriteByte('\n')
		for {
			stmt, rest, ok := stmtsplit.Next(pending.String(), opts)
			if !ok {
				break
			}
			pending.Reset()
			pending.WriteString(rest)
			run(stmt)
		}
	}
	if err := sc.Err(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if !stmtsplit.Blank(pending.String()) {
		run(strings.TrimSpace(pending.String()))
	}
	if failed > 0 {
		os.Exit(1)
	}
}

// formatRow prints a row's columns in select-list order, then any others.
func formatRow(cols []string, r map[string]any) string {
	seen := map[string]bool{}
	var keys []string
	for _, c := range cols {
		if _, ok := r[c]; ok && !seen[c] {
			seen[c] = true
			keys = append(keys, c)
		}
	}
	var rest []string
	for k := range r {
		if !seen[k] {
			rest = append(rest, k)
		}
	}
	sort.Strings(rest)
	keys = append(keys, rest...)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s=%v", k, r[k])
	}
	return strings.Join(parts, "  ")
}
