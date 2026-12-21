// Command cqlite is the command-line shell for a cQlite database. It runs SQL,
// and Sambandha (the relationship-first language) against the same database.
//
//	cqlite -data app.cq                       interactive shell
//	cqlite -data app.cq -cmd "SELECT 1"       run one command and exit (no ';' needed)
//	cqlite -data app.cq -f schema.sql         run a script
//	cqlite -data app.cq < script.sql          run a script from a pipe
//	cqlite -lang sambandha -sambandha app.sbd -f model.sbd
//
// Statements may span many lines and end at a ';' that is not inside a string,
// quoted name, comment, bracket, or trigger body. In Sambandha mode the ';' is
// optional (a declaration ends at its brace, a new statement starts on a line
// that begins with a statement keyword). Named parameters are set with
// .param or -param and bound by :name in either language.
//
// With -connect the shell talks to a running cqlited instead of opening a file:
//
//	cqlite -connect tcp://db.internal:7466 -token $CQLITE_TOKEN
//	cqlite -connect https://db.internal:8080 -token $CQLITE_TOKEN -lang sambandha
//
// SQL and Sambandha both run on the server (it needs -sambandha to serve the
// latter); file operations such as .dump and .backup are local-only.
package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	db "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/client"
	"github.com/oarkflow/cqlite/internal/stmtsplit"
	"github.com/oarkflow/cqlite/sambandha"
)

// multiFlag collects a repeatable flag.
type multiFlag []string

func (m *multiFlag) String() string     { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error { *m = append(*m, v); return nil }

func main() {
	path := flag.String("data", "./data", "database directory or .cq file")
	connect := flag.String("connect", "", "connect to a running cqlited instead of opening a file: tcp://host:port, tcps://host:port, http://host:port or https://host:port")
	token := flag.String("token", "", "server token for -connect (default: CQLITE_TOKEN)")
	tlsCA := flag.String("tls-ca", "", "PEM file of the CA that signed the server certificate (tcps:// and https://; default: system roots)")
	tlsCert := flag.String("tls-cert", "", "PEM client certificate, for servers that ask for one (with -tls-key)")
	tlsKey := flag.String("tls-key", "", "PEM key of -tls-cert")
	tlsName := flag.String("tls-server-name", "", "server name to verify in the certificate (default: the host in -connect)")
	tlsInsecure := flag.Bool("tls-insecure", false, "do not verify the server certificate (testing only)")
	readOnly := flag.Bool("readonly", false, "open read-only")
	version := flag.Bool("version", false, "print version and exit")
	command := flag.String("cmd", "", "run SQL, Sambandha or dot-commands (separated by ; or newlines) and exit")
	script := flag.String("f", "", "run a script file and exit")
	lang := flag.String("lang", "sql", "statement language: sql or sambandha")
	sambPath := flag.String("sambandha", "", "Sambandha database file (default: in memory); implies -lang sambandha when -lang is not given")
	mode := flag.String("mode", "tabs", "output mode: tabs, list, csv, column, table, json")
	noHeader := flag.Bool("noheader", false, "do not print column headers")
	bail := flag.Bool("bail", false, "stop at the first error (exit status 1)")
	var params multiFlag
	flag.Var(&params, "param", "bind a named parameter, name=value (repeatable)")
	flag.Parse()
	if *version {
		fmt.Println("cqlite", db.Version, "sambandha", sambandha.Version)
		return
	}
	var s *session
	if *connect != "" {
		tok := *token
		if tok == "" {
			tok = os.Getenv("CQLITE_TOKEN")
		}
		tlsCfg, err := clientTLS(*connect, *tlsCA, *tlsCert, *tlsKey, *tlsName, *tlsInsecure)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		conn, err := client.Dial(*connect, client.Options{Token: tok, TLS: tlsCfg})
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		defer conn.Close()
		s = newRemoteSession(context.Background(), conn, os.Stdout, os.Stderr)
	} else {
		opts := db.Options{ReadOnly: *readOnly}
		if passphrase := os.Getenv("CQLITE_PASSPHRASE"); passphrase != "" {
			opts.Passphrase = passphrase
		}
		database, err := db.Open(*path, opts)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		defer database.Close()
		s = newSession(context.Background(), database, os.Stdout, os.Stderr)
	}
	defer s.close()
	var err error
	s.bail = *bail
	s.state.headers = !*noHeader
	if err := s.setMode(*mode); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	langSet := false
	flag.Visit(func(f *flag.Flag) { langSet = langSet || f.Name == "lang" })
	if *sambPath != "" {
		if s.remote != nil {
			fmt.Fprintln(os.Stderr, "-sambandha opens a local file; with -connect the server owns its Sambandha database")
			os.Exit(2)
		}
		if err := s.openSambandha(*sambPath); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if !langSet {
			*lang = "sambandha"
		}
	}
	if err := s.setLang(*lang); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	for _, p := range params {
		name, value, ok := strings.Cut(p, "=")
		if !ok || strings.TrimSpace(name) == "" {
			fmt.Fprintf(os.Stderr, "-param %q: want name=value\n", p)
			os.Exit(2)
		}
		s.params.set(strings.TrimPrefix(strings.TrimSpace(name), ":"), value)
	}

	switch {
	case *command != "":
		err = s.run(strings.NewReader(*command+"\n"), false)
	case *script != "":
		err = s.runFile(*script)
	default:
		err = s.run(os.Stdin, isTerminal(os.Stdin))
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// clientTLS builds the TLS settings for a tcps:// or https:// address from the
// -tls-* flags. It returns nil when none were given. Giving any of them for an
// address that is not encrypted is an error: a flag that is silently ignored
// would leave the user believing the connection is protected.
func clientTLS(target, ca, cert, key, serverName string, insecure bool) (*tls.Config, error) {
	if ca == "" && cert == "" && key == "" && serverName == "" && !insecure {
		return nil, nil
	}
	scheme := ""
	if i := strings.Index(target, "://"); i >= 0 {
		scheme = strings.ToLower(target[:i])
	}
	if scheme != "tcps" && scheme != "https" {
		return nil, fmt.Errorf("-tls-* options need an encrypted address (tcps://host:port or https://host:port), not %q", target)
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: serverName, InsecureSkipVerify: insecure}
	if ca != "" {
		pem, err := os.ReadFile(ca)
		if err != nil {
			return nil, fmt.Errorf("-tls-ca: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("-tls-ca %s: no certificate found", ca)
		}
		cfg.RootCAs = pool
	}
	if (cert == "") != (key == "") {
		return nil, errors.New("-tls-cert and -tls-key go together")
	}
	if cert != "" {
		pair, err := tls.LoadX509KeyPair(cert, key)
		if err != nil {
			return nil, fmt.Errorf("-tls-cert/-tls-key: %w", err)
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	if insecure {
		fmt.Fprintln(os.Stderr, "warning: -tls-insecure skips certificate verification")
	}
	return cfg, nil
}

func isTerminal(f *os.File) bool {
	st, err := f.Stat()
	return err == nil && st.Mode()&os.ModeCharDevice != 0
}

// ---------- session ----------

type cliState struct {
	headers bool
	mode    string
}

type session struct {
	ctx      context.Context
	db       *db.DB
	remote   client.Conn // set when connected to a server; db and samb are then unused
	samb     *sambandha.DB
	sambPath string
	lang     string // "sql" or "sambandha"
	state    cliState
	params   paramSet
	timer    bool
	bail     bool
	out      io.Writer
	errOut   io.Writer
	failed   int
	depth    int // .read nesting
}

func newSession(ctx context.Context, database *db.DB, out, errOut io.Writer) *session {
	return &session{ctx: ctx, db: database, lang: "sql", state: cliState{headers: true, mode: "tabs"}, out: out, errOut: errOut}
}

func newRemoteSession(ctx context.Context, conn client.Conn, out, errOut io.Writer) *session {
	return &session{ctx: ctx, remote: conn, lang: "sql", state: cliState{headers: true, mode: "tabs"}, out: out, errOut: errOut}
}

// errLocalOnly is returned by commands that need the database file in hand.
func (s *session) requireLocal(what string) error {
	if s.remote != nil {
		return fmt.Errorf("%s is not available on a remote connection (%s %s)", what, s.remote.Transport(), s.remote.Target())
	}
	return nil
}

func (s *session) close() {
	if s.samb != nil {
		s.samb.Close()
		s.samb = nil
	}
}

func (s *session) opts() stmtsplit.Options {
	return stmtsplit.Options{Sambandha: s.lang == "sambandha"}
}

func (s *session) setLang(lang string) error {
	switch strings.ToLower(lang) {
	case "sql":
		s.lang = "sql"
	case "sambandha":
		if err := s.ensureSambandha(); err != nil {
			return err
		}
		s.lang = "sambandha"
	default:
		return fmt.Errorf("unknown language %q: use sql or sambandha", lang)
	}
	return nil
}

func (s *session) setMode(mode string) error {
	mode = strings.ToLower(mode)
	switch mode {
	case "tabs", "list", "csv", "column", "table", "json":
		s.state.mode = mode
		return nil
	}
	return fmt.Errorf("unknown mode %q: tabs, list, csv, column, table or json", mode)
}

// openSambandha opens (or creates) a Sambandha database and attaches the
// cQlite database to it, so ADOPT TABLE and ExecSQL work on its tables.
func (s *session) openSambandha(path string) error {
	if err := s.requireLocal(".sambandha open"); err != nil {
		return err
	}
	if s.samb != nil {
		s.samb.Close()
		s.samb = nil
	}
	if path == "" {
		path = ":memory:"
	}
	sb, err := sambandha.Open(path, sambandha.Options{Passphrase: os.Getenv("SAMBANDHA_PASSPHRASE")})
	if err != nil {
		return err
	}
	sb.AttachSource(s.db)
	s.samb, s.sambPath = sb, path
	return nil
}

func (s *session) ensureSambandha() error {
	if s.remote != nil || s.samb != nil { // remote: the server owns it
		return nil
	}
	if s.samb != nil {
		return nil
	}
	if err := s.openSambandha(":memory:"); err != nil {
		return err
	}
	fmt.Fprintln(s.errOut, "sambandha: using an in-memory database (use .sambandha open <file> to keep your model)")
	return nil
}

// ---------- reading input ----------

// run executes everything read from in: dot-commands, and statements that may
// span lines. With interactive set it prompts; otherwise a statement that
// failed makes run return an error at the end (or at once with -bail).
func (s *session) run(in io.Reader, interactive bool) error {
	reader := bufio.NewReaderSize(in, 1<<16)
	var pending strings.Builder
	prompt := func() {
		if !interactive {
			return
		}
		if strings.TrimSpace(pending.String()) != "" {
			fmt.Fprint(s.out, "   ...> ")
			return
		}
		name := "cqlite"
		if s.lang == "sambandha" {
			name = "sambandha"
		}
		fmt.Fprintf(s.out, "%s> ", name)
	}
	prompt()
	for {
		line, err := reader.ReadString('\n')
		if err != nil && err != io.EOF {
			return err
		}
		atEOF := err == io.EOF
		if line != "" || !atEOF {
			if stop, derr := s.handleLine(&pending, line, interactive); derr != nil {
				return derr
			} else if stop {
				return s.finish(interactive)
			}
		}
		if atEOF {
			break
		}
		prompt()
	}
	// the end of the input ends the last statement
	if !stmtsplit.Blank(pending.String()) {
		if err := s.execute(strings.TrimSpace(pending.String())); err != nil {
			return err
		}
	}
	return s.finish(interactive)
}

func (s *session) finish(interactive bool) error {
	if !interactive && s.failed > 0 {
		return fmt.Errorf("%d statement(s) failed", s.failed)
	}
	return nil
}

// handleLine adds one input line and runs every statement it completes. stop
// is true for .quit.
func (s *session) handleLine(pending *strings.Builder, line string, interactive bool) (stop bool, err error) {
	trimmed := strings.TrimSpace(line)
	idle := stmtsplit.Blank(pending.String())
	if idle {
		pending.Reset()
	}
	// In Sambandha mode a statement needs no ';', so what is pending may already be
	// complete: a dot-command, or (when typing) an empty line, ends it.
	if !idle && s.lang == "sambandha" && s.pendingComplete(pending.String()) &&
		(strings.HasPrefix(trimmed, ".") || (interactive && trimmed == "")) {
		stmt := strings.TrimSpace(pending.String())
		pending.Reset()
		if err := s.execute(stmt); err != nil {
			return false, err
		}
		idle = true
	}
	if idle {
		if trimmed == "" {
			return false, nil
		}
		if strings.HasPrefix(trimmed, ".") {
			quit, derr := s.dot(trimmed)
			if derr != nil {
				if ferr := s.fail(derr); ferr != nil {
					return false, ferr
				}
			}
			return quit, nil
		}
	}
	pending.WriteString(line)
	if !strings.HasSuffix(line, "\n") {
		pending.WriteString("\n")
	}
	for {
		stmt, rest, ok := stmtsplit.Next(pending.String(), s.opts())
		if !ok {
			return false, nil
		}
		pending.Reset()
		pending.WriteString(rest)
		if err := s.execute(stmt); err != nil {
			return false, err
		}
	}
}

// pendingComplete reports whether text is a whole statement apart from its
// terminator: nothing is left open (no string, comment, bracket or block).
func (s *session) pendingComplete(text string) bool {
	stmt, rest, ok := stmtsplit.Next(text+"\n;", s.opts())
	return ok && stmt != "" && stmtsplit.Blank(rest)
}

// fail reports one failed statement. With -bail it ends the run.
func (s *session) fail(err error) error {
	fmt.Fprintln(s.errOut, "error:", err)
	s.failed++
	if s.bail {
		return fmt.Errorf("stopped at the first error: %w", err)
	}
	return nil
}

func (s *session) runFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return s.run(f, false)
}

// ---------- executing statements ----------

// execute runs one statement and reports its failure. It returns an error only
// when the run must stop (-bail).
func (s *session) execute(stmt string) error {
	start := time.Now()
	var err error
	if s.lang == "sambandha" {
		err = s.runSambandha(stmt)
	} else {
		err = s.runSQL(stmt)
	}
	if err != nil {
		return s.fail(err)
	}
	if s.timer {
		fmt.Fprintf(s.out, "time: %s\n", time.Since(start).Round(time.Microsecond))
	}
	return nil
}

func (s *session) runSQL(stmt string) error {
	args := s.sqlArgs(stmt)
	if returnsRows(stmt) {
		cols, rows, err := s.queryRows(stmt, args)
		if err != nil {
			return err
		}
		return s.printRows(cols, rows)
	}
	var affected, lastID int64
	if s.remote != nil {
		res, err := s.remote.Exec(s.ctx, stmt, args...)
		if err != nil {
			return err
		}
		affected, lastID = res.RowsAffected, res.LastInsertID
	} else {
		res, err := s.db.Exec(s.ctx, stmt, args...)
		if err != nil {
			return err
		}
		affected, lastID = res.RowsAffected, res.LastInsertID
	}
	fmt.Fprintf(s.out, "ok rows=%d last_insert_id=%d\n", affected, lastID)
	return nil
}

// queryRows runs a query locally or on the server and returns its rows.
func (s *session) queryRows(stmt string, args []any) ([]string, [][]any, error) {
	if s.remote != nil {
		r, err := s.remote.Query(s.ctx, stmt, args...)
		if err != nil {
			return nil, nil, err
		}
		return r.Columns, r.Data, nil
	}
	rows, err := s.db.Query(s.ctx, stmt, args...)
	if err != nil {
		return nil, nil, err
	}
	var data [][]any
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		data = append(data, append([]any(nil), row...))
	}
	return rows.Columns, data, nil
}

// returnsRows reports whether a SQL statement produces a result set: a query,
// or a write with RETURNING. A WITH that ends in INSERT/UPDATE/DELETE without
// RETURNING does not.
func returnsRows(stmt string) bool {
	o := stmtsplit.Options{}
	if stmtsplit.HasWord(stmt, "RETURNING", o) {
		return true
	}
	switch stmtsplit.FirstWord(stmt) {
	case "SELECT", "VALUES", "EXPLAIN", "PRAGMA":
		return true
	case "WITH":
		for _, w := range []string{"INSERT", "UPDATE", "DELETE", "REPLACE"} {
			if stmtsplit.HasWord(stmt, w, o) {
				return false
			}
		}
		return true
	}
	return false
}

// sqlArgs binds the :name placeholders a SQL statement uses from .param values.
func (s *session) sqlArgs(stmt string) []any {
	var args []any
	for _, name := range stmtsplit.NamedParams(stmt, stmtsplit.Options{}) {
		if v, ok := s.params.value(name, false); ok {
			args = append(args, db.Named(name, v))
		}
	}
	return args
}

func (s *session) runSambandha(stmt string) error {
	if s.remote != nil {
		res, err := s.remote.Sambandha(s.ctx, sambandha.Request{Statement: stmt, Params: s.params.all(true)})
		if err != nil {
			return err
		}
		return s.printSambandha(res)
	}
	if err := s.ensureSambandha(); err != nil {
		return err
	}
	var args []any
	if m := s.params.all(true); len(m) > 0 {
		args = []any{m}
	}
	// SQL against a table Sambandha has adopted goes through its contracts
	res, err := s.samb.ExecAuto(stmt, args...)
	if err != nil {
		return err
	}
	return s.printSambandha(res)
}

// ---------- results ----------

// resultWriter prints rows in the current output mode. Streaming modes write
// each row as it arrives; table and json buffer.
type resultWriter struct {
	out   io.Writer
	state cliState
	cols  []string
	rows  [][]string
	json  []map[string]any
}

func (s *session) newWriter(cols []string) (*resultWriter, error) {
	w := &resultWriter{out: s.out, state: s.state, cols: cols}
	if w.state.headers && w.state.mode != "json" && w.state.mode != "table" {
		if err := printValues(cols, w.state, w.out); err != nil {
			return nil, err
		}
	}
	return w, nil
}

func (w *resultWriter) add(values []any) error {
	text := make([]string, len(values))
	for i, v := range values {
		text[i] = formatValue(v)
	}
	switch w.state.mode {
	case "json":
		rec := make(map[string]any, len(w.cols))
		for i, c := range w.cols {
			if i < len(values) {
				rec[c] = jsonValue(values[i])
			}
		}
		w.json = append(w.json, rec)
		return nil
	case "table":
		w.rows = append(w.rows, text)
		return nil
	}
	return printValues(text, w.state, w.out)
}

func (w *resultWriter) finish() error {
	switch w.state.mode {
	case "json":
		if w.json == nil {
			w.json = []map[string]any{}
		}
		enc := json.NewEncoder(w.out)
		enc.SetEscapeHTML(false)
		return enc.Encode(w.json)
	case "table":
		return printTable(w.out, w.cols, w.rows, w.state.headers)
	}
	return nil
}

func (s *session) printRows(cols []string, rows [][]any) error {
	w, err := s.newWriter(cols)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if err := w.add(row); err != nil {
			return err
		}
	}
	return w.finish()
}

// printSambandha prints a Sambandha result: its plan text, its rows (columns in
// select-list order, then any others alphabetically), or an ok line.
func (s *session) printSambandha(res *sambandha.Result) error {
	if res.Plan != "" {
		fmt.Fprintln(s.out, res.Plan)
	}
	if len(res.Rows) == 0 {
		if res.Plan == "" {
			fmt.Fprintf(s.out, "ok affected=%d\n", res.Affected)
		}
		return nil
	}
	cols := orderedColumns(res)
	w, err := s.newWriter(cols)
	if err != nil {
		return err
	}
	for _, r := range res.Rows {
		values := make([]any, len(cols))
		for i, c := range cols {
			values[i] = r[c]
		}
		if err := w.add(values); err != nil {
			return err
		}
	}
	return w.finish()
}

func orderedColumns(res *sambandha.Result) []string {
	seen := map[string]bool{}
	var cols []string
	for _, c := range res.Columns {
		if !seen[c] {
			seen[c] = true
			cols = append(cols, c)
		}
	}
	var extra []string
	for _, r := range res.Rows {
		for k := range r {
			if !seen[k] {
				seen[k] = true
				extra = append(extra, k)
			}
		}
	}
	sort.Strings(extra)
	return append(cols, extra...)
}

// formatValue renders one cell as text.
func formatValue(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case []byte:
		if utf8.Valid(x) {
			return string(x)
		}
		return fmt.Sprintf("X'%x'", x)
	case string:
		return x
	case map[string]any, []any, []map[string]any:
		b, err := json.Marshal(x)
		if err != nil {
			return fmt.Sprint(x)
		}
		return string(b)
	}
	return fmt.Sprint(v)
}

// jsonValue keeps bytes readable in JSON output.
func jsonValue(v any) any {
	if b, ok := v.([]byte); ok {
		if utf8.Valid(b) {
			return string(b)
		}
		return fmt.Sprintf("X'%x'", b)
	}
	return v
}

func printValues(values []string, state cliState, out io.Writer) error {
	switch state.mode {
	case "csv":
		w := csv.NewWriter(out)
		if err := w.Write(values); err != nil {
			return err
		}
		w.Flush()
		return w.Error()
	case "list":
		fmt.Fprintln(out, strings.Join(values, "|"))
	case "column":
		for i, value := range values {
			if i > 0 {
				fmt.Fprint(out, "  ")
			}
			fmt.Fprintf(out, "%-12s", value)
		}
		fmt.Fprintln(out)
	default:
		fmt.Fprintln(out, strings.Join(values, "\t"))
	}
	return nil
}

// printTable draws an aligned table. Multi-line cells are shown on one line.
func printTable(out io.Writer, cols []string, rows [][]string, headers bool) error {
	flat := func(s string) string { return strings.ReplaceAll(strings.ReplaceAll(s, "\r", ""), "\n", "\\n") }
	width := make([]int, len(cols))
	for i, c := range cols {
		width[i] = utf8.RuneCountInString(flat(c))
	}
	for _, r := range rows {
		for i, v := range r {
			if i < len(width) {
				width[i] = max(width[i], utf8.RuneCountInString(flat(v)))
			}
		}
	}
	line := func(cells []string) {
		parts := make([]string, len(cols))
		for i := range cols {
			v := ""
			if i < len(cells) {
				v = flat(cells[i])
			}
			parts[i] = v + strings.Repeat(" ", width[i]-utf8.RuneCountInString(v))
		}
		fmt.Fprintln(out, strings.TrimRight(strings.Join(parts, " | "), " "))
	}
	if headers {
		line(cols)
		rule := make([]string, len(cols))
		for i := range cols {
			rule[i] = strings.Repeat("-", width[i])
		}
		fmt.Fprintln(out, strings.Join(rule, "-+-"))
	}
	for _, r := range rows {
		line(r)
	}
	return nil
}

// ---------- named parameters ----------

// paramValue is a .param value kept as typed text so each language can bind it
// the way it prefers (a decimal is a float64 for SQL, an exact Decimal for Sambandha).
type paramValue struct {
	raw  string
	kind string // null, bool, int, decimal, string, json
	val  any
}

type paramSet struct {
	names  []string // insertion order, for .param list
	values map[string]paramValue
}

var (
	intRE     = regexp.MustCompile(`^[+-]?\d+$`)
	decimalRE = regexp.MustCompile(`^[+-]?(\d+\.\d*|\.\d+)$`)
)

func parseParam(raw string) paramValue {
	t := strings.TrimSpace(raw)
	switch {
	case strings.EqualFold(t, "null"):
		return paramValue{raw: t, kind: "null"}
	case strings.EqualFold(t, "true"):
		return paramValue{raw: t, kind: "bool", val: true}
	case strings.EqualFold(t, "false"):
		return paramValue{raw: t, kind: "bool", val: false}
	case intRE.MatchString(t):
		if n, err := strconv.ParseInt(t, 10, 64); err == nil {
			return paramValue{raw: t, kind: "int", val: n}
		}
		return paramValue{raw: t, kind: "decimal", val: t}
	case decimalRE.MatchString(t):
		return paramValue{raw: t, kind: "decimal", val: t}
	case len(t) >= 2 && (t[0] == '\'' && t[len(t)-1] == '\'' || t[0] == '"' && t[len(t)-1] == '"'):
		return paramValue{raw: t, kind: "string", val: t[1 : len(t)-1]}
	case len(t) >= 2 && (t[0] == '[' || t[0] == '{'):
		var v any
		if json.Unmarshal([]byte(t), &v) == nil {
			return paramValue{raw: t, kind: "json", val: v}
		}
	}
	return paramValue{raw: t, kind: "string", val: t}
}

func (ps *paramSet) set(name, raw string) {
	if ps.values == nil {
		ps.values = map[string]paramValue{}
	}
	if _, ok := ps.values[name]; !ok {
		ps.names = append(ps.names, name)
	}
	ps.values[name] = parseParam(raw)
}

func (ps *paramSet) unset(name string) {
	delete(ps.values, name)
	for i, n := range ps.names {
		if n == name {
			ps.names = append(ps.names[:i], ps.names[i+1:]...)
			break
		}
	}
}

// value returns the parameter typed for a language.
func (ps *paramSet) value(name string, sambandhaLang bool) (any, bool) {
	p, ok := ps.values[name]
	if !ok {
		return nil, false
	}
	switch p.kind {
	case "null":
		return nil, true
	case "decimal":
		if sambandhaLang {
			return sambandha.Decimal(p.val.(string)), true
		}
		f, _ := strconv.ParseFloat(p.val.(string), 64)
		return f, true
	case "json":
		if !sambandhaLang {
			return p.raw, true // SQL gets the JSON text
		}
	}
	return p.val, true
}

func (ps *paramSet) all(sambandhaLang bool) map[string]any {
	out := make(map[string]any, len(ps.values))
	for _, n := range ps.names {
		v, _ := ps.value(n, sambandhaLang)
		out[n] = v
	}
	return out
}

// ---------- dot-commands ----------

const helpText = `.tables                      list tables (SQL) or kinds (Sambandha)
.schema [name]               show a table's SQL, or the declared kinds
.lang [sql|sambandha]        show or switch the statement language
.sambandha open [file]       open a Sambandha database (default: in memory) on this data
.sambandha close|verify|stats|compact|kinds
.param set <name> <value>    bind :name (numbers, true/false/null, 'text', [json], {json})
.param unset <name> | clear | list
.mode tabs|list|csv|column|table|json     .headers on|off     .timer on|off
.read <file>                 run a script (statements may span lines)
.dump [file]   .backup <file>   .import-sqlite <file>   .stats   .integrity
.version   .help   .quit

A statement ends at ';' outside strings, comments and brackets (optional in
Sambandha mode). The end of the input ends the last statement.`

func (s *session) dot(line string) (quit bool, err error) {
	fields := strings.Fields(line)
	if len(fields) == 0 {
		return false, nil
	}
	ctx, out, database := s.ctx, s.out, s.db
	switch strings.ToLower(fields[0]) {
	case ".quit", ".exit":
		return true, nil
	case ".help":
		fmt.Fprintln(out, helpText)
	case ".version":
		fmt.Fprintln(out, "cqlite", db.Version, "sambandha", sambandha.Version)
		if s.remote != nil {
			fmt.Fprintf(out, "connected: %s (%s)\n", s.remote.Target(), s.remote.Transport())
		}
	case ".lang":
		if len(fields) == 1 {
			fmt.Fprintln(out, s.lang)
			return false, nil
		}
		return false, s.setLang(fields[1])
	case ".sambandha":
		return false, s.dotSambandha(fields[1:])
	case ".param", ".parameter":
		return false, s.dotParam(line, fields[1:])
	case ".timer":
		if len(fields) != 2 {
			return false, fmt.Errorf("usage: .timer on|off")
		}
		s.timer = strings.EqualFold(fields[1], "on")
	case ".read":
		if len(fields) != 2 {
			return false, fmt.Errorf("usage: .read <file>")
		}
		if s.depth >= 8 {
			return false, fmt.Errorf(".read nested too deeply")
		}
		s.depth++
		defer func() { s.depth-- }()
		before := s.failed
		if err := s.runFile(fields[1]); err != nil {
			return false, err
		}
		if s.failed > before {
			return false, fmt.Errorf("%s: %d statement(s) failed", fields[1], s.failed-before)
		}
	case ".stats":
		if err := s.requireLocal(".stats"); err != nil {
			return false, err
		}
		st := database.Stats()
		fmt.Fprintf(out, "tables=%d applied_tx=%d checkpointed_tx=%d wal_bytes=%d page_size=%d cache_pages=%d live_rows=%d encrypted=%v read_only=%v\n",
			st.Tables, st.Transactions, st.CheckpointedTx, st.WALBytes, st.PageSize, st.CachePages, st.Rows, st.Encrypted, st.ReadOnly)
	case ".integrity":
		if err := s.requireLocal(".integrity"); err != nil {
			return false, err
		}
		problems, err := database.IntegrityCheck(ctx, false)
		if err != nil {
			return false, err
		}
		if len(problems) == 0 {
			fmt.Fprintln(out, "ok")
		} else {
			for _, p := range problems {
				fmt.Fprintln(out, p)
			}
		}
	case ".dump":
		if err := s.requireLocal(".dump"); err != nil {
			return false, err
		}
		if len(fields) > 1 {
			f, err := os.Create(fields[1])
			if err != nil {
				return false, err
			}
			err = database.ExportSQL(ctx, f)
			closeErr := f.Close()
			if err != nil {
				return false, err
			}
			return false, closeErr
		}
		return false, database.ExportSQL(ctx, out)
	case ".backup":
		if err := s.requireLocal(".backup"); err != nil {
			return false, err
		}
		if len(fields) != 2 {
			return false, fmt.Errorf("usage: .backup <file>")
		}
		if err := database.Backup(ctx, fields[1]); err != nil {
			return false, err
		}
		fmt.Fprintln(out, "backup written to", fields[1])
	case ".import-sqlite":
		if err := s.requireLocal(".import-sqlite"); err != nil {
			return false, err
		}
		if len(fields) != 2 {
			return false, fmt.Errorf("usage: .import-sqlite <sqlite-file>")
		}
		if err := database.ImportSQLiteFile(ctx, fields[1]); err != nil {
			return false, err
		}
		fmt.Fprintln(out, "imported", fields[1])
	case ".headers":
		if len(fields) != 2 {
			return false, fmt.Errorf("usage: .headers on|off")
		}
		switch strings.ToLower(fields[1]) {
		case "on":
			s.state.headers = true
		case "off":
			s.state.headers = false
		default:
			return false, fmt.Errorf("usage: .headers on|off")
		}
	case ".mode":
		if len(fields) != 2 {
			return false, fmt.Errorf("usage: .mode tabs|list|csv|column|table|json")
		}
		return false, s.setMode(fields[1])
	case ".tables":
		if s.lang == "sambandha" {
			return false, s.printKinds(false, "")
		}
		return false, s.printTables()
	case ".schema":
		pattern := ""
		if len(fields) > 1 {
			pattern = strings.ToLower(fields[1])
		}
		if s.lang == "sambandha" {
			return false, s.printKinds(true, pattern)
		}
		return false, s.printSchema(pattern)
	default:
		return false, fmt.Errorf("unknown command: %s (try .help)", fields[0])
	}
	return false, nil
}

func (s *session) dotSambandha(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: .sambandha open [file] | close | verify | stats | compact | kinds")
	}
	if s.remote != nil {
		return s.remoteSambandhaCommand(args[0])
	}
	switch strings.ToLower(args[0]) {
	case "open":
		path := ":memory:"
		if len(args) > 1 {
			path = args[1]
		}
		if err := s.openSambandha(path); err != nil {
			return err
		}
		fmt.Fprintf(s.out, "sambandha open: %s\n", path)
		return nil
	case "close":
		s.close()
		s.lang = "sql"
		return nil
	}
	if err := s.ensureSambandha(); err != nil {
		return err
	}
	switch strings.ToLower(args[0]) {
	case "verify":
		if err := s.samb.Verify(); err != nil {
			return err
		}
		fmt.Fprintln(s.out, "ok")
	case "stats":
		st := s.samb.Stats()
		keys := make([]string, 0, len(st))
		for k := range st {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			fmt.Fprintf(s.out, "%s=%v\n", k, st[k])
		}
	case "compact":
		sizes, err := s.samb.Compact()
		if err != nil {
			return err
		}
		keys := make([]string, 0, len(sizes))
		for k := range sizes {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			fmt.Fprintf(s.out, "%s=%d\n", k, sizes[k])
		}
	case "kinds":
		return s.printKinds(true, "")
	default:
		return fmt.Errorf("unknown .sambandha subcommand %q", args[0])
	}
	return nil
}

// remoteSambandhaCommand runs .sambandha verify|stats|kinds on the server.
func (s *session) remoteSambandhaCommand(sub string) error {
	switch strings.ToLower(sub) {
	case "verify", "stats", "kinds":
		res, err := s.remote.Sambandha(s.ctx, sambandha.Request{Command: strings.ToLower(sub)})
		if err != nil {
			return err
		}
		return s.printSambandha(res)
	case "open", "close", "compact":
		return fmt.Errorf(".sambandha %s is not available on a remote connection: the server owns its Sambandha database", sub)
	}
	return fmt.Errorf("unknown .sambandha subcommand %q", sub)
}

func (s *session) printKinds(detail bool, pattern string) error {
	if s.remote != nil {
		res, err := s.remote.Sambandha(s.ctx, sambandha.Request{Command: "kinds"})
		if err != nil {
			return err
		}
		return s.printRemoteKinds(res, detail, pattern)
	}
	if err := s.ensureSambandha(); err != nil {
		return err
	}
	for _, k := range s.samb.Kinds() {
		if pattern != "" && strings.ToLower(k.Name) != pattern {
			continue
		}
		if !detail {
			fmt.Fprintln(s.out, k.Name)
			continue
		}
		word := "thing"
		if k.Relation {
			word = "relation"
		}
		fmt.Fprintf(s.out, "%s %s {\n", word, k.Name)
		for _, f := range k.Fields {
			parts := []string{f.Type}
			if f.Array {
				parts[0] += "[]"
			}
			if f.Lifecycle != "" {
				parts = append(parts, f.Lifecycle)
			}
			if f.NaturalKey {
				parts = append(parts, "NATURAL KEY")
			}
			if f.Required {
				parts = append(parts, "REQUIRED")
			}
			fmt.Fprintf(s.out, "  %s: %s\n", f.Name, strings.Join(parts, " "))
		}
		fmt.Fprintln(s.out, "}")
	}
	if tables := s.samb.AdoptedTables(); detail && pattern == "" && len(tables) > 0 {
		fmt.Fprintf(s.out, "-- adopted tables: %s\n", strings.Join(tables, " "))
	}
	return nil
}

var errParamUsage = errors.New("usage: .param set <name> <value> | unset <name> | clear | list")

func (s *session) dotParam(line string, args []string) error {
	if len(args) == 0 {
		return errParamUsage
	}
	switch strings.ToLower(args[0]) {
	case "set":
		if len(args) < 3 {
			return errParamUsage
		}
		// the value is the rest of the line after the name, so it may hold spaces
		name := strings.TrimPrefix(args[1], ":")
		i := strings.Index(line, args[1])
		value := strings.TrimSpace(line[i+len(args[1]):])
		s.params.set(name, value)
	case "unset":
		if len(args) != 2 {
			return errParamUsage
		}
		s.params.unset(strings.TrimPrefix(args[1], ":"))
	case "clear":
		s.params = paramSet{}
	case "list":
		for _, n := range s.params.names {
			p := s.params.values[n]
			fmt.Fprintf(s.out, ":%s = %s (%s)\n", n, p.raw, p.kind)
		}
	default:
		return errParamUsage
	}
	return nil
}

// printRemoteKinds prints the declared kinds a server reports, one row per field.
func (s *session) printRemoteKinds(res *sambandha.Result, detail bool, pattern string) error {
	type field struct {
		name, typ, lifecycle string
		key                  bool
	}
	kinds := map[string][]field{}
	kindType := map[string]string{}
	var order []string
	for _, r := range res.Rows {
		k := fmt.Sprint(r["kind"])
		if _, seen := kindType[k]; !seen {
			order = append(order, k)
			kindType[k] = fmt.Sprint(r["type"])
		}
		key, _ := r["natural_key"].(bool)
		kinds[k] = append(kinds[k], field{fmt.Sprint(r["field"]), fmt.Sprint(r["field_type"]), fmt.Sprint(r["lifecycle"]), key})
	}
	sort.Strings(order)
	for _, k := range order {
		if pattern != "" && strings.ToLower(k) != pattern {
			continue
		}
		if !detail {
			fmt.Fprintln(s.out, k)
			continue
		}
		fmt.Fprintf(s.out, "%s %s {\n", kindType[k], k)
		for _, f := range kinds[k] {
			parts := []string{f.typ}
			if f.lifecycle != "" && f.lifecycle != "<nil>" {
				parts = append(parts, f.lifecycle)
			}
			if f.key {
				parts = append(parts, "NATURAL KEY")
			}
			fmt.Fprintf(s.out, "  %s: %s\n", f.name, strings.Join(parts, " "))
		}
		fmt.Fprintln(s.out, "}")
	}
	return nil
}

// ---------- SQL catalog helpers (work locally and remotely) ----------

func (s *session) printTables() error {
	_, rows, err := s.queryRows(`SELECT name FROM sqlite_schema WHERE type = 'table'`, nil)
	if err != nil {
		return err
	}
	var names []string
	for _, row := range rows {
		if len(row) > 0 && row[0] != nil {
			names = append(names, fmt.Sprint(row[0]))
		}
	}
	sort.Strings(names)
	if len(names) > 0 {
		fmt.Fprintln(s.out, strings.Join(names, " "))
	}
	return nil
}

func (s *session) printSchema(pattern string) error {
	_, rows, err := s.queryRows(`SELECT name, sql FROM sqlite_schema WHERE type = 'table'`, nil)
	if err != nil {
		return err
	}
	type schemaRow struct{ name, sql string }
	var schemas []schemaRow
	for _, row := range rows {
		if len(row) < 2 || row[0] == nil || row[1] == nil {
			continue
		}
		name := fmt.Sprint(row[0])
		if pattern != "" && strings.ToLower(name) != pattern {
			continue
		}
		schemas = append(schemas, schemaRow{name: name, sql: fmt.Sprint(row[1])})
	}
	sort.Slice(schemas, func(i, j int) bool { return schemas[i].name < schemas[j].name })
	for _, schema := range schemas {
		fmt.Fprintln(s.out, strings.TrimSpace(schema.sql)+";")
	}
	return nil
}

// runCLI runs input against a database in SQL mode. It is the entry point the
// tests use; main builds a session itself so it can set the language, files
// and parameters.
func runCLI(ctx context.Context, database *db.DB, in io.Reader, out, errOut io.Writer, prompt bool) error {
	s := newSession(ctx, database, out, errOut)
	defer s.close()
	return s.run(in, prompt)
}
