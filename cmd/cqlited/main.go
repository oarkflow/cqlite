// Command cqlited serves a cqlite database over the network.
//
// Protocols (comma-separated -protocols): binary (native, default),
// postgres (PostgreSQL wire subset for psql), http (JSON API).
// Authentication is a shared token from -token or CQLITE_TOKEN, or HTTP
// per-user sessions from -sessions-file; TLS is enabled with -tls-cert/-tls-key.
// The database passphrase, if encrypted,
// comes from CQLITE_PASSPHRASE.
//
// -sambandha <file> (or :memory:) also serves a Sambandha database, attached to
// the same data, over the binary, http and postgres protocols (postgres clients
// switch with SET cqlite.language = 'sambandha'); the cqlite shell and the
// client package then run Sambandha remotely. Its log is encrypted when
// SAMBANDHA_PASSPHRASE is set. Sambandha has no row policies, so with http
// policies in force only requests carrying -admin-token may use it.
package main

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"github.com/oarkflow/cqlite/auth"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	db "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/replica"
	"github.com/oarkflow/cqlite/sambandha"
	"github.com/oarkflow/cqlite/server/binaryproto"
	"github.com/oarkflow/cqlite/server/httpapi"
	"github.com/oarkflow/cqlite/server/postgres"
)

func main() {
	path := flag.String("data", "./data", "database directory or .cq file")
	protocols := flag.String("protocols", "binary", "comma-separated: binary,postgres,http")
	binaryAddr := flag.String("binary-addr", "127.0.0.1:7466", "binary protocol listen address")
	pgAddr := flag.String("postgres-addr", "127.0.0.1:5433", "PostgreSQL wire listen address")
	httpAddr := flag.String("http-addr", "127.0.0.1:8080", "HTTP/JSON listen address")
	token := flag.String("token", "", "auth token (or CQLITE_TOKEN)")
	sessionsFile := flag.String("sessions-file", "", "JSON file mapping per-user bearer tokens to HTTP policy roles and session values")
	adminToken := flag.String("admin-token", "", "enables the HTTP /admin endpoints and trusts requests that carry it (or CQLITE_ADMIN_TOKEN)")
	tlsCert := flag.String("tls-cert", "", "TLS certificate file")
	tlsKey := flag.String("tls-key", "", "TLS key file")
	memoryLimit := flag.Int64("memory-limit", 0, "estimated resident row-memory limit in bytes (0 = unlimited)")
	queryTimeout := flag.Duration("query-timeout", 30*time.Second, "maximum duration of each query (0 = unlimited)")
	maxSQLBytes := flag.Int("max-sql-bytes", 1<<20, "maximum SQL/script size in bytes")
	maxParams := flag.Int("max-params", 32766, "maximum SQL parameters")
	maxResultRows := flag.Int("max-result-rows", 100000, "maximum rows returned by a query (0 = unlimited)")
	httpMaxBody := flag.Int64("http-max-body-bytes", httpapi.DefaultMaxBodyBytes, "maximum HTTP request body size")
	httpMaxConcurrent := flag.Int("http-max-concurrent", 128, "maximum concurrent HTTP requests")
	binaryMaxFrame := flag.Int("binary-max-frame-bytes", 16<<20, "maximum binary protocol frame size")
	sambPath := flag.String("sambandha", "", "serve a Sambandha database from this file (or :memory:) over the binary, http and postgres protocols")
	replicaID := flag.String("replica-id", "", "this node's ID within its replica set; set it to enable master-slave replication (see -replica-members)")
	replicaMembers := flag.String("replica-members", "", "comma-separated id=addr pairs for every member of the replica set, including this one, e.g. primary=http://host1:7600,replica-a=http://host2:7600")
	replicaAddr := flag.String("replica-addr", "127.0.0.1:7600", "listen address for this node's replica-set RPCs (push, status, admin)")
	replicaTables := flag.String("replica-tables", "", "comma-separated tables to replicate (required with -replica-id)")
	replicaToken := flag.String("replica-token", "", "bearer token for replica-set push/status RPCs (or CQLITE_REPLICA_TOKEN)")
	version := flag.Bool("version", false, "print version and exit")
	usersDir := flag.String("users-dir", "", "directory of users, policies and the audit log; enables password/TOTP login on the http protocol (POST /login), policy checks and /metrics")
	flag.Parse()
	if *version {
		fmt.Println("cqlited", db.Version)
		return
	}
	if *adminToken == "" {
		*adminToken = os.Getenv("CQLITE_ADMIN_TOKEN")
	}
	if *token == "" {
		*token = os.Getenv("CQLITE_TOKEN")
	}
	if *replicaToken == "" {
		*replicaToken = os.Getenv("CQLITE_REPLICA_TOKEN")
	}
	var sessions []httpSession
	if *sessionsFile != "" {
		if *token != "" {
			fmt.Fprintln(os.Stderr, "-sessions-file cannot be combined with -token or CQLITE_TOKEN; use -admin-token for privileged access")
			os.Exit(2)
		}
		var err error
		sessions, err = loadSessions(*sessionsFile)
		if err != nil {
			fmt.Fprintln(os.Stderr, "sessions:", err)
			os.Exit(2)
		}
		if !protocolEnabled(*protocols, "http") {
			fmt.Fprintln(os.Stderr, "-sessions-file requires the http protocol")
			os.Exit(2)
		}
	}
	if *memoryLimit < 0 || *queryTimeout < 0 || *maxSQLBytes <= 0 || *maxParams <= 0 || *maxResultRows < 0 || *httpMaxBody <= 0 || *httpMaxConcurrent <= 0 || *binaryMaxFrame <= 0 {
		fmt.Fprintln(os.Stderr, "resource limits must be positive (memory-limit, query-timeout and max-result-rows may be zero)")
		os.Exit(2)
	}
	var tlsConfig *tls.Config
	if *tlsCert != "" || *tlsKey != "" {
		cert, err := tls.LoadX509KeyPair(*tlsCert, *tlsKey)
		if err != nil {
			fmt.Fprintln(os.Stderr, "tls:", err)
			os.Exit(1)
		}
		tlsConfig = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	}
	for _, item := range []struct{ proto, addr string }{
		{"binary", *binaryAddr}, {"postgres", *pgAddr}, {"http", *httpAddr},
	} {
		if protocolEnabled(*protocols, item.proto) {
			authConfigured := *token != "" || (item.proto == "http" && (*adminToken != "" || len(sessions) > 0 || *usersDir != ""))
			if err := validateListenerSecurity(item.addr, authConfigured, tlsConfig != nil); err != nil {
				fmt.Fprintln(os.Stderr, item.proto+":", err)
				os.Exit(2)
			}
		}
	}
	opts := db.Options{
		MemoryLimit:   *memoryLimit,
		QueryTimeout:  *queryTimeout,
		MaxSQLBytes:   *maxSQLBytes,
		MaxParams:     *maxParams,
		MaxResultRows: *maxResultRows,
	}
	if passphrase := os.Getenv("CQLITE_PASSPHRASE"); passphrase != "" {
		opts.Passphrase = passphrase
	}
	database, err := db.Open(*path, opts)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer database.Close()

	var samb *sambandha.DB
	if *sambPath != "" {
		samb, err = sambandha.Open(*sambPath, sambandha.Options{Passphrase: os.Getenv("SAMBANDHA_PASSPHRASE")})
		if err != nil {
			fmt.Fprintln(os.Stderr, "sambandha:", err)
			os.Exit(1)
		}
		defer samb.Close()
		samb.AttachSource(database)
	}

	var identity *auth.Service
	if *usersDir != "" {
		if len(sessions) > 0 || *token != "" || protocolEnabled(*protocols, "binary") || protocolEnabled(*protocols, "postgres") || protocolEnabled(*protocols, "pg") {
			fmt.Fprintln(os.Stderr, "-users-dir serves the http protocol only and replaces -token and -sessions-file (use -protocols http)")
			os.Exit(2)
		}
		identity, err = auth.OpenService(*usersDir, auth.ServiceOptions{
			TokenSecret: []byte(os.Getenv("CQLITE_JWT_SECRET")), AuditKey: []byte(os.Getenv("CQLITE_AUDIT_KEY"))})
		if err != nil {
			fmt.Fprintln(os.Stderr, "users:", err)
			os.Exit(1)
		}
		defer identity.Close()
		database.SetAuditLogger(sqlAudit{identity})
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var wg sync.WaitGroup
	errs := make(chan error, 3)
	serve := func(name string, fn func(context.Context) error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fmt.Fprintf(os.Stderr, "cqlited %s serving %s\n", db.Version, name)
			if err := fn(ctx); err != nil && ctx.Err() == nil {
				errs <- fmt.Errorf("%s: %w", name, err)
			}
		}()
	}
	for _, proto := range strings.Split(*protocols, ",") {
		switch strings.TrimSpace(strings.ToLower(proto)) {
		case "binary":
			srv := &binaryproto.Server{DB: database, Addr: *binaryAddr, Token: *token, TLSConfig: tlsConfig, MaxFrameSize: *binaryMaxFrame, Sambandha: samb}
			serve("binary "+*binaryAddr, srv.ListenAndServe)
		case "postgres", "pg":
			srv := &postgres.Server{DB: database, Addr: *pgAddr, Token: *token, TLSConfig: tlsConfig, Sambandha: samb}
			serve("postgres "+*pgAddr, srv.ListenAndServe)
		case "http":
			srv := &httpapi.Server{DB: database, Addr: *httpAddr, Token: *token, SessionTokens: sessionTokens(sessions), AdminToken: *adminToken, TLSConfig: tlsConfig, MaxBodyBytes: *httpMaxBody, QueryTimeout: *queryTimeout, MaxConcurrentRequests: *httpMaxConcurrent, Sambandha: samb}
			if len(sessions) > 0 {
				srv.SessionResolver = sessionResolver(sessions)
			}
			if identity != nil {
				serve("http "+*httpAddr, serveWithUsers(srv, identity))
				continue
			}
			serve("http "+*httpAddr, srv.ListenAndServe)
		case "":
		default:
			fmt.Fprintf(os.Stderr, "unknown protocol %q (want binary, postgres, http)\n", proto)
			os.Exit(2)
		}
	}
	if *replicaID != "" {
		members, peers, err := parseReplicaMembers(*replicaMembers)
		if err != nil {
			fmt.Fprintln(os.Stderr, "replica:", err)
			os.Exit(2)
		}
		if *replicaTables == "" {
			fmt.Fprintln(os.Stderr, "replica: -replica-tables is required with -replica-id")
			os.Exit(2)
		}
		if err := validateListenerSecurity(*replicaAddr, *replicaToken != "", tlsConfig != nil); err != nil {
			fmt.Fprintln(os.Stderr, "replica:", err)
			os.Exit(2)
		}
		tables := strings.Split(*replicaTables, ",")
		for i := range tables {
			tables[i] = strings.TrimSpace(tables[i])
		}
		set, err := replica.Open(replica.Config{
			ID: *replicaID, Members: members, DB: database, Tables: tables,
			Transport: &replica.HTTPTransport{Peers: peers, Token: *replicaToken},
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, "replica:", err)
			os.Exit(1)
		}
		set.Start()
		defer set.Close()
		mux := http.NewServeMux()
		mux.Handle("/", replica.HTTPHandler(set, *replicaToken))
		mux.Handle("/admin/", requireBearer(*adminToken, http.StripPrefix("/admin", replica.AdminHandler(set))))
		replicaSrv := &http.Server{Addr: *replicaAddr, Handler: mux, TLSConfig: tlsConfig}
		serve("replica "+*replicaAddr, func(ctx context.Context) error {
			go func() { <-ctx.Done(); replicaSrv.Close() }()
			var err error
			if tlsConfig != nil {
				err = replicaSrv.ListenAndServeTLS("", "")
			} else {
				err = replicaSrv.ListenAndServe()
			}
			if err == http.ErrServerClosed {
				return nil
			}
			return err
		})
	}
	wg.Wait()
	select {
	case err := <-errs:
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	default:
	}
}

// parseReplicaMembers parses "-replica-members" ("id=addr,id=addr,...") into
// the member ID list replica.Config.Members wants and the id->addr map
// replica.HTTPTransport.Peers wants.
func parseReplicaMembers(spec string) (members []string, peers map[string]string, err error) {
	peers = map[string]string{}
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, addr, ok := strings.Cut(part, "=")
		if !ok || id == "" || addr == "" {
			return nil, nil, fmt.Errorf("invalid -replica-members entry %q, want id=addr", part)
		}
		members = append(members, id)
		peers[id] = addr
	}
	if len(members) == 0 {
		return nil, nil, fmt.Errorf("-replica-members must list at least one member, including this node")
	}
	return members, peers, nil
}

// requireBearer wraps h so it refuses requests without the given bearer
// token; an empty token leaves h unprotected (replica.AdminHandler has no
// built-in auth of its own, unlike replica.HTTPHandler's push/status RPCs).
func requireBearer(token string, h http.Handler) http.Handler {
	if token == "" {
		return h
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := r.Header.Get("Authorization")
		if len(got) != len("Bearer "+token) || subtle.ConstantTimeCompare([]byte(got), []byte("Bearer "+token)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		h.ServeHTTP(w, r)
	})
}

func protocolEnabled(protocols, want string) bool {
	for _, proto := range strings.Split(protocols, ",") {
		proto = strings.TrimSpace(strings.ToLower(proto))
		if proto == want || (want == "postgres" && proto == "pg") {
			return true
		}
	}
	return false
}

func validateListenerSecurity(addr string, authConfigured, tlsEnabled bool) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid listen address %q: %w", addr, err)
	}
	local := host == "" || strings.EqualFold(host, "localhost")
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		local = true
	}
	if local {
		return nil
	}
	if !authConfigured {
		return fmt.Errorf("non-loopback listener %q requires authentication", addr)
	}
	if !tlsEnabled {
		return fmt.Errorf("non-loopback listener %q requires TLS; use -tls-cert/-tls-key or bind to loopback behind a TLS proxy", addr)
	}
	return nil
}

type httpSession struct {
	Token  string         `json:"token"`
	Roles  []string       `json:"roles,omitempty"`
	Values map[string]any `json:"values,omitempty"`
	Admin  bool           `json:"admin,omitempty"`
}

type sessionFile struct {
	Sessions []httpSession `json:"sessions"`
}

func loadSessions(path string) ([]httpSession, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if info.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%s must not be accessible by group or others (use mode 0600 or 0400)", path)
	}
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	var cfg sessionFile
	if err := dec.Decode(&cfg); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("multiple JSON values in session file")
		}
		return nil, err
	}
	if len(cfg.Sessions) == 0 {
		return nil, fmt.Errorf("session file must define at least one session")
	}
	for i, s := range cfg.Sessions {
		if strings.TrimSpace(s.Token) == "" {
			return nil, fmt.Errorf("sessions[%d].token must not be empty", i)
		}
		if s.Admin {
			return nil, fmt.Errorf("sessions[%d]: admin access must use -admin-token", i)
		}
		for j := 0; j < i; j++ {
			if s.Token == cfg.Sessions[j].Token {
				return nil, fmt.Errorf("sessions[%d] duplicates a bearer token", i)
			}
		}
	}
	return cfg.Sessions, nil
}

func sessionTokens(sessions []httpSession) []string {
	tokens := make([]string, len(sessions))
	for i, s := range sessions {
		tokens[i] = s.Token
	}
	return tokens
}

func sessionResolver(sessions []httpSession) func(*http.Request) (*db.SessionConfig, error) {
	return func(r *http.Request) (*db.SessionConfig, error) {
		got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok {
			return nil, fmt.Errorf("missing bearer token")
		}
		found := -1
		for i, s := range sessions {
			if len(got) == len(s.Token) && subtle.ConstantTimeCompare([]byte(got), []byte(s.Token)) == 1 {
				found = i
			}
		}
		if found < 0 {
			return nil, fmt.Errorf("invalid bearer token")
		}
		s := sessions[found]
		return &db.SessionConfig{Roles: append([]string(nil), s.Roles...), Values: s.Values}, nil
	}
}
