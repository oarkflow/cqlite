// Command cqlited serves a cqlite database over the network.
//
// Protocols (comma-separated -protocols): binary (native, default),
// postgres (PostgreSQL wire subset for psql), http (JSON API).
// Authentication is a shared token from -token or CQLITE_TOKEN; TLS is
// enabled with -tls-cert/-tls-key. The database passphrase, if encrypted,
// comes from CQLITE_PASSPHRASE.
package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	db "github.com/oarkflow/cqlite"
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
	adminToken := flag.String("admin-token", "", "enables the HTTP /admin endpoints and trusts requests that carry it (or CQLITE_ADMIN_TOKEN)")
	tlsCert := flag.String("tls-cert", "", "TLS certificate file")
	tlsKey := flag.String("tls-key", "", "TLS key file")
	version := flag.Bool("version", false, "print version and exit")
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
	var tlsConfig *tls.Config
	if *tlsCert != "" || *tlsKey != "" {
		cert, err := tls.LoadX509KeyPair(*tlsCert, *tlsKey)
		if err != nil {
			fmt.Fprintln(os.Stderr, "tls:", err)
			os.Exit(1)
		}
		tlsConfig = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	}
	opts := db.Options{}
	if passphrase := os.Getenv("CQLITE_PASSPHRASE"); passphrase != "" {
		opts.Passphrase = passphrase
	}
	database, err := db.Open(*path, opts)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer database.Close()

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
			srv := &binaryproto.Server{DB: database, Addr: *binaryAddr, Token: *token, TLSConfig: tlsConfig}
			serve("binary "+*binaryAddr, srv.ListenAndServe)
		case "postgres", "pg":
			srv := &postgres.Server{DB: database, Addr: *pgAddr, Token: *token, TLSConfig: tlsConfig}
			serve("postgres "+*pgAddr, srv.ListenAndServe)
		case "http":
			srv := &httpapi.Server{DB: database, Addr: *httpAddr, Token: *token, AdminToken: *adminToken, TLSConfig: tlsConfig}
			serve("http "+*httpAddr, srv.ListenAndServe)
		case "":
		default:
			fmt.Fprintf(os.Stderr, "unknown protocol %q (want binary, postgres, http)\n", proto)
			os.Exit(2)
		}
	}
	wg.Wait()
	select {
	case err := <-errs:
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	default:
	}
}
