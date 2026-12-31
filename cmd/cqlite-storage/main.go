// Command cqlite-storage serves the cQlite universal storage platform:
// S3-compatible object storage, WebDAV filesystem, share links, and the
// platform services (KV, queue, cache, secrets, website hosting) over one
// data directory, with an edge-cache tier in front of object reads.
//
//	cqlite-storage -data ./storage-data -addr 127.0.0.1:9000 \
//	    -access-key AKIA... -secret-key ...
//
// Then use any S3 client:
//
//	aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://media
//	aws --endpoint-url http://127.0.0.1:9000 s3 cp video.mp4 s3://media/
//
// Routes:
//
//	/                     S3 API (path-style and virtual-host style)
//	/dav/<bucket>/...     WebDAV filesystem
//	/share, /s/<token>    signed share links
//	/platform/...         KV / queue / cache / secrets / website hosting
//	/health               liveness
//
// Modes (-mode):
//
//	gateway  S3/filesystem/platform gateway (default). With -cluster-nodes,
//	         object chunks are erasure-coded across chunk nodes instead of
//	         local disk.
//	node     Chunk node only: PUT/GET/HEAD/DELETE /chunk/<id> + /health on
//	         -node-addr, shards in <data>/chunks-node. No S3 surface.
//	all      Gateway + chunk node in one process.
//
//	cqlite-storage -mode node -data ./node1 -node-addr 127.0.0.1:9101 -cluster-token T
//	cqlite-storage -mode gateway -cluster-nodes http://127.0.0.1:9101,... -cluster-token T
//
// Metadata HA (-meta-role): leader serves GET /admin/meta/changes
// (bearer = secret key); follower opens the store read-only and pulls +
// applies changes from -meta-leader every -meta-sync-interval. Chunk bytes
// must be shared (same -cluster-nodes) — metadata sync does not move bytes.
// Promotion: restart the follower as leader/standalone on the same -data.
// No automatic election/fencing: never run two leaders on one lineage.
//
// Redis protocol: -redis-addr serves the platform KV store to redis-cli and
// Redis clients. Keys set through the HTTP API appear as "namespace\x00key".
//
// Users: -users-dir DIR turns on accounts, policies and an audit log. Redis
// clients then sign in with a user's password, signed S3 requests must also be
// allowed by a policy of the access key's name (admin credentials included),
// and /login, /metrics and /readyz appear. WebDAV, FTP, SFTP, share links and
// /platform keep their own credentials and are not covered. Administer with the
// server stopped:
//
//	echo "$PASSWORD" | cqlite-storage -users-dir ./id -user-add ann -roles editor
//	cqlite-storage -users-dir ./id -policy-file app.json -attach role:editor=app
//
// Filesystem protocols: WebDAV (/dav/<bucket>/), FTP (-ftp-addr),
// SFTP (-sftp-addr, password = secret key), FUSE (-fuse-mount, Linux).
//
// Binding outside loopback requires credentials (-access-key/-secret-key)
// and, unless -tls-cert/-tls-key are given, is refused: terminate TLS at a
// local proxy and bind loopback, or provide certificates. A non-loopback
// chunk-node bind requires -cluster-token.
package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/oarkflow/cqlite/auditlog"
	"github.com/oarkflow/cqlite/auth"
	"github.com/oarkflow/cqlite/chunkcluster"
	"github.com/oarkflow/cqlite/edgecache"
	"github.com/oarkflow/cqlite/objectstore"
	"github.com/oarkflow/cqlite/observe"
	"github.com/oarkflow/cqlite/platform"
	"github.com/oarkflow/cqlite/server/fsapi"
	"github.com/oarkflow/cqlite/server/fusefs"
	"github.com/oarkflow/cqlite/server/redisapi"
	"github.com/oarkflow/cqlite/server/s3api"
	"github.com/oarkflow/cqlite/server/sftpapi"
)

func main() {
	var (
		data         = flag.String("data", "./storage-data", "data directory")
		addr         = flag.String("addr", "127.0.0.1:9000", "listen address")
		accessKey    = flag.String("access-key", os.Getenv("CQLITE_ACCESS_KEY"), "S3 access key (env CQLITE_ACCESS_KEY)")
		secretKey    = flag.String("secret-key", os.Getenv("CQLITE_SECRET_KEY"), "S3 secret key (env CQLITE_SECRET_KEY)")
		region       = flag.String("region", "us-east-1", "S3 region")
		tlsCert      = flag.String("tls-cert", "", "TLS certificate file")
		tlsKey       = flag.String("tls-key", "", "TLS key file")
		cacheBytes   = flag.Int64("edge-cache-bytes", 256<<20, "edge cache budget in bytes (0 disables)")
		ftpAddr      = flag.String("ftp-addr", "", "FTP listen address, e.g. 127.0.0.1:2121 (empty disables); serves -ftp-bucket")
		ftpBucket    = flag.String("ftp-bucket", "files", "bucket served over FTP")
		compress     = flag.Bool("compression", true, "compress chunks when it shrinks them")
		syncWrites   = flag.Bool("sync", true, "fsync chunk and metadata writes")
		redisAddr    = flag.String("redis-addr", "", "Redis protocol listen address for the KV store, e.g. 127.0.0.1:6380 (empty disables)")
		redisPass    = flag.String("redis-password", os.Getenv("CQLITE_REDIS_PASSWORD"), "Redis AUTH password, required beyond loopback (env CQLITE_REDIS_PASSWORD)")
		usersDir     = flag.String("users-dir", "", "directory of users, policies and the audit log (empty disables); keys in env CQLITE_JWT_SECRET, CQLITE_AUDIT_KEY")
		userAdd      = flag.String("user-add", "", "one-shot: add this user, reading the password from standard input, then exit")
		userRoles    = flag.String("roles", "", "comma-separated roles for -user-add")
		policyFile   = flag.String("policy-file", "", "one-shot: add or replace the policy in this JSON file, then exit")
		attach       = flag.String("attach", "", "one-shot: user:NAME=POLICY or role:NAME=POLICY, then exit")
		version      = flag.Bool("version", false, "print version and exit")
		mode         = flag.String("mode", "gateway", "gateway|node|all: gateway = S3/filesystem/platform, node = chunk node only, all = both")
		nodeAddr     = flag.String("node-addr", "127.0.0.1:9100", "chunk node listen address (mode node/all); shards in <data>/chunks-node")
		clusterNodes = flag.String("cluster-nodes", "", "comma-separated chunk node base URLs; when set, chunks are erasure-coded across them instead of local disk")
		clusterToken = flag.String("cluster-token", os.Getenv("CQLITE_CLUSTER_TOKEN"), "chunk cluster bearer token (env CQLITE_CLUSTER_TOKEN)")
		clusterK     = flag.Int("cluster-k", 4, "erasure data shards per chunk")
		clusterM     = flag.Int("cluster-m", 2, "erasure parity shards per chunk")
		metaRole     = flag.String("meta-role", "standalone", "standalone|leader|follower: metadata HA role (follower is read-only, pulls from -meta-leader)")
		metaLeader   = flag.String("meta-leader", "", "leader gateway base URL for -meta-role follower, e.g. http://127.0.0.1:9000")
		metaInterval = flag.Duration("meta-sync-interval", 5*time.Second, "follower metadata pull interval")
		sftpAddr     = flag.String("sftp-addr", "", "SFTP listen address, e.g. 127.0.0.1:2222 (empty disables); serves -sftp-bucket, password = secret key")
		sftpBucket   = flag.String("sftp-bucket", "files", "bucket served over SFTP")
		fuseMount    = flag.String("fuse-mount", "", "FUSE mountpoint for -fuse-bucket (Linux only; loud error elsewhere)")
		fuseBucket   = flag.String("fuse-bucket", "files", "bucket mounted via FUSE")
		rebalance    = flag.String("rebalance-nodes", "", "one-shot: rebalance chunk shards to these comma-separated node URLs on startup, then serve")
	)
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "cqlite-storage — S3-compatible object storage + filesystem + platform services\n\n")
		fmt.Fprintf(os.Stderr, "Modes: -mode gateway (default) | node (chunk node only) | all (both)\n")
		fmt.Fprintf(os.Stderr, "  gateway with cluster: cqlite-storage -cluster-nodes http://127.0.0.1:9101,http://127.0.0.1:9102 -cluster-token T\n")
		fmt.Fprintf(os.Stderr, "  chunk node:           cqlite-storage -mode node -data ./node1 -node-addr 127.0.0.1:9101 -cluster-token T\n\n")
		flag.PrintDefaults()
	}
	flag.Parse()
	if *version {
		fmt.Println("cqlite-storage (cQlite storage platform)")
		return
	}
	if flag.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "unexpected arguments: %s\n", strings.Join(flag.Args(), " "))
		os.Exit(2)
	}
	if *mode != "gateway" && *mode != "node" && *mode != "all" {
		fmt.Fprintf(os.Stderr, "invalid -mode %q: want gateway, node or all\n", *mode)
		os.Exit(2)
	}
	if *clusterK < 1 || *clusterM < 0 {
		fmt.Fprintf(os.Stderr, "invalid -cluster-k %d / -cluster-m %d: want k>=1, m>=0\n", *clusterK, *clusterM)
		os.Exit(2)
	}
	if *metaRole != "standalone" && *metaRole != "leader" && *metaRole != "follower" {
		fmt.Fprintf(os.Stderr, "invalid -meta-role %q: want standalone, leader or follower\n", *metaRole)
		os.Exit(2)
	}
	if *metaRole == "follower" && *metaLeader == "" {
		fmt.Fprintf(os.Stderr, "-meta-role follower requires -meta-leader <leader gateway URL>\n")
		os.Exit(2)
	}
	if *metaRole != "follower" && *metaLeader != "" {
		fmt.Fprintf(os.Stderr, "-meta-leader is only valid with -meta-role follower\n")
		os.Exit(2)
	}
	if *metaInterval <= 0 {
		fmt.Fprintf(os.Stderr, "invalid -meta-sync-interval %s: want > 0\n", *metaInterval)
		os.Exit(2)
	}
	if *mode == "node" && (*metaRole != "standalone" || *sftpAddr != "" || *fuseMount != "" || *rebalance != "") {
		fmt.Fprintf(os.Stderr, "-meta-role/-sftp-addr/-fuse-mount/-rebalance-nodes are gateway flags, not valid with -mode node\n")
		os.Exit(2)
	}
	var nodes []string
	for _, n := range strings.Split(*clusterNodes, ",") {
		if n = strings.TrimSpace(n); n != "" {
			nodes = append(nodes, n)
		}
	}

	if *mode == "node" {
		runNode(*data, *nodeAddr, *clusterToken)
		return
	}

	loopback := isLoopback(*addr)
	if !loopback && (*accessKey == "" || *secretKey == "") {
		log.Fatalf("refusing non-loopback bind %s without -access-key/-secret-key", *addr)
	}
	if !loopback && (*tlsCert == "" || *tlsKey == "") {
		log.Fatalf("refusing non-loopback bind %s without TLS (-tls-cert/-tls-key); bind loopback behind a TLS proxy instead", *addr)
	}

	var identity *auth.Service
	admin := adminCommand{*userAdd, *userRoles, *policyFile, *attach}
	if admin.given() && *usersDir == "" {
		log.Fatalf("-user-add, -policy-file and -attach need -users-dir")
	}
	if *usersDir != "" {
		var err error
		identity, err = auth.OpenService(*usersDir, auth.ServiceOptions{
			TokenSecret: []byte(os.Getenv("CQLITE_JWT_SECRET")), AuditKey: []byte(os.Getenv("CQLITE_AUDIT_KEY"))})
		if err != nil {
			log.Fatalf("users: %v", err)
		}
		defer identity.Close()
		if admin.given() {
			if err := admin.run(identity, os.Stdin); err != nil {
				identity.Close()
				log.Fatalf("users: %v", err)
			}
			return
		}
	}

	store, err := objectstore.Open(*data, objectstore.Options{
		Compression:  *compress,
		Sync:         *syncWrites,
		ReadOnly:     *metaRole == "follower",
		ClusterNodes: nodes,
		ClusterToken: *clusterToken,
		ClusterK:     *clusterK,
		ClusterM:     *clusterM,
	})
	if err != nil {
		log.Fatalf("open object store: %v", err)
	}
	defer store.Close()

	if *rebalance != "" {
		var targets []string
		for _, n := range strings.Split(*rebalance, ",") {
			if n = strings.TrimSpace(n); n != "" {
				targets = append(targets, n)
			}
		}
		if len(targets) == 0 {
			log.Fatalf("-rebalance-nodes: no node URLs given")
		}
		moved, err := store.RebalanceChunks(context.Background(), targets, *clusterToken)
		if err != nil {
			log.Fatalf("rebalance chunks to %v: %v (old node set still active)", targets, err)
		}
		log.Printf("rebalance: %d chunks moved to %d nodes; serving on the new set", moved, len(targets))
		nodes = targets
	}
	if *metaRole == "follower" {
		if applied, err := pullMetaChanges(context.Background(), store, *metaLeader, *secretKey); err != nil {
			log.Printf("WARNING: initial metadata sync from %s failed: %v (serving read-only, will retry)", *metaLeader, err)
		} else {
			log.Printf("metadata follower: initial sync applied %d changes, seq=%d", applied, store.MetaSeq())
		}
	}

	plat, err := platform.Open(*data, store)
	if err != nil {
		log.Fatalf("open platform: %v", err)
	}
	defer plat.Close()

	if *redisAddr != "" {
		opts := redisapi.Options{Password: *redisPass}
		if identity != nil {
			opts.Authenticate = func(user, password string) (auth.Principal, error) {
				return identity.Users.Authenticate(user, password, "")
			}
			opts.Authorizer = identity.Users
			opts.Audit = func(e auditlog.Event) {
				if _, err := identity.Log.Append(e); err != nil {
					log.Printf("audit: %v", err)
				}
			}
		}
		if *tlsCert != "" {
			cert, err := tls.LoadX509KeyPair(*tlsCert, *tlsKey)
			if err != nil {
				log.Fatalf("redis tls: %v", err)
			}
			opts.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
		}
		l, err := net.Listen("tcp", *redisAddr)
		if err != nil {
			log.Fatalf("redis listen: %v", err)
		}
		redis := redisapi.New(plat.KV(), opts)
		defer redis.Close() // runs before plat.Close
		go func() {
			if err := redis.Serve(l); err != nil {
				log.Fatalf("redis: %v", err)
			}
		}()
		log.Printf("redis protocol listening on %s auth=%v tls=%v", *redisAddr, *redisPass != "" || identity != nil, opts.TLS != nil)
	}

	var creds []s3api.Credentials
	if *accessKey != "" {
		creds = append(creds, s3api.Credentials{AccessKey: *accessKey, SecretKey: *secretKey})
	}
	s3Config := s3api.Config{Store: store, Credentials: creds, Region: *region}
	if identity != nil {
		s3Config.Authorizer, s3Config.Audit = storageAuthorizer{identity}, s3Audit(identity)
	}
	s3, err := s3api.NewWithAdmin(s3Config)
	if err != nil {
		log.Fatalf("s3 api: %v", err)
	}
	defer s3.Close()
	var objectReads http.Handler = s3
	// A cache hit would skip the policy check and the audit record.
	if *cacheBytes > 0 && identity == nil {
		objectReads = edgecache.New(edgecache.Config{Origin: s3, MaxBytes: *cacheBytes, TTL: 5 * time.Minute})
	}

	shareSecret := *secretKey
	if shareSecret == "" {
		shareSecret = "dev-only-share-secret"
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintln(w, `{"status":"ok"}`)
	})
	mux.HandleFunc("/admin/meta/changes", metaChangesHandler(store, *secretKey))
	mux.Handle("/platform/", http.StripPrefix("/platform", plat.Handler()))
	// WebDAV + share links need a bucket per request; route /dav/<bucket>/...
	mux.HandleFunc("/dav/", func(w http.ResponseWriter, r *http.Request) {
		rest := strings.TrimPrefix(r.URL.Path, "/dav/")
		bucket, _, _ := strings.Cut(rest, "/")
		if bucket == "" {
			http.Error(w, "bucket required: /dav/<bucket>/...", http.StatusBadRequest)
			return
		}
		h := fsapi.NewWebDAV(fsapi.Config{Store: store, Bucket: bucket, Token: *secretKey})
		http.StripPrefix("/dav/"+bucket, h).ServeHTTP(w, r)
	})
	share := fsapi.NewShareHandler(fsapi.Config{Store: store, Token: *secretKey}, shareSecret)
	mux.Handle("/share", share)
	mux.Handle("/s/", share)
	mux.Handle("/", objectReads)

	var handler http.Handler = mux
	if identity != nil {
		metrics := observe.NewRegistry()
		mux.Handle("/login", observe.NewLimiter(1, 10, 0).Middleware(identity.LoginHandler(), nil))
		mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
			p, err := identity.Request(r)
			if err != nil {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
			} else if identity.Users.Authorize(r.Context(), p, "ops:metrics", "ops/metrics") != nil {
				http.Error(w, "forbidden", http.StatusForbidden)
			} else {
				metrics.Handler().ServeHTTP(w, r)
			}
		})
		var health observe.Health
		health.Check("objects", func(ctx context.Context) error {
			_, err := store.ListBuckets(ctx)
			return err
		})
		mux.Handle("/readyz", &health)
		handler = metrics.Middleware(mux, nil)
	}

	srv := &http.Server{
		Addr:              *addr,
		Handler:           handler,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		srv.Shutdown(shutdownCtx)
	}()

	if *mode == "all" {
		nodeSrv, err := startNodeServer(*data, *nodeAddr, *clusterToken)
		if err != nil {
			log.Fatalf("chunk node: %v", err)
		}
		defer nodeSrv.Close()
		go func() {
			<-ctx.Done()
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			nodeSrv.Shutdown(shutdownCtx)
		}()
	}

	if *ftpAddr != "" {
		if !isLoopback(*ftpAddr) && *secretKey == "" {
			log.Fatalf("refusing non-loopback FTP bind %s without -secret-key (FTP is plaintext; prefer loopback/VPN)", *ftpAddr)
		}
		ftpSrv, err := fsapi.ListenFTP(fsapi.Config{Store: store, Bucket: *ftpBucket, Token: *secretKey}, *ftpAddr)
		if err != nil {
			log.Fatalf("ftp: %v", err)
		}
		defer ftpSrv.Close()
		log.Printf("FTP serving bucket %q on %s (passive mode, password = secret key)", *ftpBucket, *ftpAddr)
	}

	if *metaRole == "follower" {
		go func() {
			t := time.NewTicker(*metaInterval)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					if applied, err := pullMetaChanges(ctx, store, *metaLeader, *secretKey); err != nil {
						log.Printf("metadata sync: %v", err)
					} else if applied > 0 {
						log.Printf("metadata sync: applied %d changes, seq=%d", applied, store.MetaSeq())
					}
				}
			}
		}()
	}

	if *sftpAddr != "" {
		if !isLoopback(*sftpAddr) && *secretKey == "" {
			log.Fatalf("refusing non-loopback SFTP bind %s without -secret-key (it is the SFTP password)", *sftpAddr)
		}
		hostKey, err := loadOrCreateHostKey(filepath.Join(*data, "sftp-host-key"))
		if err != nil {
			log.Fatalf("sftp host key: %v", err)
		}
		sftpSrv, err := sftpapi.Listen(sftpapi.Config{
			Store: store, Bucket: *sftpBucket, Password: *secretKey, HostKey: hostKey,
		}, *sftpAddr)
		if err != nil {
			log.Fatalf("sftp: %v", err)
		}
		defer sftpSrv.Close()
		log.Printf("SFTP serving bucket %q on %s (password = secret key)", *sftpBucket, sftpSrv.Addr())
	}

	if *fuseMount != "" {
		mnt, err := fusefs.Mount(store, *fuseBucket, *fuseMount)
		if err != nil {
			log.Fatalf("fuse mount %s: %v", *fuseMount, err)
		}
		defer mnt.Close()
		log.Printf("FUSE mounted bucket %q at %s", *fuseBucket, *fuseMount)
	}

	// Background maintenance: lifecycle + GC + metadata compaction hourly.
	// Skipped on a metadata follower: it must not mutate replicated state.
	go func() {
		if *metaRole == "follower" {
			return
		}
		t := time.NewTicker(time.Hour)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if expired, aborted, err := s3.RunLifecycleNow(ctx); err != nil {
					log.Printf("lifecycle: %v", err)
				} else if expired+aborted > 0 {
					log.Printf("lifecycle: expired=%d aborted-multipart=%d", expired, aborted)
				}
				if _, _, err := store.GC(ctx); err != nil {
					log.Printf("gc: %v", err)
				}
				if err := store.CompactMetadata(ctx); err != nil {
					log.Printf("compact metadata: %v", err)
				}
				if err := store.SaveIndexSnapshot(ctx); err != nil {
					log.Printf("index snapshot: %v", err)
				}
				if repaired, err := store.RepairChunks(ctx); err != nil {
					log.Printf("repair chunks: %v", err)
				} else if repaired > 0 {
					log.Printf("repair chunks: %d shards rewritten", repaired)
				}
			}
		}
	}()

	scheme := "http"
	if *tlsCert != "" {
		scheme = "https"
	}
	log.Printf("cqlite-storage mode=%s meta-role=%s listening on %s://%s data=%s auth=%v edge-cache=%dMiB cluster-nodes=%d",
		*mode, *metaRole, scheme, *addr, *data, len(creds) > 0, *cacheBytes>>20, len(nodes))
	if len(creds) == 0 {
		log.Printf("WARNING: no credentials configured — anonymous access allowed (loopback dev mode)")
	}
	var serveErr error
	if *tlsCert != "" {
		serveErr = srv.ListenAndServeTLS(*tlsCert, *tlsKey)
	} else {
		serveErr = srv.ListenAndServe()
	}
	if serveErr != nil && serveErr != http.ErrServerClosed {
		log.Fatalf("serve: %v", serveErr)
	}
}

// startNodeServer binds and serves the chunk-node API in the background.
// Shards live in <data>/chunks-node. A non-loopback bind requires a token.
func startNodeServer(data, addr, token string) (*http.Server, error) {
	if !isLoopback(addr) && token == "" {
		return nil, fmt.Errorf("refusing non-loopback chunk-node bind %s without -cluster-token", addr)
	}
	dir := filepath.Join(data, "chunks-node")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	srv := &http.Server{
		Handler:           chunkcluster.NodeHandler(dir, token),
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	go func() {
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Printf("chunk node serve: %v", err)
		}
	}()
	log.Printf("chunk node listening on http://%s shards=%s auth=%v", addr, dir, token != "")
	if token == "" {
		log.Printf("WARNING: no -cluster-token configured — chunk node is unauthenticated (loopback dev mode)")
	}
	return srv, nil
}

// runNode serves only the chunk API + /health until interrupted. No S3.
func runNode(data, addr, token string) {
	srv, err := startNodeServer(data, addr, token)
	if err != nil {
		log.Fatalf("chunk node: %v", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	srv.Shutdown(shutdownCtx)
}

// metaChangesEnvelope is the wire shape of GET /admin/meta/changes.
type metaChangesEnvelope struct {
	Seq     int64                    `json:"seq"`
	Changes []objectstore.MetaChange `json:"changes"`
}

// metaChangesHandler serves the leader metadata log to followers.
// Auth: Authorization: Bearer <secret key>. With no secret configured
// (loopback dev mode) it is open, like the rest of the gateway.
func metaChangesHandler(store *objectstore.Store, secret string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if secret != "" {
			got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if subtle.ConstantTimeCompare([]byte(got), []byte(secret)) != 1 {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
		}
		since, err := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
		if r.URL.Query().Get("since") == "" {
			since, err = 0, nil
		}
		if err != nil || since < 0 {
			http.Error(w, "invalid since", http.StatusBadRequest)
			return
		}
		limit := 1000
		if v := r.URL.Query().Get("limit"); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n <= 0 {
				http.Error(w, "invalid limit", http.StatusBadRequest)
				return
			}
			limit = min(n, 10000)
		}
		changes, err := store.ExportMetaChanges(r.Context(), since, limit)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if changes == nil {
			changes = []objectstore.MetaChange{}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(metaChangesEnvelope{Seq: store.MetaSeq(), Changes: changes})
	}
}

// pullMetaChanges fetches and applies every leader change after the
// follower's current sequence, paging until a short batch arrives.
func pullMetaChanges(ctx context.Context, store *objectstore.Store, leader, secret string) (int, error) {
	total := 0
	client := &http.Client{Timeout: 30 * time.Second}
	for {
		url := fmt.Sprintf("%s/admin/meta/changes?since=%d&limit=1000",
			strings.TrimRight(leader, "/"), store.MetaSeq())
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return total, err
		}
		if secret != "" {
			req.Header.Set("Authorization", "Bearer "+secret)
		}
		resp, err := client.Do(req)
		if err != nil {
			return total, err
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 256<<20))
		resp.Body.Close()
		if err != nil {
			return total, err
		}
		if resp.StatusCode != http.StatusOK {
			return total, fmt.Errorf("leader %s: %s: %s", url, resp.Status, strings.TrimSpace(string(body)))
		}
		var env metaChangesEnvelope
		if err := json.Unmarshal(body, &env); err != nil {
			return total, fmt.Errorf("decode meta changes: %w", err)
		}
		if len(env.Changes) == 0 {
			return total, nil
		}
		applied, err := store.ApplyMetaChanges(ctx, env.Changes)
		total += applied
		if err != nil {
			return total, err
		}
		if applied == 0 {
			// Leader sent changes we already have; avoid spinning.
			return total, nil
		}
	}
}

// loadOrCreateHostKey persists the SFTP SSH host key (ed25519, raw private
// key bytes, 0600) so clients don't see a new host identity every restart.
func loadOrCreateHostKey(path string) (ed25519.PrivateKey, error) {
	if b, err := os.ReadFile(path); err == nil {
		if len(b) != ed25519.PrivateKeySize {
			return nil, fmt.Errorf("%s: corrupt host key (%d bytes)", path, len(b))
		}
		return ed25519.PrivateKey(b), nil
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	if err := os.WriteFile(path, key, 0o600); err != nil {
		return nil, err
	}
	return key, nil
}

func isLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
