// Command storage_ha shows metadata high availability with a leader and a
// follower object store.
//
// The leader takes writes; metadata changes are exported as a sequenced log
// (ExportMetaChanges) and applied to a read-only follower (ApplyMetaChanges),
// which then serves reads and SQL over metadata. Chunk bytes live in a shared
// erasure-coded chunk cluster, so the follower reads real object data, not
// just metadata. Finally the follower is promoted: reopened writable, it
// accepts writes as the new leader.
//
// In production the same flow runs over HTTP: the leader gateway serves
// GET /admin/meta/changes?since=<seq> and a follower gateway
// (-meta-role follower -meta-leader <url>) pulls and applies it on an
// interval. See cmd/cqlite-storage.
//
// Expect: eight changes applied, identical reads on the follower, a direct
// write refused with ErrReadOnly, an incremental sync, a promotion that
// accepts writes, and "OK" at the end.
//
// Run: go run ./examples/storage_ha
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/oarkflow/cqlite/chunkcluster"
	"github.com/oarkflow/cqlite/objectstore"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func check(cond bool, msg string, args ...any) {
	if !cond {
		panic(fmt.Sprintf(msg, args...))
	}
}

func getString(ctx context.Context, s *objectstore.Store, bucket, key string) string {
	_, rc, err := s.GetObject(ctx, bucket, key, "", 0, -1)
	must(err)
	defer rc.Close()
	b, err := io.ReadAll(rc)
	must(err)
	return string(b)
}

// syncOnce exports every leader change after the follower's sequence and
// applies it. Applying the same batch twice is a no-op (idempotent).
func syncOnce(ctx context.Context, leader, follower *objectstore.Store) int {
	changes, err := leader.ExportMetaChanges(ctx, follower.MetaSeq(), 1000)
	must(err)
	applied, err := follower.ApplyMetaChanges(ctx, changes)
	must(err)
	// Idempotency: re-applying the identical batch applies nothing new.
	again, err := follower.ApplyMetaChanges(ctx, changes)
	must(err)
	check(again == 0, "re-apply applied %d changes, want 0 (idempotent)", again)
	return applied
}

func main() {
	ctx := context.Background()
	root, err := os.MkdirTemp("", "storage-ha-*")
	must(err)
	defer os.RemoveAll(root)

	// Shared chunk cluster: 6 nodes, k=4 + m=2. Both stores point at it;
	// only metadata is leader/follower.
	const token = "ha-example-token"
	var nodeURLs []string
	var servers []*http.Server
	for i := 0; i < 6; i++ {
		dir := filepath.Join(root, fmt.Sprintf("node%d", i))
		must(os.MkdirAll(dir, 0o755))
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		must(err)
		srv := &http.Server{Handler: chunkcluster.NodeHandler(dir, token)}
		go srv.Serve(ln)
		servers = append(servers, srv)
		nodeURLs = append(nodeURLs, "http://"+ln.Addr().String())
	}
	defer func() {
		for _, srv := range servers {
			srv.Close()
		}
	}()
	clusterOpts := objectstore.Options{
		Compression: true, Sync: true, CacheBytes: -1,
		ClusterNodes: nodeURLs, ClusterToken: token, ClusterK: 4, ClusterM: 2,
	}

	leaderDir := filepath.Join(root, "leader")
	followerDir := filepath.Join(root, "follower")
	leader, err := objectstore.Open(leaderDir, clusterOpts)
	must(err)
	defer leader.Close()

	followerOpts := clusterOpts
	followerOpts.ReadOnly = true
	follower, err := objectstore.Open(followerDir, followerOpts)
	must(err)

	// Leader writes: bucket, a large (chunked) object, a small (inline)
	// object with metadata, then an overwrite and a delete.
	must(leader.CreateBucket(ctx, "media"))
	must(leader.SetBucketVersioning(ctx, "media", true))
	big := make([]byte, 2<<20)
	_, err = rand.Read(big)
	must(err)
	_, err = leader.PutObject(ctx, "media", "courses/intro.bin", bytes.NewReader(big), int64(len(big)),
		objectstore.PutOptions{ContentType: "application/octet-stream",
			Metadata: map[string]string{"course": "go-101"}})
	must(err)
	_, err = leader.PutObject(ctx, "media", "notes/readme.txt", strings.NewReader("hello from the leader"),
		-1, objectstore.PutOptions{ContentType: "text/plain"})
	must(err)
	_, err = leader.PutObject(ctx, "media", "notes/readme.txt", strings.NewReader("hello, updated"),
		-1, objectstore.PutOptions{ContentType: "text/plain"})
	must(err)
	_, err = leader.PutObject(ctx, "media", "tmp/scratch.txt", strings.NewReader("delete me"), -1, objectstore.PutOptions{})
	must(err)
	must(leader.DeleteObject(ctx, "media", "tmp/scratch.txt", ""))
	fmt.Printf("leader: wrote bucket+objects, meta seq=%d\n", leader.MetaSeq())

	// Follower syncs and serves reads.
	applied := syncOnce(ctx, leader, follower)
	fmt.Printf("follower: applied %d metadata changes, seq=%d\n", applied, follower.MetaSeq())
	check(follower.MetaSeq() == leader.MetaSeq(), "follower seq %d != leader seq %d",
		follower.MetaSeq(), leader.MetaSeq())

	_, rc, err := follower.GetObject(ctx, "media", "courses/intro.bin", "", 0, -1)
	must(err)
	got, err := io.ReadAll(rc)
	rc.Close()
	must(err)
	check(bytes.Equal(got, big), "follower big object differs (%d vs %d bytes)", len(got), len(big))
	check(getString(ctx, follower, "media", "notes/readme.txt") == "hello, updated",
		"follower readme is stale")
	if _, err := follower.HeadObject(ctx, "media", "tmp/scratch.txt", ""); !errors.Is(err, objectstore.ErrNoSuchKey) {
		panic(fmt.Sprintf("deleted object visible on follower: err=%v", err))
	}
	fmt.Println("follower: reads identical (2MiB chunked + inline), delete propagated")

	// SQL over metadata works on the follower too.
	_, rows, err := follower.QueryMetadata(ctx,
		`SELECT key FROM objects WHERE bucket = ? ORDER BY key`, "media")
	must(err)
	check(len(rows) == 2, "follower SQL rows = %v, want 2 objects", rows)
	fmt.Printf("follower: SQL over metadata sees %d objects\n", len(rows))

	// Follower rejects direct writes.
	_, err = follower.PutObject(ctx, "media", "nope.txt", strings.NewReader("x"), 1, objectstore.PutOptions{})
	check(errors.Is(err, objectstore.ErrReadOnly), "follower write err = %v, want ErrReadOnly", err)
	fmt.Println("follower: direct write refused with ErrReadOnly")

	// Incremental sync: one more leader write, one more sync round.
	_, err = leader.PutObject(ctx, "media", "notes/second.txt", strings.NewReader("second"), -1, objectstore.PutOptions{})
	must(err)
	applied = syncOnce(ctx, leader, follower)
	check(applied > 0, "incremental sync applied 0 changes")
	check(getString(ctx, follower, "media", "notes/second.txt") == "second", "incremental object missing")
	fmt.Printf("follower: incremental sync applied %d changes\n", applied)

	// Promotion: close the follower, reopen the same directory writable.
	// It is now a leader in its own right.
	must(follower.Close())
	promoted, err := objectstore.Open(followerDir, clusterOpts)
	must(err)
	defer promoted.Close()
	_, err = promoted.PutObject(ctx, "media", "notes/promoted.txt", strings.NewReader("written after promotion"),
		-1, objectstore.PutOptions{})
	must(err)
	check(getString(ctx, promoted, "media", "notes/promoted.txt") == "written after promotion",
		"promoted write not readable")
	check(getString(ctx, promoted, "media", "notes/readme.txt") == "hello, updated",
		"promoted store lost replicated data")
	fmt.Println("promotion: follower reopened writable, writes accepted, data intact")

	fmt.Println("OK")
}
