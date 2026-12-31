// Command storage_cluster shows an erasure-coded chunk cluster: six in-process
// nodes, k=4 data plus m=2 parity shards. A blob is stored, two nodes are
// killed and it still reads, their shard files are lost, the nodes restart and
// repair restores them, health is checked, and the blob is deleted. Then the
// same nodes back an object store: a 2 MiB object is erasure-coded across the
// nodes with no local chunk files, read back with two nodes down, and repaired.
//
// Expect: byte-identical reads with two nodes down, "RepairChunks rewrote 6
// shards", full redundancy restored, and "OK" at the end.
//
// Run: go run ./examples/storage_cluster
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"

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

// node is a restartable chunk node: same address + directory across restarts.
type node struct {
	dir  string
	addr string
	srv  *http.Server
}

func (n *node) start(token string) {
	ln, err := net.Listen("tcp", n.addr)
	must(err)
	n.addr = ln.Addr().String()
	n.srv = &http.Server{Handler: chunkcluster.NodeHandler(n.dir, token)}
	go n.srv.Serve(ln)
}

func (n *node) stop() {
	must(n.srv.Close())
}

func (n *node) wipeShards() {
	entries, err := os.ReadDir(n.dir)
	must(err)
	for _, e := range entries {
		must(os.RemoveAll(filepath.Join(n.dir, e.Name())))
	}
}

func main() {
	ctx := context.Background()
	const token = "cluster-token"

	var nodes []*node
	var urls []string
	for i := 0; i < 6; i++ {
		dir, err := os.MkdirTemp("", fmt.Sprintf("chunk-node-%d-*", i))
		must(err)
		defer os.RemoveAll(dir)
		n := &node{dir: dir, addr: "127.0.0.1:0"}
		n.start(token)
		nodes = append(nodes, n)
		urls = append(urls, "http://"+n.addr)
	}
	defer func() {
		for _, n := range nodes {
			n.srv.Close()
		}
	}()
	fmt.Println("nodes:", len(urls), "(k=4 data + m=2 parity)")

	cluster, err := chunkcluster.New(urls, token, 4, 2)
	must(err)
	for _, h := range cluster.Health(ctx) {
		check(h.Up, "node %s down at start", h.URL)
	}
	fmt.Println("health: all 6 nodes up")

	// Store a 1 MiB blob: erasure-encoded into 6 shards on distinct nodes.
	blob := make([]byte, 1<<20)
	_, err = rand.Read(blob)
	must(err)
	must(cluster.Put(ctx, "video-chunk-0001", bytes.NewReader(blob)))
	fmt.Println("put 1MiB blob as 6 shards")

	get := func() []byte {
		rc, err := cluster.Get(ctx, "video-chunk-0001")
		must(err)
		defer rc.Close()
		data, err := io.ReadAll(rc)
		must(err)
		return data
	}
	check(bytes.Equal(get(), blob), "get mismatch")
	fmt.Println("get: byte-identical")

	// Kill 2 nodes (= m). Any 4 of 6 shards reconstruct the blob.
	nodes[4].stop()
	nodes[5].stop()
	check(bytes.Equal(get(), blob), "get with 2 nodes down mismatch")
	fmt.Println("get with 2 nodes down: byte-identical")

	down := 0
	for _, h := range cluster.Health(ctx) {
		if !h.Up {
			down++
		}
	}
	check(down == 2, "health: want 2 down got %d", down)
	fmt.Println("health: 2 nodes reported down")

	// Nodes return but their disks were replaced (shard files gone):
	// Repair detects the missing shards and rewrites them.
	nodes[4].wipeShards()
	nodes[5].wipeShards()
	nodes[4].start(token)
	nodes[5].start(token)
	repaired, err := cluster.Repair(ctx, "video-chunk-0001")
	must(err)
	fmt.Printf("repair: %d shards rewritten\n", repaired)
	check(repaired == 2, "want 2 repaired shards, got %d", repaired)
	check(bytes.Equal(get(), blob), "get after repair mismatch")
	fmt.Println("get after repair: byte-identical, full redundancy restored")

	// Delete removes every shard.
	must(cluster.Delete(ctx, "video-chunk-0001"))
	_, err = cluster.Get(ctx, "video-chunk-0001")
	check(err != nil, "get after delete should fail")
	fmt.Println("delete: blob gone")

	// --- Objectstore over the same cluster ---
	// Chunks are erasure-coded across the 6 nodes; the store directory
	// holds metadata only. CacheBytes:-1 disables the chunk cache so the
	// reads below really reconstruct from shards.
	storeDir, err := os.MkdirTemp("", "cluster-store-*")
	must(err)
	defer os.RemoveAll(storeDir)
	store, err := objectstore.Open(storeDir, objectstore.Options{
		Sync:         true,
		CacheBytes:   -1,
		ClusterNodes: urls,
		ClusterToken: token,
		ClusterK:     4,
		ClusterM:     2,
	})
	must(err)
	defer store.Close()
	must(store.CreateBucket(ctx, "media"))

	object := make([]byte, 2<<20)
	_, err = rand.Read(object)
	must(err)
	obj, err := store.PutObject(ctx, "media", "video.mp4", bytes.NewReader(object), int64(len(object)),
		objectstore.PutOptions{ContentType: "video/mp4"})
	must(err)
	fmt.Printf("objectstore: put 2MiB object etag=%.16s…\n", obj.ETag)

	// No local chunk files: every chunk lives on the nodes.
	localChunks := 0
	filepath.Walk(filepath.Join(storeDir, "chunks"), func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			localChunks++
		}
		return nil
	})
	check(localChunks == 0, "want 0 local chunk files, got %d", localChunks)
	fmt.Println("objectstore: 0 local chunk files (all shards on nodes)")

	getObject := func() []byte {
		_, rc, err := store.GetObject(ctx, "media", "video.mp4", "", 0, -1)
		must(err)
		defer rc.Close()
		data, err := io.ReadAll(rc)
		must(err)
		return data
	}
	check(bytes.Equal(getObject(), object), "objectstore get mismatch")
	fmt.Println("objectstore: get byte-identical")

	// Kill 2 nodes (= m): reads reconstruct from the remaining shards.
	nodes[4].stop()
	nodes[5].stop()
	check(bytes.Equal(getObject(), object), "objectstore get with 2 nodes down mismatch")
	fmt.Println("objectstore: get with 2 nodes down byte-identical")

	// Nodes return with replaced disks: RepairChunks rewrites their shards.
	nodes[4].wipeShards()
	nodes[5].wipeShards()
	nodes[4].start(token)
	nodes[5].start(token)
	repairedChunks, err := store.RepairChunks(ctx)
	must(err)
	fmt.Printf("objectstore: RepairChunks rewrote %d shards\n", repairedChunks)
	check(repairedChunks > 0, "want RepairChunks > 0, got %d", repairedChunks)
	check(bytes.Equal(getObject(), object), "objectstore get after repair mismatch")
	fmt.Println("objectstore: get after repair byte-identical, full redundancy restored")
	fmt.Println("OK")
}
