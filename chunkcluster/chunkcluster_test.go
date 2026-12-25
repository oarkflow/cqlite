package chunkcluster

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type testNode struct {
	srv *httptest.Server
	dir string
}

func startNodes(t *testing.T, n int, token string) ([]string, []*testNode) {
	t.Helper()
	urls := make([]string, n)
	nodes := make([]*testNode, n)
	for i := range nodes {
		dir := t.TempDir()
		srv := httptest.NewServer(NodeHandler(dir, token))
		nodes[i] = &testNode{srv: srv, dir: dir}
		urls[i] = srv.URL
		t.Cleanup(srv.Close)
	}
	return urls, nodes
}

func getAll(t *testing.T, c *Cluster, id string) []byte {
	t.Helper()
	rc, err := c.Get(context.Background(), id)
	if err != nil {
		t.Fatalf("Get %s: %v", id, err)
	}
	defer rc.Close()
	data, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestPutGetKillNodesRepairDelete(t *testing.T) {
	ctx := context.Background()
	urls, nodes := startNodes(t, 6, "secret")
	c, err := New(urls, "secret", 4, 2)
	if err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 1<<20)
	rand.Read(data)
	if err := c.Put(ctx, "chunk-abc", bytes.NewReader(data)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if got := getAll(t, c, "chunk-abc"); !bytes.Equal(got, data) {
		t.Fatal("Get mismatch")
	}
	// Health: all up.
	for _, h := range c.Health(ctx) {
		if !h.Up {
			t.Fatalf("node %s down", h.URL)
		}
	}
	// Kill 2 nodes (m=2): Get still works.
	nodes[1].srv.Close()
	nodes[4].srv.Close()
	if got := getAll(t, c, "chunk-abc"); !bytes.Equal(got, data) {
		t.Fatal("Get with 2 nodes down mismatch")
	}
	health := c.Health(ctx)
	down := 0
	for _, h := range health {
		if !h.Up {
			down++
		}
	}
	if down != 2 {
		t.Fatalf("health down=%d want 2", down)
	}
	// Repair with nodes down must fail to rewrite those shards (error),
	// but after restarting a node on the same dir it fixes missing shards.
	// Simulate node return: new server, same dir, update cluster URL.
	for _, i := range []int{1, 4} {
		// Wipe the dir to simulate a replacement node with empty disk.
		entries, _ := os.ReadDir(nodes[i].dir)
		for _, e := range entries {
			os.Remove(filepath.Join(nodes[i].dir, e.Name()))
		}
		nodes[i].srv = httptest.NewServer(NodeHandler(nodes[i].dir, "secret"))
		t.Cleanup(nodes[i].srv.Close)
		c.nodes[i] = nodes[i].srv.URL
	}
	repaired, err := c.Repair(ctx, "chunk-abc")
	if err != nil {
		t.Fatalf("Repair: %v", err)
	}
	if repaired == 0 {
		t.Fatal("Repair repaired 0, want the wiped shards rewritten")
	}
	if got := getAll(t, c, "chunk-abc"); !bytes.Equal(got, data) {
		t.Fatal("Get after repair mismatch")
	}
	// Second repair: nothing to do.
	if repaired, err := c.Repair(ctx, "chunk-abc"); err != nil || repaired != 0 {
		t.Fatalf("second Repair = %d, %v; want 0, nil", repaired, err)
	}
	// Corrupt one shard file on disk: Get must detect+exclude it,
	// Repair must rewrite it.
	corrupted := false
	for _, n := range nodes {
		entries, _ := os.ReadDir(n.dir)
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), "chunk-abc.") && !corrupted {
				p := filepath.Join(n.dir, e.Name())
				b, _ := os.ReadFile(p)
				for i := range b {
					b[i] ^= 0xFF
				}
				os.WriteFile(p, b, 0o644)
				corrupted = true
			}
		}
	}
	if !corrupted {
		t.Fatal("no shard file found to corrupt")
	}
	if got := getAll(t, c, "chunk-abc"); !bytes.Equal(got, data) {
		t.Fatal("Get with corrupt shard mismatch")
	}
	repaired, err = c.Repair(ctx, "chunk-abc")
	if err != nil || repaired != 1 {
		t.Fatalf("Repair corrupt = %d, %v; want 1, nil", repaired, err)
	}
	if got := getAll(t, c, "chunk-abc"); !bytes.Equal(got, data) {
		t.Fatal("Get after corrupt repair mismatch")
	}
	// Delete: then Get is not found.
	if err := c.Delete(ctx, "chunk-abc"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := c.Get(ctx, "chunk-abc"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get after delete err=%v want ErrNotFound", err)
	}
	// Delete again: idempotent.
	if err := c.Delete(ctx, "chunk-abc"); err != nil {
		t.Fatalf("second Delete: %v", err)
	}
}

func TestWrongTokenAndValidation(t *testing.T) {
	ctx := context.Background()
	urls, _ := startNodes(t, 6, "secret")
	bad, err := New(urls, "wrong", 4, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := bad.Put(ctx, "x", strings.NewReader("hello")); err == nil {
		t.Fatal("Put with wrong token succeeded")
	}
	// Direct node request without token: 401.
	resp, err := http.Get(urls[0] + "/chunk/x.0")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no-token status %d want 401", resp.StatusCode)
	}
	// Validation.
	if _, err := New(urls[:3], "secret", 4, 2); err == nil {
		t.Fatal("New with fewer than k nodes succeeded")
	}
	if _, err := New(urls, "secret", 0, 2); err == nil {
		t.Fatal("New with k=0 succeeded")
	}
	good, _ := New(urls, "secret", 4, 2)
	if err := good.Put(ctx, "../evil", strings.NewReader("x")); !errors.Is(err, ErrInvalidID) {
		t.Fatalf("Put bad id err=%v", err)
	}
	if _, err := good.Get(ctx, "a/b"); !errors.Is(err, ErrInvalidID) {
		t.Fatalf("Get bad id err=%v", err)
	}
	// Empty and tiny chunks round-trip.
	for _, payload := range [][]byte{{}, {1}, []byte("hello cluster")} {
		if err := good.Put(ctx, "tiny", bytes.NewReader(payload)); err != nil {
			t.Fatalf("Put tiny: %v", err)
		}
		if got := getAll(t, good, "tiny"); !bytes.Equal(got, payload) {
			t.Fatalf("tiny round-trip %q != %q", got, payload)
		}
	}
}

func TestNodeChecksumRejected(t *testing.T) {
	urls, _ := startNodes(t, 1, "")
	req, _ := http.NewRequest(http.MethodPut, urls[0]+"/chunk/abc.0", strings.NewReader("data"))
	req.Header.Set("X-Chunk-Sha256", strings.Repeat("0", 64))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad checksum status %d want 400", resp.StatusCode)
	}
	// HEAD on missing: 404; traversal id: 400.
	resp, _ = http.Head(urls[0] + "/chunk/nope.0")
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("head missing %d want 404", resp.StatusCode)
	}
}

func BenchmarkPutGet1MB(b *testing.B) {
	urls := make([]string, 6)
	for i := range urls {
		srv := httptest.NewServer(NodeHandler(b.TempDir(), "secret"))
		defer srv.Close()
		urls[i] = srv.URL
	}
	c, err := New(urls, "secret", 4, 2)
	if err != nil {
		b.Fatal(err)
	}
	data := make([]byte, 1<<20)
	rand.Read(data)
	ctx := context.Background()
	b.Run("Put", func(b *testing.B) {
		b.SetBytes(int64(len(data)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := c.Put(ctx, "bench", bytes.NewReader(data)); err != nil {
				b.Fatal(err)
			}
		}
	})
	if err := c.Put(ctx, "bench", bytes.NewReader(data)); err != nil {
		b.Fatal(err)
	}
	b.Run("Get", func(b *testing.B) {
		b.SetBytes(int64(len(data)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			rc, err := c.Get(ctx, "bench")
			if err != nil {
				b.Fatal(err)
			}
			io.Copy(io.Discard, rc)
			rc.Close()
		}
	})
}

func TestExists(t *testing.T) {
	urls, nodes := startNodes(t, 6, "tok")
	c, err := New(urls, "tok", 4, 2)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if ok, err := c.Exists(ctx, "missing"); ok || err != nil {
		t.Fatalf("missing exists=%v err=%v", ok, err)
	}
	if err := c.Put(ctx, "chunk1", bytes.NewReader([]byte("hello cluster"))); err != nil {
		t.Fatal(err)
	}
	if ok, err := c.Exists(ctx, "chunk1"); !ok || err != nil {
		t.Fatalf("present exists=%v err=%v", ok, err)
	}
	// Still exists with 2 nodes down.
	nodes[0].srv.Close()
	nodes[1].srv.Close()
	if ok, err := c.Exists(ctx, "chunk1"); !ok || err != nil {
		t.Fatalf("exists with 2 down=%v err=%v", ok, err)
	}
	// All nodes down: error, not a false negative.
	for _, n := range nodes[2:] {
		n.srv.Close()
	}
	if _, err := c.Exists(ctx, "chunk1"); err == nil {
		t.Fatal("exists with all nodes down should error")
	}
	if _, err := c.Exists(ctx, "../bad"); err == nil {
		t.Fatal("invalid id should error")
	}
}

func TestShardLevelOpsAndPlacement(t *testing.T) {
	ctx := context.Background()
	urls, nodes := startNodes(t, 6, "secret")
	c, err := New(urls, "secret", 4, 2)
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Nodes(); len(got) != 6 || got[0] != urls[0] {
		t.Fatalf("Nodes() = %v", got)
	}
	data := make([]byte, 256<<10)
	rand.Read(data)
	if err := c.Put(ctx, "chunk-shards", bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	// Every shard is fetchable individually and lives on its placement node.
	for i := 0; i < 6; i++ {
		shard, err := c.GetShard(ctx, "chunk-shards", i)
		if err != nil {
			t.Fatalf("GetShard %d: %v", i, err)
		}
		if len(shard) == 0 {
			t.Fatalf("shard %d empty", i)
		}
		nodeIdx := PlacementShard("chunk-shards", i, len(urls))
		if _, err := os.Stat(filepath.Join(nodes[nodeIdx].dir, "chunk-shards."+string(rune('0'+i)))); err != nil {
			t.Fatalf("shard %d not on placement node %d: %v", i, nodeIdx, err)
		}
	}
	if Placement("chunk-shards", 6) != PlacementShard("chunk-shards", 0, 6) {
		t.Fatal("Placement != PlacementShard(...,0,...)")
	}
	// Move shard 0 to a second cluster via PutShard, delete from first.
	urls2, _ := startNodes(t, 6, "secret")
	c2, err := New(urls2, "secret", 4, 2)
	if err != nil {
		t.Fatal(err)
	}
	shard0, err := c.GetShard(ctx, "chunk-shards", 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := c2.PutShard(ctx, "chunk-shards", 0, shard0); err != nil {
		t.Fatal(err)
	}
	if got, err := c2.GetShard(ctx, "chunk-shards", 0); err != nil || !bytes.Equal(got, shard0) {
		t.Fatalf("moved shard mismatch err=%v", err)
	}
	if err := c.DeleteShard(ctx, "chunk-shards", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetShard(ctx, "chunk-shards", 0); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted shard err = %v, want ErrNotFound", err)
	}
	// Whole chunk still reconstructs from remaining 5 shards.
	if got := getAll(t, c, "chunk-shards"); !bytes.Equal(got, data) {
		t.Fatal("Get after shard delete mismatch")
	}
	// Validation.
	if _, err := c.GetShard(ctx, "chunk-shards", 6); err == nil {
		t.Fatal("GetShard index 6 should fail")
	}
	if err := c.PutShard(ctx, "bad/id", 0, shard0); !errors.Is(err, ErrInvalidID) {
		t.Fatalf("PutShard bad id err = %v", err)
	}
	if err := c.DeleteShard(ctx, "chunk-shards", -1); err == nil {
		t.Fatal("DeleteShard index -1 should fail")
	}
}
