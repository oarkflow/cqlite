package binaryproto

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	cqlite "github.com/oarkflow/cqlite"
)

func startServer(t *testing.T, token string) (string, context.CancelFunc) {
	t.Helper()
	db, err := cqlite.Open(t.TempDir(), cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	srv := &Server{DB: db, Token: token}
	go srv.Serve(ctx, ln)
	t.Cleanup(cancel)
	return ln.Addr().String(), cancel
}

func TestBinaryProtoEndToEnd(t *testing.T) {
	addr, _ := startServer(t, "s3cret")
	ctx := context.Background()

	if _, err := Dial(addr, "wrong"); err == nil {
		t.Fatal("expected auth failure with wrong token")
	}
	c, err := Dial(addr, "s3cret")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	if err := c.Ping(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}
	if _, err := c.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, score REAL, data BLOB, ok INTEGER)`); err != nil {
		t.Fatal(err)
	}
	res, err := c.Exec(ctx, `INSERT INTO t VALUES (?, ?, ?, ?, ?)`, int64(1), "alice", 9.5, []byte{1, 2, 3}, true)
	if err != nil {
		t.Fatal(err)
	}
	if res.RowsAffected != 1 {
		t.Fatalf("rows affected = %d, want 1", res.RowsAffected)
	}
	rs, err := c.Query(ctx, `SELECT id, name, score, data, ok FROM t WHERE id = ?`, int64(1))
	if err != nil {
		t.Fatal(err)
	}
	if len(rs.Columns) != 5 || len(rs.Rows) != 1 {
		t.Fatalf("columns=%v rows=%v", rs.Columns, rs.Rows)
	}
	row := rs.Rows[0]
	if row[0] != int64(1) || row[1] != "alice" || row[2] != 9.5 {
		t.Fatalf("unexpected row %v", row)
	}
	if blob, ok := row[3].([]byte); !ok || len(blob) != 3 || blob[2] != 3 {
		t.Fatalf("unexpected blob %v", row[3])
	}
	if _, err := c.Query(ctx, `SELECT * FROM missing_table`); err == nil {
		t.Fatal("expected error for missing table")
	}
	// Connection still usable after an error.
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("ping after error: %v", err)
	}
}

func TestBinaryProtoPipeliningAndChunks(t *testing.T) {
	addr, _ := startServer(t, "")
	c, err := Dial(addr, "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rs, err := c.Query(ctx, `SELECT ? + 1`, int64(i))
			if err != nil {
				errs <- err
				return
			}
			if len(rs.Rows) != 1 || rs.Rows[0][0] != int64(i+1) {
				errs <- fmt.Errorf("worker %d got %v", i, rs.Rows)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	// > rowsPerChunk rows must arrive across multiple Rows frames.
	rs, err := c.Query(ctx, `WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 600) SELECT x FROM c`)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs.Rows) != 600 || rs.Rows[599][0] != int64(600) {
		t.Fatalf("chunked rows = %d, last = %v", len(rs.Rows), rs.Rows[len(rs.Rows)-1])
	}
}
