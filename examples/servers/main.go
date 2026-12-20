// Servers: one database, three front doors.
//
// Scenario: the same database is reachable by a web client (HTTP JSON), a
// high-throughput service (a compact binary protocol with pipelining) and any
// PostgreSQL client or tool (the Postgres wire protocol). Each is protected by
// a token. They all run in-process on ephemeral loopback ports here; this is
// exactly what the cqlited server binary runs.
//
// Shows:    the HTTP API, the native binary protocol (pipelined requests), the
//
//	PostgreSQL simple-query protocol, token authentication.
//
// Run:      go run ./examples/servers
// Expect:   a block per protocol with the rows it returned, a 401 when the
//
//	token is missing and a rejected bad token.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"time"

	db "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/server/binaryproto"
	"github.com/oarkflow/cqlite/server/httpapi"
	"github.com/oarkflow/cqlite/server/postgres"
)

const token = "demo-token"

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	d, err := db.Open(":memory:", db.Options{})
	check(err)
	defer d.Close()
	_, err = d.Exec(ctx, `CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT)`)
	check(err)

	httpAddr := serve(ctx, func(ln net.Listener) error {
		return (&httpapi.Server{DB: d, Token: token}).Serve(ctx, ln)
	})
	binAddr := serve(ctx, func(ln net.Listener) error {
		return (&binaryproto.Server{DB: d, Token: token}).Serve(ctx, ln)
	})
	pgAddr := serve(ctx, func(ln net.Listener) error {
		return (&postgres.Server{DB: d, Token: token}).Serve(ctx, ln)
	})

	httpDemo(httpAddr)
	binaryDemo(ctx, binAddr)
	postgresDemo(pgAddr)

	// All three protocols see the same data.
	rows, err := d.Query(ctx, `SELECT k, v FROM kv ORDER BY k`)
	check(err)
	fmt.Println("\nfinal contents of kv:")
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		fmt.Printf("  %v = %v\n", r[0], r[1])
	}
}

// serve opens an ephemeral listener, runs fn in the background and returns
// the address once the listener is up.
func serve(ctx context.Context, fn func(net.Listener) error) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	go func() {
		if err := fn(ln); err != nil && ctx.Err() == nil {
			log.Println("server:", err)
		}
	}()
	return ln.Addr().String()
}

// ---- HTTP JSON API -------------------------------------------------------

func httpDemo(addr string) {
	fmt.Println("== HTTP ==", addr)
	post := func(path string, body any) string {
		b, _ := json.Marshal(body)
		req, _ := http.NewRequest("POST", "http://"+addr+path, bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		check(err)
		defer resp.Body.Close()
		out, _ := io.ReadAll(resp.Body)
		return strings.TrimSpace(string(out))
	}
	fmt.Println("exec :", post("/exec", map[string]any{"sql": `INSERT INTO kv VALUES (?, ?)`, "args": []any{"http", "hello"}}))
	fmt.Println("query:", post("/query", map[string]any{"sql": `SELECT * FROM kv`}))

	resp, err := http.Get("http://" + addr + "/health")
	check(err)
	resp.Body.Close()
	fmt.Println("health (no token):", resp.StatusCode)

	resp, err = http.Post("http://"+addr+"/query", "application/json", strings.NewReader(`{"sql":"SELECT 1"}`))
	check(err)
	resp.Body.Close()
	fmt.Println("query without token:", resp.StatusCode)
}

// ---- Native binary protocol ---------------------------------------------

func binaryDemo(ctx context.Context, addr string) {
	fmt.Println("\n== binary ==", addr)
	c, err := binaryproto.Dial(addr, token)
	check(err)
	defer c.Close()
	check(c.Ping(ctx))

	res, err := c.Exec(ctx, `INSERT INTO kv VALUES (?, ?)`, "binary", "world")
	check(err)
	fmt.Println("rows affected:", res.RowsAffected)

	// The protocol is pipelined: concurrent requests share one connection.
	done := make(chan string, 4)
	for i := 0; i < 4; i++ {
		go func(i int) {
			rs, err := c.Query(ctx, `SELECT count(*) + ? FROM kv`, int64(i))
			if err != nil {
				done <- err.Error()
				return
			}
			done <- fmt.Sprint(rs.Rows[0][0])
		}(i)
	}
	for i := 0; i < 4; i++ {
		fmt.Println("pipelined result:", <-done)
	}
	_, err = binaryproto.Dial(addr, "wrong-token")
	fmt.Println("bad token rejected:", err != nil)
}

// ---- PostgreSQL wire (minimal hand-rolled client) ------------------------

func postgresDemo(addr string) {
	fmt.Println("\n== postgres ==", addr, "(psql -h 127.0.0.1 works too)")
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	check(err)
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(10 * time.Second))
	r := bufio.NewReader(conn)

	// StartupMessage: protocol 3.0, user/database.
	params := []byte("user\x00demo\x00database\x00demo\x00\x00")
	hdr := make([]byte, 8)
	binary.BigEndian.PutUint32(hdr[0:], uint32(8+len(params)))
	binary.BigEndian.PutUint32(hdr[4:], 196608)
	conn.Write(append(hdr, params...))

	typ, payload := readMsg(r)
	if typ == 'R' && binary.BigEndian.Uint32(payload) == 3 { // cleartext password
		send(conn, 'p', append([]byte(token), 0))
		typ, payload = readMsg(r)
	}
	if typ != 'R' || binary.BigEndian.Uint32(payload) != 0 {
		log.Fatalf("auth failed: %c %q", typ, payload)
	}
	for typ != 'Z' { // drain ParameterStatus / BackendKeyData until ReadyForQuery
		typ, _ = readMsg(r)
	}

	for _, q := range []string{
		`INSERT INTO kv VALUES ('postgres', 'wire')`,
		`SELECT k, v FROM kv WHERE k = 'postgres'`,
	} {
		send(conn, 'Q', append([]byte(q), 0))
		for {
			typ, payload = readMsg(r)
			switch typ {
			case 'D': // DataRow
				fmt.Println("  DataRow:", parseDataRow(payload))
			case 'C':
				fmt.Printf("  %s -> %s\n", strings.Fields(q)[0], strings.TrimRight(string(payload), "\x00"))
			case 'E':
				log.Fatalf("server error: %q", payload)
			}
			if typ == 'Z' {
				break
			}
		}
	}
	send(conn, 'X', nil)
}

func readMsg(r *bufio.Reader) (byte, []byte) {
	typ, err := r.ReadByte()
	check(err)
	var l [4]byte
	_, err = io.ReadFull(r, l[:])
	check(err)
	p := make([]byte, int(binary.BigEndian.Uint32(l[:]))-4)
	_, err = io.ReadFull(r, p)
	check(err)
	return typ, p
}

func send(w io.Writer, typ byte, payload []byte) {
	h := make([]byte, 5)
	h[0] = typ
	binary.BigEndian.PutUint32(h[1:], uint32(len(payload)+4))
	_, err := w.Write(append(h, payload...))
	check(err)
}

func parseDataRow(p []byte) []string {
	n := int(binary.BigEndian.Uint16(p))
	p = p[2:]
	var out []string
	for i := 0; i < n; i++ {
		l := int32(binary.BigEndian.Uint32(p))
		p = p[4:]
		if l < 0 {
			out = append(out, "NULL")
			continue
		}
		out = append(out, string(p[:l]))
		p = p[l:]
	}
	return out
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
