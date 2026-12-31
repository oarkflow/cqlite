package redisapi

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/oarkflow/cqlite/kv"
)

type conn struct {
	t *testing.T
	c net.Conn
	r *bufio.Reader
}

func start(t *testing.T, opts Options) func() *conn {
	t.Helper()
	db, err := kv.Open(t.TempDir(), kv.Options{})
	if err != nil {
		t.Fatal(err)
	}
	s := New(db, opts)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go s.Serve(l)
	t.Cleanup(func() { s.Close(); db.Close() })
	return func() *conn {
		c, err := net.Dial("tcp", l.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		c.SetDeadline(time.Now().Add(10 * time.Second))
		t.Cleanup(func() { c.Close() })
		return &conn{t, c, bufio.NewReader(c)}
	}
}

func (c *conn) send(args ...string) {
	fmt.Fprintf(c.c, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(c.c, "$%d\r\n%s\r\n", len(a), a)
	}
}

// read returns a reply in a compact form: arrays in brackets, nil as "nil".
func (c *conn) read() string {
	c.t.Helper()
	line, err := c.r.ReadString('\n')
	if err != nil {
		c.t.Fatal(err)
	}
	line = strings.TrimRight(line, "\r\n")
	switch line[0] {
	case '+', ':', ',':
		return line[1:]
	case '-':
		return line
	case '_':
		return "nil"
	case '$':
		n, _ := strconv.Atoi(line[1:])
		if n < 0 {
			return "nil"
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(c.r, buf); err != nil {
			c.t.Fatal(err)
		}
		return string(buf[:n])
	case '*', '>', '%':
		n, _ := strconv.Atoi(line[1:])
		if n < 0 {
			return "nil"
		}
		if line[0] == '%' {
			n *= 2
		}
		out := make([]string, n)
		for i := range out {
			out[i] = c.read()
		}
		return "[" + strings.Join(out, " ") + "]"
	}
	c.t.Fatalf("bad reply %q", line)
	return ""
}

func (c *conn) want(want string, args ...string) {
	c.t.Helper()
	c.send(args...)
	if got := c.read(); got != want {
		c.t.Errorf("%v = %q, want %q", args, got, want)
	}
}

func TestCommands(t *testing.T) {
	c := start(t, Options{})()
	c.want("PONG", "PING")
	c.want("OK", "SET", "a", "1")
	c.want("1", "GET", "a")
	c.want("nil", "GET", "none")
	c.want("nil", "SET", "a", "2", "NX")
	c.want("2", "INCR", "a")
	c.want("12", "INCRBY", "a", "10")
	c.want("-1", "TTL", "a")
	c.want("-2", "TTL", "none")
	c.want("1", "EXPIRE", "a", "100")
	c.want("100", "TTL", "a")
	c.want("OK", "MSET", "x", "1", "y", "2")
	c.want("[1 2 nil]", "MGET", "x", "y", "z")

	c.want("2", "HSET", "h", "f", "v", "g", "w")
	c.want("v", "HGET", "h", "f")
	c.want("[f v g w]", "HGETALL", "h")
	c.want("-WRONGTYPE Operation against a key holding the wrong kind of value", "GET", "h")
	c.want("hash", "TYPE", "h")

	c.want("2", "SADD", "s1", "a", "b")
	c.want("2", "SADD", "s2", "b", "c")
	c.want("[b]", "SINTER", "s1", "s2")

	c.want("3", "RPUSH", "l", "1", "2", "3")
	c.want("[1 2 3]", "LRANGE", "l", "0", "-1")
	c.want("1", "LPOP", "l")
	c.want("[l 3]", "BRPOP", "l", "1")
	c.want("nil", "BLPOP", "empty", "0.05")

	c.want("3", "ZADD", "z", "3", "c", "1", "a", "2", "b")
	c.want("[a 1 b 2 c 3]", "ZRANGE", "z", "0", "-1", "WITHSCORES")
	c.want("[c b]", "ZREVRANGE", "z", "0", "1")
	c.want("[b c]", "ZRANGEBYSCORE", "z", "(1", "+inf")
	c.want("1", "ZRANK", "z", "b")

	c.want("OK", "JSON.SET", "doc", "a.b", "[1,2]")
	c.want("2", "JSON.GET", "doc", "a.b.1")
	c.want("1", "JSON.DEL", "doc", "a.b.0")
	c.want(`{"a":{"b":[2]}}`, "JSON.GET", "doc")

	c.want("1", "DEL", "x")
	c.want("0", "EXISTS", "x")
	c.send("SCAN", "0", "COUNT", "3")
	if got := c.read(); !strings.HasPrefix(got, "[1 [") {
		t.Errorf("SCAN = %q", got)
	}
	c.send("SCAN", "1", "COUNT", "100")
	if got := c.read(); !strings.HasPrefix(got, "[0 [") {
		t.Errorf("SCAN = %q", got)
	}
	c.want("OK", "FLUSHDB")
	c.want("0", "DBSIZE")
}

func TestTransactionsAndWatch(t *testing.T) {
	dial := start(t, Options{})
	a, b := dial(), dial()
	a.want("OK", "MULTI")
	a.want("QUEUED", "SET", "k", "1")
	a.want("QUEUED", "INCR", "k")
	a.want("QUEUED", "HGET", "k", "f")
	b.want("nil", "GET", "k")
	a.want("[OK 2 -WRONGTYPE Operation against a key holding the wrong kind of value]", "EXEC")
	b.want("2", "GET", "k")

	a.want("OK", "WATCH", "k")
	b.want("OK", "SET", "k", "9")
	a.want("OK", "MULTI")
	a.want("QUEUED", "SET", "k", "lost")
	a.want("nil", "EXEC")
	a.want("9", "GET", "k")

	a.want("OK", "MULTI")
	a.want("-ERR unknown command 'NOPE'", "NOPE")
	a.want("-EXECABORT Transaction discarded because of previous errors.", "EXEC")
}

func TestPubSubAndAuth(t *testing.T) {
	dial := start(t, Options{Password: "pw"})
	a, b := dial(), dial()
	a.want("-NOAUTH Authentication required.", "GET", "k")
	a.want("-WRONGPASS invalid username-password pair or user is disabled.", "AUTH", "no")
	a.want("OK", "AUTH", "pw")
	b.send("HELLO", "3", "AUTH", "default", "pw")
	if got := b.read(); !strings.Contains(got, "proto 3") {
		t.Fatalf("HELLO = %q", got)
	}
	b.want("[subscribe news 1]", "SUBSCRIBE", "news")
	a.want("1", "PUBLISH", "news", "hi")
	if got := b.read(); got != "[message news hi]" {
		t.Fatalf("delivery = %q", got)
	}
}

func TestRefusesOpenListener(t *testing.T) {
	db, err := kv.Open(t.TempDir(), kv.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := New(db, Options{}).ListenAndServe("0.0.0.0:0"); err == nil {
		t.Fatal("listened beyond loopback without a password")
	}
}
