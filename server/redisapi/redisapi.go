// Package redisapi serves a kv store over the Redis protocol (RESP2, and
// RESP3 after HELLO 3), so that redis-cli and Redis client libraries can use
// it: strings, expiry, hashes, sets, lists, sorted sets, pub/sub and
// MULTI/EXEC/WATCH.
//
// A server reachable from other machines must have a password; use TLS there
// too.
package redisapi

import (
	"bufio"
	"crypto/subtle"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oarkflow/cqlite/auditlog"
	"github.com/oarkflow/cqlite/auth"
	"github.com/oarkflow/cqlite/kv"
)

// Options configure a server.
type Options struct {
	// Password, when set, is required through AUTH or HELLO.
	Password string
	// TLS, when set, is used for every connection.
	TLS *tls.Config
	// MaxBulk bounds one argument (default 64 MiB).
	MaxBulk int

	// Authenticate, when set, replaces Password: AUTH and HELLO verify the
	// name and password with it. auth.Store provides one through
	//	func(u, p string) (auth.Principal, error) { return users.Authenticate(u, p, "") }
	// Accounts with a second factor cannot sign in this way.
	Authenticate func(user, password string) (auth.Principal, error)
	// Authorizer, when set, is asked about every command and key.
	Authorizer auth.Authorizer
	// Audit, when set, receives logins, refusals and changes. It is called
	// before the command runs.
	Audit func(auditlog.Event)
}

func (o Options) needsLogin() bool { return o.Password != "" || o.Authenticate != nil }

// Server serves one store.
type Server struct {
	db   *kv.DB
	opts Options

	mu       sync.Mutex
	listener net.Listener
	conns    map[net.Conn]bool
	closed   bool
	wg       sync.WaitGroup
	nextID   atomic.Int64
}

// New returns a server for db. The caller keeps ownership of db.
func New(db *kv.DB, opts Options) *Server {
	if opts.MaxBulk <= 0 {
		opts.MaxBulk = 64 << 20
	}
	return &Server{db: db, opts: opts, conns: map[net.Conn]bool{}}
}

// ListenAndServe listens on a TCP address and serves until Close. Without a
// password only loopback addresses are accepted.
func (s *Server) ListenAndServe(addr string) error {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.Serve(l)
}

// Serve accepts connections from l until Close.
func (s *Server) Serve(l net.Listener) error {
	if a, ok := l.Addr().(*net.TCPAddr); ok && !s.opts.needsLogin() && !a.IP.IsLoopback() {
		l.Close()
		return errors.New("redisapi: a password is required to listen beyond loopback")
	}
	if s.opts.TLS != nil {
		l = tls.NewListener(l, s.opts.TLS)
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return l.Close()
	}
	s.listener = l
	s.mu.Unlock()
	for {
		c, err := l.Accept()
		if err != nil {
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.closed {
				return nil
			}
			return err
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			c.Close()
			return nil
		}
		s.conns[c] = true
		s.wg.Add(1)
		s.mu.Unlock()
		go s.serve(c)
	}
}

// Close stops the server and its connections.
func (s *Server) Close() error {
	s.mu.Lock()
	s.closed = true
	var err error
	if s.listener != nil {
		err = s.listener.Close()
	}
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
	return err
}

// ---- protocol ----

type (
	simple    string   // +OK
	errReply  string   // -ERR ...
	nilBulk   struct{} // $-1
	nilArray  struct{} // *-1
	double    float64
	mapReply  []any // alternating keys and values
	pushReply []any
	noReply   struct{}
)

var ok = simple("OK")

func writeReply(w *bufio.Writer, v any, resp int) {
	switch x := v.(type) {
	case noReply:
	case simple:
		fmt.Fprintf(w, "+%s\r\n", string(x))
	case errReply:
		fmt.Fprintf(w, "-%s\r\n", strings.NewReplacer("\r", " ", "\n", " ").Replace(string(x)))
	case nilBulk:
		if resp == 3 {
			w.WriteString("_\r\n")
		} else {
			w.WriteString("$-1\r\n")
		}
	case nilArray:
		if resp == 3 {
			w.WriteString("_\r\n")
		} else {
			w.WriteString("*-1\r\n")
		}
	case []byte:
		if x == nil {
			writeReply(w, nilBulk{}, resp)
			return
		}
		writeBulk(w, x)
	case string:
		writeBulk(w, []byte(x))
	case int:
		fmt.Fprintf(w, ":%d\r\n", x)
	case int64:
		fmt.Fprintf(w, ":%d\r\n", x)
	case bool:
		if x {
			w.WriteString(":1\r\n")
		} else {
			w.WriteString(":0\r\n")
		}
	case double:
		if resp == 3 {
			fmt.Fprintf(w, ",%s\r\n", formatScore(float64(x)))
		} else {
			writeBulk(w, []byte(formatScore(float64(x))))
		}
	case []string:
		fmt.Fprintf(w, "*%d\r\n", len(x))
		for _, e := range x {
			writeBulk(w, []byte(e))
		}
	case [][]byte:
		fmt.Fprintf(w, "*%d\r\n", len(x))
		for _, e := range x {
			writeReply(w, e, resp)
		}
	case []any:
		fmt.Fprintf(w, "*%d\r\n", len(x))
		for _, e := range x {
			writeReply(w, e, resp)
		}
	case mapReply:
		if resp == 3 {
			fmt.Fprintf(w, "%%%d\r\n", len(x)/2)
		} else {
			fmt.Fprintf(w, "*%d\r\n", len(x))
		}
		for _, e := range x {
			writeReply(w, e, resp)
		}
	case pushReply:
		prefix := "*"
		if resp == 3 {
			prefix = ">"
		}
		fmt.Fprintf(w, "%s%d\r\n", prefix, len(x))
		for _, e := range x {
			writeReply(w, e, resp)
		}
	default:
		fmt.Fprintf(w, "-ERR internal: unexpected reply %T\r\n", v)
	}
}

func writeBulk(w *bufio.Writer, b []byte) {
	w.WriteByte('$')
	w.WriteString(strconv.Itoa(len(b)))
	w.WriteString("\r\n")
	w.Write(b)
	w.WriteString("\r\n")
}

func formatScore(f float64) string {
	s := strconv.FormatFloat(f, 'g', 17, 64)
	if short := strconv.FormatFloat(f, 'g', -1, 64); len(short) < len(s) {
		s = short
	}
	switch s {
	case "+Inf":
		return "inf"
	case "-Inf":
		return "-inf"
	}
	return s
}

var errProtocol = errors.New("redisapi: protocol error")

// maxArgs bounds the arguments of one command.
const maxArgs = 1 << 20

func readLine(r *bufio.Reader) (string, error) {
	// ReadSlice keeps a line within the buffer, so it cannot grow unbounded.
	line, err := r.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) {
			return "", errProtocol
		}
		return "", err
	}
	return strings.TrimRight(string(line), "\r\n"), nil
}

// readCommand reads an array of bulk strings, or an inline command. Before a
// client has authenticated its commands must be small.
func (s *Server) readCommand(r *bufio.Reader, authed bool) ([][]byte, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	if line == "" {
		return nil, nil
	}
	if line[0] != '*' {
		var out [][]byte
		for _, f := range strings.Fields(line) {
			out = append(out, []byte(f))
		}
		return out, nil
	}
	limit, args := s.opts.MaxBulk, maxArgs
	if !authed {
		limit, args = 4096, 16
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil || n > args {
		return nil, errProtocol
	}
	var out [][]byte
	for i := 0; i < n; i++ {
		head, err := readLine(r)
		if err != nil {
			return nil, err
		}
		if head == "" || head[0] != '$' {
			return nil, errProtocol
		}
		size, err := strconv.Atoi(head[1:])
		if err != nil || size < 0 || size > limit {
			return nil, errProtocol
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		out = append(out, buf[:size:size])
	}
	return out, nil
}

// ---- connections ----

type client struct {
	s      *Server
	id     int64
	conn   net.Conn
	resp   int
	authed bool
	name   string

	principal auth.Principal

	// out guards the writer, which pub/sub delivery shares.
	out sync.Mutex
	w   *bufio.Writer

	multi   bool
	queued  [][][]byte
	aborted bool
	guards  []*kv.KeyGuard

	sub      *kv.Subscription[kv.Message]
	channels map[string]bool
	patterns map[string]bool

	cursors    map[uint64]string // SCAN position by the cursor handed out
	nextCursor uint64
}

func (s *Server) serve(conn net.Conn) {
	c := &client{s: s, id: s.nextID.Add(1), conn: conn, resp: 2, authed: !s.opts.needsLogin(),
		w: bufio.NewWriterSize(conn, 16<<10), channels: map[string]bool{}, patterns: map[string]bool{},
		cursors: map[uint64]string{}}
	defer func() {
		c.unwatch()
		if c.sub != nil {
			c.sub.Close()
		}
		conn.Close()
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		s.wg.Done()
	}()
	r := bufio.NewReaderSize(conn, 64<<10)
	for {
		args, err := s.readCommand(r, c.authed)
		if err != nil {
			if errors.Is(err, errProtocol) {
				c.send(errReply("ERR Protocol error"))
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		name := strings.ToUpper(string(args[0]))
		if name == "QUIT" {
			c.send(ok)
			return
		}
		reply := c.dispatch(name, args[1:])
		c.out.Lock()
		writeReply(c.w, reply, c.resp)
		// Flush once no further pipelined command is already waiting.
		var werr error
		if r.Buffered() == 0 {
			werr = c.w.Flush()
		}
		c.out.Unlock()
		if werr != nil {
			return
		}
	}
}

func (c *client) send(v any) {
	c.out.Lock()
	defer c.out.Unlock()
	writeReply(c.w, v, c.resp)
	c.w.Flush()
}

func (c *client) dispatch(name string, a [][]byte) any {
	switch name {
	case "AUTH":
		return c.auth(a)
	case "HELLO":
		return c.hello(a)
	}
	if !c.authed {
		return errReply("NOAUTH Authentication required.")
	}
	if c.sub != nil && c.resp == 2 && len(c.channels)+len(c.patterns) > 0 {
		switch name {
		case "SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE", "PING":
		default:
			return errReply("ERR only (P)SUBSCRIBE, (P)UNSUBSCRIBE, PING and QUIT are allowed while subscribed")
		}
	}
	switch name {
	case "WATCH":
		if err := c.permit(name, a); err != nil {
			return errReply("NOPERM " + err.Error())
		}
	}
	switch name {
	case "MULTI":
		if c.multi {
			return errReply("ERR MULTI calls can not be nested")
		}
		c.multi, c.queued, c.aborted = true, nil, false
		return ok
	case "DISCARD":
		if !c.multi {
			return errReply("ERR DISCARD without MULTI")
		}
		c.multi, c.queued = false, nil
		c.unwatch()
		return ok
	case "EXEC":
		return c.exec()
	case "WATCH":
		if c.multi {
			return errReply("ERR WATCH inside MULTI is not allowed")
		}
		if len(a) == 0 {
			return wrongArgs(name)
		}
		c.guards = append(c.guards, c.s.db.Guard(strs(a)...))
		return ok
	case "UNWATCH":
		c.unwatch()
		return ok
	}
	cmd, known := commands[name]
	if !known {
		if c.multi {
			c.aborted = true
		}
		return errReply("ERR unknown command '" + name + "'")
	}
	if len(a) < cmd.min || cmd.max >= 0 && len(a) > cmd.max {
		if c.multi {
			c.aborted = true
		}
		return wrongArgs(name)
	}
	if err := c.permit(name, a); err != nil {
		if c.multi {
			c.aborted = true
		}
		return errReply("NOPERM " + err.Error())
	}
	if c.multi {
		if cmd.run == nil {
			c.aborted = true
			return errReply("ERR " + name + " is not allowed in a transaction")
		}
		c.queued = append(c.queued, append([][]byte{[]byte(name)}, a...))
		return simple("QUEUED")
	}
	if cmd.direct != nil {
		return cmd.direct(c, a)
	}
	var reply any
	run := func(t *kv.Tx) (err error) {
		reply, err = cmd.run(t, a)
		return err
	}
	var err error
	if cmd.write {
		err = c.s.db.Update(writtenKeys(name, a), run)
	} else {
		err = c.s.db.View(run)
	}
	if err != nil {
		return replyError(err)
	}
	return reply
}

// writtenKeys lists the keys a write command changes: its first argument,
// except for the commands that take several.
func writtenKeys(name string, a [][]byte) []string {
	switch name {
	case "DEL":
		return strs(a)
	case "MSET":
		var keys []string
		for i := 0; i < len(a); i += 2 {
			keys = append(keys, string(a[i]))
		}
		return keys
	}
	return []string{string(a[0])}
}

// exec runs the queued commands as one transaction: all of their writes are
// applied together. A command that fails reports its error in its own slot.
func (c *client) exec() any {
	if !c.multi {
		return errReply("ERR EXEC without MULTI")
	}
	queued, aborted := c.queued, c.aborted
	c.multi, c.queued = false, nil
	defer c.unwatch()
	if aborted {
		return errReply("EXECABORT Transaction discarded because of previous errors.")
	}
	replies := make([]any, len(queued))
	dirty := false
	err := c.s.db.Atomic(func(t *kv.Tx) error {
		// Checked here, with every other writer held off.
		for _, g := range c.guards {
			if g.Dirty() {
				dirty = true
				return nil
			}
		}
		for i, q := range queued {
			reply, err := commands[string(q[0])].run(t, q[1:])
			if err != nil {
				reply = replyError(err)
			}
			replies[i] = reply
		}
		return nil
	})
	if err != nil {
		return replyError(err)
	}
	if dirty {
		return nilArray{}
	}
	return replies
}

func (c *client) unwatch() {
	for _, g := range c.guards {
		g.Close()
	}
	c.guards = nil
}

func (c *client) auth(a [][]byte) any {
	if len(a) < 1 || len(a) > 2 {
		return wrongArgs("AUTH")
	}
	if !c.s.opts.needsLogin() {
		return errReply("ERR Client sent AUTH, but no password is set")
	}
	// AUTH password, or AUTH default password.
	user := "default"
	if len(a) == 2 {
		user = string(a[0])
	}
	if !c.checkPassword(user, a[len(a)-1]) {
		return errReply("WRONGPASS invalid username-password pair or user is disabled.")
	}
	return ok
}

func (c *client) checkPassword(user string, password []byte) bool {
	if c.s.opts.Authenticate != nil {
		return c.login(user, string(password))
	}
	match := subtle.ConstantTimeCompare(password, []byte(c.s.opts.Password)) == 1
	if match && user == "default" {
		c.authed = true
		return true
	}
	time.Sleep(100 * time.Millisecond) // slow down guessing
	return false
}

func (c *client) hello(a [][]byte) any {
	proto := c.resp
	if len(a) > 0 {
		v, err := strconv.Atoi(string(a[0]))
		if err != nil || v != 2 && v != 3 {
			return errReply("NOPROTO unsupported protocol version")
		}
		proto, a = v, a[1:]
	}
	for len(a) > 0 {
		switch strings.ToUpper(string(a[0])) {
		case "AUTH":
			if len(a) < 3 {
				return errReply("ERR syntax error")
			}
			if !c.s.opts.needsLogin() || !c.checkPassword(string(a[1]), a[2]) {
				return errReply("WRONGPASS invalid username-password pair or user is disabled.")
			}
			a = a[3:]
		case "SETNAME":
			if len(a) < 2 {
				return errReply("ERR syntax error")
			}
			c.name, a = string(a[1]), a[2:]
		default:
			return errReply("ERR syntax error")
		}
	}
	if !c.authed {
		return errReply("NOAUTH HELLO must be called with the client already authenticated, or with AUTH")
	}
	c.out.Lock()
	c.resp = proto
	c.out.Unlock()
	return mapReply{"server", "cqlite", "version", "7.0.0", "proto", proto, "id", c.id,
		"mode", "standalone", "role", "master", "modules", []any{}}
}

func wrongArgs(name string) errReply {
	return errReply("ERR wrong number of arguments for '" + strings.ToLower(name) + "' command")
}

func replyError(err error) errReply {
	var e redisError
	switch {
	case errors.As(err, &e):
		return errReply(e)
	case errors.Is(err, kv.ErrWrongType):
		return "WRONGTYPE Operation against a key holding the wrong kind of value"
	case errors.Is(err, kv.ErrNotNumber):
		return "ERR value is not an integer or out of range"
	case errors.Is(err, kv.ErrNotFound):
		return "ERR no such key"
	}
	return errReply("ERR " + err.Error())
}

func strs(a [][]byte) []string {
	out := make([]string, len(a))
	for i, v := range a {
		out[i] = string(v)
	}
	return out
}
