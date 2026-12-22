// Package binaryproto implements cQlite's native binary wire protocol:
// length-prefixed, CRC32-checked frames over TCP with request-ID pipelining
// (many concurrent calls multiplexed on one connection).
//
// Frame layout (16-byte header, big-endian):
//
//	magic "CQ" | version(1) | type(1) | requestID(4) | payloadLen(4) | crc32(4) | payload
//
// The CRC32 (IEEE) covers version..payloadLen plus the payload.
// Values inside payloads are type-tagged: null, int64, float64, text, blob, bool.
package binaryproto

import (
	"bufio"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/sambandha"
)

const (
	Version         = 1
	DefaultMaxFrame = 16 << 20
	headerSize      = 16
	rowsPerChunk    = 256
)

type MsgType byte

const (
	MsgAuth   MsgType = 1
	MsgQuery  MsgType = 2
	MsgExec   MsgType = 3
	MsgPing   MsgType = 4
	MsgResult MsgType = 5
	MsgError  MsgType = 6
	MsgRows   MsgType = 7
	MsgAck    MsgType = 8
	// MsgSambandha carries a JSON sambandha.Request; the reply is MsgSambandhaResult
	// (a JSON sambandha.Result) or MsgError. Servers without a Sambandha database
	// answer with an error.
	MsgSambandha       MsgType = 9
	MsgSambandhaResult MsgType = 10
)

var ErrClosed = errors.New("binaryproto: connection closed")

type frame struct {
	typ     MsgType
	id      uint32
	payload []byte
}

func writeFrame(w io.Writer, f frame) error {
	var hdr [headerSize]byte
	hdr[0], hdr[1] = 'C', 'Q'
	hdr[2] = Version
	hdr[3] = byte(f.typ)
	binary.BigEndian.PutUint32(hdr[4:8], f.id)
	binary.BigEndian.PutUint32(hdr[8:12], uint32(len(f.payload)))
	crc := crc32.NewIEEE()
	crc.Write(hdr[2:12])
	crc.Write(f.payload)
	binary.BigEndian.PutUint32(hdr[12:16], crc.Sum32())
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(f.payload) > 0 {
		_, err := w.Write(f.payload)
		return err
	}
	return nil
}

func readFrame(r io.Reader, maxFrame int) (frame, error) {
	var hdr [headerSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return frame{}, err
	}
	if hdr[0] != 'C' || hdr[1] != 'Q' {
		return frame{}, errors.New("binaryproto: bad magic")
	}
	if hdr[2] != Version {
		return frame{}, fmt.Errorf("binaryproto: unsupported version %d", hdr[2])
	}
	n := binary.BigEndian.Uint32(hdr[8:12])
	if maxFrame > 0 && int64(n) > int64(maxFrame) {
		return frame{}, fmt.Errorf("binaryproto: frame too large (%d bytes)", n)
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		return frame{}, err
	}
	crc := crc32.NewIEEE()
	crc.Write(hdr[2:12])
	crc.Write(payload)
	if crc.Sum32() != binary.BigEndian.Uint32(hdr[12:16]) {
		return frame{}, errors.New("binaryproto: CRC mismatch")
	}
	return frame{typ: MsgType(hdr[3]), id: binary.BigEndian.Uint32(hdr[4:8]), payload: payload}, nil
}

// ---- value codec ----

const (
	tagNull byte = iota
	tagInt
	tagFloat
	tagText
	tagBlob
	tagBool
	tagNamed // a named argument: name, then its value
)

func appendUvarint(b []byte, v uint64) []byte {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], v)
	return append(b, tmp[:n]...)
}

func appendString(b []byte, s string) []byte {
	b = appendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func appendValue(b []byte, v any) ([]byte, error) {
	switch x := v.(type) {
	case nil:
		return append(b, tagNull), nil
	case bool:
		if x {
			return append(b, tagBool, 1), nil
		}
		return append(b, tagBool, 0), nil
	case int:
		return appendInt(b, int64(x)), nil
	case int8:
		return appendInt(b, int64(x)), nil
	case int16:
		return appendInt(b, int64(x)), nil
	case int32:
		return appendInt(b, int64(x)), nil
	case int64:
		return appendInt(b, x), nil
	case uint:
		return appendUint(b, uint64(x))
	case uint8:
		return appendInt(b, int64(x)), nil
	case uint16:
		return appendInt(b, int64(x)), nil
	case uint32:
		return appendInt(b, int64(x)), nil
	case uint64:
		return appendUint(b, x)
	case float32:
		return appendFloat(b, float64(x)), nil
	case float64:
		return appendFloat(b, x), nil
	case string:
		return appendString(append(b, tagText), x), nil
	case []byte:
		if x == nil {
			return append(b, tagNull), nil
		}
		b = appendUvarint(append(b, tagBlob), uint64(len(x)))
		return append(b, x...), nil
	case time.Time:
		return appendString(append(b, tagText), x.Format(time.RFC3339Nano)), nil
	case cqlite.NamedArg:
		return appendValue(appendString(append(b, tagNamed), x.Name), x.Value)
	case sql.NamedArg:
		return appendValue(appendString(append(b, tagNamed), x.Name), x.Value)
	default:
		return nil, fmt.Errorf("binaryproto: unsupported value type %T", v)
	}
}

func appendInt(b []byte, v int64) []byte {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutVarint(tmp[:], v)
	return append(append(b, tagInt), tmp[:n]...)
}

func appendUint(b []byte, v uint64) ([]byte, error) {
	if v > math.MaxInt64 {
		return nil, errors.New("binaryproto: uint64 exceeds int64 range")
	}
	return appendInt(b, int64(v)), nil
}

func appendFloat(b []byte, v float64) []byte {
	var tmp [8]byte
	binary.BigEndian.PutUint64(tmp[:], math.Float64bits(v))
	return append(append(b, tagFloat), tmp[:]...)
}

type decoder struct {
	buf []byte
	err error
}

func (d *decoder) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.buf)
	if n <= 0 {
		d.err = errors.New("binaryproto: truncated varint")
		return 0
	}
	d.buf = d.buf[n:]
	return v
}

func (d *decoder) bytes() []byte {
	n := d.uvarint()
	if d.err != nil {
		return nil
	}
	if n > uint64(len(d.buf)) {
		d.err = errors.New("binaryproto: truncated bytes")
		return nil
	}
	out := d.buf[:n]
	d.buf = d.buf[n:]
	return out
}

func (d *decoder) str() string { return string(d.bytes()) }

func (d *decoder) value() any {
	if d.err != nil || len(d.buf) == 0 {
		if d.err == nil {
			d.err = errors.New("binaryproto: truncated value")
		}
		return nil
	}
	tag := d.buf[0]
	d.buf = d.buf[1:]
	switch tag {
	case tagNull:
		return nil
	case tagBool:
		if len(d.buf) < 1 {
			d.err = errors.New("binaryproto: truncated bool")
			return nil
		}
		v := d.buf[0] != 0
		d.buf = d.buf[1:]
		return v
	case tagInt:
		v, n := binary.Varint(d.buf)
		if n <= 0 {
			d.err = errors.New("binaryproto: truncated int")
			return nil
		}
		d.buf = d.buf[n:]
		return v
	case tagFloat:
		if len(d.buf) < 8 {
			d.err = errors.New("binaryproto: truncated float")
			return nil
		}
		v := math.Float64frombits(binary.BigEndian.Uint64(d.buf[:8]))
		d.buf = d.buf[8:]
		return v
	case tagText:
		return d.str()
	case tagBlob:
		return append([]byte(nil), d.bytes()...)
	case tagNamed:
		name := d.str()
		return cqlite.NamedArg{Name: name, Value: d.value()}
	default:
		d.err = fmt.Errorf("binaryproto: unknown value tag %d", tag)
		return nil
	}
}

func encodeRequest(sql string, args []any) ([]byte, error) {
	b := appendString(nil, sql)
	b = appendUvarint(b, uint64(len(args)))
	for _, a := range args {
		var err error
		if b, err = appendValue(b, a); err != nil {
			return nil, err
		}
	}
	return b, nil
}

func decodeRequest(payload []byte) (string, []any, error) {
	d := &decoder{buf: payload}
	sql := d.str()
	n := d.uvarint()
	if d.err != nil {
		return "", nil, d.err
	}
	if n > 1<<20 {
		return "", nil, errors.New("binaryproto: too many arguments")
	}
	args := make([]any, 0, n)
	for i := uint64(0); i < n; i++ {
		args = append(args, d.value())
	}
	return sql, args, d.err
}

func encodeResult(rowsAffected, lastInsertID int64) []byte {
	b := appendInt(nil, rowsAffected)[1:] // strip tag
	return append(b, appendInt(nil, lastInsertID)[1:]...)
}

func decodeResult(payload []byte) (int64, int64, error) {
	d := &decoder{buf: append([]byte{tagInt}, payload...)}
	ra, _ := d.value().(int64)
	// second varint follows raw
	v, n := binary.Varint(d.buf)
	if d.err != nil || n <= 0 {
		return 0, 0, errors.New("binaryproto: malformed result")
	}
	return ra, v, nil
}

// ResultSet is a materialized query result returned by Client.Query.
type ResultSet struct {
	Columns []string
	Rows    [][]any
}

// ExecResult mirrors cqlite.Result.
type ExecResult struct {
	RowsAffected int64
	LastInsertID int64
}

// ---- server ----

type Server struct {
	DB           *cqlite.DB
	Addr         string
	Token        string // if set, clients must authenticate with this token
	TLSConfig    *tls.Config
	MaxFrameSize int // 0 = DefaultMaxFrame
	// Sambandha, when set, answers MsgSambandha requests. It should be opened with
	// AttachSource(DB) so ADOPT TABLE and plain SQL on adopted tables work.
	Sambandha *sambandha.DB
}

func (s *Server) maxFrame() int {
	if s.MaxFrameSize > 0 {
		return s.MaxFrameSize
	}
	return DefaultMaxFrame
}

// ListenAndServe listens on s.Addr and serves until ctx is cancelled.
func (s *Server) ListenAndServe(ctx context.Context) error {
	if s.DB == nil {
		return errors.New("binaryproto: DB is required")
	}
	addr := s.Addr
	if addr == "" {
		addr = "127.0.0.1:7432"
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.Serve(ctx, ln)
}

// Serve serves on ln until ctx is cancelled, then closes the listener and
// all live connections and waits for their handlers to finish. When TLSConfig
// is set, ln is wrapped in TLS here, so both ListenAndServe and a caller's own
// listener are encrypted (pass a plain listener, not an already-TLS one).
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	if s.TLSConfig != nil {
		ln = tls.NewListener(ln, s.TLSConfig)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	conns := map[net.Conn]struct{}{}
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			ln.Close()
			mu.Lock()
			for c := range conns {
				c.Close()
			}
			mu.Unlock()
		case <-done:
		}
	}()
	defer close(done)
	for {
		conn, err := ln.Accept()
		if err != nil {
			wg.Wait()
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		mu.Lock()
		conns[conn] = struct{}{}
		mu.Unlock()
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				mu.Lock()
				delete(conns, conn)
				mu.Unlock()
				conn.Close()
			}()
			s.handleConn(ctx, conn)
		}()
	}
}

func tokenEqual(want, got string) bool {
	wh := sha256.Sum256([]byte(want))
	gh := sha256.Sum256([]byte(got))
	return subtle.ConstantTimeCompare(wh[:], gh[:]) == 1
}

func (s *Server) handleConn(ctx context.Context, conn net.Conn) {
	r := bufio.NewReader(conn)
	var writeMu sync.Mutex
	send := func(f frame) {
		writeMu.Lock()
		writeFrame(conn, f)
		writeMu.Unlock()
	}
	sendErr := func(id uint32, err error) {
		send(frame{typ: MsgError, id: id, payload: appendString(nil, err.Error())})
	}
	var authed atomic.Bool
	if s.Token == "" {
		authed.Store(true)
	}
	var reqWG sync.WaitGroup
	defer reqWG.Wait()
	for {
		f, err := readFrame(r, s.maxFrame())
		if err != nil {
			return
		}
		switch f.typ {
		case MsgAuth:
			d := &decoder{buf: f.payload}
			tok := d.str()
			if d.err != nil || (s.Token != "" && !tokenEqual(s.Token, tok)) {
				sendErr(f.id, errors.New("authentication failed"))
				return
			}
			authed.Store(true)
			send(frame{typ: MsgAck, id: f.id})
		case MsgPing:
			if !authed.Load() {
				sendErr(f.id, errors.New("not authenticated"))
				continue
			}
			send(frame{typ: MsgAck, id: f.id})
		case MsgSambandha:
			if !authed.Load() {
				sendErr(f.id, errors.New("not authenticated"))
				continue
			}
			reqWG.Add(1)
			go func(f frame) {
				defer reqWG.Done()
				s.handleSambandha(f, send, sendErr)
			}(f)
		case MsgQuery, MsgExec:
			if !authed.Load() {
				sendErr(f.id, errors.New("not authenticated"))
				continue
			}
			reqWG.Add(1)
			go func(f frame) {
				defer reqWG.Done()
				s.handleRequest(ctx, f, send, sendErr)
			}(f)
		default:
			sendErr(f.id, fmt.Errorf("unknown message type %d", f.typ))
		}
	}
}

func (s *Server) handleSambandha(f frame, send func(frame), sendErr func(uint32, error)) {
	if s.Sambandha == nil {
		sendErr(f.id, errors.New("this server has no Sambandha database (start it with one)"))
		return
	}
	var req sambandha.Request
	if err := sambandha.DecodeJSON(f.payload, &req); err != nil {
		sendErr(f.id, fmt.Errorf("bad Sambandha request: %w", err))
		return
	}
	res, err := s.Sambandha.Do(req)
	if err != nil {
		sendErr(f.id, err)
		return
	}
	out, err := json.Marshal(res)
	if err != nil {
		sendErr(f.id, err)
		return
	}
	send(frame{typ: MsgSambandhaResult, id: f.id, payload: out})
}

func (s *Server) handleRequest(ctx context.Context, f frame, send func(frame), sendErr func(uint32, error)) {
	sql, args, err := decodeRequest(f.payload)
	if err != nil {
		sendErr(f.id, err)
		return
	}
	if f.typ == MsgExec {
		res, err := s.DB.Exec(ctx, sql, args...)
		if err != nil {
			sendErr(f.id, err)
			return
		}
		send(frame{typ: MsgResult, id: f.id, payload: encodeResult(res.RowsAffected, res.LastInsertID)})
		return
	}
	rows, err := s.DB.Query(ctx, sql, args...)
	if err != nil {
		sendErr(f.id, err)
		return
	}
	// Stream rows in chunks; a terminal Result frame ends the response.
	chunk := make([][]any, 0, rowsPerChunk)
	flush := func() bool {
		payload, err := encodeRowsChunk(rows.Columns, chunk)
		if err != nil {
			sendErr(f.id, err)
			return false
		}
		send(frame{typ: MsgRows, id: f.id, payload: payload})
		chunk = chunk[:0]
		return true
	}
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		chunk = append(chunk, row) // Next rows are disjoint segments, encoded before reuse
		if len(chunk) == rowsPerChunk {
			if !flush() {
				return
			}
		}
	}
	if len(chunk) > 0 || true {
		if !flush() { // always send at least one chunk so columns arrive
			return
		}
	}
	send(frame{typ: MsgResult, id: f.id, payload: encodeResult(0, 0)})
}

func encodeRowsChunk(cols []string, rows [][]any) ([]byte, error) {
	b := appendUvarint(nil, uint64(len(cols)))
	for _, c := range cols {
		b = appendString(b, c)
	}
	b = appendUvarint(b, uint64(len(rows)))
	var err error
	for _, row := range rows {
		for _, v := range row {
			if b, err = appendValue(b, v); err != nil {
				return nil, err
			}
		}
	}
	return b, nil
}

func decodeRowsChunk(payload []byte) ([]string, [][]any, error) {
	d := &decoder{buf: payload}
	nc := d.uvarint()
	cols := make([]string, 0, nc)
	for i := uint64(0); i < nc; i++ {
		cols = append(cols, d.str())
	}
	nr := d.uvarint()
	if d.err != nil {
		return nil, nil, d.err
	}
	rows := make([][]any, 0, nr)
	for i := uint64(0); i < nr; i++ {
		row := make([]any, nc)
		for j := range row {
			row[j] = d.value()
		}
		rows = append(rows, row)
	}
	return cols, rows, d.err
}

// ---- client ----

type Client struct {
	conn   net.Conn
	r      *bufio.Reader
	nextID atomic.Uint32

	writeMu sync.Mutex
	mu      sync.Mutex
	pending map[uint32]chan frame
	closed  atomic.Bool
	done    chan struct{}
}

// Dial connects to a binaryproto server and authenticates with token
// (token may be empty if the server requires none).
func Dial(addr, token string) (*Client, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	return newClient(conn, token)
}

// DialTLS is Dial over TLS.
func DialTLS(addr, token string, cfg *tls.Config) (*Client, error) {
	conn, err := tls.Dial("tcp", addr, cfg)
	if err != nil {
		return nil, err
	}
	return newClient(conn, token)
}

func newClient(conn net.Conn, token string) (*Client, error) {
	c := &Client{
		conn:    conn,
		r:       bufio.NewReader(conn),
		pending: map[uint32]chan frame{},
		done:    make(chan struct{}),
	}
	go c.readLoop()
	// Auth handshake (id allocated like any request).
	ch, id, err := c.register()
	if err != nil {
		conn.Close()
		return nil, err
	}
	if err := c.send(frame{typ: MsgAuth, id: id, payload: appendString(nil, token)}); err != nil {
		conn.Close()
		return nil, err
	}
	select {
	case f := <-ch:
		if f.typ == MsgError {
			conn.Close()
			return nil, errors.New(decodeError(f.payload))
		}
	case <-c.done:
		conn.Close()
		return nil, ErrClosed
	}
	return c, nil
}

func decodeError(payload []byte) string {
	d := &decoder{buf: payload}
	s := d.str()
	if d.err != nil {
		return "unknown server error"
	}
	return s
}

func (c *Client) readLoop() {
	defer close(c.done)
	for {
		f, err := readFrame(c.r, DefaultMaxFrame)
		if err != nil {
			c.mu.Lock()
			for id, ch := range c.pending {
				close(ch)
				delete(c.pending, id)
			}
			c.mu.Unlock()
			return
		}
		c.mu.Lock()
		ch := c.pending[f.id]
		c.mu.Unlock()
		if ch != nil {
			ch <- f
		}
	}
}

func (c *Client) register() (chan frame, uint32, error) {
	if c.closed.Load() {
		return nil, 0, ErrClosed
	}
	id := c.nextID.Add(1)
	ch := make(chan frame, 64)
	c.mu.Lock()
	c.pending[id] = ch
	c.mu.Unlock()
	return ch, id, nil
}

func (c *Client) unregister(id uint32) {
	c.mu.Lock()
	delete(c.pending, id)
	c.mu.Unlock()
}

func (c *Client) send(f frame) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return writeFrame(c.conn, f)
}

func (c *Client) call(ctx context.Context, typ MsgType, payload []byte) (chan frame, uint32, error) {
	ch, id, err := c.register()
	if err != nil {
		return nil, 0, err
	}
	if err := c.send(frame{typ: typ, id: id, payload: payload}); err != nil {
		c.unregister(id)
		return nil, 0, err
	}
	return ch, id, nil
}

// Ping checks liveness.
func (c *Client) Ping(ctx context.Context) error {
	ch, id, err := c.call(ctx, MsgPing, nil)
	if err != nil {
		return err
	}
	defer c.unregister(id)
	select {
	case f, ok := <-ch:
		if !ok {
			return ErrClosed
		}
		if f.typ == MsgError {
			return errors.New(decodeError(f.payload))
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Exec runs a statement and returns rows affected / last insert ID.
func (c *Client) Exec(ctx context.Context, sql string, args ...any) (ExecResult, error) {
	payload, err := encodeRequest(sql, args)
	if err != nil {
		return ExecResult{}, err
	}
	ch, id, err := c.call(ctx, MsgExec, payload)
	if err != nil {
		return ExecResult{}, err
	}
	defer c.unregister(id)
	select {
	case f, ok := <-ch:
		if !ok {
			return ExecResult{}, ErrClosed
		}
		if f.typ == MsgError {
			return ExecResult{}, errors.New(decodeError(f.payload))
		}
		ra, li, err := decodeResult(f.payload)
		return ExecResult{RowsAffected: ra, LastInsertID: li}, err
	case <-ctx.Done():
		return ExecResult{}, ctx.Err()
	}
}

// Sambandha runs a Sambandha request on the server and returns its result. Whole
// numbers come back as int64, other numbers and all decimals as exact values.
func (c *Client) Sambandha(ctx context.Context, req sambandha.Request) (*sambandha.Result, error) {
	payload, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	ch, id, err := c.call(ctx, MsgSambandha, payload)
	if err != nil {
		return nil, err
	}
	defer c.unregister(id)
	select {
	case f, ok := <-ch:
		if !ok {
			return nil, ErrClosed
		}
		if f.typ == MsgError {
			return nil, errors.New(decodeError(f.payload))
		}
		return sambandha.ResultFromJSON(f.payload)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Query runs a query and collects all row chunks. Safe for concurrent use:
// calls are pipelined over the single connection by request ID.
func (c *Client) Query(ctx context.Context, sql string, args ...any) (*ResultSet, error) {
	payload, err := encodeRequest(sql, args)
	if err != nil {
		return nil, err
	}
	ch, id, err := c.call(ctx, MsgQuery, payload)
	if err != nil {
		return nil, err
	}
	defer c.unregister(id)
	out := &ResultSet{}
	for {
		select {
		case f, ok := <-ch:
			if !ok {
				return nil, ErrClosed
			}
			switch f.typ {
			case MsgRows:
				cols, rows, err := decodeRowsChunk(f.payload)
				if err != nil {
					return nil, err
				}
				out.Columns = cols
				out.Rows = append(out.Rows, rows...)
			case MsgResult:
				return out, nil
			case MsgError:
				return nil, errors.New(decodeError(f.payload))
			default:
				return nil, fmt.Errorf("binaryproto: unexpected frame type %d", f.typ)
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (c *Client) Close() error {
	if c.closed.Swap(true) {
		return nil
	}
	return c.conn.Close()
}
