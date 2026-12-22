// Package postgres implements a PostgreSQL wire-protocol subset sufficient
// for psql and simple-query clients: startup, trust or cleartext-password
// authentication, ParameterStatus, BackendKeyData, ReadyForQuery, simple
// Query ('Q') with RowDescription/DataRow/CommandComplete/ErrorResponse,
// SSLRequest upgrade when TLS is configured, and Terminate.
//
// The extended query protocol (Parse/Bind/Describe/Execute) is not
// implemented; such messages receive a feature_not_supported error and the
// session stays usable after Sync.
package postgres

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/sambandha"
)

// PostgreSQL type OIDs used in RowDescription.
const (
	OIDBool   = 16
	OIDBytea  = 17
	OIDInt8   = 20
	OIDText   = 25
	OIDFloat8 = 701
)

const (
	protocolV3     = 196608
	sslRequestCode = 80877103
	gssRequestCode = 80877104
	cancelCode     = 80877102
	maxMessageSize = 64 << 20
)

type Server struct {
	DB        *cqlite.DB
	Addr      string
	Token     string // if set, required as the cleartext password
	TLSConfig *tls.Config
	// ServerVersion reported in ParameterStatus. Default "15.0 (cqlite)".
	ServerVersion string
	// Sambandha, when set, lets a session switch language:
	//
	//	SET cqlite.language = 'sambandha';   -- statements now run in Sambandha
	//	SHOW cqlite.language;                -- 'sql' or 'sambandha'
	//	RESET cqlite.language;               -- back to SQL
	//
	// Results come back as ordinary rows (columns in select-list order; a plan or
	// "declared X" message arrives as a NOTICE). The simple query protocol has no
	// bound parameters, so values are written in the statement (or substituted
	// by the client, e.g. psql's :'name'). A session has no Sambandha transaction
	// of its own: BEGIN/COMMIT are refused, as on every connection.
	Sambandha *sambandha.DB
}

func (s *Server) ListenAndServe(ctx context.Context) error {
	if s.DB == nil {
		return errors.New("postgres: DB is required")
	}
	addr := s.Addr
	if addr == "" {
		addr = "127.0.0.1:5433"
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.Serve(ctx, ln)
}

// Serve accepts connections until ctx is cancelled, then closes the
// listener and live connections and waits for handlers.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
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
			s.handle(ctx, conn)
		}()
	}
}

type session struct {
	s      *Server
	conn   net.Conn
	r      *bufio.Reader
	w      *bufio.Writer
	txStat byte   // 'I' idle, 'T' in transaction, 'E' failed transaction
	lang   string // "" or "sql", or "sambandha" (SET cqlite.language)
}

func (s *Server) handle(ctx context.Context, conn net.Conn) {
	sess := &session{s: s, conn: conn, r: bufio.NewReader(conn), txStat: 'I'}
	sess.w = bufio.NewWriter(conn)
	if err := sess.startup(ctx); err != nil {
		return
	}
	for {
		typ, payload, err := sess.readMessage()
		if err != nil {
			return
		}
		switch typ {
		case 'Q':
			sess.simpleQuery(ctx, cstring(payload))
			sess.ready()
		case 'X':
			return
		case 'S': // Sync
			sess.ready()
		case 'H': // Flush
			sess.w.Flush()
		case 'P', 'B', 'D', 'E', 'C', 'F', 'd', 'c', 'f':
			sess.errorResponse("0A000", "extended query protocol not supported; use simple query")
			// ReadyForQuery is sent when the client sends Sync.
		default:
			sess.errorResponse("08P01", fmt.Sprintf("unknown message type %q", typ))
			sess.ready()
		}
	}
}

// startup handles SSL/GSS negotiation, the StartupMessage, and authentication.
func (sess *session) startup(ctx context.Context) error {
	for {
		var hdr [8]byte
		if _, err := io.ReadFull(sess.r, hdr[:]); err != nil {
			return err
		}
		length := int(binary.BigEndian.Uint32(hdr[0:4]))
		code := binary.BigEndian.Uint32(hdr[4:8])
		if length < 8 || length > maxMessageSize {
			return errors.New("postgres: bad startup length")
		}
		body := make([]byte, length-8)
		if _, err := io.ReadFull(sess.r, body); err != nil {
			return err
		}
		switch code {
		case sslRequestCode:
			if sess.s.TLSConfig == nil {
				sess.conn.Write([]byte{'N'})
				continue
			}
			if _, err := sess.conn.Write([]byte{'S'}); err != nil {
				return err
			}
			tlsConn := tls.Server(sess.conn, sess.s.TLSConfig)
			if err := tlsConn.HandshakeContext(ctx); err != nil {
				return err
			}
			sess.conn = tlsConn
			sess.r = bufio.NewReader(tlsConn)
			sess.w = bufio.NewWriter(tlsConn)
			continue
		case gssRequestCode:
			sess.conn.Write([]byte{'N'})
			continue
		case cancelCode:
			return errors.New("postgres: cancel request")
		case protocolV3:
			// body holds key\0value\0... parameters; accepted as-is.
		default:
			return fmt.Errorf("postgres: unsupported protocol code %d", code)
		}
		break
	}

	if sess.s.Token != "" {
		// AuthenticationCleartextPassword
		sess.writeMsg('R', int32Bytes(3))
		sess.w.Flush()
		typ, payload, err := sess.readMessage()
		if err != nil {
			return err
		}
		if typ != 'p' || !tokenEqual(sess.s.Token, cstring(payload)) {
			sess.errorResponse("28P01", "password authentication failed")
			sess.w.Flush()
			return errors.New("postgres: authentication failed")
		}
	}
	sess.writeMsg('R', int32Bytes(0)) // AuthenticationOk
	version := sess.s.ServerVersion
	if version == "" {
		version = "15.0 (cqlite)"
	}
	for _, kv := range [][2]string{
		{"server_version", version},
		{"server_encoding", "UTF8"},
		{"client_encoding", "UTF8"},
		{"standard_conforming_strings", "on"},
		{"integer_datetimes", "on"},
		{"DateStyle", "ISO, MDY"},
		{"TimeZone", "UTC"},
	} {
		sess.writeMsg('S', append(cstr(kv[0]), cstr(kv[1])...))
	}
	var key [4]byte
	rand.Read(key[:])
	backend := append(int32Bytes(int32(os.Getpid())), key[:]...)
	sess.writeMsg('K', backend)
	sess.ready()
	return nil
}

func tokenEqual(want, got string) bool {
	wh := sha256.Sum256([]byte(want))
	gh := sha256.Sum256([]byte(got))
	return subtle.ConstantTimeCompare(wh[:], gh[:]) == 1
}

func (sess *session) ready() {
	sess.writeMsg('Z', []byte{sess.txStat})
	sess.w.Flush()
}

func (sess *session) readMessage() (byte, []byte, error) {
	typ, err := sess.r.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	var lenBuf [4]byte
	if _, err := io.ReadFull(sess.r, lenBuf[:]); err != nil {
		return 0, nil, err
	}
	length := int(binary.BigEndian.Uint32(lenBuf[:])) - 4
	if length < 0 || length > maxMessageSize {
		return 0, nil, errors.New("postgres: bad message length")
	}
	payload := make([]byte, length)
	_, err = io.ReadFull(sess.r, payload)
	return typ, payload, err
}

func (sess *session) writeMsg(typ byte, payload []byte) {
	var hdr [5]byte
	hdr[0] = typ
	binary.BigEndian.PutUint32(hdr[1:5], uint32(len(payload)+4))
	sess.w.Write(hdr[:])
	sess.w.Write(payload)
}

func (sess *session) errorResponse(code, msg string) {
	var b []byte
	b = append(b, 'S')
	b = append(b, cstr("ERROR")...)
	b = append(b, 'V')
	b = append(b, cstr("ERROR")...)
	b = append(b, 'C')
	b = append(b, cstr(code)...)
	b = append(b, 'M')
	b = append(b, cstr(msg)...)
	b = append(b, 0)
	sess.writeMsg('E', b)
	if sess.txStat == 'T' {
		sess.txStat = 'E'
	}
}

func cstr(s string) []byte { return append([]byte(s), 0) }

func cstring(b []byte) string {
	if i := indexByte(b, 0); i >= 0 {
		return string(b[:i])
	}
	return string(b)
}

func indexByte(b []byte, c byte) int {
	for i, x := range b {
		if x == c {
			return i
		}
	}
	return -1
}

func int32Bytes(v int32) []byte {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], uint32(v))
	return b[:]
}

func firstKeyword(sql string) string {
	s := strings.TrimSpace(sql)
	// skip leading comments crudely
	for strings.HasPrefix(s, "--") {
		if i := strings.IndexByte(s, '\n'); i >= 0 {
			s = strings.TrimSpace(s[i+1:])
		} else {
			break
		}
	}
	end := len(s)
	for i, r := range s {
		if r == ' ' || r == '\t' || r == '\n' || r == '\r' || r == '(' || r == ';' {
			end = i
			break
		}
	}
	return strings.ToUpper(s[:end])
}

func isQuery(sql string) bool {
	switch firstKeyword(sql) {
	case "SELECT", "PRAGMA", "EXPLAIN", "VALUES", "SHOW", "WITH":
		return true
	}
	return strings.Contains(strings.ToUpper(sql), " RETURNING")
}

func (sess *session) simpleQuery(ctx context.Context, sql string) {
	trimmed := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(sql), ";"))
	if trimmed == "" {
		sess.writeMsg('I', nil) // EmptyQueryResponse
		return
	}
	if sess.languageCommand(trimmed) {
		return
	}
	if sess.lang == "sambandha" {
		sess.sambandhaQuery(trimmed)
		return
	}
	kw := firstKeyword(trimmed)
	// In a failed transaction, only COMMIT/ROLLBACK/END are accepted.
	if sess.txStat == 'E' && kw != "COMMIT" && kw != "ROLLBACK" && kw != "END" {
		sess.errorResponse("25P02", "current transaction is aborted, commands ignored until end of transaction block")
		return
	}

	if isQuery(trimmed) {
		rows, err := sess.s.DB.Query(ctx, trimmed)
		if err != nil {
			sess.errorResponse("XX000", err.Error())
			return
		}
		var materialized [][]any
		for {
			row, ok := rows.Next()
			if !ok {
				break
			}
			materialized = append(materialized, row) // Next rows are disjoint segments
		}
		sess.rowDescription(rows.Columns, materialized)
		for _, row := range materialized {
			sess.dataRow(row)
		}
		sess.commandComplete(commandTag(kw, int64(len(materialized)), true))
		return
	}

	res, err := sess.s.DB.Exec(ctx, trimmed)
	if err != nil {
		sess.errorResponse("XX000", err.Error())
		return
	}
	switch kw {
	case "BEGIN", "START":
		sess.txStat = 'T'
	case "COMMIT", "ROLLBACK", "END":
		sess.txStat = 'I'
	}
	sess.commandComplete(commandTag(kw, res.RowsAffected, false))
}

var languageSetting = regexp.MustCompile(`(?is)^\s*(set|reset|show)\s+(?:session\s+)?cqlite\.language\s*(?:(?:=|to)\s*'?([a-z]+)'?)?\s*;?\s*$`)

// languageCommand handles SET / RESET / SHOW cqlite.language and reports whether
// the statement was one.
func (sess *session) languageCommand(sql string) bool {
	m := languageSetting.FindStringSubmatch(sql)
	if m == nil {
		return false
	}
	switch strings.ToLower(m[1]) {
	case "show":
		lang := sess.lang
		if lang == "" {
			lang = "sql"
		}
		sess.rowDescription([]string{"cqlite.language"}, [][]any{{lang}})
		sess.dataRow([]any{lang})
		sess.commandComplete("SHOW")
	case "reset":
		sess.lang = ""
		sess.commandComplete("RESET")
	case "set":
		switch lang := strings.ToLower(m[2]); lang {
		case "sql", "default":
			sess.lang = ""
		case "sambandha":
			if sess.s.Sambandha == nil {
				sess.errorResponse("0A000", "this server has no Sambandha database (start it with one)")
				return true
			}
			sess.lang = "sambandha"
		default:
			sess.errorResponse("22023", fmt.Sprintf("invalid value for parameter \"cqlite.language\": %q (use sql or sambandha)", m[2]))
			return true
		}
		sess.commandComplete("SET")
	}
	return true
}

// sambandhaQuery runs one simple query as Sambandha and sends its result.
func (sess *session) sambandhaQuery(sql string) {
	res, err := sess.s.Sambandha.Do(sambandha.Request{Statement: sql})
	if err != nil {
		sess.errorResponse("XX000", err.Error())
		return
	}
	if res.Plan != "" {
		sess.notice(res.Plan)
	}
	if len(res.Rows) == 0 {
		if res.Plan != "" || res.Affected == 0 {
			sess.commandComplete("OK")
		} else {
			sess.commandComplete(fmt.Sprintf("OK %d", res.Affected))
		}
		return
	}
	cols := append([]string(nil), res.Columns...)
	seen := map[string]bool{}
	for _, c := range cols {
		seen[c] = true
	}
	var extra []string
	for _, r := range res.Rows {
		for k := range r {
			if !seen[k] {
				seen[k] = true
				extra = append(extra, k)
			}
		}
	}
	sort.Strings(extra)
	cols = append(cols, extra...)
	rows := make([][]any, len(res.Rows))
	for i, r := range res.Rows {
		row := make([]any, len(cols))
		for j, c := range cols {
			row[j] = r[c]
		}
		rows[i] = row
	}
	sess.rowDescription(cols, rows)
	for _, row := range rows {
		sess.dataRow(row)
	}
	sess.commandComplete(fmt.Sprintf("SELECT %d", len(rows)))
}

// notice sends a NoticeResponse (psql prints it as "NOTICE:  ...").
func (sess *session) notice(msg string) {
	var b []byte
	b = append(b, 'S')
	b = append(b, cstr("NOTICE")...)
	b = append(b, 'V')
	b = append(b, cstr("NOTICE")...)
	b = append(b, 'C')
	b = append(b, cstr("00000")...)
	b = append(b, 'M')
	b = append(b, cstr(msg)...)
	b = append(b, 0)
	sess.writeMsg('N', b)
}

func commandTag(kw string, n int64, isSelect bool) string {
	switch kw {
	case "SELECT", "WITH", "VALUES", "PRAGMA", "EXPLAIN", "SHOW":
		return fmt.Sprintf("SELECT %d", n)
	case "INSERT":
		return fmt.Sprintf("INSERT 0 %d", n)
	case "UPDATE":
		return fmt.Sprintf("UPDATE %d", n)
	case "DELETE":
		return fmt.Sprintf("DELETE %d", n)
	case "CREATE":
		return "CREATE TABLE"
	case "DROP":
		return "DROP TABLE"
	case "ALTER":
		return "ALTER TABLE"
	case "BEGIN", "START":
		return "BEGIN"
	case "COMMIT", "END":
		return "COMMIT"
	case "ROLLBACK":
		return "ROLLBACK"
	default:
		if isSelect {
			return fmt.Sprintf("SELECT %d", n)
		}
		return kw
	}
}

func (sess *session) commandComplete(tag string) {
	sess.writeMsg('C', cstr(tag))
}

func oidAndLen(v any) (uint32, int16) {
	switch v.(type) {
	case bool:
		return OIDBool, 1
	case []byte:
		return OIDBytea, -1
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return OIDInt8, 8
	case float32, float64:
		return OIDFloat8, 8
	default:
		return OIDText, -1
	}
}

func (sess *session) rowDescription(cols []string, rows [][]any) {
	var b []byte
	var nbuf [2]byte
	binary.BigEndian.PutUint16(nbuf[:], uint16(len(cols)))
	b = append(b, nbuf[:]...)
	for i, col := range cols {
		oid, typlen := uint32(OIDText), int16(-1)
		for _, row := range rows {
			if i < len(row) && row[i] != nil {
				oid, typlen = oidAndLen(row[i])
				break
			}
		}
		b = append(b, cstr(col)...)
		b = append(b, int32Bytes(0)...) // table OID
		b = append(b, 0, 0)             // column attribute number
		b = append(b, int32Bytes(int32(oid))...)
		var lb [2]byte
		binary.BigEndian.PutUint16(lb[:], uint16(typlen))
		b = append(b, lb[:]...)
		b = append(b, int32Bytes(-1)...) // type modifier
		b = append(b, 0, 0)              // text format
	}
	sess.writeMsg('T', b)
}

func textValue(v any) (string, bool) {
	switch x := v.(type) {
	case nil:
		return "", false
	case bool:
		if x {
			return "t", true
		}
		return "f", true
	case []byte:
		return `\x` + hex.EncodeToString(x), true
	case string:
		return x, true
	case float32:
		return formatFloat(float64(x)), true
	case float64:
		return formatFloat(x), true
	case time.Time:
		return x.Format("2006-01-02 15:04:05.999999-07"), true
	case int:
		return strconv.FormatInt(int64(x), 10), true
	case int8:
		return strconv.FormatInt(int64(x), 10), true
	case int16:
		return strconv.FormatInt(int64(x), 10), true
	case int32:
		return strconv.FormatInt(int64(x), 10), true
	case int64:
		return strconv.FormatInt(x, 10), true
	case uint64:
		return strconv.FormatUint(x, 10), true
	case map[string]any, []any, []map[string]any:
		if b, err := json.Marshal(x); err == nil { // nested Sambandha results
			return string(b), true
		}
		return fmt.Sprint(v), true
	default:
		return fmt.Sprint(v), true
	}
}

func formatFloat(f float64) string {
	if math.IsInf(f, 1) {
		return "Infinity"
	}
	if math.IsInf(f, -1) {
		return "-Infinity"
	}
	if math.IsNaN(f) {
		return "NaN"
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

func (sess *session) dataRow(row []any) {
	var b []byte
	var nbuf [2]byte
	binary.BigEndian.PutUint16(nbuf[:], uint16(len(row)))
	b = append(b, nbuf[:]...)
	for _, v := range row {
		s, ok := textValue(v)
		if !ok {
			b = append(b, int32Bytes(-1)...)
			continue
		}
		b = append(b, int32Bytes(int32(len(s)))...)
		b = append(b, s...)
	}
	sess.writeMsg('D', b)
}
