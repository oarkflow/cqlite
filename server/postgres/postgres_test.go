package postgres

import (
	"bufio"
	"context"
	"encoding/binary"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/sambandha"
)

type pgMsg struct {
	typ     byte
	payload []byte
}

type pgClient struct {
	conn net.Conn
	r    *bufio.Reader
}

func (c *pgClient) readMsg(t *testing.T) pgMsg {
	t.Helper()
	typ, err := c.r.ReadByte()
	if err != nil {
		t.Fatalf("read type: %v", err)
	}
	var lb [4]byte
	if _, err := io.ReadFull(c.r, lb[:]); err != nil {
		t.Fatal(err)
	}
	n := int(binary.BigEndian.Uint32(lb[:])) - 4
	payload := make([]byte, n)
	if _, err := io.ReadFull(c.r, payload); err != nil {
		t.Fatal(err)
	}
	return pgMsg{typ, payload}
}

// readUntilReady collects messages up to and including ReadyForQuery.
func (c *pgClient) readUntilReady(t *testing.T) []pgMsg {
	t.Helper()
	var msgs []pgMsg
	for {
		m := c.readMsg(t)
		msgs = append(msgs, m)
		if m.typ == 'Z' {
			return msgs
		}
	}
}

func (c *pgClient) send(typ byte, payload []byte) {
	var hdr [5]byte
	hdr[0] = typ
	binary.BigEndian.PutUint32(hdr[1:5], uint32(len(payload)+4))
	c.conn.Write(hdr[:])
	c.conn.Write(payload)
}

func (c *pgClient) query(t *testing.T, sql string) []pgMsg {
	t.Helper()
	c.send('Q', append([]byte(sql), 0))
	return c.readUntilReady(t)
}

func dialPG(t *testing.T, addr, password string) *pgClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	conn.SetDeadline(time.Now().Add(15 * time.Second))
	c := &pgClient{conn: conn, r: bufio.NewReader(conn)}
	params := append([]byte("user\x00tester\x00database\x00test\x00"), 0)
	var hdr [8]byte
	binary.BigEndian.PutUint32(hdr[0:4], uint32(8+len(params)))
	binary.BigEndian.PutUint32(hdr[4:8], protocolV3)
	conn.Write(hdr[:])
	conn.Write(params)

	// Possibly an AuthenticationCleartextPassword request first.
	m := c.readMsg(t)
	if m.typ == 'R' && len(m.payload) == 4 && binary.BigEndian.Uint32(m.payload) == 3 {
		c.send('p', append([]byte(password), 0))
		m = c.readMsg(t)
	}
	if m.typ == 'E' {
		t.Fatalf("startup error: %s", m.payload)
	}
	if m.typ != 'R' || binary.BigEndian.Uint32(m.payload) != 0 {
		t.Fatalf("expected AuthenticationOk, got %c %v", m.typ, m.payload)
	}
	msgs := c.readUntilReady(t)
	var sawParam, sawKey bool
	for _, mm := range msgs {
		sawParam = sawParam || mm.typ == 'S'
		sawKey = sawKey || mm.typ == 'K'
	}
	if !sawParam || !sawKey {
		t.Fatalf("missing ParameterStatus/BackendKeyData in %v", msgs)
	}
	return c
}

func startPG(t *testing.T, token string) string {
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
	t.Cleanup(cancel)
	go (&Server{DB: db, Token: token}).Serve(ctx, ln)
	return ln.Addr().String()
}

func findMsg(msgs []pgMsg, typ byte) (pgMsg, bool) {
	for _, m := range msgs {
		if m.typ == typ {
			return m, true
		}
	}
	return pgMsg{}, false
}

func TestPostgresSimpleQueryFlow(t *testing.T) {
	addr := startPG(t, "")
	c := dialPG(t, addr, "")
	defer c.conn.Close()

	msgs := c.query(t, `CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, score REAL)`)
	cc, ok := findMsg(msgs, 'C')
	if !ok || !strings.HasPrefix(string(cc.payload), "CREATE") {
		t.Fatalf("create tag = %q", cc.payload)
	}
	msgs = c.query(t, `INSERT INTO t VALUES (1, 'alice', 9.5), (2, 'bob', 7.25)`)
	cc, _ = findMsg(msgs, 'C')
	if got := strings.TrimRight(string(cc.payload), "\x00"); got != "INSERT 0 2" {
		t.Fatalf("insert tag = %q", got)
	}

	msgs = c.query(t, `SELECT id, name, score FROM t ORDER BY id`)
	rd, ok := findMsg(msgs, 'T')
	if !ok {
		t.Fatal("no RowDescription")
	}
	if n := binary.BigEndian.Uint16(rd.payload[:2]); n != 3 {
		t.Fatalf("fields = %d, want 3", n)
	}
	// First field OID (after name\0 + tableOID(4) + attr(2)) must be int8.
	rest := rd.payload[2:]
	nameEnd := strings.IndexByte(string(rest), 0)
	oid := binary.BigEndian.Uint32(rest[nameEnd+1+6 : nameEnd+1+10])
	if oid != OIDInt8 {
		t.Fatalf("id OID = %d, want %d", oid, OIDInt8)
	}
	var dataRows []pgMsg
	for _, m := range msgs {
		if m.typ == 'D' {
			dataRows = append(dataRows, m)
		}
	}
	if len(dataRows) != 2 || !strings.Contains(string(dataRows[0].payload), "alice") {
		t.Fatalf("data rows = %v", dataRows)
	}
	cc, _ = findMsg(msgs, 'C')
	if got := strings.TrimRight(string(cc.payload), "\x00"); got != "SELECT 2" {
		t.Fatalf("select tag = %q", got)
	}

	msgs = c.query(t, `UPDATE t SET score = 10 WHERE id = 1`)
	cc, _ = findMsg(msgs, 'C')
	if got := strings.TrimRight(string(cc.payload), "\x00"); got != "UPDATE 1" {
		t.Fatalf("update tag = %q", got)
	}

	// Error response, then session still usable.
	msgs = c.query(t, `SELECT * FROM missing_table`)
	if _, ok := findMsg(msgs, 'E'); !ok {
		t.Fatal("expected ErrorResponse")
	}
	msgs = c.query(t, `SELECT 1`)
	if _, ok := findMsg(msgs, 'D'); !ok {
		t.Fatal("session unusable after error")
	}

	c.send('X', nil)
}

func TestPostgresPasswordAuth(t *testing.T) {
	addr := startPG(t, "pw123")
	c := dialPG(t, addr, "pw123")
	msgs := c.query(t, `SELECT 1`)
	if _, ok := findMsg(msgs, 'D'); !ok {
		t.Fatal("query after password auth failed")
	}
	c.conn.Close()

	// Wrong password: dialPG would fatal, so do it manually.
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	bad := &pgClient{conn: conn, r: bufio.NewReader(conn)}
	params := append([]byte("user\x00tester\x00"), 0)
	var hdr [8]byte
	binary.BigEndian.PutUint32(hdr[0:4], uint32(8+len(params)))
	binary.BigEndian.PutUint32(hdr[4:8], protocolV3)
	conn.Write(hdr[:])
	conn.Write(params)
	m := bad.readMsg(t) // cleartext request
	if m.typ != 'R' {
		t.Fatalf("expected auth request, got %c", m.typ)
	}
	bad.send('p', append([]byte("wrong"), 0))
	m = bad.readMsg(t)
	if m.typ != 'E' || !strings.Contains(string(m.payload), "28P01") {
		t.Fatalf("expected 28P01 error, got %c %s", m.typ, m.payload)
	}
}

func startPGWithSambandha(t *testing.T, withSambandha bool) string {
	t.Helper()
	db, err := cqlite.Open(t.TempDir(), cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	var samb *sambandha.DB
	if withSambandha {
		samb, err = sambandha.Open(":memory:", sambandha.Options{})
		if err != nil {
			t.Fatal(err)
		}
		samb.AttachSource(db)
		t.Cleanup(func() { samb.Close() })
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go (&Server{DB: db, Sambandha: samb}).Serve(ctx, ln)
	return ln.Addr().String()
}

// dataRows returns each DataRow's text fields.
func dataRows(msgs []pgMsg) [][]string {
	var out [][]string
	for _, m := range msgs {
		if m.typ != 'D' {
			continue
		}
		n := int(binary.BigEndian.Uint16(m.payload[:2]))
		p := m.payload[2:]
		var row []string
		for i := 0; i < n; i++ {
			l := int(int32(binary.BigEndian.Uint32(p[:4])))
			p = p[4:]
			if l < 0 {
				row = append(row, "NULL")
				continue
			}
			row = append(row, string(p[:l]))
			p = p[l:]
		}
		out = append(out, row)
	}
	return out
}

func columnNames(rd pgMsg) []string {
	n := int(binary.BigEndian.Uint16(rd.payload[:2]))
	p := rd.payload[2:]
	var cols []string
	for i := 0; i < n; i++ {
		end := strings.IndexByte(string(p), 0)
		cols = append(cols, string(p[:end]))
		p = p[end+1+18:] // table oid(4) attr(2) type oid(4) len(2) mod(4) format(2)
	}
	return cols
}

func tag(msgs []pgMsg) string {
	cc, _ := findMsg(msgs, 'C')
	return strings.TrimRight(string(cc.payload), "\x00")
}

func TestPostgresSambandhaLanguageSwitch(t *testing.T) {
	c := dialPG(t, startPGWithSambandha(t, true), "")
	defer c.conn.Close()

	if got := dataRows(c.query(t, `SHOW cqlite.language`)); len(got) != 1 || got[0][0] != "sql" {
		t.Fatalf("default language: %v", got)
	}
	msgs := c.query(t, `SET cqlite.language = 'sambandha'`)
	if tag(msgs) != "SET" {
		t.Fatalf("SET tag %q", tag(msgs))
	}
	if got := dataRows(c.query(t, `SHOW cqlite.language`)); got[0][0] != "sambandha" {
		t.Fatalf("language after SET: %v", got)
	}

	// a declaration announces itself as a NOTICE
	msgs = c.query(t, `thing Customer { email: text NATURAL KEY, name: text }
relation Purchase { customer: Customer REFERENCED RESTRICT, amount: decimal > 0 }`)
	if _, ok := findMsg(msgs, 'E'); ok {
		t.Fatalf("declaration failed: %q", msgs)
	}
	if n, ok := findMsg(msgs, 'N'); !ok || !strings.Contains(string(n.payload), "declared Purchase") {
		t.Fatalf("no NOTICE for the declaration in %v", msgs)
	}
	c.query(t, `INSERT INTO Customer { email: 'ada@x.com', name: 'Ada' }
INSERT INTO Purchase { customer: 'ada@x.com', amount: 10.50 }
INSERT INTO Purchase { customer: 'ada@x.com', amount: 4.50 }`)

	msgs = c.query(t, `WITH spend AS (
  SELECT customer.email AS email, SUM(amount) AS total FROM Purchase GROUP BY customer.email)
SELECT email, total FROM spend WHERE total > 10`)
	rd, ok := findMsg(msgs, 'T')
	if !ok {
		t.Fatalf("no RowDescription in %v", msgs)
	}
	if cols := columnNames(rd); strings.Join(cols, ",") != "email,total" {
		t.Fatalf("columns %v (select-list order)", cols)
	}
	if rows := dataRows(msgs); len(rows) != 1 || rows[0][0] != "ada@x.com" || rows[0][1] != "15" {
		t.Fatalf("rows %v", rows)
	}
	if tag(msgs) != "SELECT 1" {
		t.Fatalf("tag %q", tag(msgs))
	}

	// errors are ordinary ErrorResponses, and a connection has no Sambandha transaction
	for _, bad := range []string{`INSERT INTO Purchase { customer: 'nobody@x.com', amount: 5 }`, `BEGIN`} {
		if _, ok := findMsg(c.query(t, bad), 'E'); !ok {
			t.Fatalf("%q should fail", bad)
		}
	}
	// back to SQL on the same connection
	c.query(t, `RESET cqlite.language`)
	if got := dataRows(c.query(t, `SELECT 1 + 1`)); len(got) != 1 || got[0][0] != "2" {
		t.Fatalf("SQL after RESET: %v", got)
	}
	if _, ok := findMsg(c.query(t, `SET cqlite.language = 'klingon'`), 'E'); !ok {
		t.Fatal("an unknown language was accepted")
	}
	c.send('X', nil)
}

func TestPostgresWithoutSambandhaRefusesTheSwitch(t *testing.T) {
	c := dialPG(t, startPGWithSambandha(t, false), "")
	defer c.conn.Close()
	msgs := c.query(t, `SET cqlite.language = 'sambandha'`)
	e, ok := findMsg(msgs, 'E')
	if !ok || !strings.Contains(string(e.payload), "Sambandha") {
		t.Fatalf("got %v", msgs)
	}
	if got := dataRows(c.query(t, `SELECT 1`)); len(got) != 1 {
		t.Fatal("SQL unusable after a refused switch")
	}
}
