package fsapi

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/oarkflow/cqlite/objectstore"
)

// Minimal raw-socket FTP client: no FTP library, just net.Conn, so the
// wire protocol itself is what gets tested.
type ftpClient struct {
	t    *testing.T
	conn net.Conn
	r    *bufio.Reader
}

func dialFTP(t *testing.T, addr string) *ftpClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	conn.SetDeadline(time.Now().Add(15 * time.Second))
	c := &ftpClient{t: t, conn: conn, r: bufio.NewReader(conn)}
	if code, _ := c.readReply(); code != 220 {
		t.Fatalf("greeting = %d, want 220", code)
	}
	return c
}

// readReply reads one (possibly multi-line) FTP reply.
func (c *ftpClient) readReply() (int, string) {
	c.t.Helper()
	var lines []string
	for {
		line, err := c.r.ReadString('\n')
		if err != nil {
			c.t.Fatalf("read reply: %v (got %q)", err, lines)
		}
		line = strings.TrimRight(line, "\r\n")
		lines = append(lines, line)
		if len(line) >= 4 && line[3] == ' ' {
			code, err := strconv.Atoi(line[:3])
			if err != nil {
				c.t.Fatalf("bad reply line %q", line)
			}
			return code, strings.Join(lines, "\n")
		}
		if len(line) == 3 {
			code, _ := strconv.Atoi(line)
			return code, strings.Join(lines, "\n")
		}
		// "NNN-..." continuation line; keep reading.
	}
}

func (c *ftpClient) cmd(format string, args ...any) (int, string) {
	c.t.Helper()
	line := fmt.Sprintf(format, args...)
	if _, err := fmt.Fprintf(c.conn, "%s\r\n", line); err != nil {
		c.t.Fatal(err)
	}
	return c.readReply()
}

func (c *ftpClient) mustCmd(want int, format string, args ...any) string {
	c.t.Helper()
	code, text := c.cmd(format, args...)
	if code != want {
		c.t.Fatalf("%q = %d %q, want %d", fmt.Sprintf(format, args...), code, text, want)
	}
	return text
}

// pasv issues PASV and dials the data connection.
func (c *ftpClient) pasv() net.Conn {
	c.t.Helper()
	text := c.mustCmd(227, "PASV")
	open, closeIdx := strings.Index(text, "("), strings.Index(text, ")")
	if open < 0 || closeIdx < 0 {
		c.t.Fatalf("bad PASV reply %q", text)
	}
	parts := strings.Split(text[open+1:closeIdx], ",")
	if len(parts) != 6 {
		c.t.Fatalf("bad PASV reply %q", text)
	}
	nums := make([]int, 6)
	for i, p := range parts {
		nums[i], _ = strconv.Atoi(strings.TrimSpace(p))
	}
	addr := fmt.Sprintf("%d.%d.%d.%d:%d", nums[0], nums[1], nums[2], nums[3],
		nums[4]<<8|nums[5])
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		c.t.Fatal(err)
	}
	conn.SetDeadline(time.Now().Add(15 * time.Second))
	return conn
}

// epsv issues EPSV and dials the data connection.
func (c *ftpClient) epsv() net.Conn {
	c.t.Helper()
	text := c.mustCmd(229, "EPSV")
	open, closeIdx := strings.Index(text, "(|||"), strings.Index(text, "|)")
	if open < 0 || closeIdx < 0 {
		c.t.Fatalf("bad EPSV reply %q", text)
	}
	port := text[open+4 : closeIdx]
	host, _, err := net.SplitHostPort(c.conn.RemoteAddr().String())
	if err != nil {
		c.t.Fatal(err)
	}
	conn, err := net.DialTimeout("tcp", net.JoinHostPort(host, port), 5*time.Second)
	if err != nil {
		c.t.Fatal(err)
	}
	conn.SetDeadline(time.Now().Add(15 * time.Second))
	return conn
}

func (c *ftpClient) stor(path string, data []byte) {
	c.t.Helper()
	dataConn := c.pasv()
	c.mustCmd(150, "STOR %s", path)
	if _, err := dataConn.Write(data); err != nil {
		c.t.Fatal(err)
	}
	dataConn.Close()
	if code, text := c.readReply(); code != 226 {
		c.t.Fatalf("STOR completion = %d %q, want 226", code, text)
	}
}

func (c *ftpClient) retr(path string) []byte {
	c.t.Helper()
	dataConn := c.epsv()
	c.mustCmd(150, "RETR %s", path)
	b, err := io.ReadAll(dataConn)
	if err != nil {
		c.t.Fatal(err)
	}
	dataConn.Close()
	if code, text := c.readReply(); code != 226 {
		c.t.Fatalf("RETR completion = %d %q, want 226", code, text)
	}
	return b
}

func (c *ftpClient) list(cmd, arg string) string {
	c.t.Helper()
	dataConn := c.pasv()
	if arg != "" {
		c.mustCmd(150, "%s %s", cmd, arg)
	} else {
		c.mustCmd(150, "%s", cmd)
	}
	b, err := io.ReadAll(dataConn)
	if err != nil {
		c.t.Fatal(err)
	}
	dataConn.Close()
	if code, text := c.readReply(); code != 226 {
		c.t.Fatalf("%s completion = %d %q, want 226", cmd, code, text)
	}
	return string(b)
}

func startFTP(t *testing.T, token string) (addr string, store *objectstore.Store) {
	t.Helper()
	store, err := objectstore.Open(t.TempDir(), objectstore.Options{Sync: false})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	ln, err := ServeFTP(Config{Store: store, Bucket: "files", Token: token}, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	return ln.Addr().String(), store
}

func TestFTPFlow(t *testing.T) {
	addr, _ := startFTP(t, "s3cret")
	c := dialFTP(t, addr)
	defer c.conn.Close()

	// Unauthenticated commands are refused.
	c.mustCmd(530, "PWD")
	// Wrong password, then correct login (any user name).
	c.mustCmd(331, "USER alice")
	c.mustCmd(530, "PASS wrong")
	c.mustCmd(331, "USER bob")
	c.mustCmd(230, "PASS s3cret")

	if text := c.mustCmd(215, "SYST"); !strings.Contains(text, "UNIX") {
		t.Fatalf("SYST = %q", text)
	}
	if text := c.mustCmd(211, "FEAT"); !strings.Contains(text, "MLST") {
		t.Fatalf("FEAT = %q", text)
	}
	c.mustCmd(200, "OPTS UTF8 ON")
	c.mustCmd(200, "TYPE I")
	c.mustCmd(200, "NOOP")
	if text := c.mustCmd(257, "PWD"); !strings.Contains(text, `"/"`) {
		t.Fatalf("PWD = %q", text)
	}

	// mkdir + cwd/pwd/cdup.
	c.mustCmd(257, "MKD docs")
	c.mustCmd(550, "MKD docs")          // already exists
	c.mustCmd(550, "MKD missing/child") // parent missing
	c.mustCmd(250, "CWD docs")
	if text := c.mustCmd(257, "PWD"); !strings.Contains(text, `"/docs"`) {
		t.Fatalf("PWD = %q", text)
	}
	c.mustCmd(250, "CDUP")
	c.mustCmd(550, "CWD nope")

	// STOR (via PASV) then LIST/NLST/MLSD see it.
	payload := bytes.Repeat([]byte("hello ftp world\n"), 4096) // 64 KiB
	c.stor("docs/hello.txt", payload)
	if listing := c.list("LIST", "docs"); !strings.Contains(listing, "hello.txt") ||
		!strings.Contains(listing, strconv.Itoa(len(payload))) {
		t.Fatalf("LIST docs = %q", listing)
	}
	if listing := c.list("LIST", ""); !strings.Contains(listing, "docs") {
		t.Fatalf("LIST / = %q", listing)
	}
	if listing := c.list("NLST", "docs"); strings.TrimSpace(listing) != "hello.txt" {
		t.Fatalf("NLST docs = %q", listing)
	}
	if listing := c.list("MLSD", "docs"); !strings.Contains(listing, "Type=file;") ||
		!strings.Contains(listing, "hello.txt") {
		t.Fatalf("MLSD docs = %q", listing)
	}
	if text := c.mustCmd(250, "MLST docs/hello.txt"); !strings.Contains(text, "Type=file;") {
		t.Fatalf("MLST = %q", text)
	}
	if text := c.mustCmd(213, "SIZE docs/hello.txt"); !strings.Contains(text, strconv.Itoa(len(payload))) {
		t.Fatalf("SIZE = %q", text)
	}
	if text := c.mustCmd(213, "MDTM docs/hello.txt"); len(strings.Fields(text)) < 2 {
		t.Fatalf("MDTM = %q", text)
	}
	c.mustCmd(550, "SIZE docs") // directory has no SIZE

	// RETR (via EPSV) is byte-identical; REST resumes.
	if got := c.retr("docs/hello.txt"); !bytes.Equal(got, payload) {
		t.Fatalf("RETR mismatch: got %d bytes, want %d identical", len(got), len(payload))
	}
	dataConn := c.pasv()
	c.mustCmd(350, "REST 100")
	c.mustCmd(150, "RETR docs/hello.txt")
	rest, err := io.ReadAll(dataConn)
	if err != nil {
		t.Fatal(err)
	}
	dataConn.Close()
	if code, _ := c.readReply(); code != 226 {
		t.Fatalf("REST RETR completion = %d", code)
	}
	if !bytes.Equal(rest, payload[100:]) {
		t.Fatalf("REST RETR mismatch: %d bytes", len(rest))
	}
	c.mustCmd(550, "RETR docs/missing.txt")

	// Rename file, then directory tree.
	c.mustCmd(350, "RNFR docs/hello.txt")
	c.mustCmd(250, "RNTO docs/renamed.txt")
	c.mustCmd(550, "SIZE docs/hello.txt")
	c.mustCmd(213, "SIZE docs/renamed.txt")
	c.mustCmd(503, "RNTO docs/again.txt") // RNFR required first
	c.mustCmd(350, "RNFR docs")
	c.mustCmd(250, "RNTO archive")
	if got := c.retr("archive/renamed.txt"); !bytes.Equal(got, payload) {
		t.Fatalf("RETR after dir rename mismatch")
	}

	// RMD refuses non-empty; DELE then RMD works.
	c.mustCmd(550, "RMD archive")
	c.mustCmd(250, "DELE archive/renamed.txt")
	c.mustCmd(550, "DELE archive/renamed.txt")
	c.mustCmd(250, "RMD archive")
	c.mustCmd(550, "CWD archive")

	// STOR into missing parent is refused; root file works and deletes.
	dataConn = c.pasv()
	_ = dataConn
	c.mustCmd(550, "STOR no-dir/file.txt")
	dataConn.Close()
	c.stor("root.bin", []byte{0, 1, 2, 3})
	if got := c.retr("/root.bin"); !bytes.Equal(got, []byte{0, 1, 2, 3}) {
		t.Fatalf("root RETR = %v", got)
	}
	c.mustCmd(250, "DELE root.bin")

	c.mustCmd(221, "QUIT")
}

func TestFTPAnonymousAndClose(t *testing.T) {
	addr, _ := startFTP(t, "") // empty token = anonymous
	c := dialFTP(t, addr)
	defer c.conn.Close()
	c.mustCmd(230, "USER anonymous")
	c.mustCmd(230, "PASS anything@example.com")
	c.stor("anon.txt", []byte("anon"))
	if got := c.retr("anon.txt"); string(got) != "anon" {
		t.Fatalf("anon RETR = %q", got)
	}
	c.mustCmd(221, "QUIT")
}
