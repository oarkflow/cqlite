// Command storage_filesystem exposes one bucket as a filesystem. A team uploads,
// lists, renames and removes files over WebDAV (PUT, PROPFIND, MOVE, DELETE),
// hands out a signed share link that downloads without credentials, and uses
// FTP (STOR, RETR, LIST, rename, mkdir, rmdir) against the same data.
//
// Expect: each WebDAV step confirmed with content intact, a share-link
// download, an FTP round trip, and "OK" at the end.
//
// Run: go run ./examples/storage_filesystem
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"

	"github.com/oarkflow/cqlite/objectstore"
	"github.com/oarkflow/cqlite/server/fsapi"
)

const token = "example-token"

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

func dav(base, method, path string, body []byte, headers map[string]string) (*http.Response, []byte) {
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, base+path, rd)
	must(err)
	req.Header.Set("Authorization", "Bearer "+token)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	must(err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	must(err)
	return resp, data
}

func main() {
	dir, err := os.MkdirTemp("", "storage-fs-example-*")
	must(err)
	defer os.RemoveAll(dir)
	store, err := objectstore.Open(dir, objectstore.Options{})
	must(err)
	defer store.Close()

	cfg := fsapi.Config{Store: store, Bucket: "files", Token: token}
	mux := http.NewServeMux()
	mux.Handle("/", fsapi.NewWebDAV(cfg))
	share := fsapi.NewShareHandler(cfg, "share-secret")
	mux.Handle("/share", share)
	mux.Handle("/s/", share)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	fmt.Println("webdav endpoint:", srv.URL)

	// MKCOL + PUT a file into it.
	resp, body := dav(srv.URL, "MKCOL", "/docs", nil, nil)
	check(resp.StatusCode == 201, "mkcol: %d %s", resp.StatusCode, body)
	resp, body = dav(srv.URL, http.MethodPut, "/docs/readme.txt", []byte("filesystem hello"), nil)
	check(resp.StatusCode == 201, "put: %d %s", resp.StatusCode, body)
	fmt.Println("webdav: created /docs/readme.txt")

	// PROPFIND Depth 1 lists the directory.
	resp, body = dav(srv.URL, "PROPFIND", "/docs", nil, map[string]string{"Depth": "1"})
	check(resp.StatusCode == 207 && strings.Contains(string(body), "readme.txt"),
		"propfind: %d %s", resp.StatusCode, body)
	fmt.Println("webdav: PROPFIND /docs lists readme.txt")

	// MOVE renames (copy+delete under the hood, atomic per object).
	resp, body = dav(srv.URL, "MOVE", "/docs/readme.txt", nil,
		map[string]string{"Destination": srv.URL + "/docs/renamed.txt"})
	check(resp.StatusCode == 201 || resp.StatusCode == 204, "move: %d %s", resp.StatusCode, body)
	resp, body = dav(srv.URL, http.MethodGet, "/docs/renamed.txt", nil, nil)
	check(resp.StatusCode == 200 && string(body) == "filesystem hello", "get moved: %d %q", resp.StatusCode, body)
	fmt.Println("webdav: MOVE -> /docs/renamed.txt, content intact")

	// Share link: create with auth, download without.
	req, err := http.NewRequest(http.MethodPost, srv.URL+"/share",
		strings.NewReader(`{"key":"docs/renamed.txt","ttl_seconds":3600}`))
	must(err)
	req.Header.Set("Authorization", "Bearer "+token)
	sresp, err := http.DefaultClient.Do(req)
	must(err)
	var shareOut struct {
		URL string `json:"url"`
	}
	must(json.NewDecoder(sresp.Body).Decode(&shareOut))
	sresp.Body.Close()
	check(sresp.StatusCode == 200 && shareOut.URL != "", "share create: %d", sresp.StatusCode)
	dresp, err := http.Get(srv.URL + shareOut.URL)
	must(err)
	dbody, _ := io.ReadAll(dresp.Body)
	dresp.Body.Close()
	check(dresp.StatusCode == 200 && string(dbody) == "filesystem hello",
		"share download: %d %q", dresp.StatusCode, dbody)
	fmt.Println("share link download ok:", shareOut.URL[:24]+"…")

	// FTP over the same bucket: login (token as password), STOR, LIST,
	// RETR, rename, delete — raw protocol, passive mode.
	ln, err := fsapi.ServeFTP(cfg, "127.0.0.1:0")
	must(err)
	defer ln.Close()
	fmt.Println("ftp endpoint:", ln.Addr().String())
	ftp := dialFTP(ln.Addr().String())
	defer ftp.conn.Close()
	ftp.expect(220)
	ftp.cmd("USER demo", 331)
	ftp.cmd("PASS "+token, 230)
	ftp.cmd("TYPE I", 200)
	ftp.cmd("MKD uploads", 257)
	ftp.stor("/uploads/note.txt", []byte("via ftp"))
	listing := ftp.list("/uploads")
	check(strings.Contains(listing, "note.txt"), "ftp list missing note.txt: %q", listing)
	got := ftp.retr("/uploads/note.txt")
	check(string(got) == "via ftp", "ftp retr: %q", got)
	ftp.cmd("RNFR /uploads/note.txt", 350)
	ftp.cmd("RNTO /uploads/note2.txt", 250)
	ftp.cmd("DELE /uploads/note2.txt", 250)
	ftp.cmd("RMD uploads", 250)
	ftp.cmd("QUIT", 221)
	fmt.Println("ftp: stor/list/retr/rename/delete/mkdir/rmdir ok")

	// The FTP-written data lived in the same bucket the WebDAV side sees:
	// (deleted above, so assert the WebDAV file is still there instead.)
	resp, _ = dav(srv.URL, http.MethodHead, "/docs/renamed.txt", nil, nil)
	check(resp.StatusCode == 200, "webdav head after ftp: %d", resp.StatusCode)
	fmt.Println("OK")
}

// ---- minimal raw FTP client (passive mode) ----

type ftpClient struct {
	conn net.Conn
	r    *bufio.Reader
}

func dialFTP(addr string) *ftpClient {
	conn, err := net.Dial("tcp", addr)
	must(err)
	return &ftpClient{conn: conn, r: bufio.NewReader(conn)}
}

// readReply reads a (possibly multi-line) FTP reply, returns its code.
func (f *ftpClient) readReply() (int, string) {
	var sb strings.Builder
	for {
		line, err := f.r.ReadString('\n')
		must(err)
		sb.WriteString(line)
		if len(line) >= 4 && line[3] == ' ' {
			code, _ := strconv.Atoi(line[:3])
			return code, sb.String()
		}
	}
}

func (f *ftpClient) expect(want int) string {
	code, text := f.readReply()
	check(code == want, "ftp: want %d got %d (%s)", want, code, strings.TrimSpace(text))
	return text
}

func (f *ftpClient) cmd(c string, want int) string {
	_, err := fmt.Fprintf(f.conn, "%s\r\n", c)
	must(err)
	return f.expect(want)
}

// pasv opens a passive data connection.
func (f *ftpClient) pasv() net.Conn {
	text := f.cmd("PASV", 227)
	// 227 Entering Passive Mode (127,0,0,1,p1,p2)
	start := strings.Index(text, "(")
	end := strings.Index(text, ")")
	check(start >= 0 && end > start, "bad PASV reply: %s", text)
	parts := strings.Split(text[start+1:end], ",")
	check(len(parts) == 6, "bad PASV parts: %s", text)
	p1, _ := strconv.Atoi(strings.TrimSpace(parts[4]))
	p2, _ := strconv.Atoi(strings.TrimSpace(parts[5]))
	addr := strings.Join(parts[:4], ".") + ":" + strconv.Itoa(p1*256+p2)
	conn, err := net.Dial("tcp", addr)
	must(err)
	return conn
}

func (f *ftpClient) stor(path string, data []byte) {
	dc := f.pasv()
	_, err := fmt.Fprintf(f.conn, "STOR %s\r\n", path)
	must(err)
	f.expect(150)
	_, err = dc.Write(data)
	must(err)
	must(dc.Close())
	f.expect(226)
}

func (f *ftpClient) retr(path string) []byte {
	dc := f.pasv()
	_, err := fmt.Fprintf(f.conn, "RETR %s\r\n", path)
	must(err)
	f.expect(150)
	data, err := io.ReadAll(dc)
	must(err)
	dc.Close()
	f.expect(226)
	return data
}

func (f *ftpClient) list(path string) string {
	dc := f.pasv()
	_, err := fmt.Fprintf(f.conn, "LIST %s\r\n", path)
	must(err)
	f.expect(150)
	data, err := io.ReadAll(dc)
	must(err)
	dc.Close()
	f.expect(226)
	return string(data)
}
