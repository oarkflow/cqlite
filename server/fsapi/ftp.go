package fsapi

// FTP server exposing the same bucket-as-filesystem as the WebDAV handler.
//
// Protocol notes:
//   - Passive data connections only (PASV/EPSV); active mode (PORT/EPRT) is
//     refused with 502. Passive listeners bind the control connection's local
//     IP on an ephemeral port.
//   - Authentication: any USER name, PASS must equal Config.Token
//     (constant-time compare). An empty Token means anonymous login (any
//     USER/PASS accepted) and is for development only.
//   - TYPE A is accepted but treated as binary (no CRLF translation), like
//     TYPE I; object bytes are always transferred verbatim.
//   - Paths map to bucket keys exactly like WebDAV: directories are key
//     prefixes with zero-byte "dir/" markers, implicit prefix directories
//     are recognized, dot segments can never escape the bucket root.
//   - STOR/MKD require the parent directory to exist (550 otherwise),
//     matching the WebDAV handler. RMD only removes empty directories.
//     RNFR/RNTO move files and directory trees (CopyObject+Delete,
//     atomic per object); renaming a file over an existing file replaces it.
//   - REST <offset> is supported before RETR for resumable downloads.
//
// FUSE is intentionally not implemented; see the package documentation.

import (
	"bufio"
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oarkflow/cqlite/objectstore"
)

// FTPServer is a running FTP server. It satisfies net.Listener (Addr and
// Close are meaningful; Accept blocks until Close because sessions are
// accepted internally) so ServeFTP can return it as a net.Listener.
type FTPServer struct {
	cfg Config
	h   *handler
	ln  net.Listener

	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	closed bool
	done   chan struct{}
	wg     sync.WaitGroup
}

// ListenFTP starts an FTP server for cfg.Bucket on addr (e.g.
// "127.0.0.1:2121" or "127.0.0.1:0" for an ephemeral port) and returns
// immediately; sessions are served in background goroutines. The bucket is
// created if it does not exist yet. Call Close to stop the server and drop
// active sessions.
func ListenFTP(cfg Config, addr string) (*FTPServer, error) {
	if cfg.Store == nil {
		return nil, errors.New("fsapi: Config.Store is nil")
	}
	if cfg.Bucket == "" {
		return nil, errors.New("fsapi: Config.Bucket is empty")
	}
	h := &handler{cfg: cfg}
	if err := h.ensureBucket(context.Background()); err != nil {
		return nil, fmt.Errorf("fsapi: ensure bucket: %w", err)
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s := &FTPServer{
		cfg: cfg, h: h, ln: ln,
		conns: make(map[net.Conn]struct{}),
		done:  make(chan struct{}),
	}
	go s.acceptLoop()
	return s, nil
}

// ServeFTP is ListenFTP returning the server as a net.Listener, per the
// storage-platform contract. The dynamic type is *FTPServer; Addr reports
// the bound address and Close stops the server.
func ServeFTP(cfg Config, addr string) (net.Listener, error) {
	return ListenFTP(cfg, addr)
}

// Addr returns the address the server is listening on.
func (s *FTPServer) Addr() net.Addr { return s.ln.Addr() }

// Accept blocks until Close; sessions are accepted internally by the
// server, so external Accept calls never return a connection. It exists so
// FTPServer satisfies net.Listener.
func (s *FTPServer) Accept() (net.Conn, error) {
	<-s.done
	return nil, net.ErrClosed
}

// Close stops listening and terminates all active sessions. It is safe to
// call more than once.
func (s *FTPServer) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	close(s.done)
	conns := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()

	err := s.ln.Close()
	for _, c := range conns {
		c.Close()
	}
	s.wg.Wait()
	return err
}

func (s *FTPServer) acceptLoop() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return // listener closed
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			conn.Close()
			return
		}
		s.conns[conn] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		go func() {
			defer s.wg.Done()
			defer func() {
				s.mu.Lock()
				delete(s.conns, conn)
				s.mu.Unlock()
				conn.Close()
			}()
			(&ftpSession{srv: s, conn: conn}).serve()
		}()
	}
}

type ftpSession struct {
	srv    *FTPServer
	conn   net.Conn
	r      *bufio.Reader
	user   string
	authed bool
	cwd    string // bucket key of current directory; "" = root
	dataLn net.Listener
	rest   int64 // REST offset for next RETR
	rnfr   string
	hasRN  bool
}

func (f *ftpSession) reply(code int, format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	// Replies must be single-line; strip any CR/LF from interpolated paths.
	msg = strings.NewReplacer("\r", " ", "\n", " ").Replace(msg)
	fmt.Fprintf(f.conn, "%d %s\r\n", code, msg)
}

func (f *ftpSession) serve() {
	defer f.closeData()
	f.r = bufio.NewReaderSize(f.conn, 4096)
	f.reply(220, "cQlite FTP ready")
	for {
		line, err := f.readLine()
		if err != nil {
			return
		}
		cmd, arg := splitFTPCommand(line)
		if !f.dispatch(cmd, arg) {
			return
		}
	}
}

func (f *ftpSession) readLine() (string, error) {
	// Cap command lines; filenames longer than this are not supported.
	const maxLine = 8192
	var sb strings.Builder
	for {
		b, err := f.r.ReadByte()
		if err != nil {
			return "", err
		}
		if b == '\n' {
			return strings.TrimSuffix(sb.String(), "\r"), nil
		}
		if sb.Len() >= maxLine {
			return "", errors.New("command line too long")
		}
		sb.WriteByte(b)
	}
}

func splitFTPCommand(line string) (cmd, arg string) {
	line = strings.TrimRight(line, " \t")
	if i := strings.IndexByte(line, ' '); i >= 0 {
		return strings.ToUpper(line[:i]), strings.TrimLeft(line[i+1:], " \t")
	}
	return strings.ToUpper(line), ""
}

// dispatch handles one command; returns false when the session should end.
func (f *ftpSession) dispatch(cmd, arg string) bool {
	ctx := context.Background()
	switch cmd {
	case "QUIT":
		f.reply(221, "Goodbye")
		return false
	case "NOOP":
		f.reply(200, "OK")
		return true
	case "USER":
		f.user = arg
		f.authed = false
		if f.srv.cfg.Token == "" {
			f.authed = true
			f.reply(230, "Anonymous login ok")
		} else {
			f.reply(331, "Password required")
		}
		return true
	case "PASS":
		if f.srv.cfg.Token == "" ||
			subtle.ConstantTimeCompare([]byte(arg), []byte(f.srv.cfg.Token)) == 1 {
			f.authed = true
			f.reply(230, "Login successful")
		} else {
			f.reply(530, "Login incorrect")
		}
		return true
	case "SYST":
		f.reply(215, "UNIX Type: L8")
		return true
	case "FEAT":
		fmt.Fprintf(f.conn, "211-Features:\r\n MLST Type*;Size*;Modify*;\r\n SIZE\r\n MDTM\r\n UTF8\r\n REST STREAM\r\n211 End\r\n")
		return true
	case "OPTS":
		if strings.HasPrefix(strings.ToUpper(arg), "UTF8") ||
			strings.HasPrefix(strings.ToUpper(arg), "MLST") {
			f.reply(200, "OK")
		} else {
			f.reply(501, "Unknown option")
		}
		return true
	}

	if !f.authed {
		f.reply(530, "Please login with USER and PASS")
		return true
	}

	// Any command other than RNTO cancels a pending RNFR (RFC 959).
	if cmd != "RNTO" && cmd != "RNFR" {
		f.hasRN = false
	}
	// REST applies to the next RETR only.
	if cmd != "RETR" && cmd != "REST" {
		f.rest = 0
	}

	switch cmd {
	case "PWD", "XPWD":
		f.reply(257, "%q is the current directory", "/"+f.cwd)
	case "CWD", "XCWD":
		f.cwdCmd(ctx, arg)
	case "CDUP", "XCUP":
		f.cwdCmd(ctx, "..")
	case "TYPE":
		if t := strings.ToUpper(arg); t == "I" || t == "A" || t == "A N" || t == "L 8" {
			f.reply(200, "Type set to %s", t)
		} else {
			f.reply(504, "Unknown type")
		}
	case "MODE":
		if strings.EqualFold(arg, "S") {
			f.reply(200, "Mode set to S")
		} else {
			f.reply(504, "Unknown mode")
		}
	case "STRU":
		if strings.EqualFold(arg, "F") {
			f.reply(200, "Structure set to F")
		} else {
			f.reply(504, "Unknown structure")
		}
	case "PASV":
		f.pasv(false)
	case "EPSV":
		if arg != "" && arg != "1" && !strings.EqualFold(arg, "ALL") {
			f.reply(522, "Network protocol not supported, use (1)")
		} else {
			f.pasv(true)
		}
	case "PORT", "EPRT":
		f.reply(502, "Active mode not supported, use PASV or EPSV")
	case "LIST", "NLST", "MLSD":
		f.list(ctx, cmd, arg)
	case "MLST":
		f.mlst(ctx, arg)
	case "RETR":
		f.retr(ctx, arg)
	case "STOR":
		f.stor(ctx, arg)
	case "DELE":
		f.dele(ctx, arg)
	case "RMD", "XRMD":
		f.rmd(ctx, arg)
	case "MKD", "XMKD":
		f.mkd(ctx, arg)
	case "RNFR":
		f.rnfrCmd(ctx, arg)
	case "RNTO":
		f.rntoCmd(ctx, arg)
	case "SIZE":
		f.sizeCmd(ctx, arg)
	case "MDTM":
		f.mdtmCmd(ctx, arg)
	case "REST":
		n, err := strconv.ParseInt(strings.TrimSpace(arg), 10, 64)
		if err != nil || n < 0 {
			f.reply(501, "Bad restart offset")
		} else {
			f.rest = n
			f.reply(350, "Restart position accepted (%d)", n)
		}
	case "HELP":
		f.reply(214, "USER PASS SYST FEAT PWD CWD CDUP LIST NLST MLSD MLST RETR STOR DELE RMD MKD RNFR RNTO SIZE MDTM TYPE PASV EPSV REST QUIT NOOP OPTS")
	default:
		f.reply(502, "Command not implemented")
	}
	return true
}

// resolvePath maps an FTP path argument to a bucket key ("" = root).
func (f *ftpSession) resolvePath(arg string) string {
	arg = strings.ReplaceAll(arg, "\\", "/")
	var joined string
	if strings.HasPrefix(arg, "/") {
		joined = arg
	} else if f.cwd == "" {
		joined = "/" + arg
	} else {
		joined = "/" + f.cwd + "/" + arg
	}
	return strings.TrimPrefix(path.Clean(joined), "/")
}

func (f *ftpSession) cwdCmd(ctx context.Context, arg string) {
	key := f.resolvePath(arg)
	n, exists, err := f.srv.h.resolve(ctx, key)
	if err != nil {
		f.reply(550, "Failed to change directory")
		return
	}
	if !exists || !n.isDir {
		f.reply(550, "Failed to change directory")
		return
	}
	f.cwd = key
	f.reply(250, "Directory successfully changed")
}

func (f *ftpSession) closeData() {
	if f.dataLn != nil {
		f.dataLn.Close()
		f.dataLn = nil
	}
}

func (f *ftpSession) pasv(epsv bool) {
	f.closeData()
	host := "127.0.0.1"
	if ta, ok := f.conn.LocalAddr().(*net.TCPAddr); ok && ta.IP != nil && !ta.IP.IsUnspecified() {
		host = ta.IP.String()
	}
	ln, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
	if err != nil {
		f.reply(425, "Cannot open data connection")
		return
	}
	f.dataLn = ln
	port := ln.Addr().(*net.TCPAddr).Port
	if epsv {
		f.reply(229, "Entering Extended Passive Mode (|||%d|)", port)
		return
	}
	ip := net.ParseIP(host).To4()
	if ip == nil {
		ln.Close()
		f.dataLn = nil
		f.reply(425, "PASV requires IPv4, use EPSV")
		return
	}
	f.reply(227, "Entering Passive Mode (%d,%d,%d,%d,%d,%d)",
		ip[0], ip[1], ip[2], ip[3], port>>8, port&0xff)
}

// acceptData waits for the passive data connection. Callers send the 150
// reply first, per FTP convention.
func (f *ftpSession) acceptData() (net.Conn, error) {
	if f.dataLn == nil {
		return nil, errors.New("no passive listener")
	}
	ln := f.dataLn
	f.dataLn = nil
	defer ln.Close()
	if tl, ok := ln.(*net.TCPListener); ok {
		tl.SetDeadline(time.Now().Add(30 * time.Second))
	}
	return ln.Accept()
}

type ftpEntry struct {
	name  string
	isDir bool
	size  int64
	mtime time.Time
}

// children lists one directory level (depth 1), sorted by name.
func (f *ftpSession) children(ctx context.Context, dirKey string) ([]ftpEntry, error) {
	prefix := ""
	if dirKey != "" {
		prefix = dirKey + "/"
	}
	objects, prefixes, err := f.srv.h.listAll(ctx, prefix, "/")
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var entries []ftpEntry
	for _, cp := range prefixes {
		dk := strings.TrimSuffix(cp, "/")
		name := baseOf(dk)
		if seen[name] {
			continue
		}
		seen[name] = true
		entries = append(entries, ftpEntry{name: name, isDir: true})
	}
	for _, obj := range objects {
		if obj.Key == prefix || strings.HasSuffix(obj.Key, "/") {
			continue
		}
		name := baseOf(obj.Key)
		if seen[name] {
			continue
		}
		seen[name] = true
		entries = append(entries, ftpEntry{
			name: name, size: obj.Size, mtime: obj.ModifiedAt,
		})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].name < entries[j].name })
	return entries, nil
}

// listTarget resolves a LIST/NLST/MLSD argument (flags stripped) to the
// entries to print.
func (f *ftpSession) listTarget(ctx context.Context, arg string) ([]ftpEntry, bool) {
	// Strip Unix-style flags clients send: LIST -a, LIST -la /path, ...
	fields := strings.Fields(arg)
	var rest []string
	for _, fld := range fields {
		if strings.HasPrefix(fld, "-") && len(rest) == 0 {
			continue
		}
		rest = append(rest, fld)
	}
	arg = strings.Join(rest, " ")

	key := f.cwd
	if arg != "" {
		key = f.resolvePath(arg)
	}
	n, exists, err := f.srv.h.resolve(ctx, key)
	if err != nil || !exists {
		return nil, false
	}
	if !n.isDir {
		e := ftpEntry{name: baseOf(key)}
		if n.obj != nil {
			e.size, e.mtime = n.obj.Size, n.obj.ModifiedAt
		}
		return []ftpEntry{e}, true
	}
	entries, err := f.children(ctx, key)
	if err != nil {
		return nil, false
	}
	return entries, true
}

func (f *ftpSession) list(ctx context.Context, cmd, arg string) {
	entries, ok := f.listTarget(ctx, arg)
	if !ok {
		f.reply(550, "No such file or directory")
		return
	}
	if f.dataLn == nil {
		f.reply(425, "Use PASV or EPSV first")
		return
	}
	f.reply(150, "Opening data connection for directory listing")
	conn, err := f.acceptData()
	if err != nil {
		f.reply(425, "Cannot open data connection")
		return
	}
	w := bufio.NewWriter(conn)
	for _, e := range entries {
		switch cmd {
		case "NLST":
			fmt.Fprintf(w, "%s\r\n", e.name)
		case "MLSD":
			fmt.Fprintf(w, "%s %s\r\n", mlstFacts(e), e.name)
		default: // LIST, Unix ls -l shape
			perm, size := "-rw-r--r--", e.size
			if e.isDir {
				perm, size = "drwxr-xr-x", 0
			}
			mt := e.mtime
			if mt.IsZero() {
				mt = time.Unix(0, 0)
			}
			fmt.Fprintf(w, "%s 1 owner group %d %s %s\r\n",
				perm, size, mt.UTC().Format("Jan _2 15:04"), e.name)
		}
	}
	w.Flush()
	conn.Close()
	f.reply(226, "Directory listing sent")
}

func mlstFacts(e ftpEntry) string {
	typ := "file"
	if e.isDir {
		typ = "dir"
	}
	facts := "Type=" + typ + ";"
	if !e.isDir {
		facts += fmt.Sprintf("Size=%d;", e.size)
	}
	if !e.mtime.IsZero() {
		facts += "Modify=" + e.mtime.UTC().Format("20060102150405") + ";"
	}
	return facts
}

func (f *ftpSession) mlst(ctx context.Context, arg string) {
	key := f.cwd
	if arg != "" {
		key = f.resolvePath(arg)
	}
	n, exists, err := f.srv.h.resolve(ctx, key)
	if err != nil || !exists {
		f.reply(550, "No such file or directory")
		return
	}
	e := ftpEntry{name: baseOf(key), isDir: n.isDir}
	if key == "" {
		e.name = "/"
	}
	if n.obj != nil {
		e.size, e.mtime = n.obj.Size, n.obj.ModifiedAt
	}
	fmt.Fprintf(f.conn, "250-Listing /%s\r\n %s %s\r\n250 End\r\n",
		key, mlstFacts(e), e.name)
}

func (f *ftpSession) retr(ctx context.Context, arg string) {
	key := f.resolvePath(arg)
	n, exists, err := f.srv.h.resolve(ctx, key)
	if err != nil || !exists || n.isDir {
		f.reply(550, "No such file")
		return
	}
	if f.dataLn == nil {
		f.reply(425, "Use PASV or EPSV first")
		return
	}
	offset := f.rest
	f.rest = 0
	_, rc, err := f.srv.cfg.Store.GetObject(ctx, f.srv.cfg.Bucket, key, "", offset, -1)
	if err != nil {
		f.reply(550, "Cannot open file")
		return
	}
	defer rc.Close()
	f.reply(150, "Opening data connection for %s", baseOf(key))
	conn, err := f.acceptData()
	if err != nil {
		f.reply(425, "Cannot open data connection")
		return
	}
	buf := copyBufPool.Get().(*[]byte)
	_, copyErr := io.CopyBuffer(conn, rc, *buf)
	copyBufPool.Put(buf)
	conn.Close()
	if copyErr != nil {
		f.reply(426, "Connection closed; transfer aborted")
		return
	}
	f.reply(226, "Transfer complete")
}

func (f *ftpSession) stor(ctx context.Context, arg string) {
	key := f.resolvePath(arg)
	if key == "" {
		f.reply(550, "Cannot store to root directory")
		return
	}
	if n, exists, err := f.srv.h.resolve(ctx, key); err == nil && exists && n.isDir {
		f.reply(550, "Cannot overwrite a directory")
		return
	}
	if parent := parentOf(key); parent != "" {
		pn, pexists, err := f.srv.h.resolve(ctx, parent)
		if err != nil || !pexists || !pn.isDir {
			f.reply(550, "Parent directory does not exist")
			return
		}
	}
	if f.dataLn == nil {
		f.reply(425, "Use PASV or EPSV first")
		return
	}
	f.reply(150, "Opening data connection for %s", baseOf(key))
	conn, err := f.acceptData()
	if err != nil {
		f.reply(425, "Cannot open data connection")
		return
	}
	ct := mime.TypeByExtension(path.Ext(key))
	_, putErr := f.srv.cfg.Store.PutObject(ctx, f.srv.cfg.Bucket, key, conn, -1,
		objectstore.PutOptions{ContentType: ct})
	conn.Close()
	if putErr != nil {
		f.reply(550, "Store failed")
		return
	}
	f.reply(226, "Transfer complete")
}

func (f *ftpSession) dele(ctx context.Context, arg string) {
	key := f.resolvePath(arg)
	n, exists, err := f.srv.h.resolve(ctx, key)
	if err != nil || !exists || n.isDir {
		f.reply(550, "No such file")
		return
	}
	if err := f.srv.cfg.Store.DeleteObject(ctx, f.srv.cfg.Bucket, key, ""); err != nil {
		f.reply(550, "Delete failed")
		return
	}
	f.reply(250, "File deleted")
}

func (f *ftpSession) rmd(ctx context.Context, arg string) {
	key := f.resolvePath(arg)
	if key == "" {
		f.reply(550, "Cannot remove root directory")
		return
	}
	n, exists, err := f.srv.h.resolve(ctx, key)
	if err != nil || !exists || !n.isDir {
		f.reply(550, "No such directory")
		return
	}
	entries, err := f.children(ctx, key)
	if err != nil || len(entries) > 0 {
		f.reply(550, "Directory not empty")
		return
	}
	// Remove the marker if there is one; an implicit empty dir has none.
	if err := f.srv.cfg.Store.DeleteObject(ctx, f.srv.cfg.Bucket, key+"/", ""); err != nil &&
		!errors.Is(err, objectstore.ErrNoSuchKey) {
		f.reply(550, "Remove failed")
		return
	}
	if f.cwd == key {
		f.cwd = parentOf(key)
	}
	f.reply(250, "Directory removed")
}

func (f *ftpSession) mkd(ctx context.Context, arg string) {
	key := f.resolvePath(arg)
	if key == "" {
		f.reply(550, "Directory already exists")
		return
	}
	if _, exists, err := f.srv.h.resolve(ctx, key); err != nil || exists {
		f.reply(550, "Directory already exists")
		return
	}
	if parent := parentOf(key); parent != "" {
		pn, pexists, err := f.srv.h.resolve(ctx, parent)
		if err != nil || !pexists || !pn.isDir {
			f.reply(550, "Parent directory does not exist")
			return
		}
	}
	if _, err := f.srv.cfg.Store.PutObject(ctx, f.srv.cfg.Bucket, key+"/",
		strings.NewReader(""), 0,
		objectstore.PutOptions{ContentType: "httpd/unix-directory"}); err != nil {
		f.reply(550, "Create directory failed")
		return
	}
	f.reply(257, "%q created", "/"+key)
}

func (f *ftpSession) rnfrCmd(ctx context.Context, arg string) {
	key := f.resolvePath(arg)
	if key == "" {
		f.reply(550, "Cannot rename root directory")
		return
	}
	if _, exists, err := f.srv.h.resolve(ctx, key); err != nil || !exists {
		f.reply(550, "No such file or directory")
		return
	}
	f.rnfr, f.hasRN = key, true
	f.reply(350, "Ready for RNTO")
}

func (f *ftpSession) rntoCmd(ctx context.Context, arg string) {
	if !f.hasRN {
		f.reply(503, "RNFR required first")
		return
	}
	src := f.rnfr
	f.hasRN = false
	dst := f.resolvePath(arg)
	if dst == "" || dst == src || strings.HasPrefix(dst, src+"/") {
		f.reply(550, "Invalid destination")
		return
	}
	sn, exists, err := f.srv.h.resolve(ctx, src)
	if err != nil || !exists {
		f.reply(550, "No such file or directory")
		return
	}
	if parent := parentOf(dst); parent != "" {
		pn, pexists, err := f.srv.h.resolve(ctx, parent)
		if err != nil || !pexists || !pn.isDir {
			f.reply(550, "Destination parent does not exist")
			return
		}
	}
	if dn, dexists, err := f.srv.h.resolve(ctx, dst); err == nil && dexists {
		if sn.isDir || dn.isDir {
			f.reply(550, "Destination already exists")
			return
		}
		// File over file: replace.
		if err := f.srv.cfg.Store.DeleteObject(ctx, f.srv.cfg.Bucket, dst, ""); err != nil {
			f.reply(550, "Rename failed")
			return
		}
	}
	if !sn.isDir {
		if _, err := f.srv.cfg.Store.CopyObject(ctx, f.srv.cfg.Bucket, src,
			f.srv.cfg.Bucket, dst, objectstore.PutOptions{}); err != nil {
			f.reply(550, "Rename failed")
			return
		}
	} else {
		objects, _, err := f.srv.h.listAll(ctx, src+"/", "")
		if err != nil {
			f.reply(550, "Rename failed")
			return
		}
		if _, err := f.srv.cfg.Store.PutObject(ctx, f.srv.cfg.Bucket, dst+"/",
			strings.NewReader(""), 0,
			objectstore.PutOptions{ContentType: "httpd/unix-directory"}); err != nil {
			f.reply(550, "Rename failed")
			return
		}
		for _, obj := range objects {
			if obj.Key == src+"/" {
				continue
			}
			target := dst + "/" + strings.TrimPrefix(obj.Key, src+"/")
			if _, err := f.srv.cfg.Store.CopyObject(ctx, f.srv.cfg.Bucket, obj.Key,
				f.srv.cfg.Bucket, target, objectstore.PutOptions{}); err != nil {
				f.reply(550, "Rename failed")
				return
			}
		}
	}
	if _, err := f.srv.h.deleteRecursive(ctx, src); err != nil {
		f.reply(550, "Rename failed")
		return
	}
	if f.cwd == src || strings.HasPrefix(f.cwd, src+"/") {
		f.cwd = dst + strings.TrimPrefix(f.cwd, src)
	}
	f.reply(250, "Rename successful")
}

func (f *ftpSession) sizeCmd(ctx context.Context, arg string) {
	key := f.resolvePath(arg)
	n, exists, err := f.srv.h.resolve(ctx, key)
	if err != nil || !exists || n.isDir || n.obj == nil {
		f.reply(550, "No such file")
		return
	}
	f.reply(213, "%d", n.obj.Size)
}

func (f *ftpSession) mdtmCmd(ctx context.Context, arg string) {
	key := f.resolvePath(arg)
	n, exists, err := f.srv.h.resolve(ctx, key)
	if err != nil || !exists || n.obj == nil || n.obj.ModifiedAt.IsZero() {
		f.reply(550, "No such file")
		return
	}
	f.reply(213, "%s", n.obj.ModifiedAt.UTC().Format("20060102150405"))
}
