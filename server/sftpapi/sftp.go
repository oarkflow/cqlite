package sftpapi

// SFTP version 3 (draft-ietf-secsh-filexfer-02, the version OpenSSH speaks)
// over one objectstore bucket, with the same directory-marker semantics as
// fsapi WebDAV/FTP: directories are key prefixes, materialized by zero-byte
// "dir/" marker objects; implicit prefix directories are recognized.
//
// Writes spool to a temp file and PutObject on CLOSE (so a partial upload
// never publishes a torn object); reads use ranged GetObject per READ.

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/objectstore"
)

// SFTP packet types.
const (
	fxpInit     = 1
	fxpVersion  = 2
	fxpOpen     = 3
	fxpClose    = 4
	fxpRead     = 5
	fxpWrite    = 6
	fxpLstat    = 7
	fxpFstat    = 8
	fxpSetstat  = 9
	fxpFsetstat = 10
	fxpOpendir  = 11
	fxpReaddir  = 12
	fxpRemove   = 13
	fxpMkdir    = 14
	fxpRmdir    = 15
	fxpRealpath = 16
	fxpStat     = 17
	fxpRename   = 18
	fxpReadlink = 19
	fxpSymlink  = 21
	fxpExtended = 200
)

// SFTP status codes.
const (
	statusOK               = 0
	statusEOF              = 1
	statusNoSuchFile       = 2
	statusPermissionDenied = 3
	statusFailure          = 4
	statusBadMessage       = 5
	statusOpUnsupported    = 8
)

// Open pflags.
const (
	pflagRead   = 0x00000001
	pflagWrite  = 0x00000002
	pflagAppend = 0x00000004
	pflagCreat  = 0x00000008
	pflagTrunc  = 0x00000010
	pflagExcl   = 0x00000020
)

// Attr flags.
const (
	attrSize      = 0x00000001
	attrUIDGID    = 0x00000002
	attrPerms     = 0x00000004
	attrACModTime = 0x00000008
)

type fileAttrs struct {
	size  int64
	isDir bool
	mtime time.Time
}

func encodeAttrs(b *bytes.Buffer, a fileAttrs) {
	putUint32(b, attrSize|attrUIDGID|attrPerms|attrACModTime)
	var tmp [8]byte
	binary.BigEndian.PutUint64(tmp[:], uint64(a.size))
	b.Write(tmp[:])
	putUint32(b, 1000) // uid
	putUint32(b, 1000) // gid
	if a.isDir {
		putUint32(b, 0o040755)
	} else {
		putUint32(b, 0o100644)
	}
	mt := a.mtime.Unix()
	if mt < 0 {
		mt = 0
	}
	putUint32(b, uint32(mt)) // atime
	putUint32(b, uint32(mt)) // mtime
}

// decodeAttrs parses attrs, returning the size if present.
func decodeAttrs(p *parser) (size *int64) {
	flags := p.uint32()
	if flags&attrSize != 0 {
		v := int64(p.uint64())
		size = &v
	}
	if flags&attrUIDGID != 0 {
		p.uint32()
		p.uint32()
	}
	if flags&attrPerms != 0 {
		p.uint32()
	}
	if flags&attrACModTime != 0 {
		p.uint32()
		p.uint32()
	}
	// Extended attrs (flag 0x80000000) in v3: count + pairs.
	if flags&0x80000000 != 0 {
		n := p.uint32()
		for i := uint32(0); i < n; i++ {
			p.str()
			p.str()
		}
	}
	return size
}

func longname(name string, a fileAttrs) string {
	kind := "-rw-r--r--"
	if a.isDir {
		kind = "drwxr-xr-x"
	}
	mt := a.mtime
	if mt.IsZero() {
		mt = time.Unix(0, 0)
	}
	return fmt.Sprintf("%s 1 user group %8d %s %s",
		kind, a.size, mt.Format("Jan _2 15:04"), name)
}

type handle struct {
	key   string
	isDir bool
	// read file
	size int64
	// write spool
	spool  *os.File
	append bool
	dirty  bool
	// dir listing
	entries []dirEntry
	pos     int
}

type dirEntry struct {
	name  string
	attrs fileAttrs
}

type sftpServer struct {
	cfg     Config
	conn    *sshConn
	handles map[string]*handle
	nextID  int
}

func newSFTPServer(cfg Config, conn *sshConn) *sftpServer {
	return &sftpServer{cfg: cfg, conn: conn, handles: map[string]*handle{}}
}

// run processes SFTP packets until the input stream closes.
func (s *sftpServer) run(in *dataBuffer) {
	defer s.cleanup()
	consumed := 0
	readFull := func(buf []byte) bool {
		for len(buf) > 0 {
			n, err := in.Read(buf)
			if n > 0 {
				consumed += n
				buf = buf[n:]
				// Replenish the client's send window as we consume.
				if consumed >= 256<<10 {
					s.conn.sendWindowAdjust(uint32(consumed))
					consumed = 0
				}
			}
			if err != nil {
				return false
			}
		}
		return true
	}
	for {
		var hdr [4]byte
		if !readFull(hdr[:]) {
			return
		}
		n := binary.BigEndian.Uint32(hdr[:])
		if n < 1 || n > 1<<20 {
			return
		}
		pkt := make([]byte, n)
		if !readFull(pkt) {
			return
		}
		if !s.dispatch(pkt) {
			return
		}
	}
}

func (s *sftpServer) cleanup() {
	for _, h := range s.handles {
		if h.spool != nil {
			name := h.spool.Name()
			h.spool.Close()
			os.Remove(name)
		}
	}
	s.handles = map[string]*handle{}
}

func (s *sftpServer) send(pkt []byte) bool {
	var b bytes.Buffer
	putUint32(&b, uint32(len(pkt)))
	b.Write(pkt)
	return s.conn.sendChannelData(b.Bytes()) == nil
}

func (s *sftpServer) sendStatus(id uint32, code uint32, msg string) bool {
	var b bytes.Buffer
	b.WriteByte(101) // SSH_FXP_STATUS
	putUint32(&b, id)
	putUint32(&b, code)
	putString(&b, []byte(msg))
	putString(&b, nil)
	return s.send(b.Bytes())
}

func (s *sftpServer) sendHandle(id uint32, h string) bool {
	var b bytes.Buffer
	b.WriteByte(102) // SSH_FXP_HANDLE
	putUint32(&b, id)
	putString(&b, []byte(h))
	return s.send(b.Bytes())
}

func (s *sftpServer) sendAttrs(id uint32, a fileAttrs) bool {
	var b bytes.Buffer
	b.WriteByte(105) // SSH_FXP_ATTRS
	putUint32(&b, id)
	encodeAttrs(&b, a)
	return s.send(b.Bytes())
}

func (s *sftpServer) sendName(id uint32, entries []dirEntry) bool {
	var b bytes.Buffer
	b.WriteByte(104) // SSH_FXP_NAME
	putUint32(&b, id)
	putUint32(&b, uint32(len(entries)))
	for _, e := range entries {
		putString(&b, []byte(e.name))
		putString(&b, []byte(longname(e.name, e.attrs)))
		encodeAttrs(&b, e.attrs)
	}
	return s.send(b.Bytes())
}

func (s *sftpServer) fail(id uint32, err error) bool {
	code := uint32(statusFailure)
	if errors.Is(err, objectstore.ErrNoSuchKey) || errors.Is(err, objectstore.ErrNoSuchBucket) {
		code = statusNoSuchFile
	}
	return s.sendStatus(id, code, err.Error())
}

// keyOf maps an SFTP path to a bucket key ("" = root). Relative paths are
// relative to the root; dot segments cannot escape it.
func keyOf(p string) string {
	clean := path.Clean("/" + p)
	return strings.TrimPrefix(clean, "/")
}

func parentOf(key string) string {
	if i := strings.LastIndex(key, "/"); i >= 0 {
		return key[:i]
	}
	return ""
}

func baseOf(key string) string {
	if i := strings.LastIndex(key, "/"); i >= 0 {
		return key[i+1:]
	}
	return key
}

type nodeInfo struct {
	exists bool
	isDir  bool
	obj    *objectstore.Object
}

func (s *sftpServer) resolve(ctx context.Context, key string) (nodeInfo, error) {
	if key == "" {
		return nodeInfo{exists: true, isDir: true}, nil
	}
	obj, err := s.cfg.Store.HeadObject(ctx, s.cfg.Bucket, key, "")
	if err == nil {
		return nodeInfo{exists: true, obj: &obj}, nil
	}
	if !errors.Is(err, objectstore.ErrNoSuchKey) {
		return nodeInfo{}, err
	}
	marker, err := s.cfg.Store.HeadObject(ctx, s.cfg.Bucket, key+"/", "")
	if err == nil {
		return nodeInfo{exists: true, isDir: true, obj: &marker}, nil
	}
	if !errors.Is(err, objectstore.ErrNoSuchKey) {
		return nodeInfo{}, err
	}
	res, err := s.cfg.Store.ListObjects(ctx, s.cfg.Bucket, objectstore.ListOptions{
		Prefix: key + "/", MaxKeys: 1,
	})
	if err != nil {
		return nodeInfo{}, err
	}
	if len(res.Objects) > 0 || len(res.CommonPrefixes) > 0 {
		return nodeInfo{exists: true, isDir: true}, nil
	}
	return nodeInfo{}, nil
}

func (n nodeInfo) attrs() fileAttrs {
	a := fileAttrs{isDir: n.isDir}
	if n.obj != nil {
		a.size = n.obj.Size
		a.mtime = n.obj.ModifiedAt
	}
	if n.isDir {
		a.size = 0
	}
	return a
}

func (s *sftpServer) listAll(ctx context.Context, prefix, delimiter string) ([]objectstore.Object, []string, error) {
	var objects []objectstore.Object
	var prefixes []string
	token := ""
	for {
		res, err := s.cfg.Store.ListObjects(ctx, s.cfg.Bucket, objectstore.ListOptions{
			Prefix: prefix, Delimiter: delimiter, ContinuationToken: token, MaxKeys: 1000,
		})
		if err != nil {
			return nil, nil, err
		}
		objects = append(objects, res.Objects...)
		prefixes = append(prefixes, res.CommonPrefixes...)
		if !res.IsTruncated || res.NextContinuationToken == "" {
			return objects, prefixes, nil
		}
		token = res.NextContinuationToken
	}
}

func (s *sftpServer) newHandle(h *handle) string {
	s.nextID++
	id := fmt.Sprintf("h%d", s.nextID)
	s.handles[id] = h
	return id
}

// dispatch handles one SFTP packet; false = stop serving.
func (s *sftpServer) dispatch(pkt []byte) bool {
	ctx := context.Background()
	typ := pkt[0]
	if typ == fxpInit {
		var b bytes.Buffer
		b.WriteByte(fxpVersion)
		putUint32(&b, 3)
		putString(&b, []byte("posix-rename@openssh.com"))
		putString(&b, []byte("1"))
		return s.send(b.Bytes())
	}
	p := &parser{buf: pkt[1:]}
	id := p.uint32()
	if p.err != nil {
		return false
	}
	switch typ {
	case fxpOpen:
		return s.open(ctx, id, p)
	case fxpClose:
		return s.closeHandle(ctx, id, p)
	case fxpRead:
		return s.read(ctx, id, p)
	case fxpWrite:
		return s.write(id, p)
	case fxpStat, fxpLstat:
		key := keyOf(string(p.str()))
		n, err := s.resolve(ctx, key)
		if err != nil {
			return s.fail(id, err)
		}
		if !n.exists {
			return s.sendStatus(id, statusNoSuchFile, "no such file")
		}
		return s.sendAttrs(id, n.attrs())
	case fxpFstat:
		h := s.handles[string(p.str())]
		if h == nil {
			return s.sendStatus(id, statusFailure, "bad handle")
		}
		if h.spool != nil {
			st, err := h.spool.Stat()
			if err != nil {
				return s.fail(id, err)
			}
			return s.sendAttrs(id, fileAttrs{size: st.Size(), mtime: st.ModTime()})
		}
		n, err := s.resolve(ctx, h.key)
		if err != nil || !n.exists {
			return s.sendStatus(id, statusNoSuchFile, "no such file")
		}
		return s.sendAttrs(id, n.attrs())
	case fxpSetstat:
		key := keyOf(string(p.str()))
		size := decodeAttrs(p)
		if size != nil {
			if err := s.truncate(ctx, key, *size); err != nil {
				return s.fail(id, err)
			}
		}
		return s.sendStatus(id, statusOK, "")
	case fxpFsetstat:
		h := s.handles[string(p.str())]
		size := decodeAttrs(p)
		if h == nil {
			return s.sendStatus(id, statusFailure, "bad handle")
		}
		if size != nil && h.spool != nil {
			if err := h.spool.Truncate(*size); err != nil {
				return s.fail(id, err)
			}
			h.dirty = true
		} else if size != nil && !h.isDir {
			if err := s.truncate(ctx, h.key, *size); err != nil {
				return s.fail(id, err)
			}
		}
		return s.sendStatus(id, statusOK, "")
	case fxpOpendir:
		return s.opendir(ctx, id, p)
	case fxpReaddir:
		h := s.handles[string(p.str())]
		if h == nil || !h.isDir {
			return s.sendStatus(id, statusFailure, "bad handle")
		}
		if h.pos >= len(h.entries) {
			return s.sendStatus(id, statusEOF, "")
		}
		end := h.pos + 100
		if end > len(h.entries) {
			end = len(h.entries)
		}
		entries := h.entries[h.pos:end]
		h.pos = end
		return s.sendName(id, entries)
	case fxpRemove:
		key := keyOf(string(p.str()))
		n, err := s.resolve(ctx, key)
		if err != nil {
			return s.fail(id, err)
		}
		if !n.exists || n.isDir {
			return s.sendStatus(id, statusNoSuchFile, "no such file")
		}
		if err := s.cfg.Store.DeleteObject(ctx, s.cfg.Bucket, key, ""); err != nil {
			return s.fail(id, err)
		}
		return s.sendStatus(id, statusOK, "")
	case fxpMkdir:
		key := keyOf(string(p.str()))
		decodeAttrs(p)
		if key == "" {
			return s.sendStatus(id, statusFailure, "already exists")
		}
		n, err := s.resolve(ctx, key)
		if err != nil {
			return s.fail(id, err)
		}
		if n.exists {
			return s.sendStatus(id, statusFailure, "already exists")
		}
		if parent := parentOf(key); parent != "" {
			pn, err := s.resolve(ctx, parent)
			if err != nil {
				return s.fail(id, err)
			}
			if !pn.exists || !pn.isDir {
				return s.sendStatus(id, statusNoSuchFile, "parent does not exist")
			}
		}
		if _, err := s.cfg.Store.PutObject(ctx, s.cfg.Bucket, key+"/",
			bytes.NewReader(nil), 0, objectstore.PutOptions{}); err != nil {
			return s.fail(id, err)
		}
		return s.sendStatus(id, statusOK, "")
	case fxpRmdir:
		key := keyOf(string(p.str()))
		if key == "" {
			return s.sendStatus(id, statusFailure, "cannot remove root")
		}
		n, err := s.resolve(ctx, key)
		if err != nil {
			return s.fail(id, err)
		}
		if !n.exists || !n.isDir {
			return s.sendStatus(id, statusNoSuchFile, "no such directory")
		}
		objects, prefixes, err := s.listAll(ctx, key+"/", "/")
		if err != nil {
			return s.fail(id, err)
		}
		for _, o := range objects {
			if o.Key != key+"/" {
				return s.sendStatus(id, statusFailure, "directory not empty")
			}
		}
		if len(prefixes) > 0 {
			return s.sendStatus(id, statusFailure, "directory not empty")
		}
		// Delete marker if present (implicit empty dir has none).
		s.cfg.Store.DeleteObject(ctx, s.cfg.Bucket, key+"/", "")
		return s.sendStatus(id, statusOK, "")
	case fxpRename:
		oldKey := keyOf(string(p.str()))
		newKey := keyOf(string(p.str()))
		return s.rename(ctx, id, oldKey, newKey, false)
	case fxpRealpath:
		key := keyOf(string(p.str()))
		name := "/" + key
		a := fileAttrs{isDir: true}
		if n, err := s.resolve(ctx, key); err == nil && n.exists {
			a = n.attrs()
		}
		return s.sendName(id, []dirEntry{{name: name, attrs: a}})
	case fxpExtended:
		name := string(p.str())
		if name == "posix-rename@openssh.com" {
			oldKey := keyOf(string(p.str()))
			newKey := keyOf(string(p.str()))
			return s.rename(ctx, id, oldKey, newKey, true)
		}
		return s.sendStatus(id, statusOpUnsupported, "unsupported extension "+name)
	default:
		return s.sendStatus(id, statusOpUnsupported,
			fmt.Sprintf("unsupported request %d", typ))
	}
}

func (s *sftpServer) open(ctx context.Context, id uint32, p *parser) bool {
	key := keyOf(string(p.str()))
	pflags := p.uint32()
	decodeAttrs(p)
	if p.err != nil || key == "" {
		return s.sendStatus(id, statusFailure, "bad path")
	}
	n, err := s.resolve(ctx, key)
	if err != nil {
		return s.fail(id, err)
	}
	if n.exists && n.isDir {
		return s.sendStatus(id, statusFailure, "is a directory")
	}
	wantWrite := pflags&(pflagWrite|pflagAppend) != 0
	if !wantWrite {
		if !n.exists {
			return s.sendStatus(id, statusNoSuchFile, "no such file")
		}
		return s.sendHandle(id, s.newHandle(&handle{key: key, size: n.obj.Size}))
	}
	if n.exists && pflags&pflagExcl != 0 && pflags&pflagCreat != 0 {
		return s.sendStatus(id, statusFailure, "already exists")
	}
	if !n.exists && pflags&pflagCreat == 0 {
		return s.sendStatus(id, statusNoSuchFile, "no such file")
	}
	if parent := parentOf(key); parent != "" {
		pn, err := s.resolve(ctx, parent)
		if err != nil {
			return s.fail(id, err)
		}
		if !pn.exists || !pn.isDir {
			return s.sendStatus(id, statusNoSuchFile, "parent does not exist")
		}
	}
	spool, err := os.CreateTemp("", "cqlite-sftp-*")
	if err != nil {
		return s.fail(id, err)
	}
	h := &handle{key: key, spool: spool, append: pflags&pflagAppend != 0}
	// Preload existing content unless truncating, so random-access writes
	// and appends preserve the rest of the file.
	if n.exists && pflags&pflagTrunc == 0 {
		_, rc, err := s.cfg.Store.GetObject(ctx, s.cfg.Bucket, key, "", 0, -1)
		if err != nil {
			spool.Close()
			os.Remove(spool.Name())
			return s.fail(id, err)
		}
		_, err = io.Copy(spool, rc)
		rc.Close()
		if err != nil {
			spool.Close()
			os.Remove(spool.Name())
			return s.fail(id, err)
		}
	} else {
		h.dirty = true // publish (possibly empty) on close
	}
	return s.sendHandle(id, s.newHandle(h))
}

func (s *sftpServer) closeHandle(ctx context.Context, id uint32, p *parser) bool {
	hid := string(p.str())
	h := s.handles[hid]
	if h == nil {
		return s.sendStatus(id, statusFailure, "bad handle")
	}
	delete(s.handles, hid)
	if h.spool != nil {
		name := h.spool.Name()
		defer os.Remove(name)
		if h.dirty {
			if _, err := h.spool.Seek(0, io.SeekStart); err != nil {
				h.spool.Close()
				return s.fail(id, err)
			}
			st, err := h.spool.Stat()
			if err != nil {
				h.spool.Close()
				return s.fail(id, err)
			}
			_, err = s.cfg.Store.PutObject(ctx, s.cfg.Bucket, h.key,
				h.spool, st.Size(), objectstore.PutOptions{})
			h.spool.Close()
			if err != nil {
				return s.fail(id, err)
			}
		} else {
			h.spool.Close()
		}
	}
	return s.sendStatus(id, statusOK, "")
}

func (s *sftpServer) read(ctx context.Context, id uint32, p *parser) bool {
	h := s.handles[string(p.str())]
	offset := int64(p.uint64())
	length := p.uint32()
	if h == nil || h.isDir || h.spool != nil {
		return s.sendStatus(id, statusFailure, "bad handle")
	}
	if length > 256<<10 {
		length = 256 << 10
	}
	if offset >= h.size {
		return s.sendStatus(id, statusEOF, "")
	}
	_, rc, err := s.cfg.Store.GetObject(ctx, s.cfg.Bucket, h.key, "", offset, int64(length))
	if err != nil {
		return s.fail(id, err)
	}
	data, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		return s.fail(id, err)
	}
	if len(data) == 0 {
		return s.sendStatus(id, statusEOF, "")
	}
	var b bytes.Buffer
	b.WriteByte(103) // SSH_FXP_DATA
	putUint32(&b, id)
	putString(&b, data)
	return s.send(b.Bytes())
}

func (s *sftpServer) write(id uint32, p *parser) bool {
	h := s.handles[string(p.str())]
	offset := int64(p.uint64())
	data := p.str()
	if h == nil || h.spool == nil || p.err != nil {
		return s.sendStatus(id, statusFailure, "bad handle")
	}
	var err error
	if h.append {
		_, err = h.spool.Write(data)
	} else {
		_, err = h.spool.WriteAt(data, offset)
	}
	if err != nil {
		return s.fail(id, err)
	}
	h.dirty = true
	return s.sendStatus(id, statusOK, "")
}

func (s *sftpServer) opendir(ctx context.Context, id uint32, p *parser) bool {
	key := keyOf(string(p.str()))
	n, err := s.resolve(ctx, key)
	if err != nil {
		return s.fail(id, err)
	}
	if !n.exists || !n.isDir {
		return s.sendStatus(id, statusNoSuchFile, "no such directory")
	}
	prefix := ""
	if key != "" {
		prefix = key + "/"
	}
	objects, prefixes, err := s.listAll(ctx, prefix, "/")
	if err != nil {
		return s.fail(id, err)
	}
	var entries []dirEntry
	seen := map[string]bool{}
	for _, cp := range prefixes {
		name := strings.TrimSuffix(strings.TrimPrefix(cp, prefix), "/")
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		entries = append(entries, dirEntry{name: name, attrs: fileAttrs{isDir: true}})
	}
	for _, o := range objects {
		if o.Key == prefix {
			continue // own marker
		}
		name := strings.TrimPrefix(o.Key, prefix)
		if name == "" || strings.Contains(name, "/") {
			continue
		}
		if strings.HasSuffix(name, "/") {
			// Subdirectory marker that arrived as an object.
			dname := strings.TrimSuffix(name, "/")
			if !seen[dname] {
				seen[dname] = true
				entries = append(entries, dirEntry{name: dname,
					attrs: fileAttrs{isDir: true, mtime: o.ModifiedAt}})
			}
			continue
		}
		entries = append(entries, dirEntry{name: name,
			attrs: fileAttrs{size: o.Size, mtime: o.ModifiedAt}})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].name < entries[j].name })
	return s.sendHandle(id, s.newHandle(&handle{key: key, isDir: true, entries: entries}))
}

func (s *sftpServer) rename(ctx context.Context, id uint32, oldKey, newKey string, overwrite bool) bool {
	if oldKey == "" || newKey == "" || oldKey == newKey {
		return s.sendStatus(id, statusFailure, "bad rename")
	}
	if strings.HasPrefix(newKey, oldKey+"/") {
		return s.sendStatus(id, statusFailure, "cannot move into own subtree")
	}
	n, err := s.resolve(ctx, oldKey)
	if err != nil {
		return s.fail(id, err)
	}
	if !n.exists {
		return s.sendStatus(id, statusNoSuchFile, "no such file")
	}
	if dn, err := s.resolve(ctx, newKey); err == nil && dn.exists && !overwrite {
		return s.sendStatus(id, statusFailure, "destination exists")
	}
	if parent := parentOf(newKey); parent != "" {
		pn, err := s.resolve(ctx, parent)
		if err != nil {
			return s.fail(id, err)
		}
		if !pn.exists || !pn.isDir {
			return s.sendStatus(id, statusNoSuchFile, "parent does not exist")
		}
	}
	if !n.isDir {
		if _, err := s.cfg.Store.CopyObject(ctx, s.cfg.Bucket, oldKey,
			s.cfg.Bucket, newKey, objectstore.PutOptions{}); err != nil {
			return s.fail(id, err)
		}
		if err := s.cfg.Store.DeleteObject(ctx, s.cfg.Bucket, oldKey, ""); err != nil {
			return s.fail(id, err)
		}
		return s.sendStatus(id, statusOK, "")
	}
	// Directory: copy every object under the prefix, then delete originals.
	objects, _, err := s.listAll(ctx, oldKey+"/", "")
	if err != nil {
		return s.fail(id, err)
	}
	if len(objects) == 0 {
		// Implicit/explicit empty dir: just create the new marker.
		if _, err := s.cfg.Store.PutObject(ctx, s.cfg.Bucket, newKey+"/",
			bytes.NewReader(nil), 0, objectstore.PutOptions{}); err != nil {
			return s.fail(id, err)
		}
	}
	for _, o := range objects {
		dst := newKey + strings.TrimPrefix(o.Key, oldKey)
		if _, err := s.cfg.Store.CopyObject(ctx, s.cfg.Bucket, o.Key,
			s.cfg.Bucket, dst, objectstore.PutOptions{}); err != nil {
			return s.fail(id, err)
		}
	}
	for _, o := range objects {
		if err := s.cfg.Store.DeleteObject(ctx, s.cfg.Bucket, o.Key, ""); err != nil {
			return s.fail(id, err)
		}
	}
	return s.sendStatus(id, statusOK, "")
}

// truncate resizes an object to size, preserving the prefix (zero-extending
// when growing), via a spool file.
func (s *sftpServer) truncate(ctx context.Context, key string, size int64) error {
	n, err := s.resolve(ctx, key)
	if err != nil {
		return err
	}
	if !n.exists || n.isDir {
		return objectstore.ErrNoSuchKey
	}
	if n.obj.Size == size {
		return nil
	}
	spool, err := os.CreateTemp("", "cqlite-sftp-*")
	if err != nil {
		return err
	}
	defer func() { spool.Close(); os.Remove(spool.Name()) }()
	keep := size
	if n.obj.Size < keep {
		keep = n.obj.Size
	}
	if keep > 0 {
		_, rc, err := s.cfg.Store.GetObject(ctx, s.cfg.Bucket, key, "", 0, keep)
		if err != nil {
			return err
		}
		_, err = io.Copy(spool, rc)
		rc.Close()
		if err != nil {
			return err
		}
	}
	if err := spool.Truncate(size); err != nil {
		return err
	}
	if _, err := spool.Seek(0, io.SeekStart); err != nil {
		return err
	}
	_, err = s.cfg.Store.PutObject(ctx, s.cfg.Bucket, key, spool, size, objectstore.PutOptions{})
	return err
}
