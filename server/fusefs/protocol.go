package fusefs

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/oarkflow/cqlite/objectstore"
)

// FUSE wire protocol (linux/include/uapi/linux/fuse.h), little-endian.
// Only the subset in the package doc is implemented; anything else gets
// ENOSYS, xattrs get ENOTSUP — loudly, never a silent fake success.

const (
	opLookup      = 1
	opForget      = 2
	opGetattr     = 3
	opSetattr     = 4
	opReadlink    = 5
	opSymlink     = 6
	opMknod       = 8
	opMkdir       = 9
	opUnlink      = 10
	opRmdir       = 11
	opRename      = 12
	opLink        = 13
	opOpen        = 14
	opRead        = 15
	opWrite       = 16
	opStatfs      = 17
	opRelease     = 18
	opFsync       = 20
	opSetxattr    = 21
	opGetxattr    = 22
	opListxattr   = 23
	opRemovexattr = 24
	opFlush       = 25
	opInit        = 26
	opOpendir     = 27
	opReaddir     = 28
	opReleasedir  = 29
	opFsyncdir    = 30
	opAccess      = 34
	opCreate      = 35
	opInterrupt   = 36
	opDestroy     = 38
	opBatchForget = 42
	opRename2     = 45
)

const (
	inHeaderSize  = 40
	outHeaderSize = 16
	attrSize      = 88
	entryOutSize  = 128
	attrOutSize   = 104
	openOutSize   = 16
	maxWrite      = 1 << 20
	maxPacket     = maxWrite + 64<<10
)

const (
	fuseAsyncRead = 1 << 0
	fuseBigWrites = 1 << 5
)

const (
	sIFDIR = 0o040000
	sIFREG = 0o100000
	dtDir  = 4
	dtReg  = 8
)

type inHeader struct {
	Len    uint32
	Opcode uint32
	Unique uint64
	NodeID uint64
	UID    uint32
	GID    uint32
	PID    uint32
}

func decodeInHeader(b []byte) (inHeader, error) {
	if len(b) < inHeaderSize {
		return inHeader{}, fmt.Errorf("fusefs: short header %d", len(b))
	}
	return inHeader{
		Len:    binary.LittleEndian.Uint32(b[0:]),
		Opcode: binary.LittleEndian.Uint32(b[4:]),
		Unique: binary.LittleEndian.Uint64(b[8:]),
		NodeID: binary.LittleEndian.Uint64(b[16:]),
		UID:    binary.LittleEndian.Uint32(b[24:]),
		GID:    binary.LittleEndian.Uint32(b[28:]),
		PID:    binary.LittleEndian.Uint32(b[32:]),
	}, nil
}

func encodeReply(unique uint64, errno int32, payload []byte) []byte {
	out := make([]byte, outHeaderSize+len(payload))
	binary.LittleEndian.PutUint32(out[0:], uint32(len(out)))
	binary.LittleEndian.PutUint32(out[4:], uint32(errno))
	binary.LittleEndian.PutUint64(out[8:], unique)
	copy(out[outHeaderSize:], payload)
	return out
}

// errnoFor maps store/filesystem errors to negative FUSE errnos.
func errnoFor(err error) int32 {
	switch {
	case err == nil:
		return 0
	case errors.Is(err, objectstore.ErrNoSuchKey), errors.Is(err, objectstore.ErrNoSuchBucket):
		return -int32(syscall.ENOENT)
	case errors.Is(err, objectstore.ErrBucketExists), errors.Is(err, objectstore.ErrPreconditionFailed), errors.Is(err, errExist):
		return -int32(syscall.EEXIST)
	case errors.Is(err, objectstore.ErrBucketNotEmpty), errors.Is(err, errNotEmpty):
		return -int32(syscall.ENOTEMPTY)
	case errors.Is(err, objectstore.ErrQuotaExceeded):
		return -int32(syscall.ENOSPC)
	case errors.Is(err, errIsDir):
		return -int32(syscall.EISDIR)
	case errors.Is(err, errNotDir):
		return -int32(syscall.ENOTDIR)
	case errors.Is(err, errInvalid), errors.Is(err, objectstore.ErrInvalidBucketName):
		return -int32(syscall.EINVAL)
	case errors.Is(err, os.ErrPermission):
		return -int32(syscall.EACCES)
	default:
		return -int32(syscall.EIO)
	}
}

// encodeAttr writes a fuse_attr (88 bytes).
func (fs *filesystem) encodeAttr(dst []byte, ino uint64, st statInfo) {
	for i := range dst[:attrSize] {
		dst[i] = 0
	}
	le := binary.LittleEndian
	le.PutUint64(dst[0:], ino)
	le.PutUint64(dst[8:], uint64(st.size))
	blocks := uint64(0)
	if st.size > 0 {
		blocks = uint64((st.size + 511) / 512)
	}
	le.PutUint64(dst[16:], blocks)
	mtime := st.mtime
	if mtime.IsZero() {
		mtime = time.Now()
	}
	sec := uint64(mtime.Unix())
	nsec := uint32(mtime.Nanosecond())
	le.PutUint64(dst[24:], sec) // atime
	le.PutUint64(dst[32:], sec) // mtime
	le.PutUint64(dst[40:], sec) // ctime
	le.PutUint32(dst[48:], nsec)
	le.PutUint32(dst[52:], nsec)
	le.PutUint32(dst[56:], nsec)
	mode := uint32(sIFREG | 0o644)
	nlink := uint32(1)
	if st.isDir {
		mode = sIFDIR | 0o755
		nlink = 2
	}
	le.PutUint32(dst[60:], mode)
	le.PutUint32(dst[64:], nlink)
	le.PutUint32(dst[68:], fs.uid)
	le.PutUint32(dst[72:], fs.gid)
	le.PutUint32(dst[76:], 0)    // rdev
	le.PutUint32(dst[80:], 4096) // blksize
	le.PutUint32(dst[84:], 0)    // flags
}

// entryReply builds fuse_entry_out for a resolved key (interning its inode).
func (fs *filesystem) entryReply(st statInfo) []byte {
	ino := fs.intern(st.key, st.isDir)
	out := make([]byte, entryOutSize)
	le := binary.LittleEndian
	le.PutUint64(out[0:], ino)
	le.PutUint64(out[8:], 1)  // generation
	le.PutUint64(out[16:], 1) // entry_valid seconds
	le.PutUint64(out[24:], 1) // attr_valid seconds
	fs.encodeAttr(out[40:], ino, st)
	return out
}

func (fs *filesystem) attrReply(ino uint64, st statInfo) []byte {
	out := make([]byte, attrOutSize)
	binary.LittleEndian.PutUint64(out[0:], 1) // attr_valid seconds
	fs.encodeAttr(out[16:], ino, st)
	return out
}

func openReply(fh uint64) []byte {
	out := make([]byte, openOutSize)
	binary.LittleEndian.PutUint64(out[0:], fh)
	// open_flags 0: no direct_io/keep_cache claims; kernel caches normally
	// and revalidates via GETATTR (1s validity above).
	return out
}

func cstring(b []byte) (string, []byte) {
	i := 0
	for i < len(b) && b[i] != 0 {
		i++
	}
	s := string(b[:i])
	if i < len(b) {
		return s, b[i+1:]
	}
	return s, nil
}

// server dispatches FUSE requests for one connection.
type server struct {
	fs      *filesystem
	wmu     sync.Mutex
	w       io.Writer
	wg      sync.WaitGroup
	initMaj uint32
	initMin uint32
}

func (s *server) reply(unique uint64, errno int32, payload []byte) {
	buf := encodeReply(unique, errno, payload)
	s.wmu.Lock()
	defer s.wmu.Unlock()
	_, _ = s.w.Write(buf) // one Write per reply: /dev/fuse is packet-oriented
}

// servePacket reads one request per Read (required for /dev/fuse: each
// read returns exactly one request; a second read would consume the next).
func (s *server) servePacket(r io.Reader) error {
	buf := make([]byte, maxPacket)
	for {
		n, err := r.Read(buf)
		if err != nil {
			s.wg.Wait()
			if errors.Is(err, io.EOF) || errors.Is(err, os.ErrClosed) {
				return nil
			}
			return err
		}
		if n < inHeaderSize {
			continue
		}
		pkt := make([]byte, n)
		copy(pkt, buf[:n])
		s.dispatch(pkt)
	}
}

// serveStream reads length-prefixed requests from a stream (socketpair in
// tests; a real /dev/fuse fd must use servePacket).
func (s *server) serveStream(r io.Reader) error {
	hdr := make([]byte, inHeaderSize)
	for {
		if _, err := io.ReadFull(r, hdr); err != nil {
			s.wg.Wait()
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, os.ErrClosed) {
				return nil
			}
			return err
		}
		h, err := decodeInHeader(hdr)
		if err != nil || h.Len < inHeaderSize || h.Len > maxPacket {
			return fmt.Errorf("fusefs: bad request length %d", h.Len)
		}
		pkt := make([]byte, h.Len)
		copy(pkt, hdr)
		if _, err := io.ReadFull(r, pkt[inHeaderSize:]); err != nil {
			s.wg.Wait()
			return err
		}
		s.dispatch(pkt)
	}
}

func (s *server) dispatch(pkt []byte) {
	h, err := decodeInHeader(pkt)
	if err != nil {
		return
	}
	payload := pkt[inHeaderSize:]
	if int(h.Len) <= len(pkt) && h.Len >= inHeaderSize {
		payload = pkt[inHeaderSize:h.Len]
	}
	// FORGET-family and DESTROY/INTERRUPT have no reply.
	switch h.Opcode {
	case opForget:
		if len(payload) >= 8 {
			s.fs.forget(h.NodeID, binary.LittleEndian.Uint64(payload))
		}
		return
	case opBatchForget:
		if len(payload) >= 4 {
			count := binary.LittleEndian.Uint32(payload)
			off := 8 // fuse_batch_forget_in {count, dummy}
			for i := uint32(0); i < count && off+16 <= len(payload); i++ {
				ino := binary.LittleEndian.Uint64(payload[off:])
				nl := binary.LittleEndian.Uint64(payload[off+8:])
				s.fs.forget(ino, nl)
				off += 16
			}
		}
		return
	case opDestroy, opInterrupt:
		return
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.handle(h, payload)
	}()
}

func (s *server) handle(h inHeader, p []byte) {
	ctx := context.Background()
	fs := s.fs
	le := binary.LittleEndian
	fail := func(err error) { s.reply(h.Unique, errnoFor(err), nil) }
	enoent := func() { s.reply(h.Unique, -int32(syscall.ENOENT), nil) }

	switch h.Opcode {
	case opInit:
		if len(p) < 16 {
			fail(errInvalid)
			return
		}
		s.initMaj = le.Uint32(p[0:])
		s.initMin = le.Uint32(p[4:])
		maxReadahead := le.Uint32(p[8:])
		out := make([]byte, 64) // fuse_init_out, modern size; kernel truncates
		minor := s.initMin
		if minor > 31 {
			minor = 31
		}
		le.PutUint32(out[0:], 7)
		le.PutUint32(out[4:], minor)
		le.PutUint32(out[8:], maxReadahead)
		le.PutUint32(out[12:], fuseAsyncRead|fuseBigWrites)
		le.PutUint16(out[16:], 16) // max_background
		le.PutUint16(out[18:], 12) // congestion_threshold
		le.PutUint32(out[20:], maxWrite)
		le.PutUint32(out[24:], 1) // time_gran (ns granularity claim: 1)
		le.PutUint16(out[28:], 256)
		s.reply(h.Unique, 0, out)

	case opLookup:
		parent, ok := fs.lookupNode(h.NodeID)
		if !ok {
			enoent()
			return
		}
		name, _ := cstring(p)
		if !validName(name) {
			enoent()
			return
		}
		st := fs.stat(ctx, joinKey(parent.key, name))
		if !st.exists {
			enoent()
			return
		}
		s.reply(h.Unique, 0, fs.entryReply(st))

	case opGetattr:
		n, ok := fs.lookupNode(h.NodeID)
		if !ok {
			enoent()
			return
		}
		st := fs.stat(ctx, n.key)
		if !st.exists {
			enoent()
			return
		}
		s.reply(h.Unique, 0, fs.attrReply(h.NodeID, st))

	case opSetattr:
		n, ok := fs.lookupNode(h.NodeID)
		if !ok || len(p) < 88 {
			enoent()
			return
		}
		valid := le.Uint32(p[0:])
		const fattrSize = 1 << 3
		if valid&fattrSize != 0 {
			size := int64(le.Uint64(p[16:]))
			if n.isDir {
				fail(errIsDir)
				return
			}
			spool, err := fs.spoolFor(ctx, n.key, false)
			if err != nil {
				fail(err)
				return
			}
			defer func() { spool.Close(); os.Remove(spool.Name()) }()
			if err := spool.Truncate(size); err != nil {
				fail(err)
				return
			}
			if err := fs.publish(ctx, n.key, spool); err != nil {
				fail(err)
				return
			}
		}
		// mode/uid/gid/times: accepted, not persisted (documented).
		st := fs.stat(ctx, n.key)
		if !st.exists {
			enoent()
			return
		}
		s.reply(h.Unique, 0, fs.attrReply(h.NodeID, st))

	case opAccess:
		n, ok := fs.lookupNode(h.NodeID)
		if !ok || !fs.stat(ctx, n.key).exists {
			enoent()
			return
		}
		s.reply(h.Unique, 0, nil)

	case opOpendir:
		n, ok := fs.lookupNode(h.NodeID)
		if !ok {
			enoent()
			return
		}
		st := fs.stat(ctx, n.key)
		if !st.exists {
			enoent()
			return
		}
		if !st.isDir {
			fail(errNotDir)
			return
		}
		fh := fs.newHandle(&handle{ino: h.NodeID, key: n.key, isDir: true})
		s.reply(h.Unique, 0, openReply(fh))

	case opReaddir:
		if len(p) < 40 {
			fail(errInvalid)
			return
		}
		fh := le.Uint64(p[0:])
		offset := le.Uint64(p[8:])
		size := le.Uint32(p[16:])
		hd, ok := fs.getHandle(fh)
		key := ""
		if ok {
			key = hd.key
		} else if n, ok2 := fs.lookupNode(h.NodeID); ok2 {
			key = n.key
		} else {
			enoent()
			return
		}
		entries, err := fs.listDir(ctx, key)
		if err != nil {
			fail(err)
			return
		}
		type ent struct {
			name  string
			isDir bool
			key   string
		}
		all := []ent{{".", true, key}, {"..", true, parentKey(key)}}
		for _, e := range entries {
			all = append(all, ent{e.name, e.isDir, joinKey(key, e.name)})
		}
		var out []byte
		for i := int(offset); i < len(all); i++ {
			e := all[i]
			ino := fs.intern(e.key, e.isDir)
			// READDIR does not take a lookup reference in FUSE (only
			// READDIRPLUS does); undo intern's ref bump.
			fs.forget(ino, 1)
			if ino == rootIno {
				// forget() never drops root; keep its ref stable.
			}
			namelen := len(e.name)
			recLen := (24 + namelen + 7) &^ 7
			if len(out)+recLen > int(size) && len(out) > 0 {
				break
			}
			rec := make([]byte, recLen)
			le.PutUint64(rec[0:], ino)
			le.PutUint64(rec[8:], uint64(i+1)) // next offset cookie
			le.PutUint32(rec[16:], uint32(namelen))
			typ := uint32(dtReg)
			if e.isDir {
				typ = dtDir
			}
			le.PutUint32(rec[20:], typ)
			copy(rec[24:], e.name)
			out = append(out, rec...)
		}
		s.reply(h.Unique, 0, out)

	case opReleasedir, opRelease:
		if len(p) >= 8 {
			fh := le.Uint64(p[0:])
			if hd := fs.dropHandle(fh); hd != nil && hd.spool != nil {
				if hd.dirty {
					_ = fs.publish(ctx, hd.key, hd.spool)
				}
				hd.spool.Close()
				os.Remove(hd.spool.Name())
			}
		}
		s.reply(h.Unique, 0, nil)

	case opOpen:
		n, ok := fs.lookupNode(h.NodeID)
		if !ok || len(p) < 4 {
			enoent()
			return
		}
		flags := le.Uint32(p[0:])
		st := fs.stat(ctx, n.key)
		if !st.exists {
			enoent()
			return
		}
		if st.isDir {
			fail(errIsDir)
			return
		}
		hd := &handle{ino: h.NodeID, key: n.key}
		accMode := flags & 0o3 // O_RDONLY=0 O_WRONLY=1 O_RDWR=2
		if accMode != 0 || flags&syscall.O_TRUNC != 0 {
			spool, err := fs.spoolFor(ctx, n.key, flags&syscall.O_TRUNC != 0)
			if err != nil {
				fail(err)
				return
			}
			hd.spool = spool
			hd.dirty = flags&syscall.O_TRUNC != 0
		}
		fh := fs.newHandle(hd)
		s.reply(h.Unique, 0, openReply(fh))

	case opCreate:
		parent, ok := fs.lookupNode(h.NodeID)
		if !ok || len(p) < 16 {
			enoent()
			return
		}
		// fuse_create_in {flags, mode, umask, open_flags} then name
		flags := le.Uint32(p[0:])
		name, _ := cstring(p[16:])
		if !validName(name) {
			fail(errInvalid)
			return
		}
		key := joinKey(parent.key, name)
		if st := fs.stat(ctx, key); st.exists && st.isDir {
			fail(errIsDir)
			return
		}
		spool, err := fs.spoolFor(ctx, key, flags&syscall.O_TRUNC != 0)
		if err != nil {
			fail(err)
			return
		}
		// Publish immediately so the entry is real even before close.
		if err := fs.publish(ctx, key, spool); err != nil {
			spool.Close()
			os.Remove(spool.Name())
			fail(err)
			return
		}
		hd := &handle{key: key, spool: spool}
		fh := fs.newHandle(hd)
		st := fs.stat(ctx, key)
		hd.ino = fs.intern(key, false)
		fs.forget(hd.ino, 1) // entryReply interns again for the lookup ref
		out := append(fs.entryReply(st), openReply(fh)...)
		s.reply(h.Unique, 0, out)

	case opRead:
		if len(p) < 40 {
			fail(errInvalid)
			return
		}
		fh := le.Uint64(p[0:])
		offset := int64(le.Uint64(p[8:]))
		size := int64(le.Uint32(p[16:]))
		key := ""
		if hd, ok := fs.getHandle(fh); ok {
			key = hd.key
			if hd.spool != nil {
				buf := make([]byte, size)
				n, err := hd.spool.ReadAt(buf, offset)
				if err != nil && err != io.EOF {
					fail(err)
					return
				}
				s.reply(h.Unique, 0, buf[:n])
				return
			}
		} else if n, ok2 := fs.lookupNode(h.NodeID); ok2 {
			key = n.key
		} else {
			enoent()
			return
		}
		_, rc, err := fs.store.GetObject(ctx, fs.bucket, key, "", offset, size)
		if err != nil {
			fail(err)
			return
		}
		data, err := io.ReadAll(io.LimitReader(rc, size))
		rc.Close()
		if err != nil {
			fail(err)
			return
		}
		s.reply(h.Unique, 0, data)

	case opWrite:
		if len(p) < 40 {
			fail(errInvalid)
			return
		}
		fh := le.Uint64(p[0:])
		offset := int64(le.Uint64(p[8:]))
		size := le.Uint32(p[16:])
		data := p[40:]
		if uint32(len(data)) > size {
			data = data[:size]
		}
		hd, ok := fs.getHandle(fh)
		if !ok || hd.spool == nil {
			s.reply(h.Unique, -int32(syscall.EBADF), nil)
			return
		}
		n, err := hd.spool.WriteAt(data, offset)
		if err != nil {
			fail(err)
			return
		}
		hd.dirty = true
		out := make([]byte, 8)
		le.PutUint32(out[0:], uint32(n))
		s.reply(h.Unique, 0, out)

	case opFlush, opFsync, opFsyncdir:
		if len(p) >= 8 {
			if hd, ok := fs.getHandle(le.Uint64(p[0:])); ok && hd.spool != nil && hd.dirty {
				if err := fs.publish(ctx, hd.key, hd.spool); err != nil {
					fail(err)
					return
				}
				hd.dirty = false
			}
		}
		s.reply(h.Unique, 0, nil)

	case opMkdir:
		parent, ok := fs.lookupNode(h.NodeID)
		if !ok || len(p) < 8 {
			enoent()
			return
		}
		name, _ := cstring(p[8:]) // fuse_mkdir_in {mode, umask}
		if !validName(name) {
			fail(errInvalid)
			return
		}
		key := joinKey(parent.key, name)
		if fs.stat(ctx, key).exists {
			fail(errExist)
			return
		}
		if _, err := fs.store.PutObject(ctx, fs.bucket, key+"/", strings.NewReader(""), 0, objectstore.PutOptions{}); err != nil {
			fail(err)
			return
		}
		s.reply(h.Unique, 0, fs.entryReply(fs.stat(ctx, key)))

	case opMknod:
		parent, ok := fs.lookupNode(h.NodeID)
		if !ok || len(p) < 16 {
			enoent()
			return
		}
		mode := le.Uint32(p[0:])
		name, _ := cstring(p[16:])
		if mode&sIFREG == 0 || !validName(name) {
			s.reply(h.Unique, -int32(syscall.EPERM), nil)
			return
		}
		key := joinKey(parent.key, name)
		if fs.stat(ctx, key).exists {
			fail(errExist)
			return
		}
		if _, err := fs.store.PutObject(ctx, fs.bucket, key, strings.NewReader(""), 0, objectstore.PutOptions{}); err != nil {
			fail(err)
			return
		}
		s.reply(h.Unique, 0, fs.entryReply(fs.stat(ctx, key)))

	case opUnlink:
		parent, ok := fs.lookupNode(h.NodeID)
		if !ok {
			enoent()
			return
		}
		name, _ := cstring(p)
		key := joinKey(parent.key, name)
		st := fs.stat(ctx, key)
		if !st.exists {
			enoent()
			return
		}
		if st.isDir {
			fail(errIsDir)
			return
		}
		if err := fs.store.DeleteObject(ctx, fs.bucket, key, ""); err != nil {
			fail(err)
			return
		}
		s.reply(h.Unique, 0, nil)

	case opRmdir:
		parent, ok := fs.lookupNode(h.NodeID)
		if !ok {
			enoent()
			return
		}
		name, _ := cstring(p)
		key := joinKey(parent.key, name)
		st := fs.stat(ctx, key)
		if !st.exists {
			enoent()
			return
		}
		if !st.isDir {
			fail(errNotDir)
			return
		}
		entries, err := fs.listDir(ctx, key)
		if err != nil {
			fail(err)
			return
		}
		if len(entries) > 0 {
			fail(errNotEmpty)
			return
		}
		_ = fs.store.DeleteObject(ctx, fs.bucket, key+"/", "")
		s.reply(h.Unique, 0, nil)

	case opRename, opRename2:
		parent, ok := fs.lookupNode(h.NodeID)
		if !ok {
			enoent()
			return
		}
		var newDirIno uint64
		var rest []byte
		if h.Opcode == opRename {
			if len(p) < 8 {
				fail(errInvalid)
				return
			}
			newDirIno = le.Uint64(p[0:])
			rest = p[8:]
		} else {
			if len(p) < 16 {
				fail(errInvalid)
				return
			}
			newDirIno = le.Uint64(p[0:])
			flags := le.Uint32(p[8:])
			if flags != 0 { // RENAME_EXCHANGE/NOREPLACE unsupported
				s.reply(h.Unique, -int32(syscall.ENOSYS), nil)
				return
			}
			rest = p[16:]
		}
		newParent, ok := fs.lookupNode(newDirIno)
		if !ok {
			enoent()
			return
		}
		oldName, rest2 := cstring(rest)
		newName, _ := cstring(rest2)
		if !validName(oldName) || !validName(newName) {
			fail(errInvalid)
			return
		}
		err := fs.renameKey(ctx, joinKey(parent.key, oldName), joinKey(newParent.key, newName))
		if err != nil {
			fail(err)
			return
		}
		s.reply(h.Unique, 0, nil)

	case opStatfs:
		out := make([]byte, 80)       // fuse_kstatfs
		le.PutUint64(out[0:], 1<<30)  // blocks
		le.PutUint64(out[8:], 1<<30)  // bfree
		le.PutUint64(out[16:], 1<<30) // bavail
		le.PutUint64(out[24:], 1<<30) // files
		le.PutUint64(out[32:], 1<<30) // ffree
		le.PutUint32(out[40:], 4096)  // bsize
		le.PutUint32(out[44:], 255)   // namelen
		le.PutUint32(out[48:], 4096)  // frsize
		s.reply(h.Unique, 0, out)

	case opGetxattr, opListxattr, opSetxattr, opRemovexattr:
		s.reply(h.Unique, -int32(syscall.ENOTSUP), nil)

	case opSymlink, opLink, opReadlink:
		s.reply(h.Unique, -int32(syscall.EPERM), nil)

	default:
		s.reply(h.Unique, -int32(syscall.ENOSYS), nil)
	}
}

func parentKey(key string) string {
	if i := strings.LastIndex(key, "/"); i >= 0 {
		return key[:i]
	}
	return ""
}
