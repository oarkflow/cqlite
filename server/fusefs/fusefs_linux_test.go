//go:build linux

package fusefs

import (
	"context"
	"encoding/binary"
	"io"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/oarkflow/cqlite/objectstore"
)

// These tests drive the FUSE wire protocol with synthetic kernel requests
// over a socketpair. There is no /dev/fuse on this VM, so a real kernel
// mount is NOT tested here — only protocol encode/decode + semantics
// against a real objectstore.

type fuseClient struct {
	t      *testing.T
	f      *os.File
	unique uint64
}

func (c *fuseClient) call(opcode uint32, nodeid uint64, payload []byte) (int32, []byte) {
	c.t.Helper()
	c.unique++
	unique := c.unique
	req := make([]byte, inHeaderSize+len(payload))
	le := binary.LittleEndian
	le.PutUint32(req[0:], uint32(len(req)))
	le.PutUint32(req[4:], opcode)
	le.PutUint64(req[8:], unique)
	le.PutUint64(req[16:], nodeid)
	copy(req[inHeaderSize:], payload)
	if _, err := c.f.Write(req); err != nil {
		c.t.Fatalf("write op %d: %v", opcode, err)
	}
	hdr := make([]byte, outHeaderSize)
	if _, err := io.ReadFull(c.f, hdr); err != nil {
		c.t.Fatalf("read reply op %d: %v", opcode, err)
	}
	length := le.Uint32(hdr[0:])
	errno := int32(le.Uint32(hdr[4:]))
	if got := le.Uint64(hdr[8:]); got != unique {
		c.t.Fatalf("op %d: reply unique %d, want %d", opcode, got, unique)
	}
	if length < outHeaderSize {
		c.t.Fatalf("op %d: bad reply length %d", opcode, length)
	}
	body := make([]byte, length-outHeaderSize)
	if _, err := io.ReadFull(c.f, body); err != nil {
		c.t.Fatalf("read reply body op %d: %v", opcode, err)
	}
	return errno, body
}

// callNoReply sends a request that must produce no reply (FORGET).
func (c *fuseClient) callNoReply(opcode uint32, nodeid uint64, payload []byte) {
	c.t.Helper()
	c.unique++
	req := make([]byte, inHeaderSize+len(payload))
	le := binary.LittleEndian
	le.PutUint32(req[0:], uint32(len(req)))
	le.PutUint32(req[4:], opcode)
	le.PutUint64(req[8:], c.unique)
	le.PutUint64(req[16:], nodeid)
	copy(req[inHeaderSize:], payload)
	if _, err := c.f.Write(req); err != nil {
		c.t.Fatalf("write op %d: %v", opcode, err)
	}
}

func entryIno(t *testing.T, body []byte) uint64 {
	t.Helper()
	if len(body) < entryOutSize {
		t.Fatalf("entry reply %d bytes, want >= %d", len(body), entryOutSize)
	}
	return binary.LittleEndian.Uint64(body[0:])
}

func entryMode(body []byte) uint32 {
	// fuse_entry_out attr at offset 40, mode at attr+60.
	return binary.LittleEndian.Uint32(body[40+60:])
}

func entrySize(body []byte) uint64 {
	return binary.LittleEndian.Uint64(body[40+8:])
}

func setupFuse(t *testing.T) (*fuseClient, *objectstore.Store) {
	t.Helper()
	store, err := objectstore.Open(t.TempDir(), objectstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	ctx := context.Background()
	if err := store.CreateBucket(ctx, "files"); err != nil {
		t.Fatal(err)
	}
	put := func(key, content string) {
		if _, err := store.PutObject(ctx, "files", key, strings.NewReader(content), int64(len(content)), objectstore.PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	put("hello.txt", "hello fuse world")
	put("docs/", "")
	put("docs/readme.md", "# readme")
	put("docs/deep/nested.txt", "nested")

	fs, err := newFilesystem(store, "files")
	if err != nil {
		t.Fatal(err)
	}
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	serverEnd := os.NewFile(uintptr(fds[0]), "fuse-server")
	clientEnd := os.NewFile(uintptr(fds[1]), "fuse-client")
	srv := &server{fs: fs, w: serverEnd}
	done := make(chan error, 1)
	go func() { done <- srv.serveStream(serverEnd) }()
	t.Cleanup(func() {
		clientEnd.Close()
		serverEnd.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("serve loop did not exit")
		}
	})
	_ = clientEnd.SetDeadline(time.Now().Add(30 * time.Second))
	return &fuseClient{t: t, f: clientEnd}, store
}

func TestFuseProtocol(t *testing.T) {
	c, store := setupFuse(t)
	ctx := context.Background()
	le := binary.LittleEndian

	// INIT: kernel 7.36 -> we answer 7.31, max_write set.
	initIn := make([]byte, 64)
	le.PutUint32(initIn[0:], 7)
	le.PutUint32(initIn[4:], 36)
	le.PutUint32(initIn[8:], 128<<10)
	errno, body := c.call(opInit, 0, initIn)
	if errno != 0 || len(body) != 64 {
		t.Fatalf("INIT errno=%d len=%d", errno, len(body))
	}
	if le.Uint32(body[0:]) != 7 || le.Uint32(body[4:]) != 31 {
		t.Fatalf("INIT version %d.%d, want 7.31", le.Uint32(body[0:]), le.Uint32(body[4:]))
	}
	if le.Uint32(body[20:]) != maxWrite {
		t.Fatalf("INIT max_write %d", le.Uint32(body[20:]))
	}

	// LOOKUP hello.txt
	errno, body = c.call(opLookup, rootIno, append([]byte("hello.txt"), 0))
	if errno != 0 {
		t.Fatalf("LOOKUP hello errno=%d", errno)
	}
	helloIno := entryIno(t, body)
	if entryMode(body)&sIFREG == 0 || entrySize(body) != 16 {
		t.Fatalf("LOOKUP hello mode=%o size=%d", entryMode(body), entrySize(body))
	}

	// LOOKUP missing -> ENOENT
	errno, _ = c.call(opLookup, rootIno, append([]byte("nope.txt"), 0))
	if errno != -int32(syscall.ENOENT) {
		t.Fatalf("LOOKUP missing errno=%d, want ENOENT", errno)
	}

	// LOOKUP docs (dir marker) + nested implicit dir
	errno, body = c.call(opLookup, rootIno, append([]byte("docs"), 0))
	if errno != 0 || entryMode(body)&sIFDIR == 0 {
		t.Fatalf("LOOKUP docs errno=%d mode=%o", errno, entryMode(body))
	}
	docsIno := entryIno(t, body)
	errno, body = c.call(opLookup, docsIno, append([]byte("deep"), 0))
	if errno != 0 || entryMode(body)&sIFDIR == 0 {
		t.Fatalf("LOOKUP docs/deep (implicit) errno=%d mode=%o", errno, entryMode(body))
	}

	// GETATTR root + file
	errno, body = c.call(opGetattr, rootIno, make([]byte, 16))
	if errno != 0 || len(body) != attrOutSize {
		t.Fatalf("GETATTR root errno=%d len=%d", errno, len(body))
	}
	if mode := le.Uint32(body[16+60:]); mode&sIFDIR == 0 {
		t.Fatalf("GETATTR root mode=%o", mode)
	}

	// OPENDIR + READDIR root: ., .., docs, hello.txt
	errno, body = c.call(opOpendir, rootIno, make([]byte, 8))
	if errno != 0 {
		t.Fatalf("OPENDIR errno=%d", errno)
	}
	dirFh := le.Uint64(body[0:])
	readIn := make([]byte, 40)
	le.PutUint64(readIn[0:], dirFh)
	le.PutUint64(readIn[8:], 0)
	le.PutUint32(readIn[16:], 8192)
	errno, body = c.call(opReaddir, rootIno, readIn)
	if errno != 0 {
		t.Fatalf("READDIR errno=%d", errno)
	}
	names := parseDirents(t, body)
	for _, want := range []string{".", "..", "docs", "hello.txt"} {
		if !names[want] {
			t.Fatalf("READDIR root missing %q, got %v", want, names)
		}
	}
	relIn := make([]byte, 24)
	le.PutUint64(relIn[0:], dirFh)
	if errno, _ := c.call(opReleasedir, rootIno, relIn); errno != 0 {
		t.Fatalf("RELEASEDIR errno=%d", errno)
	}

	// OPEN + READ hello.txt (range)
	openIn := make([]byte, 8) // O_RDONLY
	errno, body = c.call(opOpen, helloIno, openIn)
	if errno != 0 {
		t.Fatalf("OPEN errno=%d", errno)
	}
	fh := le.Uint64(body[0:])
	rd := make([]byte, 40)
	le.PutUint64(rd[0:], fh)
	le.PutUint64(rd[8:], 6)
	le.PutUint32(rd[16:], 4)
	errno, body = c.call(opRead, helloIno, rd)
	if errno != 0 || string(body) != "fuse" {
		t.Fatalf("READ errno=%d body=%q", errno, body)
	}
	le.PutUint64(relIn[0:], fh)
	if errno, _ := c.call(opRelease, helloIno, relIn); errno != 0 {
		t.Fatalf("RELEASE errno=%d", errno)
	}

	// CREATE new.txt, WRITE, FLUSH, RELEASE -> object exists with content.
	createIn := make([]byte, 16)
	le.PutUint32(createIn[0:], syscall.O_RDWR|syscall.O_CREAT|syscall.O_TRUNC)
	le.PutUint32(createIn[4:], 0o644)
	errno, body = c.call(opCreate, rootIno, append(createIn, append([]byte("new.txt"), 0)...))
	if errno != 0 || len(body) != entryOutSize+openOutSize {
		t.Fatalf("CREATE errno=%d len=%d", errno, len(body))
	}
	newIno := entryIno(t, body)
	newFh := le.Uint64(body[entryOutSize:])
	wr := make([]byte, 40)
	le.PutUint64(wr[0:], newFh)
	le.PutUint64(wr[8:], 0)
	content := []byte("written via fuse")
	le.PutUint32(wr[16:], uint32(len(content)))
	errno, body = c.call(opWrite, newIno, append(wr, content...))
	if errno != 0 || le.Uint32(body[0:]) != uint32(len(content)) {
		t.Fatalf("WRITE errno=%d n=%v", errno, body)
	}
	flushIn := make([]byte, 24)
	le.PutUint64(flushIn[0:], newFh)
	if errno, _ := c.call(opFlush, newIno, flushIn); errno != 0 {
		t.Fatalf("FLUSH errno=%d", errno)
	}
	_, rc, err := store.GetObject(ctx, "files", "new.txt", "", 0, -1)
	if err != nil {
		t.Fatalf("created object missing: %v", err)
	}
	got, _ := io.ReadAll(rc)
	rc.Close()
	if string(got) != string(content) {
		t.Fatalf("created content %q", got)
	}
	le.PutUint64(relIn[0:], newFh)
	if errno, _ := c.call(opRelease, newIno, relIn); errno != 0 {
		t.Fatalf("RELEASE new errno=%d", errno)
	}

	// SETATTR truncate new.txt to 7 bytes ("written").
	setattr := make([]byte, 88)
	le.PutUint32(setattr[0:], 1<<3) // FATTR_SIZE
	le.PutUint64(setattr[16:], 7)
	errno, body = c.call(opSetattr, newIno, setattr)
	if errno != 0 {
		t.Fatalf("SETATTR errno=%d", errno)
	}
	if size := le.Uint64(body[16+8:]); size != 7 {
		t.Fatalf("SETATTR size %d, want 7", size)
	}

	// MKDIR sub, RENAME new.txt -> sub/moved.txt, UNLINK, RMDIR.
	mkdirIn := make([]byte, 8)
	le.PutUint32(mkdirIn[0:], 0o755)
	errno, body = c.call(opMkdir, rootIno, append(mkdirIn, append([]byte("sub"), 0)...))
	if errno != 0 {
		t.Fatalf("MKDIR errno=%d", errno)
	}
	subIno := entryIno(t, body)
	if errno, _ := c.call(opMkdir, rootIno, append(mkdirIn, append([]byte("sub"), 0)...)); errno != -int32(syscall.EEXIST) {
		t.Fatalf("MKDIR again errno=%d, want EEXIST", errno)
	}
	renameIn := make([]byte, 8)
	le.PutUint64(renameIn[0:], subIno)
	renameIn = append(renameIn, append([]byte("new.txt"), 0)...)
	renameIn = append(renameIn, append([]byte("moved.txt"), 0)...)
	if errno, _ := c.call(opRename, rootIno, renameIn); errno != 0 {
		t.Fatalf("RENAME errno=%d", errno)
	}
	if _, err := store.HeadObject(ctx, "files", "sub/moved.txt", ""); err != nil {
		t.Fatalf("renamed object missing: %v", err)
	}
	if errno, _ := c.call(opRmdir, rootIno, append([]byte("sub"), 0)); errno != -int32(syscall.ENOTEMPTY) {
		t.Fatalf("RMDIR non-empty errno=%d, want ENOTEMPTY", errno)
	}
	if errno, _ := c.call(opUnlink, subIno, append([]byte("moved.txt"), 0)); errno != 0 {
		t.Fatalf("UNLINK errno=%d", errno)
	}
	if errno, _ := c.call(opRmdir, rootIno, append([]byte("sub"), 0)); errno != 0 {
		t.Fatalf("RMDIR errno=%d", errno)
	}
	if errno, _ := c.call(opUnlink, rootIno, append([]byte("docs"), 0)); errno != -int32(syscall.EISDIR) {
		t.Fatalf("UNLINK dir errno=%d, want EISDIR", errno)
	}

	// STATFS
	errno, body = c.call(opStatfs, rootIno, nil)
	if errno != 0 || len(body) != 80 || le.Uint32(body[40:]) != 4096 {
		t.Fatalf("STATFS errno=%d len=%d", errno, len(body))
	}

	// Unknown opcode -> ENOSYS; xattr -> ENOTSUP.
	if errno, _ := c.call(999, rootIno, nil); errno != -int32(syscall.ENOSYS) {
		t.Fatalf("unknown op errno=%d, want ENOSYS", errno)
	}
	if errno, _ := c.call(opGetxattr, rootIno, make([]byte, 8)); errno != -int32(syscall.ENOTSUP) {
		t.Fatalf("GETXATTR errno=%d, want ENOTSUP", errno)
	}

	// FORGET produces no reply: the next call's reply must be its own.
	forgetIn := make([]byte, 8)
	le.PutUint64(forgetIn[0:], 1)
	c.callNoReply(opForget, helloIno, forgetIn)
	errno, _ = c.call(opLookup, rootIno, append([]byte("hello.txt"), 0))
	if errno != 0 {
		t.Fatalf("LOOKUP after FORGET errno=%d", errno)
	}
}

func parseDirents(t *testing.T, body []byte) map[string]bool {
	t.Helper()
	names := map[string]bool{}
	le := binary.LittleEndian
	for len(body) >= 24 {
		namelen := int(le.Uint32(body[16:]))
		if 24+namelen > len(body) {
			t.Fatalf("dirent namelen %d overruns %d", namelen, len(body))
		}
		names[string(body[24:24+namelen])] = true
		recLen := (24 + namelen + 7) &^ 7
		if recLen > len(body) {
			break
		}
		body = body[recLen:]
	}
	return names
}

func TestMountNoFuseDevice(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err == nil {
		t.Skip("/dev/fuse present; mount path would need privileges, not exercised")
	}
	store, err := objectstore.Open(t.TempDir(), objectstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	// Mount must fail loudly (no /dev/fuse), never fake success.
	if _, err := Mount(store, "files", t.TempDir()); err == nil {
		t.Fatal("Mount succeeded without /dev/fuse")
	} else {
		t.Logf("Mount without /dev/fuse correctly failed: %v", err)
	}
}
