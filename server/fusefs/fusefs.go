// Package fusefs mounts one objectstore bucket as a Linux filesystem by
// speaking the raw /dev/fuse kernel protocol directly — zero dependencies,
// no libfuse, no cgo.
//
// Status, stated plainly: the build VM has no /dev/fuse, so an actual kernel
// mount has NOT been tested here. What is tested is the wire protocol
// itself: synthetic kernel requests over a socketpair (INIT, LOOKUP,
// GETATTR, READDIR, OPEN/READ, CREATE/WRITE/FLUSH/RELEASE, MKDIR, RENAME,
// UNLINK, RMDIR, STATFS, FORGET, SETATTR) against a real objectstore.
// Treat Mount as protocol-verified but mount-unverified until it has run on
// a Linux host with /dev/fuse. On non-Linux platforms Mount returns
// ErrUnsupported (macOS has no FUSE in the base system).
//
// Semantics mirror server/fsapi (WebDAV/FTP): directories are key prefixes,
// materialized by zero-byte marker objects ending in "/"; implicit prefix
// directories are recognized for reads. Files are objects. Writes spool to
// a temporary file on local disk (never whole-file RAM) and are published
// with PutObject on FLUSH/RELEASE, so a file becomes visible atomically at
// close/flush granularity, not per WRITE. Mode/uid/gid/timestamps are
// synthesized (0644 files, 0755 dirs, process uid/gid); SETATTR mode/time
// changes are accepted but not persisted, size truncation is honored.
// There are no symlinks, hard links, xattrs, locks, or mmap coherence
// guarantees beyond close-to-open: do not run a database on this mount.
package fusefs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/oarkflow/cqlite/objectstore"
)

// ErrUnsupported is returned by Mount on non-Linux platforms.
var ErrUnsupported = errors.New("fusefs: FUSE mount unsupported on this platform (Linux only; use WebDAV or FTP)")

const rootIno = 1

// MountHandle is a live FUSE mount. Close unmounts and stops serving.
// (Named MountHandle, not Mount: Go cannot have a type and the Mount
// constructor function share a name in one package.)
type MountHandle struct {
	fs       *filesystem
	conn     io.Closer
	unmount  func() error
	done     chan struct{}
	serveErr error
	once     sync.Once
}

// Close unmounts (Linux) and closes the FUSE connection. Idempotent.
func (m *MountHandle) Close() error {
	var err error
	m.once.Do(func() {
		if m.unmount != nil {
			err = m.unmount()
		}
		if m.conn != nil {
			if cerr := m.conn.Close(); err == nil {
				err = cerr
			}
		}
		if m.done != nil {
			<-m.done
		}
	})
	return err
}

// Wait blocks until the serve loop ends (unmount or kernel disconnect).
func (m *MountHandle) Wait() error {
	if m.done != nil {
		<-m.done
	}
	return m.serveErr
}

type node struct {
	key   string // object key; "" is root, dirs have no trailing slash
	isDir bool
	refs  uint64 // kernel lookup count
}

type handle struct {
	ino   uint64
	key   string
	isDir bool
	spool *os.File // write spool; nil for read-only handles
	dirty bool
}

type filesystem struct {
	store  *objectstore.Store
	bucket string
	uid    uint32
	gid    uint32

	mu      sync.Mutex
	nodes   map[uint64]*node
	byKey   map[string]uint64
	nextIno uint64
	handles map[uint64]*handle
	nextFh  uint64
}

func newFilesystem(store *objectstore.Store, bucket string) (*filesystem, error) {
	if store == nil {
		return nil, errors.New("fusefs: nil store")
	}
	if bucket == "" {
		return nil, errors.New("fusefs: empty bucket")
	}
	ctx := context.Background()
	if err := store.CreateBucket(ctx, bucket); err != nil && !errors.Is(err, objectstore.ErrBucketExists) {
		return nil, fmt.Errorf("fusefs: ensure bucket: %w", err)
	}
	fs := &filesystem{
		store:   store,
		bucket:  bucket,
		uid:     uint32(os.Getuid()),
		gid:     uint32(os.Getgid()),
		nodes:   map[uint64]*node{rootIno: {key: "", isDir: true, refs: 1}},
		byKey:   map[string]uint64{"": rootIno},
		nextIno: rootIno + 1,
		handles: map[uint64]*handle{},
		nextFh:  1,
	}
	return fs, nil
}

// intern returns the inode for key, allocating if needed, and bumps the
// kernel lookup reference count.
func (fs *filesystem) intern(key string, isDir bool) uint64 {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if ino, ok := fs.byKey[key]; ok {
		n := fs.nodes[ino]
		n.isDir = isDir
		n.refs++
		return ino
	}
	ino := fs.nextIno
	fs.nextIno++
	fs.nodes[ino] = &node{key: key, isDir: isDir, refs: 1}
	fs.byKey[key] = ino
	return ino
}

func (fs *filesystem) lookupNode(ino uint64) (*node, bool) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	n, ok := fs.nodes[ino]
	if !ok {
		return nil, false
	}
	cp := *n
	return &cp, true
}

func (fs *filesystem) forget(ino, nlookup uint64) {
	if ino == rootIno {
		return
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	n, ok := fs.nodes[ino]
	if !ok {
		return
	}
	if nlookup >= n.refs {
		delete(fs.nodes, ino)
		if fs.byKey[n.key] == ino {
			delete(fs.byKey, n.key)
		}
		return
	}
	n.refs -= nlookup
}

// statInfo is the resolved metadata for a key.
type statInfo struct {
	key    string
	isDir  bool
	size   int64
	mtime  time.Time
	exists bool
}

// stat resolves a key ("" = root, no trailing slash for dirs) against the
// store: file object, directory marker, or implicit prefix directory.
func (fs *filesystem) stat(ctx context.Context, key string) statInfo {
	if key == "" {
		return statInfo{key: "", isDir: true, exists: true, mtime: time.Now()}
	}
	if obj, err := fs.store.HeadObject(ctx, fs.bucket, key, ""); err == nil && !obj.DeleteMarker {
		return statInfo{key: key, size: obj.Size, mtime: obj.ModifiedAt, exists: true}
	}
	if obj, err := fs.store.HeadObject(ctx, fs.bucket, key+"/", ""); err == nil && !obj.DeleteMarker {
		return statInfo{key: key, isDir: true, mtime: obj.ModifiedAt, exists: true}
	}
	res, err := fs.store.ListObjects(ctx, fs.bucket, objectstore.ListOptions{
		Prefix: key + "/", Delimiter: "/", MaxKeys: 1,
	})
	if err == nil && (len(res.Objects) > 0 || len(res.CommonPrefixes) > 0) {
		return statInfo{key: key, isDir: true, exists: true, mtime: time.Now()}
	}
	return statInfo{key: key}
}

type dirEntry struct {
	name  string
	isDir bool
	size  int64
	mtime time.Time
}

// listDir returns sorted entries of a directory key ("" = root).
func (fs *filesystem) listDir(ctx context.Context, key string) ([]dirEntry, error) {
	prefix := ""
	if key != "" {
		prefix = key + "/"
	}
	seen := map[string]bool{}
	var entries []dirEntry
	token := ""
	for {
		res, err := fs.store.ListObjects(ctx, fs.bucket, objectstore.ListOptions{
			Prefix: prefix, Delimiter: "/", MaxKeys: 1000, ContinuationToken: token,
		})
		if err != nil {
			return nil, err
		}
		for _, cp := range res.CommonPrefixes {
			name := strings.TrimSuffix(strings.TrimPrefix(cp, prefix), "/")
			if name == "" || strings.Contains(name, "/") || seen[name] {
				continue
			}
			seen[name] = true
			entries = append(entries, dirEntry{name: name, isDir: true, mtime: time.Now()})
		}
		for _, obj := range res.Objects {
			if obj.Key == prefix || obj.DeleteMarker {
				continue // own directory marker
			}
			name := strings.TrimPrefix(obj.Key, prefix)
			if name == "" || strings.Contains(name, "/") {
				continue
			}
			if strings.HasSuffix(name, "/") {
				// Subdirectory marker surfaced as object: treat as dir.
				dname := strings.TrimSuffix(name, "/")
				if dname == "" || seen[dname] {
					continue
				}
				seen[dname] = true
				entries = append(entries, dirEntry{name: dname, isDir: true, mtime: obj.ModifiedAt})
				continue
			}
			if seen[name] {
				continue
			}
			seen[name] = true
			entries = append(entries, dirEntry{name: name, size: obj.Size, mtime: obj.ModifiedAt})
		}
		if !res.IsTruncated || res.NextContinuationToken == "" {
			break
		}
		token = res.NextContinuationToken
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].name < entries[j].name })
	return entries, nil
}

func joinKey(parent, name string) string {
	if parent == "" {
		return name
	}
	return parent + "/" + name
}

func validName(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.Contains(name, "/") && !strings.ContainsRune(name, 0)
}

// publish uploads a spool file as the object at key.
func (fs *filesystem) publish(ctx context.Context, key string, spool *os.File) error {
	if _, err := spool.Seek(0, io.SeekStart); err != nil {
		return err
	}
	st, err := spool.Stat()
	if err != nil {
		return err
	}
	_, err = fs.store.PutObject(ctx, fs.bucket, key, spool, st.Size(), objectstore.PutOptions{})
	return err
}

// spoolFor returns a temp file seeded with the current object content
// (unless truncate), for write handles.
func (fs *filesystem) spoolFor(ctx context.Context, key string, truncate bool) (*os.File, error) {
	f, err := os.CreateTemp("", "cqlite-fuse-*")
	if err != nil {
		return nil, err
	}
	if truncate {
		return f, nil
	}
	_, rc, err := fs.store.GetObject(ctx, fs.bucket, key, "", 0, -1)
	if err != nil {
		if errors.Is(err, objectstore.ErrNoSuchKey) {
			return f, nil
		}
		f.Close()
		os.Remove(f.Name())
		return nil, err
	}
	defer rc.Close()
	if _, err := io.Copy(f, rc); err != nil {
		f.Close()
		os.Remove(f.Name())
		return nil, err
	}
	return f, nil
}

func (fs *filesystem) newHandle(h *handle) uint64 {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fh := fs.nextFh
	fs.nextFh++
	fs.handles[fh] = h
	return fh
}

func (fs *filesystem) getHandle(fh uint64) (*handle, bool) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	h, ok := fs.handles[fh]
	return h, ok
}

func (fs *filesystem) dropHandle(fh uint64) *handle {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	h := fs.handles[fh]
	delete(fs.handles, fh)
	return h
}

// renameKey moves a file or directory tree. Destination file is replaced;
// destination directory must be empty (or absent).
func (fs *filesystem) renameKey(ctx context.Context, oldKey, newKey string) error {
	if oldKey == newKey {
		return nil
	}
	src := fs.stat(ctx, oldKey)
	if !src.exists {
		return objectstore.ErrNoSuchKey
	}
	if !src.isDir {
		if dst := fs.stat(ctx, newKey); dst.exists && dst.isDir {
			return errIsDir
		}
		if _, err := fs.store.CopyObject(ctx, fs.bucket, oldKey, fs.bucket, newKey, objectstore.PutOptions{}); err != nil {
			return err
		}
		if err := fs.store.DeleteObject(ctx, fs.bucket, oldKey, ""); err != nil {
			return err
		}
		fs.rekey(oldKey, newKey, false)
		return nil
	}
	// Directory: refuse move into own subtree.
	if strings.HasPrefix(newKey, oldKey+"/") {
		return errInvalid
	}
	if dst := fs.stat(ctx, newKey); dst.exists {
		if !dst.isDir {
			return errNotDir
		}
		entries, err := fs.listDir(ctx, newKey)
		if err != nil {
			return err
		}
		if len(entries) > 0 {
			return errNotEmpty
		}
		_ = fs.store.DeleteObject(ctx, fs.bucket, newKey+"/", "")
	}
	// Copy every object under oldKey/ (including marker), then delete.
	var keys []string
	token := ""
	for {
		res, err := fs.store.ListObjects(ctx, fs.bucket, objectstore.ListOptions{
			Prefix: oldKey + "/", MaxKeys: 1000, ContinuationToken: token,
		})
		if err != nil {
			return err
		}
		for _, obj := range res.Objects {
			if !obj.DeleteMarker {
				keys = append(keys, obj.Key)
			}
		}
		if !res.IsTruncated || res.NextContinuationToken == "" {
			break
		}
		token = res.NextContinuationToken
	}
	if len(keys) == 0 {
		keys = []string{oldKey + "/"} // implicit dir: materialize at destination
		if _, err := fs.store.PutObject(ctx, fs.bucket, newKey+"/", strings.NewReader(""), 0, objectstore.PutOptions{}); err != nil {
			return err
		}
		fs.rekey(oldKey, newKey, true)
		return nil
	}
	for _, k := range keys {
		dst := newKey + strings.TrimPrefix(k, oldKey)
		if _, err := fs.store.CopyObject(ctx, fs.bucket, k, fs.bucket, dst, objectstore.PutOptions{}); err != nil {
			return err
		}
	}
	for _, k := range keys {
		if err := fs.store.DeleteObject(ctx, fs.bucket, k, ""); err != nil {
			return err
		}
	}
	fs.rekey(oldKey, newKey, true)
	return nil
}

// rekey updates inode bookkeeping after rename (best effort; kernel will
// re-lookup as needed).
func (fs *filesystem) rekey(oldKey, newKey string, isDir bool) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if ino, ok := fs.byKey[newKey]; ok && oldKey != newKey {
		delete(fs.nodes, ino)
		delete(fs.byKey, newKey)
	}
	if ino, ok := fs.byKey[oldKey]; ok {
		delete(fs.byKey, oldKey)
		fs.byKey[newKey] = ino
		if n := fs.nodes[ino]; n != nil {
			n.key = newKey
			n.isDir = isDir
		}
	}
	// Rewrite descendants.
	for k, ino := range fs.byKey {
		if strings.HasPrefix(k, oldKey+"/") {
			nk := newKey + strings.TrimPrefix(k, oldKey)
			delete(fs.byKey, k)
			fs.byKey[nk] = ino
			if n := fs.nodes[ino]; n != nil {
				n.key = nk
			}
		}
	}
}

var (
	errIsDir    = errors.New("fusefs: is a directory")
	errNotDir   = errors.New("fusefs: not a directory")
	errNotEmpty = errors.New("fusefs: directory not empty")
	errInvalid  = errors.New("fusefs: invalid argument")
	errExist    = errors.New("fusefs: already exists")
)

func cleanKey(key string) string {
	key = path.Clean("/" + key)
	return strings.TrimPrefix(key, "/")
}
