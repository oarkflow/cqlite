// Package fsapi exposes one objectstore bucket as a filesystem over WebDAV
// and FTP, plus HMAC-signed expiring share links for individual objects.
//
// There is deliberately no FUSE mount. A zero-dependency FUSE filesystem
// means speaking the raw /dev/fuse kernel protocol by hand (Linux-only,
// a large and subtle surface: inode lifecycle, lookup counts, writeback
// caching, interrupts), and macOS has no FUSE in the base system at all
// (macFUSE is a third-party kernel extension), so a mount could never be
// the portable filesystem story for this platform. WebDAV (mountable
// natively in Finder, Windows Explorer and GNOME Files, and via rclone)
// and FTP (ServeFTP, understood by every file manager and backup tool)
// are the filesystem protocols; both map paths to bucket keys with the
// same directory-marker semantics.
//
// Directories are key prefixes, materialized by zero-byte marker objects
// whose keys end in "/" (e.g. "docs/"). Implicit directories (a prefix that
// only exists because objects live under it) are also recognized for reads.
// MOVE/COPY are CopyObject+Delete, recursive for directories and atomic per
// object. All byte movement is streamed; nothing buffers a whole object.
//
// Authentication: when Config.Token is set, every WebDAV request (and share
// creation) must carry "Authorization: Bearer <token>", and FTP login
// requires the token as the PASS password (any USER name). An empty Token
// means open/anonymous access and is for development only. Share-link
// downloads are authenticated by the signed token in the URL itself.
package fsapi

import (
	"context"
	"crypto/subtle"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"

	"github.com/oarkflow/cqlite/objectstore"
)

// Config selects the bucket exposed as a filesystem.
type Config struct {
	Store  *objectstore.Store
	Bucket string
	Token  string // bearer token; empty = open (dev only)
}

type handler struct {
	cfg        Config
	ensureOnce sync.Once
	ensureErr  error
}

var copyBufPool = sync.Pool{New: func() any { b := make([]byte, 32<<10); return &b }}

// NewWebDAV returns a WebDAV handler (class 1: PROPFIND, GET, HEAD, PUT,
// DELETE, MKCOL, MOVE, COPY, OPTIONS) rooted at cfg.Bucket. The bucket is
// created on first use if it does not exist yet.
func NewWebDAV(cfg Config) http.Handler {
	return &handler{cfg: cfg}
}

func (h *handler) authorized(r *http.Request) bool {
	if h.cfg.Token == "" {
		return true
	}
	got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return ok && subtle.ConstantTimeCompare([]byte(got), []byte(h.cfg.Token)) == 1
}

func (h *handler) ensureBucket(ctx context.Context) error {
	h.ensureOnce.Do(func() {
		err := h.cfg.Store.CreateBucket(ctx, h.cfg.Bucket)
		if err != nil && !errors.Is(err, objectstore.ErrBucketExists) {
			h.ensureErr = err
		}
	})
	return h.ensureErr
}

// keyOf converts a request URL path to an object key ("" = root directory).
// Dot segments are resolved so a request can never escape the bucket root.
func keyOf(r *http.Request) (string, error) {
	p := r.URL.Path
	if strings.ContainsRune(p, 0) {
		return "", errors.New("invalid path")
	}
	clean := path.Clean("/" + p)
	return strings.TrimPrefix(clean, "/"), nil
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

// hrefOf builds the escaped absolute href for a key.
func hrefOf(key string, isDir bool) string {
	if key == "" {
		return "/"
	}
	parts := strings.Split(key, "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	href := "/" + strings.Join(parts, "/")
	if isDir {
		href += "/"
	}
	return href
}

type node struct {
	key   string // object key; for dirs without trailing slash
	isDir bool
	obj   *objectstore.Object // set for files, and for dirs with a marker
}

// resolve determines whether key is a file, a directory (marker or implicit
// prefix), or does not exist.
func (h *handler) resolve(ctx context.Context, key string) (node, bool, error) {
	if key == "" {
		return node{key: "", isDir: true}, true, nil
	}
	obj, err := h.cfg.Store.HeadObject(ctx, h.cfg.Bucket, key, "")
	if err == nil {
		return node{key: key, obj: &obj}, true, nil
	}
	if !errors.Is(err, objectstore.ErrNoSuchKey) {
		return node{}, false, err
	}
	marker, err := h.cfg.Store.HeadObject(ctx, h.cfg.Bucket, key+"/", "")
	if err == nil {
		return node{key: key, isDir: true, obj: &marker}, true, nil
	}
	if !errors.Is(err, objectstore.ErrNoSuchKey) {
		return node{}, false, err
	}
	// Implicit directory: any object under key+"/".
	res, err := h.cfg.Store.ListObjects(ctx, h.cfg.Bucket, objectstore.ListOptions{
		Prefix: key + "/", MaxKeys: 1,
	})
	if err != nil {
		return node{}, false, err
	}
	if len(res.Objects) > 0 || len(res.CommonPrefixes) > 0 {
		return node{key: key, isDir: true}, true, nil
	}
	return node{}, false, nil
}

// listAll pages through ListObjects until exhausted.
func (h *handler) listAll(ctx context.Context, prefix, delimiter string) ([]objectstore.Object, []string, error) {
	var objects []objectstore.Object
	var prefixes []string
	token := ""
	for {
		res, err := h.cfg.Store.ListObjects(ctx, h.cfg.Bucket, objectstore.ListOptions{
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

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !h.authorized(r) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="fsapi"`)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if err := h.ensureBucket(r.Context()); err != nil {
		h.fail(w, err)
		return
	}
	key, err := keyOf(r)
	if err != nil {
		http.Error(w, "bad path", http.StatusBadRequest)
		return
	}
	switch r.Method {
	case http.MethodOptions:
		w.Header().Set("DAV", "1")
		w.Header().Set("Allow", "OPTIONS, PROPFIND, GET, HEAD, PUT, DELETE, MKCOL, MOVE, COPY")
		w.WriteHeader(http.StatusOK)
	case "PROPFIND":
		h.propfind(w, r, key)
	case http.MethodGet, http.MethodHead:
		h.get(w, r, key)
	case http.MethodPut:
		h.put(w, r, key)
	case http.MethodDelete:
		h.delete(w, r, key)
	case "MKCOL":
		h.mkcol(w, r, key)
	case "MOVE", "COPY":
		h.moveCopy(w, r, key, r.Method == "MOVE")
	default:
		w.Header().Set("Allow", "OPTIONS, PROPFIND, GET, HEAD, PUT, DELETE, MKCOL, MOVE, COPY")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// fail maps store errors to HTTP status codes.
func (h *handler) fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, objectstore.ErrNoSuchKey), errors.Is(err, objectstore.ErrNoSuchBucket):
		http.Error(w, "not found", http.StatusNotFound)
	case errors.Is(err, objectstore.ErrPreconditionFailed):
		http.Error(w, "precondition failed", http.StatusPreconditionFailed)
	default:
		http.Error(w, "internal error", http.StatusInternalServerError)
	}
}

// ---- PROPFIND ----

type xmlMultistatus struct {
	XMLName   xml.Name      `xml:"D:multistatus"`
	XmlnsD    string        `xml:"xmlns:D,attr"`
	Responses []xmlResponse `xml:"D:response"`
}

type xmlResponse struct {
	Href     string      `xml:"D:href"`
	Propstat xmlPropstat `xml:"D:propstat"`
}

type xmlPropstat struct {
	Prop   xmlProp `xml:"D:prop"`
	Status string  `xml:"D:status"`
}

type xmlProp struct {
	DisplayName   string     `xml:"D:displayname"`
	ResourceType  xmlResType `xml:"D:resourcetype"`
	ContentLength *int64     `xml:"D:getcontentlength,omitempty"`
	ContentType   string     `xml:"D:getcontenttype,omitempty"`
	LastModified  string     `xml:"D:getlastmodified,omitempty"`
	ETag          string     `xml:"D:getetag,omitempty"`
}

type xmlResType struct {
	Collection *struct{} `xml:"D:collection,omitempty"`
}

func propResponse(key string, isDir bool, obj *objectstore.Object, display string) xmlResponse {
	p := xmlProp{DisplayName: display}
	if isDir {
		p.ResourceType.Collection = &struct{}{}
	}
	if obj != nil {
		if !isDir {
			size := obj.Size
			p.ContentLength = &size
			p.ContentType = contentTypeOf(*obj)
			if obj.ETag != "" {
				p.ETag = strconv.Quote(obj.ETag)
			}
		}
		if !obj.ModifiedAt.IsZero() {
			p.LastModified = obj.ModifiedAt.UTC().Format(http.TimeFormat)
		}
	}
	return xmlResponse{
		Href:     hrefOf(key, isDir),
		Propstat: xmlPropstat{Prop: p, Status: "HTTP/1.1 200 OK"},
	}
}

func (h *handler) propfind(w http.ResponseWriter, r *http.Request, key string) {
	ctx := r.Context()
	n, exists, err := h.resolve(ctx, key)
	if err != nil {
		h.fail(w, err)
		return
	}
	if !exists {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	depth := r.Header.Get("Depth")
	display := baseOf(key)
	if key == "" {
		display = h.cfg.Bucket
	}
	responses := []xmlResponse{propResponse(key, n.isDir, n.obj, display)}

	if n.isDir && depth != "0" {
		prefix := ""
		if key != "" {
			prefix = key + "/"
		}
		if depth == "infinity" {
			objects, _, err := h.listAll(ctx, prefix, "")
			if err != nil {
				h.fail(w, err)
				return
			}
			seenDirs := map[string]bool{}
			for _, obj := range objects {
				if obj.Key == prefix {
					continue // own marker
				}
				if strings.HasSuffix(obj.Key, "/") {
					dk := strings.TrimSuffix(obj.Key, "/")
					seenDirs[dk] = true
					o := obj
					responses = append(responses, propResponse(dk, true, &o, baseOf(dk)))
					continue
				}
				// Synthesize implicit parent dirs not yet emitted.
				for d := parentOf(obj.Key); d != "" && d != key && !seenDirs[d]; d = parentOf(d) {
					seenDirs[d] = true
					responses = append(responses, propResponse(d, true, nil, baseOf(d)))
				}
				o := obj
				responses = append(responses, propResponse(obj.Key, false, &o, baseOf(obj.Key)))
			}
		} else { // Depth: 1 (also the default here; infinity handled above)
			objects, prefixes, err := h.listAll(ctx, prefix, "/")
			if err != nil {
				h.fail(w, err)
				return
			}
			for _, cp := range prefixes {
				dk := strings.TrimSuffix(cp, "/")
				responses = append(responses, propResponse(dk, true, nil, baseOf(dk)))
			}
			for _, obj := range objects {
				if obj.Key == prefix || strings.HasSuffix(obj.Key, "/") {
					continue // own marker / child dir markers come via CommonPrefixes
				}
				o := obj
				responses = append(responses, propResponse(obj.Key, false, &o, baseOf(obj.Key)))
			}
		}
	}

	body, err := xml.Marshal(xmlMultistatus{XmlnsD: "DAV:", Responses: responses})
	if err != nil {
		h.fail(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.WriteHeader(http.StatusMultiStatus)
	w.Write([]byte(xml.Header))
	w.Write(body)
}

// ---- GET / HEAD ----

func contentTypeOf(obj objectstore.Object) string {
	if obj.ContentType != "" {
		return obj.ContentType
	}
	if ct := mime.TypeByExtension(path.Ext(obj.Key)); ct != "" {
		return ct
	}
	return "application/octet-stream"
}

// parseRange parses a single "bytes=" range against size.
// Returns offset, length, ok (syntactically valid), satisfiable.
func parseRange(header string, size int64) (offset, length int64, ok, satisfiable bool) {
	spec, found := strings.CutPrefix(header, "bytes=")
	if !found || strings.Contains(spec, ",") {
		return 0, 0, false, false
	}
	startStr, endStr, found := strings.Cut(spec, "-")
	if !found {
		return 0, 0, false, false
	}
	startStr, endStr = strings.TrimSpace(startStr), strings.TrimSpace(endStr)
	if startStr == "" { // suffix range: last N bytes
		n, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil || n < 0 {
			return 0, 0, false, false
		}
		if n == 0 || size == 0 {
			return 0, 0, true, false
		}
		if n > size {
			n = size
		}
		return size - n, n, true, true
	}
	start, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil || start < 0 {
		return 0, 0, false, false
	}
	if start >= size {
		return 0, 0, true, false
	}
	end := size - 1
	if endStr != "" {
		end, err = strconv.ParseInt(endStr, 10, 64)
		if err != nil || end < start {
			return 0, 0, false, false
		}
		if end >= size {
			end = size - 1
		}
	}
	return start, end - start + 1, true, true
}

// serveObject streams one object (or a Range of it) for GET/HEAD.
func (h *handler) serveObject(w http.ResponseWriter, r *http.Request, key string) {
	ctx := r.Context()
	obj, err := h.cfg.Store.HeadObject(ctx, h.cfg.Bucket, key, "")
	if err != nil {
		h.fail(w, err)
		return
	}
	offset, length := int64(0), obj.Size
	status := http.StatusOK
	if rangeHdr := r.Header.Get("Range"); rangeHdr != "" {
		off, length2, ok, satisfiable := parseRange(rangeHdr, obj.Size)
		if ok && !satisfiable {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", obj.Size))
			http.Error(w, "range not satisfiable", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		if ok {
			offset, length, status = off, length2, http.StatusPartialContent
			w.Header().Set("Content-Range",
				fmt.Sprintf("bytes %d-%d/%d", offset, offset+length-1, obj.Size))
		}
		// Malformed Range headers are ignored per RFC 9110.
	}
	hdr := w.Header()
	hdr.Set("Content-Type", contentTypeOf(obj))
	hdr.Set("Accept-Ranges", "bytes")
	hdr.Set("Content-Length", strconv.FormatInt(length, 10))
	if obj.ETag != "" {
		hdr.Set("ETag", strconv.Quote(obj.ETag))
	}
	if !obj.ModifiedAt.IsZero() {
		hdr.Set("Last-Modified", obj.ModifiedAt.UTC().Format(http.TimeFormat))
	}
	if r.Method == http.MethodHead || length == 0 {
		w.WriteHeader(status)
		return
	}
	_, rc, err := h.cfg.Store.GetObject(ctx, h.cfg.Bucket, key, "", offset, length)
	if err != nil {
		h.fail(w, err)
		return
	}
	defer rc.Close()
	w.WriteHeader(status)
	buf := copyBufPool.Get().(*[]byte)
	defer copyBufPool.Put(buf)
	io.CopyBuffer(w, io.LimitReader(rc, length), *buf)
}

func (h *handler) get(w http.ResponseWriter, r *http.Request, key string) {
	n, exists, err := h.resolve(r.Context(), key)
	if err != nil {
		h.fail(w, err)
		return
	}
	if !exists {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	if n.isDir {
		w.Header().Set("Allow", "OPTIONS, PROPFIND, PUT, DELETE, MKCOL, MOVE, COPY")
		http.Error(w, "collection: use PROPFIND", http.StatusMethodNotAllowed)
		return
	}
	h.serveObject(w, r, key)
}

// ---- PUT ----

func (h *handler) put(w http.ResponseWriter, r *http.Request, key string) {
	ctx := r.Context()
	if key == "" || strings.HasSuffix(r.URL.Path, "/") {
		http.Error(w, "cannot PUT to a collection", http.StatusMethodNotAllowed)
		return
	}
	n, exists, err := h.resolve(ctx, key)
	if err != nil {
		h.fail(w, err)
		return
	}
	if exists && n.isDir {
		http.Error(w, "cannot PUT over a collection", http.StatusMethodNotAllowed)
		return
	}
	if parent := parentOf(key); parent != "" {
		pn, pexists, err := h.resolve(ctx, parent)
		if err != nil {
			h.fail(w, err)
			return
		}
		if !pexists || !pn.isDir {
			http.Error(w, "parent collection does not exist", http.StatusConflict)
			return
		}
	}
	ct := r.Header.Get("Content-Type")
	if ct == "" {
		ct = mime.TypeByExtension(path.Ext(key))
	}
	obj, err := h.cfg.Store.PutObject(ctx, h.cfg.Bucket, key, r.Body, r.ContentLength,
		objectstore.PutOptions{ContentType: ct})
	if err != nil {
		h.fail(w, err)
		return
	}
	if obj.ETag != "" {
		w.Header().Set("ETag", strconv.Quote(obj.ETag))
	}
	if exists {
		w.WriteHeader(http.StatusNoContent)
	} else {
		w.WriteHeader(http.StatusCreated)
	}
}

// ---- DELETE ----

// deleteRecursive removes a file, or a directory with everything under it.
// Returns whether anything existed.
func (h *handler) deleteRecursive(ctx context.Context, key string) (bool, error) {
	n, exists, err := h.resolve(ctx, key)
	if err != nil || !exists {
		return exists, err
	}
	if !n.isDir {
		return true, h.cfg.Store.DeleteObject(ctx, h.cfg.Bucket, key, "")
	}
	objects, _, err := h.listAll(ctx, key+"/", "")
	if err != nil {
		return true, err
	}
	for _, obj := range objects {
		if err := h.cfg.Store.DeleteObject(ctx, h.cfg.Bucket, obj.Key, ""); err != nil {
			return true, err
		}
	}
	return true, nil
}

func (h *handler) delete(w http.ResponseWriter, r *http.Request, key string) {
	if key == "" {
		http.Error(w, "cannot delete root", http.StatusForbidden)
		return
	}
	existed, err := h.deleteRecursive(r.Context(), key)
	if err != nil {
		h.fail(w, err)
		return
	}
	if !existed {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ---- MKCOL ----

func (h *handler) mkcol(w http.ResponseWriter, r *http.Request, key string) {
	ctx := r.Context()
	if key == "" {
		http.Error(w, "root already exists", http.StatusMethodNotAllowed)
		return
	}
	if r.ContentLength > 0 {
		http.Error(w, "MKCOL with body unsupported", http.StatusUnsupportedMediaType)
		return
	}
	_, exists, err := h.resolve(ctx, key)
	if err != nil {
		h.fail(w, err)
		return
	}
	if exists {
		http.Error(w, "already exists", http.StatusMethodNotAllowed)
		return
	}
	if parent := parentOf(key); parent != "" {
		pn, pexists, err := h.resolve(ctx, parent)
		if err != nil {
			h.fail(w, err)
			return
		}
		if !pexists || !pn.isDir {
			http.Error(w, "parent collection does not exist", http.StatusConflict)
			return
		}
	}
	if _, err := h.cfg.Store.PutObject(ctx, h.cfg.Bucket, key+"/", strings.NewReader(""), 0,
		objectstore.PutOptions{ContentType: "httpd/unix-directory"}); err != nil {
		h.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

// ---- MOVE / COPY ----

func (h *handler) moveCopy(w http.ResponseWriter, r *http.Request, src string, move bool) {
	ctx := r.Context()
	destHdr := r.Header.Get("Destination")
	if destHdr == "" {
		http.Error(w, "missing Destination header", http.StatusBadRequest)
		return
	}
	destURL, err := url.Parse(destHdr)
	if err != nil {
		http.Error(w, "bad Destination header", http.StatusBadRequest)
		return
	}
	dst := strings.TrimPrefix(path.Clean("/"+destURL.Path), "/")
	if src == "" || dst == "" || dst == src || strings.HasPrefix(dst, src+"/") {
		http.Error(w, "invalid destination", http.StatusForbidden)
		return
	}
	sn, exists, err := h.resolve(ctx, src)
	if err != nil {
		h.fail(w, err)
		return
	}
	if !exists {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	dn, dexists, err := h.resolve(ctx, dst)
	if err != nil {
		h.fail(w, err)
		return
	}
	_ = dn
	if dexists && strings.EqualFold(r.Header.Get("Overwrite"), "F") {
		http.Error(w, "destination exists", http.StatusPreconditionFailed)
		return
	}
	if parent := parentOf(dst); parent != "" {
		pn, pexists, err := h.resolve(ctx, parent)
		if err != nil {
			h.fail(w, err)
			return
		}
		if !pexists || !pn.isDir {
			http.Error(w, "destination parent does not exist", http.StatusConflict)
			return
		}
	}
	if dexists {
		if _, err := h.deleteRecursive(ctx, dst); err != nil {
			h.fail(w, err)
			return
		}
	}

	depth := r.Header.Get("Depth")
	if !sn.isDir {
		if _, err := h.cfg.Store.CopyObject(ctx, h.cfg.Bucket, src, h.cfg.Bucket, dst,
			objectstore.PutOptions{}); err != nil {
			h.fail(w, err)
			return
		}
	} else if depth == "0" && !move {
		// COPY Depth: 0 copies only the collection itself (its marker).
		if _, err := h.cfg.Store.PutObject(ctx, h.cfg.Bucket, dst+"/", strings.NewReader(""), 0,
			objectstore.PutOptions{ContentType: "httpd/unix-directory"}); err != nil {
			h.fail(w, err)
			return
		}
	} else {
		objects, _, err := h.listAll(ctx, src+"/", "")
		if err != nil {
			h.fail(w, err)
			return
		}
		// Ensure the destination marker exists even for implicit dirs.
		if _, err := h.cfg.Store.PutObject(ctx, h.cfg.Bucket, dst+"/", strings.NewReader(""), 0,
			objectstore.PutOptions{ContentType: "httpd/unix-directory"}); err != nil {
			h.fail(w, err)
			return
		}
		for _, obj := range objects {
			if obj.Key == src+"/" {
				continue
			}
			target := dst + "/" + strings.TrimPrefix(obj.Key, src+"/")
			if _, err := h.cfg.Store.CopyObject(ctx, h.cfg.Bucket, obj.Key, h.cfg.Bucket, target,
				objectstore.PutOptions{}); err != nil {
				h.fail(w, err)
				return
			}
		}
	}

	if move {
		if _, err := h.deleteRecursive(ctx, src); err != nil {
			h.fail(w, err)
			return
		}
	}
	if dexists {
		w.WriteHeader(http.StatusNoContent)
	} else {
		w.WriteHeader(http.StatusCreated)
	}
}
