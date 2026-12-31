package s3api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oarkflow/cqlite/auth"
	"github.com/oarkflow/cqlite/objectstore"
)

// User is an IAM-style principal: SigV4 credentials plus a policy JSON
// document ({"Statement":[{"Effect":"Allow|Deny","Action":[...],
// "Resource":["arn:aws:s3:::bucket/prefix*"]}]}). Deny wins; with no
// matching Allow the request is denied. Config.Credentials remain full
// admins and are not policy-checked.
type User struct {
	AccessKey string `json:"access_key"`
	SecretKey string `json:"secret_key"`
	Policy    string `json:"policy"`
}

// Config configures the S3 API handler.
type Config struct {
	Store *objectstore.Store
	// Credentials are full-admin SigV4 credentials. If Credentials and
	// Users are both empty (and no users were persisted via the admin
	// API), anonymous access to everything is allowed: development only,
	// never expose on a network-reachable listener.
	Credentials []Credentials
	// Users are policy-scoped principals (see User). Users created via
	// POST /admin/users are persisted in the store and loaded on start.
	Users []User
	// Region reported in headers; default "us-east-1". Signatures are
	// verified with whatever region the client signed with.
	Region string
	// WebsiteBuckets serve index.html for directory GETs and error.html
	// (with 404 status) for missing keys, and allow anonymous reads.
	// Buckets with a persisted website configuration (?website) behave
	// the same way.
	WebsiteBuckets map[string]bool

	// Authorizer, when set, must also allow every signed request: the
	// principal is the access key, the action and resource are the IAM
	// ones ("s3:GetObject", "arn:aws:s3:::bucket/key"). It covers admin
	// credentials too. Anonymous reads of public buckets are not asked.
	Authorizer auth.Authorizer
	// Audit, when set, receives every signed request's access key, action,
	// resource and whether it was allowed.
	Audit func(actor, action, resource string, allowed bool)
}

type handler struct {
	cfg Config
	mu  sync.Mutex
	// uploads indexes in-flight multipart uploads for
	// ListMultipartUploads (objectstore has no list-uploads API).
	uploads map[string]uploadInfo
	// users are principals persisted via the admin API (ns "s3users"),
	// loaded at construction and updated on admin writes.
	users map[string]User
	// usage holds in-memory metering counters, flushed to the store
	// (ns "s3usage") by Usage() / GET /admin/usage.
	usage map[string]*UsageStats
}

type uploadInfo struct {
	bucket, key string
	initiated   time.Time
}

type websiteConfig struct {
	Index    string `json:"index"`
	ErrorDoc string `json:"error_doc"`
}

// Server is the S3 API handler plus admin operations (lifecycle runs,
// usage metering, tenants, console). It implements http.Handler.
// NewWithAdmin starts a background usage flush every minute; call Close
// to stop it (Close also flushes). Close does not close the store.
type Server struct {
	h         *handler
	done      chan struct{}
	closeOnce sync.Once
}

// New returns an http.Handler implementing the S3 API over cfg.Store.
func New(cfg Config) http.Handler {
	s, _ := NewWithAdmin(cfg)
	return s
}

// NewWithAdmin is New plus the admin surface: RunLifecycleNow and Usage.
// The /admin/* HTTP endpoints (users, usage, quota) are served by both.
func NewWithAdmin(cfg Config) (*Server, error) {
	if cfg.Store == nil {
		return nil, fmt.Errorf("s3api: Config.Store is required")
	}
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	for _, u := range cfg.Users {
		if u.AccessKey == "" || u.SecretKey == "" {
			return nil, fmt.Errorf("s3api: user requires access and secret key")
		}
		if _, err := parsePolicy(u.Policy); err != nil {
			return nil, fmt.Errorf("s3api: user %s: %w", u.AccessKey, err)
		}
	}
	h := &handler{
		cfg:     cfg,
		uploads: map[string]uploadInfo{},
		users:   map[string]User{},
		usage:   map[string]*UsageStats{},
	}
	h.loadPersisted()
	srv := &Server{h: h, done: make(chan struct{})}
	go srv.usageFlushLoop()
	return srv, nil
}

// usageFlushLoop persists metering counters every minute until Close.
func (s *Server) usageFlushLoop() {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-t.C:
			s.FlushUsage()
		}
	}
}

// Close stops the background usage flush and flushes counters one final
// time. Idempotent. The underlying store is left open.
func (s *Server) Close() {
	s.closeOnce.Do(func() {
		if s.done != nil {
			close(s.done)
		}
		s.FlushUsage()
	})
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.h.ServeHTTP(w, r)
}

const xmlNS = "http://s3.amazonaws.com/doc/2006-03-01/"

func requestID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return strings.ToUpper(hex.EncodeToString(b[:]))
}

// --- errors ---------------------------------------------------------------

type s3Error struct {
	status  int
	code    string
	message string
}

func (e *s3Error) Error() string { return e.code + ": " + e.message }

func errf(status int, code, format string, args ...any) *s3Error {
	return &s3Error{status, code, fmt.Sprintf(format, args...)}
}

var (
	errAccessDenied  = errf(403, "AccessDenied", "Access Denied")
	errNoSuchBucket  = errf(404, "NoSuchBucket", "The specified bucket does not exist")
	errNoSuchKey     = errf(404, "NoSuchKey", "The specified key does not exist")
	errNoSuchUpload  = errf(404, "NoSuchUpload", "The specified multipart upload does not exist")
	errPrecondition  = errf(412, "PreconditionFailed", "At least one of the preconditions you specified did not hold")
	errInvalidArg    = errf(400, "InvalidArgument", "Invalid Argument")
	errNotModified   = &s3Error{304, "NotModified", "Not Modified"}
	errInvalidRange  = errf(416, "InvalidRange", "The requested range is not satisfiable")
	errMethodNotImpl = errf(501, "NotImplemented", "The operation is not implemented")
)

// mapStoreErr converts objectstore sentinel errors to S3 errors.
func mapStoreErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, objectstore.ErrNoSuchBucket):
		return errNoSuchBucket
	case errors.Is(err, objectstore.ErrNoSuchKey):
		return errNoSuchKey
	case errors.Is(err, objectstore.ErrObjectLocked):
		return errf(403, "AccessDenied", "%v", err)
	case errors.Is(err, objectstore.ErrInvalidRetention):
		return errf(400, "InvalidRequest", "%v", err)
	case errors.Is(err, objectstore.ErrBucketExists):
		return errf(409, "BucketAlreadyExists", "The requested bucket name is not available")
	case errors.Is(err, objectstore.ErrBucketNotEmpty):
		return errf(409, "BucketNotEmpty", "The bucket you tried to delete is not empty")
	case errors.Is(err, objectstore.ErrPreconditionFailed):
		return errPrecondition
	case errors.Is(err, objectstore.ErrInvalidBucketName):
		return errf(400, "InvalidBucketName", "The specified bucket is not valid")
	case errors.Is(err, objectstore.ErrNoSuchUpload):
		return errNoSuchUpload
	case errors.Is(err, objectstore.ErrReadOnly):
		return errf(503, "ReadOnlyReplica", "this node is a read-only metadata follower; write to the leader")
	case errors.Is(err, objectstore.ErrQuotaExceeded):
		return errf(403, "QuotaExceeded", "The bucket quota has been exceeded")
	default:
		return errf(500, "InternalError", "%v", err)
	}
}

type xmlError struct {
	XMLName   xml.Name `xml:"Error"`
	Code      string   `xml:"Code"`
	Message   string   `xml:"Message"`
	Resource  string   `xml:"Resource,omitempty"`
	RequestID string   `xml:"RequestId"`
	HostID    string   `xml:"HostId"`
}

func writeError(w http.ResponseWriter, r *http.Request, err error) {
	var se *s3Error
	if !errors.As(err, &se) {
		se = errf(500, "InternalError", "%v", err)
	}
	rid := requestID()
	w.Header().Set("x-amz-request-id", rid)
	w.Header().Set("x-amz-id-2", rid)
	if se.status == 304 || r.Method == http.MethodHead {
		// HEAD and 304 carry no body; status + headers only.
		w.WriteHeader(se.status)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(se.status)
	_ = xml.NewEncoder(w).Encode(xmlError{
		Code: se.code, Message: se.message,
		Resource: r.URL.Path, RequestID: rid, HostID: rid,
	})
}

func writeXML(w http.ResponseWriter, status int, v any) {
	rid := requestID()
	w.Header().Set("x-amz-request-id", rid)
	w.Header().Set("x-amz-id-2", rid)
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, xml.Header)
	_ = xml.NewEncoder(w).Encode(v)
}

func quoteETag(etag string) string {
	if etag == "" {
		return `""`
	}
	if strings.HasPrefix(etag, `"`) {
		return etag
	}
	return `"` + etag + `"`
}

func unquoteETag(s string) string {
	s = strings.TrimSpace(strings.TrimPrefix(s, "W/"))
	return strings.Trim(s, `"`)
}

func isoTime(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000Z")
}

// --- addressing -----------------------------------------------------------

// parseBucketKey resolves path-style (/bucket/key) and virtual-host-style
// (bucket.host/key) addressing. With no configured base domain, a host with
// three or more labels (or *.localhost) is treated as virtual-host style
// with the first label as bucket; IPs, localhost and one/two-label hosts
// are path-style. Deployments whose endpoint itself has three labels
// (e.g. storage.example.com) should therefore use virtual-host style or a
// two-label endpoint for path-style clients.
func parseBucketKey(r *http.Request) (bucket, key string) {
	path := strings.TrimPrefix(r.URL.Path, "/")
	host := r.Host
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.ToLower(host)
	if net.ParseIP(host) == nil && host != "localhost" {
		labels := strings.Split(host, ".")
		if len(labels) >= 3 || (len(labels) == 2 && labels[1] == "localhost") {
			return labels[0], path
		}
	}
	if path == "" {
		return "", ""
	}
	if i := strings.IndexByte(path, '/'); i >= 0 {
		return path[:i], path[i+1:]
	}
	return path, ""
}

// --- entry point ----------------------------------------------------------

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	bucket, key := parseBucketKey(r)
	h.applyCORS(w, r, bucket)

	// The console page is public HTML with no data; its API calls are
	// SigV4-signed in the browser. A bucket literally named "console"
	// cannot be addressed path-style at exactly /console.
	if (r.URL.Path == "/console" || r.URL.Path == "/console/") &&
		(r.Method == http.MethodGet || r.Method == http.MethodHead) {
		serveConsole(w, r)
		return
	}

	// CORS preflight is never authenticated.
	if r.Method == http.MethodOptions && r.Header.Get("Origin") != "" &&
		r.Header.Get("Access-Control-Request-Method") != "" {
		h.preflight(w, r, bucket)
		return
	}

	id, err := h.authorize(r, bucket, key)
	// Meter every request (including denied ones) per access key.
	mw := &meteringWriter{ResponseWriter: w}
	var bodyCounter *countingReader
	if r.Body != nil {
		bodyCounter = &countingReader{r: r.Body}
		r.Body = io.NopCloser(bodyCounter)
	}
	defer func() {
		var in int64
		if bodyCounter != nil {
			in = bodyCounter.n
		}
		h.recordUsage(id.access, in, mw.n)
	}()
	if err != nil {
		writeError(mw, r, err)
		return
	}

	// /admin/* is reserved for the admin API (a bucket literally named
	// "admin" cannot be addressed path-style under these prefixes).
	if strings.HasPrefix(r.URL.Path, "/admin/") {
		if err := h.adminOp(mw, r, id); err != nil {
			writeError(mw, r, err)
		}
		return
	}

	switch {
	case bucket == "":
		err = h.serviceOp(mw, r, id)
	case key == "" && !hasSubresource(r):
		err = h.bucketOp(mw, r, bucket)
	default:
		err = h.dispatch(mw, r, bucket, key)
	}
	if err != nil {
		writeError(mw, r, err)
	}
}

// hasSubresource reports whether the query names a bucket/object
// subresource operation (?tagging, ?versioning, ...) as opposed to a plain
// bucket operation. Keys may be empty for bucket subresources.
func hasSubresource(r *http.Request) bool {
	q := r.URL.Query()
	for _, k := range []string{
		"retention", "legal-hold", "object-lock", "tagging", "versioning", "policy", "cors", "website", "location",
		"acl", "versions", "uploads", "delete", "lifecycle",
	} {
		if _, ok := q[k]; ok {
			return true
		}
	}
	return false
}

// identity is the authenticated principal for a request.
type identity struct {
	access    string // access key, or "anonymous"
	admin     bool   // Config.Credentials (or dev mode): no policy check
	user      *User  // policy-scoped principal, nil for admin/anonymous
	anonymous bool
}

// devMode reports whether no principals are configured at all, in which
// case anonymous access to everything is allowed (development only).
func (h *handler) devMode() bool {
	if len(h.cfg.Credentials) > 0 || len(h.cfg.Users) > 0 {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.users) == 0
}

// authorize enforces SigV4, IAM policy (for Users) and anonymous rules.
// It returns the identity for metering even when it returns an error.
func (h *handler) authorize(r *http.Request, bucket, key string) (identity, error) {
	anon := identity{access: "anonymous", anonymous: true}
	if h.devMode() && h.cfg.Authorizer == nil {
		return identity{access: "anonymous", admin: true, anonymous: true}, nil
	}
	id, err := h.verifyIdentity(r)
	if err == nil {
		var denied error
		if id.user != nil {
			denied = h.checkPolicy(id.user, r, bucket, key)
		}
		action, resource := actionResource(r, bucket, key)
		if denied == nil && h.cfg.Authorizer != nil {
			p := auth.Principal{ID: id.access}
			if h.cfg.Authorizer.Authorize(r.Context(), p, action, resource) != nil {
				denied = errAccessDenied
			} else {
				for _, need := range extraPermissions(r, bucket, key) {
					if h.cfg.Authorizer.Authorize(r.Context(), p, need[0], need[1]) != nil {
						denied = errAccessDenied
					}
				}
			}
		}
		if h.cfg.Audit != nil {
			h.cfg.Audit(id.access, action, resource, denied == nil)
		}
		return id, denied
	}
	if !errors.Is(err, errNoAuth) {
		switch {
		case errors.Is(err, errExpired):
			return anon, errf(403, "AccessDenied", "Request has expired")
		case errors.Is(err, errUnknownKey):
			return anon, errf(403, "InvalidAccessKeyId", "The AWS Access Key Id you provided does not exist in our records")
		default:
			return anon, errf(403, "SignatureDoesNotMatch", "The request signature we calculated does not match the signature you provided")
		}
	}
	// Anonymous: reads on public or website buckets only. Admin endpoints
	// are never anonymous (unless dev mode, handled above).
	if strings.HasPrefix(r.URL.Path, "/admin/") {
		return anon, errAccessDenied
	}
	if bucket == "" || (r.Method != http.MethodGet && r.Method != http.MethodHead) {
		return anon, errAccessDenied
	}
	if h.isWebsiteBucket(r.Context(), bucket) {
		return anon, nil
	}
	b, herr := h.cfg.Store.HeadBucket(r.Context(), bucket)
	if herr != nil {
		// Don't leak existence: anonymous on missing/private bucket is 403.
		return anon, errAccessDenied
	}
	if b.Public {
		return anon, nil
	}
	return anon, errAccessDenied
}

func (h *handler) serviceOp(w http.ResponseWriter, r *http.Request, id identity) error {
	if r.Method != http.MethodGet {
		return errMethodNotImpl
	}
	buckets, err := h.cfg.Store.ListBuckets(r.Context())
	if err != nil {
		return mapStoreErr(err)
	}
	type bucketXML struct {
		Name         string `xml:"Name"`
		CreationDate string `xml:"CreationDate"`
	}
	out := struct {
		XMLName xml.Name `xml:"ListAllMyBucketsResult"`
		Xmlns   string   `xml:"xmlns,attr"`
		Owner   struct {
			ID          string `xml:"ID"`
			DisplayName string `xml:"DisplayName"`
		} `xml:"Owner"`
		Buckets struct {
			Bucket []bucketXML `xml:"Bucket"`
		} `xml:"Buckets"`
	}{Xmlns: xmlNS}
	out.Owner.ID = "cqlite"
	out.Owner.DisplayName = "cqlite"
	// Policy-scoped users (incl. tenants) only see buckets their policy
	// lets them list; bucket names must not leak across tenants.
	var doc *policyDoc
	if id.user != nil {
		doc, _ = parsePolicy(id.user.Policy)
	}
	for _, b := range buckets {
		if doc != nil && !doc.allows("s3:ListBucket", bucketARN(b.Name)) {
			continue
		}
		out.Buckets.Bucket = append(out.Buckets.Bucket, bucketXML{b.Name, isoTime(b.CreatedAt)})
	}
	writeXML(w, 200, out)
	return nil
}

func (h *handler) bucketOp(w http.ResponseWriter, r *http.Request, bucket string) error {
	ctx := r.Context()
	switch r.Method {
	case http.MethodPut:
		// Body may hold CreateBucketConfiguration; LocationConstraint is
		// accepted and ignored (single-region semantics).
		_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, 1<<20))
		if err := h.cfg.Store.CreateBucket(ctx, bucket); err != nil {
			return mapStoreErr(err)
		}
		w.Header().Set("Location", "/"+bucket)
		w.WriteHeader(200)
		return nil
	case http.MethodDelete:
		if err := h.cfg.Store.DeleteBucket(ctx, bucket); err != nil {
			return mapStoreErr(err)
		}
		w.WriteHeader(204)
		return nil
	case http.MethodHead:
		if _, err := h.cfg.Store.HeadBucket(ctx, bucket); err != nil {
			return mapStoreErr(err)
		}
		w.Header().Set("x-amz-bucket-region", h.cfg.Region)
		w.WriteHeader(200)
		return nil
	case http.MethodGet:
		// Website buckets serve index.html at the bucket root; a list
		// request (any query parameter, e.g. list-type=2) still lists.
		if h.isWebsiteBucket(ctx, bucket) && len(r.URL.Query()) == 0 {
			return h.getObject(w, r, bucket, "", false)
		}
		return h.listObjects(w, r, bucket)
	case http.MethodPost:
		if _, ok := r.URL.Query()["delete"]; ok {
			return h.deleteObjects(w, r, bucket)
		}
		return errMethodNotImpl
	}
	return errMethodNotImpl
}

// dispatch routes object operations and subresources.
func (h *handler) dispatch(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	q := r.URL.Query()
	switch {
	case q.Has("retention") && key != "":
		return h.retentionOp(w, r, bucket, key)
	case q.Has("legal-hold") && key != "":
		return h.legalHoldOp(w, r, bucket, key)
	case q.Has("object-lock") && key == "":
		return h.lockConfigOp(w, r, bucket)
	case q.Has("tagging"):
		return h.tagging(w, r, bucket, key)
	case q.Has("versioning"):
		return h.versioning(w, r, bucket)
	case q.Has("policy"):
		return h.policyOp(w, r, bucket)
	case q.Has("cors"):
		return h.corsOp(w, r, bucket)
	case q.Has("website"):
		return h.websiteOp(w, r, bucket)
	case q.Has("location"):
		writeXML(w, 200, struct {
			XMLName xml.Name `xml:"LocationConstraint"`
			Xmlns   string   `xml:"xmlns,attr"`
			Value   string   `xml:",chardata"`
		}{Xmlns: xmlNS, Value: h.cfg.Region})
		return nil
	case q.Has("acl"):
		return h.aclOp(w, r, bucket)
	case q.Has("versions"):
		return h.listVersions(w, r, bucket)
	case q.Has("uploads") && r.Method == http.MethodPost && key != "":
		return h.createMultipart(w, r, bucket, key)
	case q.Has("uploads") && r.Method == http.MethodGet:
		return h.listUploads(w, r, bucket)
	case q.Has("delete") && r.Method == http.MethodPost:
		return h.deleteObjects(w, r, bucket)
	case q.Has("lifecycle"):
		return h.lifecycleOp(w, r, bucket)
	}

	uploadID := q.Get("uploadId")
	switch r.Method {
	case http.MethodPut:
		if uploadID != "" && q.Get("partNumber") != "" {
			return h.uploadPart(w, r, uploadID, q.Get("partNumber"))
		}
		if r.Header.Get("X-Amz-Copy-Source") != "" {
			return h.copyObject(w, r, bucket, key)
		}
		return h.putObject(w, r, bucket, key)
	case http.MethodGet:
		if uploadID != "" {
			return h.listParts(w, r, bucket, key, uploadID)
		}
		if key == "" {
			return h.listObjects(w, r, bucket)
		}
		return h.getObject(w, r, bucket, key, false)
	case http.MethodHead:
		if key == "" {
			return h.bucketOp(w, r, bucket)
		}
		return h.getObject(w, r, bucket, key, true)
	case http.MethodPost:
		if uploadID != "" {
			return h.completeMultipart(w, r, bucket, key, uploadID)
		}
		return errMethodNotImpl
	case http.MethodDelete:
		if uploadID != "" {
			return h.abortMultipart(w, r, uploadID)
		}
		return h.deleteObject(w, r, bucket, key)
	}
	return errMethodNotImpl
}

// --- object operations ----------------------------------------------------

// reserved metadata keys carrying HTTP headers through objectstore.
var headerMetaKeys = map[string]string{
	"Content-Disposition": "content-disposition",
	"Cache-Control":       "cache-control",
	"Content-Encoding":    "content-encoding",
	"Content-Language":    "content-language",
	"Expires":             "expires",
}

func putOptionsFromRequest(r *http.Request) objectstore.PutOptions {
	o := objectstore.PutOptions{
		ContentType:  r.Header.Get("Content-Type"),
		StorageClass: r.Header.Get("X-Amz-Storage-Class"),
		Metadata:     map[string]string{},
	}
	for name, vals := range r.Header {
		if strings.HasPrefix(strings.ToLower(name), "x-amz-meta-") {
			k := strings.ToLower(name[len("x-amz-meta-"):])
			o.Metadata[k] = strings.Join(vals, ",")
		}
	}
	for header, mk := range headerMetaKeys {
		if v := r.Header.Get(header); v != "" {
			o.Metadata[mk] = v
		}
	}
	if v := r.Header.Get("X-Amz-Tagging"); v != "" {
		o.Tags = parseTaggingHeader(v)
	}
	if r.Header.Get("If-None-Match") == "*" {
		o.IfNoneMatch = true
	}
	if v := r.Header.Get("If-Match"); v != "" && v != "*" {
		o.IfMatchETag = unquoteETag(v)
	}
	if len(o.Metadata) == 0 {
		o.Metadata = nil
	}
	return o
}

func parseTaggingHeader(v string) map[string]string {
	vals, err := url.ParseQuery(v)
	if err != nil {
		return nil
	}
	tags := map[string]string{}
	for k, vs := range vals {
		if len(vs) > 0 {
			tags[k] = vs[0]
		}
	}
	return tags
}

// bodyReader returns the streaming request body and its size (-1 unknown),
// decoding aws-chunked framing when present.
func bodyReader(r *http.Request) (io.Reader, int64) {
	size := r.ContentLength
	if r.Header.Get("X-Amz-Content-Sha256") == streamingPayld ||
		strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") {
		if v := r.Header.Get("X-Amz-Decoded-Content-Length"); v != "" {
			if n, err := strconv.ParseInt(v, 10, 64); err == nil {
				size = n
			}
		}
		return newAWSChunkedReader(r.Body), size
	}
	return r.Body, size
}

func (h *handler) putObject(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	lock, err := lockHeaders(r)
	if err != nil {
		return err
	}
	body, size := bodyReader(r)
	obj, err := h.cfg.Store.PutObject(r.Context(), bucket, key, body, size, putOptionsFromRequest(r))
	if err != nil {
		return mapStoreErr(err)
	}
	if err := lock(h.cfg.Store, obj); err != nil {
		return mapStoreErr(err)
	}
	w.Header().Set("ETag", quoteETag(obj.ETag))
	if obj.VersionID != "" {
		w.Header().Set("x-amz-version-id", obj.VersionID)
	}
	w.WriteHeader(200)
	return nil
}

func (h *handler) copyObject(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	src := r.Header.Get("X-Amz-Copy-Source")
	if unesc, err := url.PathUnescape(src); err == nil {
		src = unesc
	}
	src = strings.TrimPrefix(src, "/")
	// Strip an optional ?versionId=... suffix; objectstore CopyObject has
	// no source-version parameter, so the current version is copied.
	if i := strings.IndexByte(src, '?'); i >= 0 {
		src = src[:i]
	}
	i := strings.IndexByte(src, '/')
	if i < 0 {
		return errf(400, "InvalidArgument", "Copy source must include bucket and key")
	}
	srcBucket, srcKey := src[:i], src[i+1:]

	srcObj, err := h.cfg.Store.HeadObject(r.Context(), srcBucket, srcKey, "")
	if err != nil {
		return mapStoreErr(err)
	}
	// Source conditionals.
	if v := r.Header.Get("X-Amz-Copy-Source-If-Match"); v != "" && unquoteETag(v) != srcObj.ETag {
		return errPrecondition
	}
	if v := r.Header.Get("X-Amz-Copy-Source-If-None-Match"); v != "" && unquoteETag(v) == srcObj.ETag {
		return errPrecondition
	}
	if v := r.Header.Get("X-Amz-Copy-Source-If-Unmodified-Since"); v != "" {
		if t, err := http.ParseTime(v); err == nil && srcObj.ModifiedAt.After(t) {
			return errPrecondition
		}
	}
	if v := r.Header.Get("X-Amz-Copy-Source-If-Modified-Since"); v != "" {
		if t, err := http.ParseTime(v); err == nil && !srcObj.ModifiedAt.After(t) {
			return errPrecondition
		}
	}

	var o objectstore.PutOptions
	if strings.EqualFold(r.Header.Get("X-Amz-Metadata-Directive"), "REPLACE") {
		o = putOptionsFromRequest(r)
	} else {
		// COPY: pass source metadata explicitly rather than relying on
		// store defaults for empty PutOptions.
		o = objectstore.PutOptions{
			ContentType: srcObj.ContentType, StorageClass: srcObj.StorageClass,
			Metadata: srcObj.Metadata, Tags: srcObj.Tags,
		}
		if v := r.Header.Get("X-Amz-Storage-Class"); v != "" {
			o.StorageClass = v
		}
		if r.Header.Get("If-None-Match") == "*" {
			o.IfNoneMatch = true
		}
	}
	if strings.EqualFold(r.Header.Get("X-Amz-Tagging-Directive"), "REPLACE") {
		o.Tags = parseTaggingHeader(r.Header.Get("X-Amz-Tagging"))
	}
	obj, err := h.cfg.Store.CopyObject(r.Context(), srcBucket, srcKey, bucket, key, o)
	if err != nil {
		return mapStoreErr(err)
	}
	if obj.VersionID != "" {
		w.Header().Set("x-amz-version-id", obj.VersionID)
	}
	writeXML(w, 200, struct {
		XMLName      xml.Name `xml:"CopyObjectResult"`
		Xmlns        string   `xml:"xmlns,attr"`
		ETag         string   `xml:"ETag"`
		LastModified string   `xml:"LastModified"`
	}{Xmlns: xmlNS, ETag: quoteETag(obj.ETag), LastModified: isoTime(obj.ModifiedAt)})
	return nil
}

// checkConditionals evaluates If-Match / If-None-Match / If-*-Since for GET/HEAD.
func checkConditionals(r *http.Request, obj objectstore.Object) error {
	if v := r.Header.Get("If-Match"); v != "" && v != "*" && unquoteETag(v) != obj.ETag {
		return errPrecondition
	}
	if v := r.Header.Get("If-Unmodified-Since"); v != "" {
		if t, err := http.ParseTime(v); err == nil && obj.ModifiedAt.After(t.Truncate(time.Second)) {
			return errPrecondition
		}
	}
	if v := r.Header.Get("If-None-Match"); v != "" {
		if v == "*" || unquoteETag(v) == obj.ETag {
			return errNotModified
		}
	}
	if v := r.Header.Get("If-Modified-Since"); v != "" && r.Header.Get("If-None-Match") == "" {
		if t, err := http.ParseTime(v); err == nil && !obj.ModifiedAt.After(t.Truncate(time.Second)) {
			return errNotModified
		}
	}
	return nil
}

func setObjectHeaders(w http.ResponseWriter, obj objectstore.Object) {
	hdr := w.Header()
	ct := obj.ContentType
	if ct == "" {
		ct = "binary/octet-stream"
	}
	hdr.Set("Content-Type", ct)
	hdr.Set("ETag", quoteETag(obj.ETag))
	hdr.Set("Last-Modified", obj.ModifiedAt.UTC().Format(http.TimeFormat))
	hdr.Set("Accept-Ranges", "bytes")
	if obj.VersionID != "" {
		hdr.Set("x-amz-version-id", obj.VersionID)
	}
	if obj.StorageClass != "" {
		hdr.Set("x-amz-storage-class", obj.StorageClass)
	}
	if len(obj.Tags) > 0 {
		hdr.Set("x-amz-tagging-count", strconv.Itoa(len(obj.Tags)))
	}
	for k, v := range obj.Metadata {
		restored := false
		for header, mk := range headerMetaKeys {
			if k == mk {
				hdr.Set(header, v)
				restored = true
				break
			}
		}
		if !restored {
			hdr.Set("x-amz-meta-"+k, v)
		}
	}
}

type byteRange struct{ start, end int64 } // inclusive

func parseRanges(header string, size int64) ([]byteRange, error) {
	if !strings.HasPrefix(header, "bytes=") {
		return nil, errInvalidRange
	}
	var out []byteRange
	for _, part := range strings.Split(strings.TrimPrefix(header, "bytes="), ",") {
		part = strings.TrimSpace(part)
		i := strings.IndexByte(part, '-')
		if i < 0 {
			return nil, errInvalidRange
		}
		lo, hi := part[:i], part[i+1:]
		var br byteRange
		switch {
		case lo == "" && hi == "":
			return nil, errInvalidRange
		case lo == "": // suffix
			n, err := strconv.ParseInt(hi, 10, 64)
			if err != nil || n <= 0 {
				return nil, errInvalidRange
			}
			br.start = size - n
			if br.start < 0 {
				br.start = 0
			}
			br.end = size - 1
		case hi == "":
			n, err := strconv.ParseInt(lo, 10, 64)
			if err != nil || n < 0 {
				return nil, errInvalidRange
			}
			br = byteRange{n, size - 1}
		default:
			a, err1 := strconv.ParseInt(lo, 10, 64)
			b, err2 := strconv.ParseInt(hi, 10, 64)
			if err1 != nil || err2 != nil || a < 0 || b < a {
				return nil, errInvalidRange
			}
			br = byteRange{a, b}
		}
		if br.start >= size {
			return nil, errInvalidRange
		}
		if br.end >= size {
			br.end = size - 1
		}
		out = append(out, br)
	}
	if len(out) == 0 {
		return nil, errInvalidRange
	}
	return out, nil
}

func (h *handler) getObject(w http.ResponseWriter, r *http.Request, bucket, key string, headOnly bool) error {
	ctx := r.Context()
	versionID := r.URL.Query().Get("versionId")

	// Website index document for directory-style GETs.
	if !headOnly && (key == "" || strings.HasSuffix(key, "/")) && h.isWebsiteBucket(ctx, bucket) {
		index := "index.html"
		if wc, ok := h.websiteConfigFor(ctx, bucket); ok && wc.Index != "" {
			index = wc.Index
		}
		key += index
	}

	obj, err := h.cfg.Store.HeadObject(ctx, bucket, key, versionID)
	if err != nil || obj.DeleteMarker {
		if !headOnly && h.isWebsiteBucket(ctx, bucket) {
			if werr := h.serveWebsiteError(w, r, bucket); werr == nil {
				return nil
			}
		}
		if err != nil {
			return mapStoreErr(err)
		}
		w.Header().Set("x-amz-delete-marker", "true")
		if obj.VersionID != "" {
			w.Header().Set("x-amz-version-id", obj.VersionID)
		}
		return errNoSuchKey
	}
	if err := checkConditionals(r, obj); err != nil {
		setObjectHeaders(w, obj)
		return err
	}

	var ranges []byteRange
	if rh := r.Header.Get("Range"); rh != "" {
		// If-Range: honor range only if validator still matches.
		if ir := r.Header.Get("If-Range"); ir == "" || unquoteETag(ir) == obj.ETag {
			ranges, err = parseRanges(rh, obj.Size)
			if err != nil {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", obj.Size))
				return err
			}
		}
	}

	setObjectHeaders(w, obj)
	if headOnly {
		w.Header().Set("Content-Length", strconv.FormatInt(obj.Size, 10))
		w.WriteHeader(200)
		return nil
	}

	buf := make([]byte, 64<<10)
	switch {
	case len(ranges) == 0:
		_, rc, err := h.cfg.Store.GetObject(ctx, bucket, key, versionID, 0, -1)
		if err != nil {
			return mapStoreErr(err)
		}
		defer rc.Close()
		w.Header().Set("Content-Length", strconv.FormatInt(obj.Size, 10))
		w.WriteHeader(200)
		_, _ = io.CopyBuffer(w, rc, buf)
	case len(ranges) == 1:
		br := ranges[0]
		length := br.end - br.start + 1
		_, rc, err := h.cfg.Store.GetObject(ctx, bucket, key, versionID, br.start, length)
		if err != nil {
			return mapStoreErr(err)
		}
		defer rc.Close()
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", br.start, br.end, obj.Size))
		w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
		w.WriteHeader(206)
		_, _ = io.CopyBuffer(w, rc, buf)
	default:
		boundary := "cqlite-" + requestID()
		ct := w.Header().Get("Content-Type")
		w.Header().Set("Content-Type", "multipart/byteranges; boundary="+boundary)
		w.WriteHeader(206)
		for _, br := range ranges {
			length := br.end - br.start + 1
			_, rc, err := h.cfg.Store.GetObject(ctx, bucket, key, versionID, br.start, length)
			if err != nil {
				return nil // headers already sent; truncate body
			}
			fmt.Fprintf(w, "--%s\r\nContent-Type: %s\r\nContent-Range: bytes %d-%d/%d\r\n\r\n",
				boundary, ct, br.start, br.end, obj.Size)
			_, _ = io.CopyBuffer(w, rc, buf)
			rc.Close()
			io.WriteString(w, "\r\n")
		}
		fmt.Fprintf(w, "--%s--\r\n", boundary)
	}
	return nil
}

func (h *handler) serveWebsiteError(w http.ResponseWriter, r *http.Request, bucket string) error {
	errDoc := "error.html"
	if wc, ok := h.websiteConfigFor(r.Context(), bucket); ok && wc.ErrorDoc != "" {
		errDoc = wc.ErrorDoc
	}
	obj, rc, err := h.cfg.Store.GetObject(r.Context(), bucket, errDoc, "", 0, -1)
	if err != nil {
		return err
	}
	defer rc.Close()
	setObjectHeaders(w, obj)
	w.Header().Set("Content-Length", strconv.FormatInt(obj.Size, 10))
	w.WriteHeader(404)
	_, _ = io.Copy(w, rc)
	return nil
}

func (h *handler) deleteObject(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	ctx := r.Context()
	versionID := r.URL.Query().Get("versionId")
	remove := h.cfg.Store.DeleteObject
	if bypassRequested(r) { // authorize checked the permission
		remove = h.cfg.Store.DeleteObjectBypass
	}
	if err := remove(ctx, bucket, key, versionID); err != nil {
		return mapStoreErr(err)
	}
	if versionID == "" {
		if b, err := h.cfg.Store.HeadBucket(ctx, bucket); err == nil && b.Versioning {
			w.Header().Set("x-amz-delete-marker", "true")
		}
	} else {
		w.Header().Set("x-amz-version-id", versionID)
	}
	w.WriteHeader(204)
	return nil
}

// --- listing --------------------------------------------------------------

type contentsXML struct {
	Key          string `xml:"Key"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int64  `xml:"Size"`
	StorageClass string `xml:"StorageClass"`
}

func (h *handler) listObjects(w http.ResponseWriter, r *http.Request, bucket string) error {
	q := r.URL.Query()
	v2 := q.Get("list-type") == "2"
	maxKeys := 1000
	if v := q.Get("max-keys"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			maxKeys = n
		}
	}
	opts := objectstore.ListOptions{
		Prefix:    q.Get("prefix"),
		Delimiter: q.Get("delimiter"),
		MaxKeys:   maxKeys,
	}
	if v2 {
		opts.ContinuationToken = q.Get("continuation-token")
		opts.StartAfter = q.Get("start-after")
	} else {
		// V1 marker maps onto start-after / continuation semantics.
		opts.StartAfter = q.Get("marker")
	}
	res, err := h.cfg.Store.ListObjects(r.Context(), bucket, opts)
	if err != nil {
		return mapStoreErr(err)
	}
	encode := q.Get("encoding-type") == "url"
	encKey := func(s string) string {
		if encode {
			return url.QueryEscape(s)
		}
		return s
	}
	out := struct {
		XMLName               xml.Name      `xml:"ListBucketResult"`
		Xmlns                 string        `xml:"xmlns,attr"`
		Name                  string        `xml:"Name"`
		Prefix                string        `xml:"Prefix"`
		Delimiter             string        `xml:"Delimiter,omitempty"`
		Marker                string        `xml:"Marker,omitempty"`
		NextMarker            string        `xml:"NextMarker,omitempty"`
		StartAfter            string        `xml:"StartAfter,omitempty"`
		ContinuationToken     string        `xml:"ContinuationToken,omitempty"`
		NextContinuationToken string        `xml:"NextContinuationToken,omitempty"`
		KeyCount              int           `xml:"KeyCount"`
		MaxKeys               int           `xml:"MaxKeys"`
		IsTruncated           bool          `xml:"IsTruncated"`
		EncodingType          string        `xml:"EncodingType,omitempty"`
		Contents              []contentsXML `xml:"Contents"`
		CommonPrefixes        []struct {
			Prefix string `xml:"Prefix"`
		} `xml:"CommonPrefixes"`
	}{Xmlns: xmlNS, Name: bucket, Prefix: encKey(opts.Prefix), Delimiter: opts.Delimiter,
		MaxKeys: maxKeys, IsTruncated: res.IsTruncated}
	if encode {
		out.EncodingType = "url"
	}
	if v2 {
		out.ContinuationToken = opts.ContinuationToken
		out.NextContinuationToken = res.NextContinuationToken
		out.StartAfter = encKey(opts.StartAfter)
	} else {
		out.Marker = encKey(opts.StartAfter)
		if res.IsTruncated && opts.Delimiter != "" {
			// V1 NextMarker is the last returned key/prefix.
			if n := len(res.CommonPrefixes); n > 0 {
				out.NextMarker = encKey(res.CommonPrefixes[n-1])
			} else if n := len(res.Objects); n > 0 {
				out.NextMarker = encKey(res.Objects[n-1].Key)
			}
		}
	}
	for _, o := range res.Objects {
		sc := o.StorageClass
		if sc == "" {
			sc = "STANDARD"
		}
		out.Contents = append(out.Contents, contentsXML{
			Key: encKey(o.Key), LastModified: isoTime(o.ModifiedAt),
			ETag: quoteETag(o.ETag), Size: o.Size, StorageClass: sc,
		})
	}
	for _, p := range res.CommonPrefixes {
		out.CommonPrefixes = append(out.CommonPrefixes, struct {
			Prefix string `xml:"Prefix"`
		}{encKey(p)})
	}
	out.KeyCount = len(out.Contents) + len(out.CommonPrefixes)
	writeXML(w, 200, out)
	return nil
}

func (h *handler) listVersions(w http.ResponseWriter, r *http.Request, bucket string) error {
	q := r.URL.Query()
	objs, err := h.cfg.Store.ListVersions(r.Context(), bucket, q.Get("prefix"))
	if err != nil {
		return mapStoreErr(err)
	}
	type versionXML struct {
		Key          string `xml:"Key"`
		VersionID    string `xml:"VersionId"`
		IsLatest     bool   `xml:"IsLatest"`
		LastModified string `xml:"LastModified"`
		ETag         string `xml:"ETag,omitempty"`
		Size         int64  `xml:"Size,omitempty"`
		StorageClass string `xml:"StorageClass,omitempty"`
	}
	out := struct {
		XMLName       xml.Name     `xml:"ListVersionsResult"`
		Xmlns         string       `xml:"xmlns,attr"`
		Name          string       `xml:"Name"`
		Prefix        string       `xml:"Prefix"`
		IsTruncated   bool         `xml:"IsTruncated"`
		Versions      []versionXML `xml:"Version"`
		DeleteMarkers []versionXML `xml:"DeleteMarker"`
	}{Xmlns: xmlNS, Name: bucket, Prefix: q.Get("prefix")}
	// Assume the store returns versions newest-first per key, so the first
	// occurrence of each key is the latest.
	seen := map[string]bool{}
	for _, o := range objs {
		latest := !seen[o.Key]
		seen[o.Key] = true
		v := versionXML{
			Key: o.Key, VersionID: o.VersionID, IsLatest: latest,
			LastModified: isoTime(o.ModifiedAt), ETag: quoteETag(o.ETag),
			Size: o.Size, StorageClass: o.StorageClass,
		}
		if o.DeleteMarker {
			v.ETag, v.Size, v.StorageClass = "", 0, ""
			out.DeleteMarkers = append(out.DeleteMarkers, v)
		} else {
			out.Versions = append(out.Versions, v)
		}
	}
	writeXML(w, 200, out)
	return nil
}

// --- multipart --------------------------------------------------------------

func (h *handler) createMultipart(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	id, err := h.cfg.Store.CreateMultipart(r.Context(), bucket, key, putOptionsFromRequest(r))
	if err != nil {
		return mapStoreErr(err)
	}
	h.mu.Lock()
	h.uploads[id] = uploadInfo{bucket, key, time.Now().UTC()}
	h.mu.Unlock()
	writeXML(w, 200, struct {
		XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
		Xmlns    string   `xml:"xmlns,attr"`
		Bucket   string   `xml:"Bucket"`
		Key      string   `xml:"Key"`
		UploadID string   `xml:"UploadId"`
	}{Xmlns: xmlNS, Bucket: bucket, Key: key, UploadID: id})
	return nil
}

func (h *handler) uploadPart(w http.ResponseWriter, r *http.Request, uploadID, partNumber string) error {
	n, err := strconv.Atoi(partNumber)
	if err != nil || n < 1 || n > 10000 {
		return errf(400, "InvalidArgument", "Part number must be an integer between 1 and 10000")
	}
	body, size := bodyReader(r)
	part, err := h.cfg.Store.UploadPart(r.Context(), uploadID, n, body, size)
	if err != nil {
		return mapStoreErr(err)
	}
	w.Header().Set("ETag", quoteETag(part.ETag))
	w.WriteHeader(200)
	return nil
}

func (h *handler) completeMultipart(w http.ResponseWriter, r *http.Request, bucket, key, uploadID string) error {
	var in struct {
		Parts []struct {
			PartNumber int    `xml:"PartNumber"`
			ETag       string `xml:"ETag"`
		} `xml:"Part"`
	}
	if err := xml.NewDecoder(io.LimitReader(r.Body, 8<<20)).Decode(&in); err != nil {
		return errf(400, "MalformedXML", "The XML you provided was not well-formed")
	}
	parts := make([]objectstore.Part, 0, len(in.Parts))
	for _, p := range in.Parts {
		parts = append(parts, objectstore.Part{Number: p.PartNumber, ETag: unquoteETag(p.ETag)})
	}
	sort.Slice(parts, func(i, j int) bool { return parts[i].Number < parts[j].Number })
	obj, err := h.cfg.Store.CompleteMultipart(r.Context(), uploadID, parts)
	if err != nil {
		return mapStoreErr(err)
	}
	h.mu.Lock()
	delete(h.uploads, uploadID)
	h.mu.Unlock()
	if obj.VersionID != "" {
		w.Header().Set("x-amz-version-id", obj.VersionID)
	}
	location := "http://" + r.Host + "/" + bucket + "/" + key
	writeXML(w, 200, struct {
		XMLName  xml.Name `xml:"CompleteMultipartUploadResult"`
		Xmlns    string   `xml:"xmlns,attr"`
		Location string   `xml:"Location"`
		Bucket   string   `xml:"Bucket"`
		Key      string   `xml:"Key"`
		ETag     string   `xml:"ETag"`
	}{Xmlns: xmlNS, Location: location, Bucket: bucket, Key: key, ETag: quoteETag(obj.ETag)})
	return nil
}

func (h *handler) abortMultipart(w http.ResponseWriter, r *http.Request, uploadID string) error {
	if err := h.cfg.Store.AbortMultipart(r.Context(), uploadID); err != nil {
		return mapStoreErr(err)
	}
	h.mu.Lock()
	delete(h.uploads, uploadID)
	h.mu.Unlock()
	w.WriteHeader(204)
	return nil
}

func (h *handler) listParts(w http.ResponseWriter, r *http.Request, bucket, key, uploadID string) error {
	parts, err := h.cfg.Store.ListParts(r.Context(), uploadID)
	if err != nil {
		return mapStoreErr(err)
	}
	type partXML struct {
		PartNumber   int    `xml:"PartNumber"`
		ETag         string `xml:"ETag"`
		Size         int64  `xml:"Size"`
		LastModified string `xml:"LastModified"`
	}
	out := struct {
		XMLName     xml.Name  `xml:"ListPartsResult"`
		Xmlns       string    `xml:"xmlns,attr"`
		Bucket      string    `xml:"Bucket"`
		Key         string    `xml:"Key"`
		UploadID    string    `xml:"UploadId"`
		IsTruncated bool      `xml:"IsTruncated"`
		Parts       []partXML `xml:"Part"`
	}{Xmlns: xmlNS, Bucket: bucket, Key: key, UploadID: uploadID}
	for _, p := range parts {
		out.Parts = append(out.Parts, partXML{p.Number, quoteETag(p.ETag), p.Size, isoTime(time.Now())})
	}
	writeXML(w, 200, out)
	return nil
}

func (h *handler) listUploads(w http.ResponseWriter, r *http.Request, bucket string) error {
	if _, err := h.cfg.Store.HeadBucket(r.Context(), bucket); err != nil {
		return mapStoreErr(err)
	}
	type uploadXML struct {
		Key       string `xml:"Key"`
		UploadID  string `xml:"UploadId"`
		Initiated string `xml:"Initiated"`
	}
	out := struct {
		XMLName     xml.Name    `xml:"ListMultipartUploadsResult"`
		Xmlns       string      `xml:"xmlns,attr"`
		Bucket      string      `xml:"Bucket"`
		IsTruncated bool        `xml:"IsTruncated"`
		Uploads     []uploadXML `xml:"Upload"`
	}{Xmlns: xmlNS, Bucket: bucket}
	h.mu.Lock()
	for id, u := range h.uploads {
		if u.bucket == bucket {
			out.Uploads = append(out.Uploads, uploadXML{u.key, id, isoTime(u.initiated)})
		}
	}
	h.mu.Unlock()
	sort.Slice(out.Uploads, func(i, j int) bool { return out.Uploads[i].Key < out.Uploads[j].Key })
	writeXML(w, 200, out)
	return nil
}

// --- DeleteObjects ----------------------------------------------------------

func (h *handler) deleteObjects(w http.ResponseWriter, r *http.Request, bucket string) error {
	var in struct {
		Quiet   bool `xml:"Quiet"`
		Objects []struct {
			Key       string `xml:"Key"`
			VersionID string `xml:"VersionId"`
		} `xml:"Object"`
	}
	if err := xml.NewDecoder(io.LimitReader(r.Body, 8<<20)).Decode(&in); err != nil {
		return errf(400, "MalformedXML", "The XML you provided was not well-formed")
	}
	if len(in.Objects) > 1000 {
		return errf(400, "MalformedXML", "DeleteObjects accepts at most 1000 keys")
	}
	type deletedXML struct {
		Key       string `xml:"Key"`
		VersionID string `xml:"VersionId,omitempty"`
	}
	type errorXML struct {
		Key     string `xml:"Key"`
		Code    string `xml:"Code"`
		Message string `xml:"Message"`
	}
	out := struct {
		XMLName xml.Name     `xml:"DeleteResult"`
		Xmlns   string       `xml:"xmlns,attr"`
		Deleted []deletedXML `xml:"Deleted"`
		Errors  []errorXML   `xml:"Error"`
	}{Xmlns: xmlNS}
	for _, o := range in.Objects {
		err := h.cfg.Store.DeleteObject(r.Context(), bucket, o.Key, o.VersionID)
		if err != nil {
			se := mapStoreErr(err).(*s3Error)
			out.Errors = append(out.Errors, errorXML{o.Key, se.code, se.message})
		} else if !in.Quiet {
			out.Deleted = append(out.Deleted, deletedXML{o.Key, o.VersionID})
		}
	}
	writeXML(w, 200, out)
	return nil
}

// --- subresources: tagging / versioning / policy / cors / website / acl -----

type tagXML struct {
	Key   string `xml:"Key"`
	Value string `xml:"Value"`
}
type taggingXML struct {
	XMLName xml.Name `xml:"Tagging"`
	Xmlns   string   `xml:"xmlns,attr,omitempty"`
	TagSet  struct {
		Tags []tagXML `xml:"Tag"`
	} `xml:"TagSet"`
}

func tagsToXML(tags map[string]string) taggingXML {
	out := taggingXML{Xmlns: xmlNS}
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		out.TagSet.Tags = append(out.TagSet.Tags, tagXML{k, tags[k]})
	}
	return out
}

func (h *handler) tagging(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	ctx := r.Context()
	switch r.Method {
	case http.MethodGet:
		var tags map[string]string
		if key == "" {
			if _, err := h.cfg.Store.HeadBucket(ctx, bucket); err != nil {
				return mapStoreErr(err)
			}
			tags, _ = h.bucketTagsFor(ctx, bucket)
		} else {
			obj, err := h.cfg.Store.HeadObject(ctx, bucket, key, r.URL.Query().Get("versionId"))
			if err != nil {
				return mapStoreErr(err)
			}
			tags = obj.Tags
			if obj.VersionID != "" {
				w.Header().Set("x-amz-version-id", obj.VersionID)
			}
		}
		writeXML(w, 200, tagsToXML(tags))
		return nil
	case http.MethodPut:
		var in taggingXML
		if err := xml.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&in); err != nil {
			return errf(400, "MalformedXML", "The XML you provided was not well-formed")
		}
		tags := map[string]string{}
		for _, t := range in.TagSet.Tags {
			tags[t.Key] = t.Value
		}
		if key == "" {
			if _, err := h.cfg.Store.HeadBucket(ctx, bucket); err != nil {
				return mapStoreErr(err)
			}
			if err := h.setConfigJSON(ctx, nsBucketTags, bucket, tags); err != nil {
				return mapStoreErr(err)
			}
		} else if err := h.cfg.Store.SetObjectTags(ctx, bucket, key, tags); err != nil {
			return mapStoreErr(err)
		}
		w.WriteHeader(200)
		return nil
	case http.MethodDelete:
		if key == "" {
			_ = h.cfg.Store.DeleteConfig(ctx, nsBucketTags, bucket)
		} else if err := h.cfg.Store.SetObjectTags(ctx, bucket, key, map[string]string{}); err != nil {
			return mapStoreErr(err)
		}
		w.WriteHeader(204)
		return nil
	}
	return errMethodNotImpl
}

func (h *handler) versioning(w http.ResponseWriter, r *http.Request, bucket string) error {
	ctx := r.Context()
	switch r.Method {
	case http.MethodGet:
		b, err := h.cfg.Store.HeadBucket(ctx, bucket)
		if err != nil {
			return mapStoreErr(err)
		}
		status := ""
		if b.Versioning {
			status = "Enabled"
		}
		writeXML(w, 200, struct {
			XMLName xml.Name `xml:"VersioningConfiguration"`
			Xmlns   string   `xml:"xmlns,attr"`
			Status  string   `xml:"Status,omitempty"`
		}{Xmlns: xmlNS, Status: status})
		return nil
	case http.MethodPut:
		var in struct {
			Status string `xml:"Status"`
		}
		if err := xml.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&in); err != nil {
			return errf(400, "MalformedXML", "The XML you provided was not well-formed")
		}
		on := strings.EqualFold(in.Status, "Enabled")
		if err := h.cfg.Store.SetBucketVersioning(ctx, bucket, on); err != nil {
			return mapStoreErr(err)
		}
		w.WriteHeader(200)
		return nil
	}
	return errMethodNotImpl
}

// policyOp stores the bucket policy JSON durably (config ns "s3policy")
// and honors a public-read statement (Allow, Principal "*", Action
// s3:GetObject or s3:*) by marking the bucket Public in objectstore.
// Other statements are stored but not enforced for anonymous access;
// authenticated Users are governed by their IAM policy instead.
func (h *handler) policyOp(w http.ResponseWriter, r *http.Request, bucket string) error {
	ctx := r.Context()
	switch r.Method {
	case http.MethodGet:
		raw, err := h.cfg.Store.GetConfig(ctx, nsPolicy, bucket)
		if err != nil {
			return errf(404, "NoSuchBucketPolicy", "The bucket policy does not exist")
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		_, _ = w.Write(raw)
		return nil
	case http.MethodPut:
		raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			return errf(400, "MalformedPolicy", "Policy could not be read")
		}
		if _, err := h.cfg.Store.HeadBucket(ctx, bucket); err != nil {
			return mapStoreErr(err)
		}
		public := policyIsPublicRead(raw)
		if err := h.cfg.Store.SetBucketPublic(ctx, bucket, public); err != nil {
			return mapStoreErr(err)
		}
		if err := h.cfg.Store.SetConfig(ctx, nsPolicy, bucket, raw); err != nil {
			return mapStoreErr(err)
		}
		w.WriteHeader(204)
		return nil
	case http.MethodDelete:
		if err := h.cfg.Store.SetBucketPublic(ctx, bucket, false); err != nil {
			return mapStoreErr(err)
		}
		_ = h.cfg.Store.DeleteConfig(ctx, nsPolicy, bucket)
		w.WriteHeader(204)
		return nil
	}
	return errMethodNotImpl
}

func policyIsPublicRead(raw []byte) bool {
	var doc struct {
		Statement []struct {
			Effect    string          `json:"Effect"`
			Principal json.RawMessage `json:"Principal"`
			Action    json.RawMessage `json:"Action"`
		} `json:"Statement"`
	}
	if json.Unmarshal(raw, &doc) != nil {
		return false
	}
	// A field may be a string or a list of strings (Principal may also be
	// an object like {"AWS":"*"}).
	var asList func(m json.RawMessage) []string
	asList = func(m json.RawMessage) []string {
		var s string
		if json.Unmarshal(m, &s) == nil {
			return []string{s}
		}
		var list []string
		if json.Unmarshal(m, &list) == nil {
			return list
		}
		var obj map[string]json.RawMessage
		if json.Unmarshal(m, &obj) == nil {
			var out []string
			for _, v := range obj {
				out = append(out, asList(v)...)
			}
			return out
		}
		return nil
	}
	for _, st := range doc.Statement {
		if !strings.EqualFold(st.Effect, "Allow") {
			continue
		}
		publicPrincipal := false
		for _, p := range asList(st.Principal) {
			if p == "*" {
				publicPrincipal = true
			}
		}
		if !publicPrincipal {
			continue
		}
		for _, a := range asList(st.Action) {
			if a == "*" || strings.EqualFold(a, "s3:GetObject") || strings.EqualFold(a, "s3:*") {
				return true
			}
		}
	}
	return false
}

// --- CORS -------------------------------------------------------------------

type corsRule struct {
	AllowedOrigins []string `xml:"AllowedOrigin"`
	AllowedMethods []string `xml:"AllowedMethod"`
	AllowedHeaders []string `xml:"AllowedHeader"`
	ExposeHeaders  []string `xml:"ExposeHeader"`
	MaxAgeSeconds  int      `xml:"MaxAgeSeconds,omitempty"`
}

type corsConfigXML struct {
	XMLName xml.Name   `xml:"CORSConfiguration"`
	Xmlns   string     `xml:"xmlns,attr,omitempty"`
	Rules   []corsRule `xml:"CORSRule"`
}

func (h *handler) corsOp(w http.ResponseWriter, r *http.Request, bucket string) error {
	ctx := r.Context()
	switch r.Method {
	case http.MethodGet:
		rules, ok := h.corsRulesFor(ctx, bucket)
		if !ok {
			return errf(404, "NoSuchCORSConfiguration", "The CORS configuration does not exist")
		}
		writeXML(w, 200, corsConfigXML{Xmlns: xmlNS, Rules: rules})
		return nil
	case http.MethodPut:
		var in corsConfigXML
		if err := xml.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&in); err != nil {
			return errf(400, "MalformedXML", "The XML you provided was not well-formed")
		}
		if _, err := h.cfg.Store.HeadBucket(ctx, bucket); err != nil {
			return mapStoreErr(err)
		}
		if err := h.setConfigJSON(ctx, nsCORS, bucket, in.Rules); err != nil {
			return mapStoreErr(err)
		}
		w.WriteHeader(200)
		return nil
	case http.MethodDelete:
		_ = h.cfg.Store.DeleteConfig(ctx, nsCORS, bucket)
		w.WriteHeader(204)
		return nil
	}
	return errMethodNotImpl
}

func originMatches(pattern, origin string) bool {
	if pattern == "*" || pattern == origin {
		return true
	}
	// S3 allows a single * wildcard in the origin.
	if i := strings.IndexByte(pattern, '*'); i >= 0 {
		return strings.HasPrefix(origin, pattern[:i]) && strings.HasSuffix(origin, pattern[i+1:])
	}
	return false
}

func (h *handler) matchingCORSRule(ctx context.Context, bucket, origin, method string) *corsRule {
	rules, _ := h.corsRulesFor(ctx, bucket)
	for i := range rules {
		rule := &rules[i]
		originOK, methodOK := false, method == ""
		for _, o := range rule.AllowedOrigins {
			if originMatches(o, origin) {
				originOK = true
			}
		}
		for _, m := range rule.AllowedMethods {
			if strings.EqualFold(m, method) {
				methodOK = true
			}
		}
		if originOK && methodOK {
			cp := *rule
			return &cp
		}
	}
	return nil
}

// applyCORS adds CORS response headers for actual (non-preflight) requests.
func (h *handler) applyCORS(w http.ResponseWriter, r *http.Request, bucket string) {
	origin := r.Header.Get("Origin")
	if origin == "" || bucket == "" {
		return
	}
	rule := h.matchingCORSRule(r.Context(), bucket, origin, r.Method)
	if rule == nil {
		return
	}
	allow := origin
	for _, o := range rule.AllowedOrigins {
		if o == "*" {
			allow = "*"
		}
	}
	hdr := w.Header()
	hdr.Set("Access-Control-Allow-Origin", allow)
	hdr.Add("Vary", "Origin")
	expose := rule.ExposeHeaders
	if len(expose) == 0 {
		expose = []string{"ETag", "x-amz-version-id", "Content-Length", "Content-Range"}
	}
	hdr.Set("Access-Control-Expose-Headers", strings.Join(expose, ", "))
}

func (h *handler) preflight(w http.ResponseWriter, r *http.Request, bucket string) {
	origin := r.Header.Get("Origin")
	method := r.Header.Get("Access-Control-Request-Method")
	rule := h.matchingCORSRule(r.Context(), bucket, origin, method)
	if rule == nil {
		writeError(w, r, errf(403, "AccessForbidden", "CORSResponse: This CORS request is not allowed"))
		return
	}
	allow := origin
	for _, o := range rule.AllowedOrigins {
		if o == "*" {
			allow = "*"
		}
	}
	hdr := w.Header()
	hdr.Set("Access-Control-Allow-Origin", allow)
	hdr.Add("Vary", "Origin")
	hdr.Add("Vary", "Access-Control-Request-Headers")
	hdr.Set("Access-Control-Allow-Methods", strings.Join(rule.AllowedMethods, ", "))
	if reqHeaders := r.Header.Get("Access-Control-Request-Headers"); reqHeaders != "" {
		hdr.Set("Access-Control-Allow-Headers", reqHeaders)
	} else if len(rule.AllowedHeaders) > 0 {
		hdr.Set("Access-Control-Allow-Headers", strings.Join(rule.AllowedHeaders, ", "))
	}
	if rule.MaxAgeSeconds > 0 {
		hdr.Set("Access-Control-Max-Age", strconv.Itoa(rule.MaxAgeSeconds))
	}
	w.WriteHeader(200)
}

// --- website / acl ------------------------------------------------------------

func (h *handler) websiteOp(w http.ResponseWriter, r *http.Request, bucket string) error {
	ctx := r.Context()
	switch r.Method {
	case http.MethodGet:
		wc, ok := h.websiteConfigFor(ctx, bucket)
		if !ok && !h.cfg.WebsiteBuckets[bucket] {
			return errf(404, "NoSuchWebsiteConfiguration", "The specified bucket does not have a website configuration")
		}
		if wc.Index == "" {
			wc.Index = "index.html"
		}
		if wc.ErrorDoc == "" {
			wc.ErrorDoc = "error.html"
		}
		writeXML(w, 200, struct {
			XMLName xml.Name `xml:"WebsiteConfiguration"`
			Xmlns   string   `xml:"xmlns,attr"`
			Index   struct {
				Suffix string `xml:"Suffix"`
			} `xml:"IndexDocument"`
			ErrorDoc struct {
				Key string `xml:"Key"`
			} `xml:"ErrorDocument"`
		}{Xmlns: xmlNS, Index: struct {
			Suffix string `xml:"Suffix"`
		}{wc.Index}, ErrorDoc: struct {
			Key string `xml:"Key"`
		}{wc.ErrorDoc}})
		return nil
	case http.MethodPut:
		var in struct {
			Index struct {
				Suffix string `xml:"Suffix"`
			} `xml:"IndexDocument"`
			ErrorDoc struct {
				Key string `xml:"Key"`
			} `xml:"ErrorDocument"`
		}
		if err := xml.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&in); err != nil {
			return errf(400, "MalformedXML", "The XML you provided was not well-formed")
		}
		if _, err := h.cfg.Store.HeadBucket(ctx, bucket); err != nil {
			return mapStoreErr(err)
		}
		wc := websiteConfig{Index: in.Index.Suffix, ErrorDoc: in.ErrorDoc.Key}
		if err := h.setConfigJSON(ctx, nsWebsite, bucket, wc); err != nil {
			return mapStoreErr(err)
		}
		w.WriteHeader(200)
		return nil
	case http.MethodDelete:
		_ = h.cfg.Store.DeleteConfig(ctx, nsWebsite, bucket)
		w.WriteHeader(204)
		return nil
	}
	return errMethodNotImpl
}

// aclOp returns a minimal private ACL; ACL writes are accepted and ignored
// (access is governed by credentials + bucket public flag / policy).
func (h *handler) aclOp(w http.ResponseWriter, r *http.Request, bucket string) error {
	switch r.Method {
	case http.MethodGet:
		if _, err := h.cfg.Store.HeadBucket(r.Context(), bucket); err != nil {
			return mapStoreErr(err)
		}
		writeXML(w, 200, struct {
			XMLName xml.Name `xml:"AccessControlPolicy"`
			Xmlns   string   `xml:"xmlns,attr"`
			Owner   struct {
				ID          string `xml:"ID"`
				DisplayName string `xml:"DisplayName"`
			} `xml:"Owner"`
			Grants struct {
				Grant struct {
					Grantee struct {
						Type string `xml:"http://www.w3.org/2001/XMLSchema-instance type,attr"`
						ID   string `xml:"ID"`
					} `xml:"Grantee"`
					Permission string `xml:"Permission"`
				} `xml:"Grant"`
			} `xml:"AccessControlList"`
		}{Xmlns: xmlNS})
		return nil
	case http.MethodPut:
		_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, 1<<20))
		w.WriteHeader(200)
		return nil
	}
	return errMethodNotImpl
}
