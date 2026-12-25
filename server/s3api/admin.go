package s3api

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/objectstore"
)

// Durable config namespaces in objectstore's config KV. Per-bucket S3
// configuration (CORS, policy, bucket tags, website, lifecycle), IAM
// users and usage metering all survive handler/process restart because
// they live in the store, keyed by bucket name or access key.
const (
	nsCORS       = "s3cors"
	nsPolicy     = "s3policy"
	nsBucketTags = "s3buckettags"
	nsWebsite    = "s3website"
	nsLifecycle  = "s3lifecycle"
	nsUsers      = "s3users"
	nsUsage      = "s3usage"
	nsTenants    = "s3tenants"
)

// --- durable config helpers -------------------------------------------------

func (h *handler) setConfigJSON(ctx context.Context, ns, key string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return h.cfg.Store.SetConfig(ctx, ns, key, raw)
}

// getConfigJSON loads and unmarshals a config value; ok=false when absent.
func (h *handler) getConfigJSON(ctx context.Context, ns, key string, v any) (bool, error) {
	raw, err := h.cfg.Store.GetConfig(ctx, ns, key)
	if err != nil {
		if errors.Is(err, objectstore.ErrNoSuchKey) {
			return false, nil
		}
		return false, err
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return false, err
	}
	return true, nil
}

func (h *handler) corsRulesFor(ctx context.Context, bucket string) ([]corsRule, bool) {
	var rules []corsRule
	ok, err := h.getConfigJSON(ctx, nsCORS, bucket, &rules)
	if err != nil || !ok {
		return nil, false
	}
	return rules, true
}

func (h *handler) bucketTagsFor(ctx context.Context, bucket string) (map[string]string, bool) {
	var tags map[string]string
	ok, err := h.getConfigJSON(ctx, nsBucketTags, bucket, &tags)
	if err != nil || !ok {
		return nil, false
	}
	return tags, true
}

func (h *handler) websiteConfigFor(ctx context.Context, bucket string) (websiteConfig, bool) {
	var wc websiteConfig
	ok, err := h.getConfigJSON(ctx, nsWebsite, bucket, &wc)
	if err != nil || !ok {
		return websiteConfig{}, false
	}
	return wc, true
}

// isWebsiteBucket reports whether the bucket serves website documents:
// configured statically or via a persisted ?website configuration.
func (h *handler) isWebsiteBucket(ctx context.Context, bucket string) bool {
	if h.cfg.WebsiteBuckets[bucket] {
		return true
	}
	_, ok := h.websiteConfigFor(ctx, bucket)
	return ok
}

// loadPersisted loads IAM users and usage counters created by a previous
// handler over the same store. Best effort: a fresh store simply has none.
func (h *handler) loadPersisted() {
	ctx := context.Background()
	if all, err := h.cfg.Store.ListConfig(ctx, nsUsers); err == nil {
		for _, raw := range all {
			var u User
			if json.Unmarshal(raw, &u) == nil && u.AccessKey != "" {
				h.users[u.AccessKey] = u
			}
		}
	}
	if all, err := h.cfg.Store.ListConfig(ctx, nsUsage); err == nil {
		for access, raw := range all {
			var st UsageStats
			if json.Unmarshal(raw, &st) == nil {
				cp := st
				h.usage[access] = &cp
			}
		}
	}
}

// --- metering -----------------------------------------------------------------

// UsageStats counts requests and bytes for one access key ("anonymous"
// for unauthenticated/public traffic).
type UsageStats struct {
	Requests int64 `json:"requests"`
	BytesIn  int64 `json:"bytes_in"`
	BytesOut int64 `json:"bytes_out"`
}

type meteringWriter struct {
	http.ResponseWriter
	n int64
}

func (m *meteringWriter) Write(p []byte) (int, error) {
	n, err := m.ResponseWriter.Write(p)
	m.n += int64(n)
	return n, err
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (m *meteringWriter) Unwrap() http.ResponseWriter { return m.ResponseWriter }

// Flush passes through so streaming responses still flush.
func (m *meteringWriter) Flush() {
	if f, ok := m.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func (h *handler) recordUsage(access string, bytesIn, bytesOut int64) {
	if access == "" {
		access = "anonymous"
	}
	h.mu.Lock()
	st := h.usage[access]
	if st == nil {
		st = &UsageStats{}
		h.usage[access] = st
	}
	st.Requests++
	st.BytesIn += bytesIn
	st.BytesOut += bytesOut
	h.mu.Unlock()
}

// FlushUsage persists the current metering counters to durable config
// (ns "s3usage"). It runs in the background every minute (see
// NewWithAdmin), on Close, and whenever Usage is called.
func (s *Server) FlushUsage() {
	h := s.h
	h.mu.Lock()
	out := make(map[string]UsageStats, len(h.usage))
	for access, st := range h.usage {
		out[access] = *st
	}
	h.mu.Unlock()
	ctx := context.Background()
	for access, st := range out {
		_ = h.setConfigJSON(ctx, nsUsage, access, st)
	}
}

// Usage flushes and returns a snapshot of per-access-key metering counters.
func (s *Server) Usage() map[string]UsageStats {
	s.FlushUsage()
	h := s.h
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make(map[string]UsageStats, len(h.usage))
	for access, st := range h.usage {
		out[access] = *st
	}
	return out
}

// --- IAM policy ---------------------------------------------------------------

type policyStatement struct {
	Effect    string
	Actions   []string
	Resources []string
}

type policyDoc struct {
	Statements []policyStatement
}

// parsePolicy parses IAM-style policy JSON. Action/Resource may each be a
// string or a list of strings. An empty policy parses to no statements
// (which denies everything for a User).
func parsePolicy(raw string) (*policyDoc, error) {
	doc := &policyDoc{}
	if strings.TrimSpace(raw) == "" {
		return doc, nil
	}
	var in struct {
		Statement []struct {
			Effect   string          `json:"Effect"`
			Action   json.RawMessage `json:"Action"`
			Resource json.RawMessage `json:"Resource"`
		} `json:"Statement"`
	}
	if err := json.Unmarshal([]byte(raw), &in); err != nil {
		return nil, fmt.Errorf("invalid policy JSON: %w", err)
	}
	asList := func(m json.RawMessage) []string {
		var s string
		if json.Unmarshal(m, &s) == nil {
			return []string{s}
		}
		var list []string
		if json.Unmarshal(m, &list) == nil {
			return list
		}
		return nil
	}
	for _, st := range in.Statement {
		doc.Statements = append(doc.Statements, policyStatement{
			Effect:    st.Effect,
			Actions:   asList(st.Action),
			Resources: asList(st.Resource),
		})
	}
	return doc, nil
}

// wildcardMatch matches * (any run) and ? (single char), IAM-style.
func wildcardMatch(pattern, s string) bool {
	px, sx := 0, 0
	star, mark := -1, 0
	for sx < len(s) {
		switch {
		case px < len(pattern) && (pattern[px] == '?' || pattern[px] == s[sx]):
			px++
			sx++
		case px < len(pattern) && pattern[px] == '*':
			star, mark = px, sx
			px++
		case star >= 0:
			px = star + 1
			mark++
			sx = mark
		default:
			return false
		}
	}
	for px < len(pattern) && pattern[px] == '*' {
		px++
	}
	return px == len(pattern)
}

// allows evaluates the policy for one action/resource: explicit Deny wins,
// otherwise a matching Allow is required.
func (d *policyDoc) allows(action, resource string) bool {
	allowed := false
	for _, st := range d.Statements {
		actionOK := false
		for _, a := range st.Actions {
			if wildcardMatch(strings.ToLower(a), strings.ToLower(action)) {
				actionOK = true
				break
			}
		}
		if !actionOK {
			continue
		}
		resourceOK := len(st.Resources) == 0
		for _, res := range st.Resources {
			if wildcardMatch(res, resource) {
				resourceOK = true
				break
			}
		}
		if !resourceOK {
			continue
		}
		if strings.EqualFold(st.Effect, "Deny") {
			return false
		}
		if strings.EqualFold(st.Effect, "Allow") {
			allowed = true
		}
	}
	return allowed
}

func bucketARN(bucket string) string { return "arn:aws:s3:::" + bucket }
func objectARN(bucket, key string) string {
	return "arn:aws:s3:::" + bucket + "/" + key
}

// actionResource maps a request to its IAM action and resource ARN.
func actionResource(r *http.Request, bucket, key string) (action, resource string) {
	q := r.URL.Query()
	method := r.Method
	if strings.HasPrefix(r.URL.Path, "/admin/") {
		return "s3:Admin", "*"
	}
	if bucket == "" {
		return "s3:ListAllMyBuckets", "arn:aws:s3:::*"
	}
	bucketRes, objectRes := bucketARN(bucket), objectARN(bucket, key)
	switch {
	case q.Has("tagging"):
		if key == "" {
			return "s3:" + verb(method, "Get", "Put", "Delete") + "BucketTagging", bucketRes
		}
		return "s3:" + verb(method, "Get", "Put", "Delete") + "ObjectTagging", objectRes
	case q.Has("versioning"):
		if method == http.MethodPut {
			return "s3:PutBucketVersioning", bucketRes
		}
		return "s3:GetBucketVersioning", bucketRes
	case q.Has("policy"):
		return "s3:" + verb(method, "Get", "Put", "Delete") + "BucketPolicy", bucketRes
	case q.Has("cors"):
		return "s3:" + verb(method, "Get", "Put", "Delete") + "BucketCORS", bucketRes
	case q.Has("website"):
		return "s3:" + verb(method, "Get", "Put", "Delete") + "BucketWebsite", bucketRes
	case q.Has("lifecycle"):
		return "s3:" + verb(method, "Get", "Put", "Delete") + "LifecycleConfiguration", bucketRes
	case q.Has("location"):
		return "s3:GetBucketLocation", bucketRes
	case q.Has("acl"):
		if key == "" {
			if method == http.MethodPut {
				return "s3:PutBucketAcl", bucketRes
			}
			return "s3:GetBucketAcl", bucketRes
		}
		if method == http.MethodPut {
			return "s3:PutObjectAcl", objectRes
		}
		return "s3:GetObjectAcl", objectRes
	case q.Has("versions"):
		return "s3:ListBucketVersions", bucketRes
	case q.Has("uploads") && method == http.MethodGet:
		return "s3:ListBucketMultipartUploads", bucketRes
	case q.Has("delete") && method == http.MethodPost:
		// Batch delete touches many keys; require delete on the whole
		// bucket prefix rather than parsing the body during auth.
		return "s3:DeleteObject", bucketARN(bucket) + "/*"
	}
	if q.Get("uploadId") != "" {
		switch method {
		case http.MethodDelete:
			return "s3:AbortMultipartUpload", objectRes
		case http.MethodGet:
			return "s3:ListMultipartUploadParts", objectRes
		default: // upload part, complete
			return "s3:PutObject", objectRes
		}
	}
	if key == "" {
		switch method {
		case http.MethodPut:
			return "s3:CreateBucket", bucketRes
		case http.MethodDelete:
			return "s3:DeleteBucket", bucketRes
		default: // list / head bucket
			return "s3:ListBucket", bucketRes
		}
	}
	switch method {
	case http.MethodGet, http.MethodHead:
		return "s3:GetObject", objectRes
	case http.MethodPut, http.MethodPost:
		return "s3:PutObject", objectRes
	case http.MethodDelete:
		return "s3:DeleteObject", objectRes
	}
	return "s3:*", objectRes
}

func verb(method, get, put, del string) string {
	switch method {
	case http.MethodPut, http.MethodPost:
		return put
	case http.MethodDelete:
		return del
	default:
		return get
	}
}

// checkPolicy enforces a User's IAM policy for this request. CopyObject
// additionally requires GetObject on the source.
func (h *handler) checkPolicy(u *User, r *http.Request, bucket, key string) error {
	doc, err := parsePolicy(u.Policy)
	if err != nil {
		return errAccessDenied
	}
	action, resource := actionResource(r, bucket, key)
	if !doc.allows(action, resource) {
		return errAccessDenied
	}
	if r.Method == http.MethodPut && r.Header.Get("X-Amz-Copy-Source") != "" {
		src := strings.TrimPrefix(r.Header.Get("X-Amz-Copy-Source"), "/")
		if i := strings.IndexByte(src, '?'); i >= 0 {
			src = src[:i]
		}
		if i := strings.IndexByte(src, '/'); i >= 0 {
			if !doc.allows("s3:GetObject", objectARN(src[:i], src[i+1:])) {
				return errAccessDenied
			}
		}
	}
	return nil
}

// --- lifecycle ----------------------------------------------------------------

type lifecycleRule struct {
	ID     string `xml:"ID"`
	Status string `xml:"Status"`
	Prefix string `xml:"Prefix"` // legacy form
	Filter struct {
		Prefix string `xml:"Prefix"`
	} `xml:"Filter"`
	Expiration *struct {
		Days int `xml:"Days"`
	} `xml:"Expiration"`
	AbortIncomplete *struct {
		DaysAfterInitiation int `xml:"DaysAfterInitiation"`
	} `xml:"AbortIncompleteMultipartUpload"`
}

type lifecycleXML struct {
	XMLName xml.Name        `xml:"LifecycleConfiguration"`
	Xmlns   string          `xml:"xmlns,attr,omitempty"`
	Rules   []lifecycleRule `xml:"Rule"`
}

// lifecycleOp serves ?lifecycle GET/PUT/DELETE, persisted as the raw XML
// document (config ns "s3lifecycle") so GET returns exactly what was PUT.
func (h *handler) lifecycleOp(w http.ResponseWriter, r *http.Request, bucket string) error {
	ctx := r.Context()
	switch r.Method {
	case http.MethodGet:
		raw, err := h.cfg.Store.GetConfig(ctx, nsLifecycle, bucket)
		if err != nil {
			return errf(404, "NoSuchLifecycleConfiguration", "The lifecycle configuration does not exist")
		}
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(200)
		_, _ = w.Write(raw)
		return nil
	case http.MethodPut:
		raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			return errf(400, "MalformedXML", "The XML you provided was not well-formed")
		}
		var in lifecycleXML
		if err := xml.Unmarshal(raw, &in); err != nil || len(in.Rules) == 0 {
			return errf(400, "MalformedXML", "The XML you provided was not well-formed")
		}
		if _, err := h.cfg.Store.HeadBucket(ctx, bucket); err != nil {
			return mapStoreErr(err)
		}
		if err := h.cfg.Store.SetConfig(ctx, nsLifecycle, bucket, raw); err != nil {
			return mapStoreErr(err)
		}
		w.WriteHeader(200)
		return nil
	case http.MethodDelete:
		_ = h.cfg.Store.DeleteConfig(ctx, nsLifecycle, bucket)
		w.WriteHeader(204)
		return nil
	}
	return errMethodNotImpl
}

// RunLifecycleNow applies every bucket's persisted lifecycle configuration
// once. Each enabled rule is enforced scoped to its prefix (Filter/Prefix,
// default "") via objectstore.RunLifecyclePrefix: rules sharing a prefix
// are merged with the smallest positive Expiration /
// AbortIncompleteMultipartUpload value winning; 0 days means immediate.
func (s *Server) RunLifecycleNow(ctx context.Context) (expired, aborted int, err error) {
	h := s.h
	buckets, err := h.cfg.Store.ListBuckets(ctx)
	if err != nil {
		return 0, 0, err
	}
	for _, b := range buckets {
		raw, gerr := h.cfg.Store.GetConfig(ctx, nsLifecycle, b.Name)
		if gerr != nil {
			continue // no lifecycle config for this bucket
		}
		var in lifecycleXML
		if xml.Unmarshal(raw, &in) != nil {
			continue
		}
		type scope struct{ expire, abort time.Duration }
		scopes := map[string]*scope{}
		order := []string{}
		for _, rule := range in.Rules {
			if rule.Status != "" && !strings.EqualFold(rule.Status, "Enabled") {
				continue
			}
			prefix := rule.Filter.Prefix
			if prefix == "" {
				prefix = rule.Prefix
			}
			sc, ok := scopes[prefix]
			if !ok {
				sc = &scope{}
				scopes[prefix] = sc
				order = append(order, prefix)
			}
			if rule.Expiration != nil {
				d := daysDuration(rule.Expiration.Days)
				if sc.expire == 0 || d < sc.expire {
					sc.expire = d
				}
			}
			if rule.AbortIncomplete != nil {
				d := daysDuration(rule.AbortIncomplete.DaysAfterInitiation)
				if sc.abort == 0 || d < sc.abort {
					sc.abort = d
				}
			}
		}
		for _, prefix := range order {
			sc := scopes[prefix]
			if sc.expire == 0 && sc.abort == 0 {
				continue
			}
			e, a, rerr := h.cfg.Store.RunLifecyclePrefix(ctx, b.Name, prefix, sc.expire, sc.abort)
			expired += e
			aborted += a
			if rerr != nil {
				return expired, aborted, rerr
			}
		}
	}
	return expired, aborted, nil
}

// daysDuration converts lifecycle days to a duration; 0 days is immediate
// (objectstore treats 0 as disabled, so use the smallest positive value).
func daysDuration(days int) time.Duration {
	if days <= 0 {
		return time.Nanosecond
	}
	return time.Duration(days) * 24 * time.Hour
}

// --- admin API ------------------------------------------------------------------

// adminOp serves /admin/* (admin credentials only; dev mode allows all):
//
//	POST   /admin/users            {access_key, secret_key, policy}
//	GET    /admin/users            list (secrets omitted)
//	DELETE /admin/users/<access>   (or ?access_key=)
//	GET    /admin/usage            metering JSON (flushes counters)
//	PUT    /admin/quota/<bucket>   {max_bytes, max_objects} (0 = unlimited)
//	GET    /admin/quota/<bucket>
func (h *handler) adminOp(w http.ResponseWriter, r *http.Request, id identity) error {
	if !id.admin {
		return errAccessDenied
	}
	path := strings.TrimPrefix(r.URL.Path, "/admin/")
	switch {
	case path == "users" && r.Method == http.MethodPost:
		return h.adminCreateUser(w, r)
	case path == "users" && r.Method == http.MethodGet:
		return h.adminListUsers(w, r)
	case strings.HasPrefix(path, "users") && r.Method == http.MethodDelete:
		access := strings.TrimPrefix(path, "users/")
		if access == "" || access == "users" {
			access = r.URL.Query().Get("access_key")
		}
		return h.adminDeleteUser(w, r, access)
	case path == "usage" && r.Method == http.MethodGet:
		writeJSON(w, 200, (&Server{h: h}).Usage())
		return nil
	case path == "tenants" || strings.HasPrefix(path, "tenants/"):
		return h.tenantOp(w, r, path)
	case strings.HasPrefix(path, "quota/"):
		bucket := strings.TrimPrefix(path, "quota/")
		return h.adminQuota(w, r, bucket)
	}
	return errf(404, "NoSuchKey", "Unknown admin endpoint")
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// userJSON accepts both snake_case and Go-style field names.
type userJSON struct {
	AccessKey  string `json:"access_key"`
	AccessKey2 string `json:"AccessKey"`
	SecretKey  string `json:"secret_key"`
	SecretKey2 string `json:"SecretKey"`
	Policy     string `json:"policy"`
	Policy2    string `json:"Policy"`
}

func (u userJSON) user() User {
	pick := func(a, b string) string {
		if a != "" {
			return a
		}
		return b
	}
	return User{
		AccessKey: pick(u.AccessKey, u.AccessKey2),
		SecretKey: pick(u.SecretKey, u.SecretKey2),
		Policy:    pick(u.Policy, u.Policy2),
	}
}

func (h *handler) adminCreateUser(w http.ResponseWriter, r *http.Request) error {
	var in userJSON
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&in); err != nil {
		return errf(400, "InvalidArgument", "Invalid JSON body")
	}
	u := in.user()
	if u.AccessKey == "" || u.SecretKey == "" {
		return errf(400, "InvalidArgument", "access_key and secret_key are required")
	}
	if _, err := parsePolicy(u.Policy); err != nil {
		return errf(400, "MalformedPolicy", "%v", err)
	}
	for _, c := range h.cfg.Credentials {
		if c.AccessKey == u.AccessKey {
			return errf(409, "EntityAlreadyExists", "Access key belongs to an admin credential")
		}
	}
	if err := h.setConfigJSON(r.Context(), nsUsers, u.AccessKey, u); err != nil {
		return mapStoreErr(err)
	}
	h.mu.Lock()
	h.users[u.AccessKey] = u
	h.mu.Unlock()
	writeJSON(w, 201, map[string]any{"access_key": u.AccessKey, "policy": u.Policy})
	return nil
}

func (h *handler) adminListUsers(w http.ResponseWriter, r *http.Request) error {
	type entry struct {
		AccessKey string `json:"access_key"`
		Policy    string `json:"policy"`
		Source    string `json:"source"` // "config" or "admin"
	}
	var out []entry
	for _, u := range h.cfg.Users {
		out = append(out, entry{u.AccessKey, u.Policy, "config"})
	}
	h.mu.Lock()
	for _, u := range h.users {
		out = append(out, entry{u.AccessKey, u.Policy, "admin"})
	}
	h.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].AccessKey < out[j].AccessKey })
	if out == nil {
		out = []entry{}
	}
	writeJSON(w, 200, map[string]any{"users": out})
	return nil
}

func (h *handler) adminDeleteUser(w http.ResponseWriter, r *http.Request, access string) error {
	if access == "" {
		return errf(400, "InvalidArgument", "access key required")
	}
	_ = h.cfg.Store.DeleteConfig(r.Context(), nsUsers, access)
	h.mu.Lock()
	delete(h.users, access)
	h.mu.Unlock()
	w.WriteHeader(204)
	return nil
}

func (h *handler) adminQuota(w http.ResponseWriter, r *http.Request, bucket string) error {
	ctx := r.Context()
	switch r.Method {
	case http.MethodPut:
		var in struct {
			MaxBytes   int64 `json:"max_bytes"`
			MaxObjects int64 `json:"max_objects"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&in); err != nil {
			return errf(400, "InvalidArgument", "Invalid JSON body")
		}
		if err := h.cfg.Store.SetBucketQuota(ctx, bucket, in.MaxBytes, in.MaxObjects); err != nil {
			return mapStoreErr(err)
		}
		writeJSON(w, 200, map[string]any{
			"bucket": bucket, "max_bytes": in.MaxBytes, "max_objects": in.MaxObjects,
		})
		return nil
	case http.MethodGet:
		maxBytes, maxObjects, err := h.cfg.Store.BucketQuota(ctx, bucket)
		if err != nil {
			return mapStoreErr(err)
		}
		writeJSON(w, 200, map[string]any{
			"bucket": bucket, "max_bytes": maxBytes, "max_objects": maxObjects,
		})
		return nil
	}
	return errMethodNotImpl
}
