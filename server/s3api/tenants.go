package s3api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sort"
	"strings"

	"github.com/oarkflow/cqlite/objectstore"
)

// Tenant is a hosted-storage tenant provisioned via /admin/tenants: one
// IAM user scoped to a set of buckets, with an aggregate quota split
// across those buckets.
//
// Quota semantics (documented choice): quota_bytes / quota_objects are
// tenant totals. They are divided evenly across the tenant's buckets
// (integer division; the remainder goes to the first bucket) and applied
// as per-bucket quotas via objectstore.SetBucketQuota, because that is
// the enforcement primitive the store provides. A tenant with one bucket
// therefore gets its full quota on that bucket. 0 means unlimited.
// Deleting a tenant removes its user and record and clears the bucket
// quotas, but deliberately does NOT delete buckets or objects (data
// retention is an operator decision).
type Tenant struct {
	Name         string   `json:"name"`
	AccessKey    string   `json:"access_key"`
	SecretKey    string   `json:"secret_key,omitempty"` // persisted; omitted in API responses
	Policy       string   `json:"policy,omitempty"`
	QuotaBytes   int64    `json:"quota_bytes"`
	QuotaObjects int64    `json:"quota_objects"`
	Buckets      []string `json:"buckets"`
}

// tenantView is the API representation (never carries the secret).
type tenantView struct {
	Name           string   `json:"name"`
	AccessKey      string   `json:"access_key"`
	Policy         string   `json:"policy,omitempty"`
	QuotaBytes     int64    `json:"quota_bytes"`
	QuotaObjects   int64    `json:"quota_objects"`
	Buckets        []string `json:"buckets"`
	PerBucketBytes int64    `json:"per_bucket_quota_bytes"`
	PerBucketObjs  int64    `json:"per_bucket_quota_objects"`
}

func (t Tenant) view() tenantView {
	pb, po := splitQuota(t.QuotaBytes, len(t.Buckets)), splitQuota(t.QuotaObjects, len(t.Buckets))
	buckets := t.Buckets
	if buckets == nil {
		buckets = []string{}
	}
	return tenantView{
		Name: t.Name, AccessKey: t.AccessKey, Policy: t.Policy,
		QuotaBytes: t.QuotaBytes, QuotaObjects: t.QuotaObjects,
		Buckets: buckets, PerBucketBytes: pb, PerBucketObjs: po,
	}
}

// splitQuota is the per-bucket share (remainder to the first bucket is
// handled by quotaForBucket).
func splitQuota(total int64, n int) int64 {
	if total <= 0 || n <= 0 {
		return 0
	}
	return total / int64(n)
}

func quotaForBucket(total int64, n, i int) int64 {
	if total <= 0 || n <= 0 {
		return 0
	}
	share := total / int64(n)
	if i == 0 {
		share += total % int64(n)
	}
	return share
}

// autoTenantPolicy scopes a tenant to exactly its buckets: all S3 actions
// on each bucket and its objects, plus ListAllMyBuckets (the service
// listing is filtered to policy-visible buckets, so names don't leak).
func autoTenantPolicy(buckets []string) string {
	resources := []string{}
	for _, b := range buckets {
		resources = append(resources, bucketARN(b), bucketARN(b)+"/*")
	}
	doc := map[string]any{
		"Version": "2012-10-17",
		"Statement": []any{
			map[string]any{
				"Effect":   "Allow",
				"Action":   []string{"s3:ListAllMyBuckets"},
				"Resource": []string{"arn:aws:s3:::*"},
			},
			map[string]any{
				"Effect":   "Allow",
				"Action":   []string{"s3:*"},
				"Resource": resources,
			},
		},
	}
	raw, _ := json.Marshal(doc)
	return string(raw)
}

func (h *handler) loadTenants(ctx context.Context) ([]Tenant, error) {
	all, err := h.cfg.Store.ListConfig(ctx, nsTenants)
	if err != nil {
		return nil, err
	}
	out := []Tenant{}
	for _, raw := range all {
		var t Tenant
		if json.Unmarshal(raw, &t) == nil && t.Name != "" {
			out = append(out, t)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// tenantOp serves /admin/tenants (admin only, enforced by adminOp):
//
//	POST   /admin/tenants          {name, access_key, secret_key, policy?, quota_bytes, quota_objects, buckets}
//	GET    /admin/tenants          list (secrets omitted)
//	GET    /admin/tenants/<name>   one tenant
//	DELETE /admin/tenants/<name>   remove user+record, clear quotas, keep data
func (h *handler) tenantOp(w http.ResponseWriter, r *http.Request, path string) error {
	ctx := r.Context()
	name := strings.TrimPrefix(path, "tenants/")
	if name == "tenants" {
		name = ""
	}
	switch {
	case name == "" && r.Method == http.MethodPost:
		return h.createTenant(w, r)
	case name == "" && r.Method == http.MethodGet:
		tenants, err := h.loadTenants(ctx)
		if err != nil {
			return mapStoreErr(err)
		}
		views := []tenantView{}
		for _, t := range tenants {
			views = append(views, t.view())
		}
		writeJSON(w, 200, map[string]any{"tenants": views})
		return nil
	case name != "" && r.Method == http.MethodGet:
		var t Tenant
		ok, err := h.getConfigJSON(ctx, nsTenants, name, &t)
		if err != nil {
			return mapStoreErr(err)
		}
		if !ok {
			return errf(404, "NoSuchEntity", "Tenant does not exist")
		}
		writeJSON(w, 200, t.view())
		return nil
	case name != "" && r.Method == http.MethodDelete:
		return h.deleteTenant(w, r, name)
	}
	return errMethodNotImpl
}

func (h *handler) createTenant(w http.ResponseWriter, r *http.Request) error {
	ctx := r.Context()
	var t Tenant
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&t); err != nil {
		return errf(400, "InvalidArgument", "Invalid JSON body")
	}
	t.Name = strings.TrimSpace(t.Name)
	if t.Name == "" || t.AccessKey == "" || t.SecretKey == "" {
		return errf(400, "InvalidArgument", "name, access_key and secret_key are required")
	}
	if strings.ContainsAny(t.Name, "/ \t") {
		return errf(400, "InvalidArgument", "tenant name must not contain slashes or spaces")
	}
	if t.QuotaBytes < 0 || t.QuotaObjects < 0 {
		return errf(400, "InvalidArgument", "quotas must be >= 0")
	}
	// De-duplicate buckets, preserve order.
	seen := map[string]bool{}
	buckets := []string{}
	for _, b := range t.Buckets {
		b = strings.TrimSpace(b)
		if b != "" && !seen[b] {
			seen[b] = true
			buckets = append(buckets, b)
		}
	}
	t.Buckets = buckets

	existing, err := h.loadTenants(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	for _, e := range existing {
		if e.Name == t.Name {
			return errf(409, "EntityAlreadyExists", "Tenant %s already exists", t.Name)
		}
		if e.AccessKey == t.AccessKey {
			return errf(409, "EntityAlreadyExists", "Access key belongs to tenant %s", e.Name)
		}
		for _, b := range e.Buckets {
			if seen[b] {
				return errf(409, "BucketAlreadyExists", "Bucket %s belongs to tenant %s", b, e.Name)
			}
		}
	}
	for _, c := range h.cfg.Credentials {
		if c.AccessKey == t.AccessKey {
			return errf(409, "EntityAlreadyExists", "Access key belongs to an admin credential")
		}
	}
	for _, u := range h.cfg.Users {
		if u.AccessKey == t.AccessKey {
			return errf(409, "EntityAlreadyExists", "Access key belongs to a configured user")
		}
	}
	h.mu.Lock()
	_, userExists := h.users[t.AccessKey]
	h.mu.Unlock()
	if userExists {
		return errf(409, "EntityAlreadyExists", "Access key belongs to an existing user")
	}

	if strings.TrimSpace(t.Policy) == "" {
		t.Policy = autoTenantPolicy(t.Buckets)
	} else if _, err := parsePolicy(t.Policy); err != nil {
		return errf(400, "MalformedPolicy", "%v", err)
	}

	// Create buckets (adopting a pre-existing unowned bucket is allowed;
	// overlap with another tenant was refused above).
	for _, b := range t.Buckets {
		if err := h.cfg.Store.CreateBucket(ctx, b); err != nil && !errors.Is(err, objectstore.ErrBucketExists) {
			return mapStoreErr(err)
		}
	}
	for i, b := range t.Buckets {
		if err := h.cfg.Store.SetBucketQuota(ctx, b,
			quotaForBucket(t.QuotaBytes, len(t.Buckets), i),
			quotaForBucket(t.QuotaObjects, len(t.Buckets), i)); err != nil {
			return mapStoreErr(err)
		}
	}
	// Persist tenant + its IAM user (auth then works across restart).
	if err := h.setConfigJSON(ctx, nsTenants, t.Name, t); err != nil {
		return mapStoreErr(err)
	}
	u := User{AccessKey: t.AccessKey, SecretKey: t.SecretKey, Policy: t.Policy}
	if err := h.setConfigJSON(ctx, nsUsers, u.AccessKey, u); err != nil {
		return mapStoreErr(err)
	}
	h.mu.Lock()
	h.users[u.AccessKey] = u
	h.mu.Unlock()
	writeJSON(w, 201, t.view())
	return nil
}

func (h *handler) deleteTenant(w http.ResponseWriter, r *http.Request, name string) error {
	ctx := r.Context()
	var t Tenant
	ok, err := h.getConfigJSON(ctx, nsTenants, name, &t)
	if err != nil {
		return mapStoreErr(err)
	}
	if !ok {
		return errf(404, "NoSuchEntity", "Tenant does not exist")
	}
	_ = h.cfg.Store.DeleteConfig(ctx, nsUsers, t.AccessKey)
	_ = h.cfg.Store.DeleteConfig(ctx, nsTenants, name)
	h.mu.Lock()
	delete(h.users, t.AccessKey)
	h.mu.Unlock()
	for _, b := range t.Buckets {
		// Clear quotas; buckets and objects are retained.
		_ = h.cfg.Store.SetBucketQuota(ctx, b, 0, 0)
	}
	w.WriteHeader(204)
	return nil
}
