package s3api

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/oarkflow/cqlite/objectstore"
)

// signAs is sign() generalized to any access/secret pair.
func signAs(req *http.Request, body []byte, access, secret string) {
	now := time.Now().UTC()
	amzDate := now.Format("20060102T150405Z")
	date := now.Format("20060102")
	payloadHash := sha256.Sum256(body)
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", hex.EncodeToString(payloadHash[:]))
	signed := []string{"host", "x-amz-content-sha256", "x-amz-date"}
	for name := range req.Header {
		lower := strings.ToLower(name)
		if strings.HasPrefix(lower, "x-amz-") && lower != "x-amz-date" && lower != "x-amz-content-sha256" {
			signed = append(signed, lower)
		}
	}
	sort.Strings(signed)
	var canonHeaders strings.Builder
	for _, name := range signed {
		val := req.Host
		if name != "host" {
			val = strings.Join(req.Header.Values(name), ",")
		}
		fmt.Fprintf(&canonHeaders, "%s:%s\n", name, strings.Join(strings.Fields(val), " "))
	}
	q := req.URL.Query()
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var cq []string
	for _, k := range keys {
		for _, v := range q[k] {
			cq = append(cq, uriEncode(k)+"="+uriEncode(v))
		}
	}
	path := req.URL.EscapedPath()
	if path == "" {
		path = "/"
	}
	canon := strings.Join([]string{
		req.Method, path, strings.Join(cq, "&"), canonHeaders.String(),
		strings.Join(signed, ";"), hex.EncodeToString(payloadHash[:]),
	}, "\n")
	scope := date + "/" + testRegion + "/s3/aws4_request"
	sum := sha256.Sum256([]byte(canon))
	sts := "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + hex.EncodeToString(sum[:])
	hmacSHA := func(key []byte, data string) []byte {
		h := hmac.New(sha256.New, key)
		h.Write([]byte(data))
		return h.Sum(nil)
	}
	k := hmacSHA([]byte("AWS4"+secret), date)
	k = hmacSHA(k, testRegion)
	k = hmacSHA(k, "s3")
	k = hmacSHA(k, "aws4_request")
	sig := hex.EncodeToString(hmacSHA(k, sts))
	req.Header.Set("Authorization", fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		access, scope, strings.Join(signed, ";"), sig))
}

type adminTestServer struct {
	t     *testing.T
	store *objectstore.Store
	srv   *httptest.Server
	admin *Server
}

func newAdminTestServer(t *testing.T, users []User) *adminTestServer {
	t.Helper()
	store, err := objectstore.Open(t.TempDir(), objectstore.Options{})
	if err != nil {
		t.Fatalf("objectstore.Open: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	return startAdminServer(t, store, users)
}

func startAdminServer(t *testing.T, store *objectstore.Store, users []User) *adminTestServer {
	t.Helper()
	admin, err := NewWithAdmin(Config{
		Store:       store,
		Credentials: []Credentials{{AccessKey: testAccess, SecretKey: testSecret}},
		Users:       users,
		Region:      testRegion,
	})
	if err != nil {
		t.Fatalf("NewWithAdmin: %v", err)
	}
	srv := httptest.NewServer(admin)
	t.Cleanup(srv.Close)
	return &adminTestServer{t: t, store: store, srv: srv, admin: admin}
}

func (ts *adminTestServer) doAs(method, path string, body []byte, access, secret string, headers map[string]string) (*http.Response, []byte) {
	ts.t.Helper()
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, ts.srv.URL+path, rd)
	if err != nil {
		ts.t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	if access != "" {
		signAs(req, body, access, secret)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		ts.t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp, data
}

func (ts *adminTestServer) do(method, path string, body []byte) (*http.Response, []byte) {
	return ts.doAs(method, path, body, testAccess, testSecret, nil)
}

func (ts *adminTestServer) mustStatus(method, path string, body []byte, want int) []byte {
	ts.t.Helper()
	resp, data := ts.do(method, path, body)
	if resp.StatusCode != want {
		ts.t.Fatalf("%s %s: %d %s (want %d)", method, path, resp.StatusCode, data, want)
	}
	return data
}

func TestConfigPersistenceAcrossRestart(t *testing.T) {
	ts := newAdminTestServer(t, nil)
	ts.mustStatus(http.MethodPut, "/b1", nil, 200)

	corsXML := []byte(`<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>`)
	ts.mustStatus(http.MethodPut, "/b1?cors", corsXML, 200)
	policy := []byte(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b1/*"}]}`)
	ts.mustStatus(http.MethodPut, "/b1?policy", policy, 204)
	tagsXML := []byte(`<Tagging><TagSet><Tag><Key>env</Key><Value>prod</Value></Tag></TagSet></Tagging>`)
	ts.mustStatus(http.MethodPut, "/b1?tagging", tagsXML, 200)
	websiteXML := []byte(`<WebsiteConfiguration><IndexDocument><Suffix>home.html</Suffix></IndexDocument><ErrorDocument><Key>oops.html</Key></ErrorDocument></WebsiteConfiguration>`)
	ts.mustStatus(http.MethodPut, "/b1?website", websiteXML, 200)
	ts.mustStatus(http.MethodPut, "/b1/home.html", []byte("hello home"), 200)

	// New handler over the same store: everything must survive.
	ts2 := startAdminServer(t, ts.store, nil)
	if body := ts2.mustStatus(http.MethodGet, "/b1?cors", nil, 200); !strings.Contains(string(body), "https://example.com") {
		t.Fatalf("cors after restart: %s", body)
	}
	if body := ts2.mustStatus(http.MethodGet, "/b1?policy", nil, 200); !strings.Contains(string(body), "s3:GetObject") {
		t.Fatalf("policy after restart: %s", body)
	}
	if body := ts2.mustStatus(http.MethodGet, "/b1?tagging", nil, 200); !strings.Contains(string(body), "<Value>prod</Value>") {
		t.Fatalf("bucket tags after restart: %s", body)
	}
	if body := ts2.mustStatus(http.MethodGet, "/b1?website", nil, 200); !strings.Contains(string(body), "home.html") {
		t.Fatalf("website after restart: %s", body)
	}
	// Persisted website config serves the index document anonymously.
	resp, body := ts2.doAs(http.MethodGet, "/b1", nil, "", "", nil)
	if resp.StatusCode != 200 || string(body) != "hello home" {
		t.Fatalf("website index anonymous: %d %s", resp.StatusCode, body)
	}
	// Deletes persist too.
	ts2.mustStatus(http.MethodDelete, "/b1?cors", nil, 204)
	ts3 := startAdminServer(t, ts.store, nil)
	resp, _ = ts3.do(http.MethodGet, "/b1?cors", nil)
	if resp.StatusCode != 404 {
		t.Fatalf("cors after delete+restart: %d", resp.StatusCode)
	}
}

func TestLifecycleEndpointAndRun(t *testing.T) {
	ts := newAdminTestServer(t, nil)
	ts.mustStatus(http.MethodPut, "/lc", nil, 200)
	ts.mustStatus(http.MethodPut, "/lc/old.txt", []byte("old"), 200)

	resp, _ := ts.do(http.MethodGet, "/lc?lifecycle", nil)
	if resp.StatusCode != 404 {
		t.Fatalf("lifecycle before PUT: %d", resp.StatusCode)
	}
	lc := []byte(`<LifecycleConfiguration><Rule><ID>expire</ID><Status>Enabled</Status><Filter><Prefix></Prefix></Filter><Expiration><Days>0</Days></Expiration><AbortIncompleteMultipartUpload><DaysAfterInitiation>0</DaysAfterInitiation></AbortIncompleteMultipartUpload></Rule></LifecycleConfiguration>`)
	ts.mustStatus(http.MethodPut, "/lc?lifecycle", lc, 200)
	if body := ts.mustStatus(http.MethodGet, "/lc?lifecycle", nil, 200); !strings.Contains(string(body), "<Days>0</Days>") {
		t.Fatalf("lifecycle GET: %s", body)
	}
	expired, _, err := ts.admin.RunLifecycleNow(t.Context())
	if err != nil || expired != 1 {
		t.Fatalf("RunLifecycleNow: expired=%d err=%v", expired, err)
	}
	resp, _ = ts.do(http.MethodGet, "/lc/old.txt", nil)
	if resp.StatusCode != 404 {
		t.Fatalf("object after lifecycle expiry: %d", resp.StatusCode)
	}
	// Persisted across restart, deletable.
	ts2 := startAdminServer(t, ts.store, nil)
	ts2.mustStatus(http.MethodGet, "/lc?lifecycle", nil, 200)
	ts2.mustStatus(http.MethodDelete, "/lc?lifecycle", nil, 204)
	resp, _ = ts2.do(http.MethodGet, "/lc?lifecycle", nil)
	if resp.StatusCode != 404 {
		t.Fatalf("lifecycle after DELETE: %d", resp.StatusCode)
	}
}

func TestIAMPolicies(t *testing.T) {
	readOnly := User{
		AccessKey: "READER", SecretKey: "reader-secret",
		Policy: `{"Statement":[{"Effect":"Allow","Action":["s3:GetObject","s3:ListBucket"],"Resource":["arn:aws:s3:::data","arn:aws:s3:::data/*"]}]}`,
	}
	prefixUser := User{
		AccessKey: "PREFIX", SecretKey: "prefix-secret",
		Policy: `{"Statement":[{"Effect":"Allow","Action":"s3:*","Resource":["arn:aws:s3:::data/public/*"]}]}`,
	}
	denyUser := User{
		AccessKey: "DENIED", SecretKey: "deny-secret",
		Policy: `{"Statement":[
			{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::data/*"},
			{"Effect":"Deny","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::data/*"}]}`,
	}
	ts := newAdminTestServer(t, []User{readOnly, prefixUser, denyUser})
	ts.mustStatus(http.MethodPut, "/data", nil, 200)
	ts.mustStatus(http.MethodPut, "/data/public/a.txt", []byte("a"), 200)
	ts.mustStatus(http.MethodPut, "/data/private/b.txt", []byte("b"), 200)

	// Read-only: GET ok, PUT/DELETE denied, other bucket denied.
	resp, body := ts.doAs(http.MethodGet, "/data/public/a.txt", nil, "READER", "reader-secret", nil)
	if resp.StatusCode != 200 || string(body) != "a" {
		t.Fatalf("reader GET: %d %s", resp.StatusCode, body)
	}
	resp, _ = ts.doAs(http.MethodPut, "/data/public/c.txt", []byte("c"), "READER", "reader-secret", nil)
	if resp.StatusCode != 403 {
		t.Fatalf("reader PUT: %d", resp.StatusCode)
	}
	resp, _ = ts.doAs(http.MethodDelete, "/data/public/a.txt", nil, "READER", "reader-secret", nil)
	if resp.StatusCode != 403 {
		t.Fatalf("reader DELETE: %d", resp.StatusCode)
	}

	// Prefix-scoped: own prefix ok, other prefix denied.
	resp, _ = ts.doAs(http.MethodPut, "/data/public/new.txt", []byte("n"), "PREFIX", "prefix-secret", nil)
	if resp.StatusCode != 200 {
		t.Fatalf("prefix PUT own: %d", resp.StatusCode)
	}
	resp, _ = ts.doAs(http.MethodGet, "/data/private/b.txt", nil, "PREFIX", "prefix-secret", nil)
	if resp.StatusCode != 403 {
		t.Fatalf("prefix GET other: %d", resp.StatusCode)
	}
	resp, _ = ts.doAs(http.MethodPut, "/data/private/new.txt", []byte("n"), "PREFIX", "prefix-secret", nil)
	if resp.StatusCode != 403 {
		t.Fatalf("prefix PUT other: %d", resp.StatusCode)
	}

	// Deny wins over allow.
	resp, _ = ts.doAs(http.MethodGet, "/data/private/b.txt", nil, "DENIED", "deny-secret", nil)
	if resp.StatusCode != 200 {
		t.Fatalf("deny-user GET: %d", resp.StatusCode)
	}
	resp, _ = ts.doAs(http.MethodDelete, "/data/private/b.txt", nil, "DENIED", "deny-secret", nil)
	if resp.StatusCode != 403 {
		t.Fatalf("deny-user DELETE (deny wins): %d", resp.StatusCode)
	}
	// IAM users cannot use the admin API.
	resp, _ = ts.doAs(http.MethodGet, "/admin/users", nil, "READER", "reader-secret", nil)
	if resp.StatusCode != 403 {
		t.Fatalf("reader admin: %d", resp.StatusCode)
	}
}

func TestAdminUsers(t *testing.T) {
	ts := newAdminTestServer(t, nil)
	ts.mustStatus(http.MethodPut, "/data", nil, 200)
	ts.mustStatus(http.MethodPut, "/data/x.txt", []byte("x"), 200)

	create := []byte(`{"access_key":"NEWUSER","secret_key":"new-secret","policy":"{\"Statement\":[{\"Effect\":\"Allow\",\"Action\":\"s3:GetObject\",\"Resource\":\"arn:aws:s3:::data/*\"}]}"}`)
	ts.mustStatus(http.MethodPost, "/admin/users", create, 201)
	resp, body := ts.doAs(http.MethodGet, "/data/x.txt", nil, "NEWUSER", "new-secret", nil)
	if resp.StatusCode != 200 || string(body) != "x" {
		t.Fatalf("created user GET: %d %s", resp.StatusCode, body)
	}
	// List omits secrets.
	body = ts.mustStatus(http.MethodGet, "/admin/users", nil, 200)
	if !strings.Contains(string(body), "NEWUSER") || strings.Contains(string(body), "new-secret") {
		t.Fatalf("admin list users: %s", body)
	}
	// Survives handler restart.
	ts2 := startAdminServer(t, ts.store, nil)
	resp, _ = ts2.doAs(http.MethodGet, "/data/x.txt", nil, "NEWUSER", "new-secret", nil)
	if resp.StatusCode != 200 {
		t.Fatalf("created user after restart: %d", resp.StatusCode)
	}
	// Anonymous cannot admin.
	resp, _ = ts2.doAs(http.MethodGet, "/admin/users", nil, "", "", nil)
	if resp.StatusCode != 403 {
		t.Fatalf("anonymous admin: %d", resp.StatusCode)
	}
	// Delete revokes.
	ts2.mustStatus(http.MethodDelete, "/admin/users/NEWUSER", nil, 204)
	resp, _ = ts2.doAs(http.MethodGet, "/data/x.txt", nil, "NEWUSER", "new-secret", nil)
	if resp.StatusCode != 403 {
		t.Fatalf("deleted user GET: %d", resp.StatusCode)
	}
}

func TestUsageMetering(t *testing.T) {
	ts := newAdminTestServer(t, nil)
	ts.mustStatus(http.MethodPut, "/m", nil, 200)
	ts.mustStatus(http.MethodPut, "/m/a.txt", []byte("12345"), 200)
	ts.mustStatus(http.MethodGet, "/m/a.txt", nil, 200)

	usage := ts.admin.Usage()
	st, ok := usage[testAccess]
	if !ok || st.Requests < 3 || st.BytesIn < 5 || st.BytesOut < 5 {
		t.Fatalf("usage for admin: %+v", usage)
	}
	body := ts.mustStatus(http.MethodGet, "/admin/usage", nil, 200)
	var decoded map[string]UsageStats
	if err := json.Unmarshal(body, &decoded); err != nil || decoded[testAccess].Requests < 3 {
		t.Fatalf("admin usage endpoint: %s err=%v", body, err)
	}
	// Flushed counters survive restart.
	ts2 := startAdminServer(t, ts.store, nil)
	if got := ts2.admin.Usage()[testAccess].Requests; got < 3 {
		t.Fatalf("usage after restart: %d", got)
	}
}

func TestQuotaEndpoint(t *testing.T) {
	ts := newAdminTestServer(t, nil)
	ts.mustStatus(http.MethodPut, "/q", nil, 200)
	ts.mustStatus(http.MethodPut, "/admin/quota/q", []byte(`{"max_bytes":10,"max_objects":1}`), 200)
	if body := ts.mustStatus(http.MethodGet, "/admin/quota/q", nil, 200); !strings.Contains(string(body), `"max_objects":1`) {
		t.Fatalf("quota GET: %s", body)
	}
	ts.mustStatus(http.MethodPut, "/q/one.txt", []byte("12345"), 200)
	resp, body := ts.do(http.MethodPut, "/q/two.txt", []byte("12345"))
	if resp.StatusCode != 403 || !strings.Contains(string(body), "QuotaExceeded") {
		t.Fatalf("quota exceeded PUT: %d %s", resp.StatusCode, body)
	}
	// Raising the quota lets writes through again.
	ts.mustStatus(http.MethodPut, "/admin/quota/q", []byte(`{"max_bytes":0,"max_objects":0}`), 200)
	ts.mustStatus(http.MethodPut, "/q/two.txt", []byte("12345"), 200)
}
