package s3api

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/oarkflow/cqlite/objectstore"
)

const (
	testAccess = "AKIDTEST"
	testSecret = "test-secret-key"
	testRegion = "us-east-1"
)

type testServer struct {
	t   *testing.T
	srv *httptest.Server
}

func newTestServer(t *testing.T) *testServer {
	t.Helper()
	store, err := objectstore.Open(t.TempDir(), objectstore.Options{})
	if err != nil {
		t.Fatalf("objectstore.Open: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	h := New(Config{
		Store:          store,
		Credentials:    []Credentials{{AccessKey: testAccess, SecretKey: testSecret}},
		Region:         testRegion,
		WebsiteBuckets: map[string]bool{"site": true},
	})
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return &testServer{t: t, srv: srv}
}

// sign applies real SigV4 header signing to req (body already set; payload
// is hashed from bodyBytes, which must match the request body).
func sign(req *http.Request, body []byte) {
	now := time.Now().UTC()
	amzDate := now.Format("20060102T150405Z")
	date := now.Format("20060102")
	payloadHash := sha256.Sum256(body)
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", hex.EncodeToString(payloadHash[:]))

	signed := []string{"host", "x-amz-content-sha256", "x-amz-date"}
	// Include any x-amz-* headers the caller set, as real SDKs do.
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
	// Canonical query, independently implemented.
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
	k := hmacSHA([]byte("AWS4"+testSecret), date)
	k = hmacSHA(k, testRegion)
	k = hmacSHA(k, "s3")
	k = hmacSHA(k, "aws4_request")
	sig := hex.EncodeToString(hmacSHA(k, sts))
	req.Header.Set("Authorization", fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		testAccess, scope, strings.Join(signed, ";"), sig))
}

// do performs a signed request; body may be nil.
func (ts *testServer) do(method, path string, body []byte, headers map[string]string) (*http.Response, []byte) {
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
	sign(req, body)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		ts.t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp, data
}

func (ts *testServer) mustBucket(name string) {
	ts.t.Helper()
	resp, body := ts.do(http.MethodPut, "/"+name, nil, nil)
	if resp.StatusCode != 200 {
		ts.t.Fatalf("create bucket %s: %d %s", name, resp.StatusCode, body)
	}
}

func TestPutGetListDelete(t *testing.T) {
	ts := newTestServer(t)
	ts.mustBucket("b1")

	resp, body := ts.do(http.MethodPut, "/b1/dir/hello.txt", []byte("hello world"), map[string]string{
		"Content-Type": "text/plain", "X-Amz-Meta-Author": "sujit", "Cache-Control": "max-age=60",
	})
	if resp.StatusCode != 200 {
		t.Fatalf("put: %d %s", resp.StatusCode, body)
	}
	if etag := resp.Header.Get("ETag"); !strings.HasPrefix(etag, `"`) {
		t.Fatalf("ETag not quoted: %q", etag)
	}

	resp, body = ts.do(http.MethodGet, "/b1/dir/hello.txt", nil, nil)
	if resp.StatusCode != 200 || string(body) != "hello world" {
		t.Fatalf("get: %d %q", resp.StatusCode, body)
	}
	if resp.Header.Get("X-Amz-Meta-Author") != "sujit" {
		t.Fatalf("meta round-trip lost: %v", resp.Header)
	}
	if resp.Header.Get("Cache-Control") != "max-age=60" {
		t.Fatalf("cache-control passthrough lost: %v", resp.Header)
	}
	if resp.Header.Get("Content-Type") != "text/plain" {
		t.Fatalf("content-type lost: %v", resp.Header)
	}

	// List V2 with delimiter.
	ts.do(http.MethodPut, "/b1/top.txt", []byte("x"), nil)
	resp, body = ts.do(http.MethodGet, "/b1?list-type=2&delimiter=/", nil, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("list: %d %s", resp.StatusCode, body)
	}
	var list struct {
		Contents []struct{ Key string }    `xml:"Contents"`
		Prefixes []struct{ Prefix string } `xml:"CommonPrefixes"`
	}
	if err := xml.Unmarshal(body, &list); err != nil {
		t.Fatalf("list XML: %v (%s)", err, body)
	}
	if len(list.Contents) != 1 || list.Contents[0].Key != "top.txt" ||
		len(list.Prefixes) != 1 || list.Prefixes[0].Prefix != "dir/" {
		t.Fatalf("unexpected list: %+v (%s)", list, body)
	}

	// Head + conditional GET.
	resp, _ = ts.do(http.MethodHead, "/b1/top.txt", nil, nil)
	if resp.StatusCode != 200 || resp.Header.Get("Content-Length") != "1" {
		t.Fatalf("head: %d %v", resp.StatusCode, resp.Header)
	}
	etag := resp.Header.Get("ETag")
	resp, _ = ts.do(http.MethodGet, "/b1/top.txt", nil, map[string]string{"If-None-Match": etag})
	if resp.StatusCode != 304 {
		t.Fatalf("If-None-Match: want 304 got %d", resp.StatusCode)
	}
	// Create-only conditional put must fail when key exists.
	resp, _ = ts.do(http.MethodPut, "/b1/top.txt", []byte("y"), map[string]string{"If-None-Match": "*"})
	if resp.StatusCode != 412 {
		t.Fatalf("If-None-Match:* put: want 412 got %d", resp.StatusCode)
	}

	resp, _ = ts.do(http.MethodDelete, "/b1/top.txt", nil, nil)
	if resp.StatusCode != 204 {
		t.Fatalf("delete: %d", resp.StatusCode)
	}
	resp, body = ts.do(http.MethodGet, "/b1/top.txt", nil, nil)
	if resp.StatusCode != 404 || !strings.Contains(string(body), "<Code>NoSuchKey</Code>") {
		t.Fatalf("get deleted: %d %s", resp.StatusCode, body)
	}
}

func TestRange(t *testing.T) {
	ts := newTestServer(t)
	ts.mustBucket("b1")
	ts.do(http.MethodPut, "/b1/data", []byte("0123456789"), nil)

	resp, body := ts.do(http.MethodGet, "/b1/data", nil, map[string]string{"Range": "bytes=2-5"})
	if resp.StatusCode != 206 || string(body) != "2345" ||
		resp.Header.Get("Content-Range") != "bytes 2-5/10" {
		t.Fatalf("range: %d %q %v", resp.StatusCode, body, resp.Header)
	}
	resp, body = ts.do(http.MethodGet, "/b1/data", nil, map[string]string{"Range": "bytes=-3"})
	if resp.StatusCode != 206 || string(body) != "789" {
		t.Fatalf("suffix range: %d %q", resp.StatusCode, body)
	}
	resp, _ = ts.do(http.MethodGet, "/b1/data", nil, map[string]string{"Range": "bytes=50-60"})
	if resp.StatusCode != 416 {
		t.Fatalf("invalid range: want 416 got %d", resp.StatusCode)
	}
}

func TestMultipartCopyDeleteObjects(t *testing.T) {
	ts := newTestServer(t)
	ts.mustBucket("b1")

	resp, body := ts.do(http.MethodPost, "/b1/big.bin?uploads", nil, map[string]string{"Content-Type": "application/octet-stream"})
	if resp.StatusCode != 200 {
		t.Fatalf("create multipart: %d %s", resp.StatusCode, body)
	}
	var init struct {
		UploadID string `xml:"UploadId"`
	}
	if err := xml.Unmarshal(body, &init); err != nil || init.UploadID == "" {
		t.Fatalf("init XML: %v %s", err, body)
	}
	part1 := bytes.Repeat([]byte("a"), 1024)
	part2 := bytes.Repeat([]byte("b"), 512)
	var etags []string
	for i, part := range [][]byte{part1, part2} {
		resp, body = ts.do(http.MethodPut,
			fmt.Sprintf("/b1/big.bin?partNumber=%d&uploadId=%s", i+1, url.QueryEscape(init.UploadID)), part, nil)
		if resp.StatusCode != 200 {
			t.Fatalf("upload part %d: %d %s", i+1, resp.StatusCode, body)
		}
		etags = append(etags, resp.Header.Get("ETag"))
	}
	complete := fmt.Sprintf(`<CompleteMultipartUpload>
		<Part><PartNumber>1</PartNumber><ETag>%s</ETag></Part>
		<Part><PartNumber>2</PartNumber><ETag>%s</ETag></Part>
	</CompleteMultipartUpload>`, etags[0], etags[1])
	resp, body = ts.do(http.MethodPost, "/b1/big.bin?uploadId="+url.QueryEscape(init.UploadID), []byte(complete), nil)
	if resp.StatusCode != 200 || !strings.Contains(string(body), "<Key>big.bin</Key>") {
		t.Fatalf("complete: %d %s", resp.StatusCode, body)
	}
	resp, body = ts.do(http.MethodGet, "/b1/big.bin", nil, nil)
	if resp.StatusCode != 200 || len(body) != 1536 || body[0] != 'a' || body[1535] != 'b' {
		t.Fatalf("multipart get: %d len=%d", resp.StatusCode, len(body))
	}

	// Copy.
	resp, body = ts.do(http.MethodPut, "/b1/copy.bin", nil, map[string]string{
		"X-Amz-Copy-Source": "/b1/big.bin",
	})
	if resp.StatusCode != 200 || !strings.Contains(string(body), "CopyObjectResult") {
		t.Fatalf("copy: %d %s", resp.StatusCode, body)
	}
	resp, body = ts.do(http.MethodGet, "/b1/copy.bin", nil, nil)
	if resp.StatusCode != 200 || len(body) != 1536 {
		t.Fatalf("copy get: %d len=%d", resp.StatusCode, len(body))
	}

	// DeleteObjects.
	del := `<Delete><Object><Key>big.bin</Key></Object><Object><Key>copy.bin</Key></Object></Delete>`
	resp, body = ts.do(http.MethodPost, "/b1?delete", []byte(del), nil)
	if resp.StatusCode != 200 || strings.Count(string(body), "<Deleted>") != 2 {
		t.Fatalf("delete objects: %d %s", resp.StatusCode, body)
	}
	resp, _ = ts.do(http.MethodGet, "/b1/big.bin", nil, nil)
	if resp.StatusCode != 404 {
		t.Fatalf("after delete-objects: %d", resp.StatusCode)
	}
}

func TestPresignedAndBadSignature(t *testing.T) {
	ts := newTestServer(t)
	ts.mustBucket("b1")
	ts.do(http.MethodPut, "/b1/secret.txt", []byte("presigned-ok"), nil)

	signed, err := Presign(testSecret, http.MethodGet, ts.srv.URL+"/b1/secret.txt", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Get(signed)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || string(body) != "presigned-ok" {
		t.Fatalf("presigned get: %d %q", resp.StatusCode, body)
	}

	// Expired presigned URL.
	expired, err := Presign(testSecret, http.MethodGet, ts.srv.URL+"/b1/secret.txt", -time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	resp, err = http.Get(expired)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 403 {
		t.Fatalf("expired presigned: want 403 got %d", resp.StatusCode)
	}

	// Tampered signature.
	bad := signed[:len(signed)-2] + "00"
	if bad == signed {
		bad = signed[:len(signed)-2] + "ff"
	}
	resp, err = http.Get(bad)
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 403 || !strings.Contains(string(body), "SignatureDoesNotMatch") {
		t.Fatalf("bad signature: %d %s", resp.StatusCode, body)
	}

	// Header-signed with wrong secret.
	req, _ := http.NewRequest(http.MethodGet, ts.srv.URL+"/b1/secret.txt", nil)
	saved := testSecret
	_ = saved
	sign(req, nil)
	req.Header.Set("Authorization", strings.Replace(req.Header.Get("Authorization"),
		req.Header.Get("Authorization")[len(req.Header.Get("Authorization"))-4:], "0000", 1))
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 403 {
		t.Fatalf("bad header signature: want 403 got %d", resp.StatusCode)
	}
}

func TestPublicAndPrivateAnonymous(t *testing.T) {
	ts := newTestServer(t)
	ts.mustBucket("priv")
	ts.mustBucket("pub")
	ts.do(http.MethodPut, "/priv/a.txt", []byte("private"), nil)
	ts.do(http.MethodPut, "/pub/a.txt", []byte("public"), nil)

	// Private bucket: anonymous 403.
	resp, err := http.Get(ts.srv.URL + "/priv/a.txt")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 403 {
		t.Fatalf("anonymous private: want 403 got %d", resp.StatusCode)
	}
	// Anonymous write never allowed.
	resp, err = http.Post(ts.srv.URL+"/pub/b.txt", "text/plain", strings.NewReader("x"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 403 {
		t.Fatalf("anonymous write: want 403 got %d", resp.StatusCode)
	}

	// Public-read bucket policy makes anonymous GET work.
	policy := `{"Version":"2012-10-17","Statement":[{"Sid":"PublicRead","Effect":"Allow",` +
		`"Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::pub/*"}]}`
	resp2, body := ts.do(http.MethodPut, "/pub?policy", []byte(policy), nil)
	if resp2.StatusCode != 204 {
		t.Fatalf("put policy: %d %s", resp2.StatusCode, body)
	}
	resp, err = http.Get(ts.srv.URL + "/pub/a.txt")
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || string(body) != "public" {
		t.Fatalf("anonymous public: %d %q", resp.StatusCode, body)
	}
	// Policy round-trip.
	resp2, body = ts.do(http.MethodGet, "/pub?policy", nil, nil)
	if resp2.StatusCode != 200 || !strings.Contains(string(body), "PublicRead") {
		t.Fatalf("get policy: %d %s", resp2.StatusCode, body)
	}
}

func TestCORSPreflight(t *testing.T) {
	ts := newTestServer(t)
	ts.mustBucket("b1")
	ts.do(http.MethodPut, "/b1/a.txt", []byte("hi"), nil)
	cors := `<CORSConfiguration><CORSRule>
		<AllowedOrigin>https://example.com</AllowedOrigin>
		<AllowedMethod>GET</AllowedMethod><AllowedMethod>PUT</AllowedMethod>
		<AllowedHeader>*</AllowedHeader><MaxAgeSeconds>3600</MaxAgeSeconds>
	</CORSRule></CORSConfiguration>`
	resp, body := ts.do(http.MethodPut, "/b1?cors", []byte(cors), nil)
	if resp.StatusCode != 200 {
		t.Fatalf("put cors: %d %s", resp.StatusCode, body)
	}

	req, _ := http.NewRequest(http.MethodOptions, ts.srv.URL+"/b1/a.txt", nil)
	req.Header.Set("Origin", "https://example.com")
	req.Header.Set("Access-Control-Request-Method", "GET")
	req.Header.Set("Access-Control-Request-Headers", "x-amz-date")
	resp2, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != 200 ||
		resp2.Header.Get("Access-Control-Allow-Origin") != "https://example.com" ||
		!strings.Contains(resp2.Header.Get("Access-Control-Allow-Methods"), "GET") {
		t.Fatalf("preflight: %d %v", resp2.StatusCode, resp2.Header)
	}

	// Disallowed origin.
	req, _ = http.NewRequest(http.MethodOptions, ts.srv.URL+"/b1/a.txt", nil)
	req.Header.Set("Origin", "https://evil.example")
	req.Header.Set("Access-Control-Request-Method", "GET")
	resp2, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != 403 {
		t.Fatalf("preflight bad origin: want 403 got %d", resp2.StatusCode)
	}
}

func TestTaggingVersioningVirtualHostWebsite(t *testing.T) {
	ts := newTestServer(t)
	ts.mustBucket("b1")
	ts.do(http.MethodPut, "/b1/a.txt", []byte("v1"), nil)

	// Tagging round-trip.
	tagging := `<Tagging><TagSet><Tag><Key>course</Key><Value>go-101</Value></Tag></TagSet></Tagging>`
	resp, body := ts.do(http.MethodPut, "/b1/a.txt?tagging", []byte(tagging), nil)
	if resp.StatusCode != 200 {
		t.Fatalf("put tagging: %d %s", resp.StatusCode, body)
	}
	resp, body = ts.do(http.MethodGet, "/b1/a.txt?tagging", nil, nil)
	if resp.StatusCode != 200 || !strings.Contains(string(body), "go-101") {
		t.Fatalf("get tagging: %d %s", resp.StatusCode, body)
	}

	// Versioning enable + list versions after overwrite.
	ver := `<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`
	resp, body = ts.do(http.MethodPut, "/b1?versioning", []byte(ver), nil)
	if resp.StatusCode != 200 {
		t.Fatalf("put versioning: %d %s", resp.StatusCode, body)
	}
	resp, body = ts.do(http.MethodGet, "/b1?versioning", nil, nil)
	if resp.StatusCode != 200 || !strings.Contains(string(body), "<Status>Enabled</Status>") {
		t.Fatalf("get versioning: %d %s", resp.StatusCode, body)
	}
	ts.do(http.MethodPut, "/b1/a.txt", []byte("v2"), nil)
	resp, body = ts.do(http.MethodGet, "/b1?versions", nil, nil)
	if resp.StatusCode != 200 || !strings.Contains(string(body), "ListVersionsResult") {
		t.Fatalf("list versions: %d %s", resp.StatusCode, body)
	}

	// Virtual-host style: bucket in Host, key in path. Signed for that host.
	req, _ := http.NewRequest(http.MethodGet, ts.srv.URL+"/a.txt", nil)
	req.Host = "b1.s3.example.com"
	sign(req, nil)
	resp2, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != 200 || string(body) != "v2" {
		t.Fatalf("virtual-host get: %d %q", resp2.StatusCode, body)
	}

	// Website bucket: index + error documents, anonymous.
	ts.mustBucket("site")
	ts.do(http.MethodPut, "/site/index.html", []byte("<h1>home</h1>"), map[string]string{"Content-Type": "text/html"})
	ts.do(http.MethodPut, "/site/error.html", []byte("<h1>lost</h1>"), map[string]string{"Content-Type": "text/html"})
	resp3, err := http.Get(ts.srv.URL + "/site/")
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp3.Body)
	resp3.Body.Close()
	if resp3.StatusCode != 200 || !strings.Contains(string(body), "home") {
		t.Fatalf("website index: %d %q", resp3.StatusCode, body)
	}
	resp3, err = http.Get(ts.srv.URL + "/site/nope.html")
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp3.Body)
	resp3.Body.Close()
	if resp3.StatusCode != 404 || !strings.Contains(string(body), "lost") {
		t.Fatalf("website error: %d %q", resp3.StatusCode, body)
	}
}

func TestListBucketsAndBucketErrors(t *testing.T) {
	ts := newTestServer(t)
	ts.mustBucket("one")
	ts.mustBucket("two")
	resp, body := ts.do(http.MethodGet, "/", nil, nil)
	if resp.StatusCode != 200 || !strings.Contains(string(body), "<Name>one</Name>") ||
		!strings.Contains(string(body), "<Name>two</Name>") {
		t.Fatalf("list buckets: %d %s", resp.StatusCode, body)
	}
	resp, body = ts.do(http.MethodPut, "/one", nil, nil)
	if resp.StatusCode != 409 {
		t.Fatalf("duplicate bucket: want 409 got %d %s", resp.StatusCode, body)
	}
	ts.do(http.MethodPut, "/one/x", []byte("x"), nil)
	resp, body = ts.do(http.MethodDelete, "/one", nil, nil)
	if resp.StatusCode != 409 || !strings.Contains(string(body), "BucketNotEmpty") {
		t.Fatalf("delete non-empty: %d %s", resp.StatusCode, body)
	}
	resp, _ = ts.do(http.MethodHead, "/missing-bucket", nil, nil)
	if resp.StatusCode != 404 {
		t.Fatalf("head missing bucket: %d", resp.StatusCode)
	}
	resp, body = ts.do(http.MethodGet, "/missing-bucket/key", nil, nil)
	if resp.StatusCode != 404 {
		t.Fatalf("get missing bucket: %d %s", resp.StatusCode, body)
	}
}
