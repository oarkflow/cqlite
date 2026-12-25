package fsapi

import (
	"encoding/json"
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/oarkflow/cqlite/objectstore"
)

func testServers(t *testing.T) (dav, share *httptest.Server) {
	t.Helper()
	store, err := objectstore.Open(t.TempDir(), objectstore.Options{Sync: false})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	cfg := Config{Store: store, Bucket: "files", Token: "s3cret"}
	dav = httptest.NewServer(NewWebDAV(cfg))
	t.Cleanup(dav.Close)
	share = httptest.NewServer(NewShareHandler(cfg, "share-secret"))
	t.Cleanup(share.Close)
	return dav, share
}

func req(t *testing.T, method, url, body string, headers map[string]string) (int, http.Header, string) {
	t.Helper()
	var rdr io.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	r, err := http.NewRequest(method, url, rdr)
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Authorization", "Bearer s3cret")
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, string(b)
}

type ms struct {
	XMLName   xml.Name `xml:"multistatus"`
	Responses []struct {
		Href string `xml:"href"`
		Prop struct {
			DisplayName string `xml:"displayname"`
			ResType     struct {
				Collection *struct{} `xml:"collection"`
			} `xml:"resourcetype"`
			Length *int64 `xml:"getcontentlength"`
		} `xml:"propstat>prop"`
	} `xml:"response"`
}

func TestWebDAVFlow(t *testing.T) {
	dav, _ := testServers(t)

	// Auth: no token -> 401.
	resp, err := http.Get(dav.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated: got %d want 401", resp.StatusCode)
	}

	// OPTIONS advertises DAV.
	code, hdr, _ := req(t, "OPTIONS", dav.URL+"/", "", nil)
	if code != 200 || hdr.Get("DAV") == "" {
		t.Fatalf("OPTIONS: %d DAV=%q", code, hdr.Get("DAV"))
	}

	// MKCOL + nested MKCOL; duplicate -> 405; missing parent -> 409.
	if code, _, _ := req(t, "MKCOL", dav.URL+"/docs", "", nil); code != 201 {
		t.Fatalf("MKCOL /docs: %d", code)
	}
	if code, _, _ := req(t, "MKCOL", dav.URL+"/docs", "", nil); code != 405 {
		t.Fatalf("MKCOL duplicate: %d want 405", code)
	}
	if code, _, _ := req(t, "MKCOL", dav.URL+"/nope/sub", "", nil); code != 409 {
		t.Fatalf("MKCOL missing parent: %d want 409", code)
	}
	if code, _, _ := req(t, "MKCOL", dav.URL+"/docs/sub", "", nil); code != 201 {
		t.Fatalf("MKCOL /docs/sub: %d", code)
	}

	// PUT files (streaming), overwrite -> 204, missing parent -> 409.
	if code, hdr, _ := req(t, "PUT", dav.URL+"/docs/hello.txt", "hello world", nil); code != 201 || hdr.Get("ETag") == "" {
		t.Fatalf("PUT: %d etag=%q", code, hdr.Get("ETag"))
	}
	if code, _, _ := req(t, "PUT", dav.URL+"/docs/hello.txt", "hello world!", nil); code != 204 {
		t.Fatalf("PUT overwrite: %d want 204", code)
	}
	if code, _, _ := req(t, "PUT", dav.URL+"/ghost/x.txt", "x", nil); code != 409 {
		t.Fatalf("PUT missing parent: %d want 409", code)
	}
	req(t, "PUT", dav.URL+"/docs/sub/deep.txt", "deep", nil)
	req(t, "PUT", dav.URL+"/top.txt", "top", nil)

	// PROPFIND Depth 1 on /docs: self + hello.txt + sub/ (not deep.txt).
	code, hdr, body := req(t, "PROPFIND", dav.URL+"/docs", "", map[string]string{"Depth": "1"})
	if code != 207 {
		t.Fatalf("PROPFIND: %d body=%s", code, body)
	}
	if !strings.Contains(hdr.Get("Content-Type"), "xml") {
		t.Fatalf("PROPFIND content-type %q", hdr.Get("Content-Type"))
	}
	var listing ms
	if err := xml.Unmarshal([]byte(body), &listing); err != nil {
		t.Fatalf("PROPFIND XML: %v\n%s", err, body)
	}
	hrefs := map[string]bool{}
	for _, r := range listing.Responses {
		hrefs[r.Href] = r.Prop.ResType.Collection != nil
	}
	if len(hrefs) != 3 || !hrefs["/docs/"] || !hrefs["/docs/sub/"] {
		t.Fatalf("PROPFIND hrefs: %v", hrefs)
	}
	if isDir, ok := hrefs["/docs/hello.txt"]; !ok || isDir {
		t.Fatalf("hello.txt should be a file: %v", hrefs)
	}

	// PROPFIND Depth 0 on a file: exactly one response with length.
	_, _, body = req(t, "PROPFIND", dav.URL+"/docs/hello.txt", "", map[string]string{"Depth": "0"})
	listing = ms{}
	if err := xml.Unmarshal([]byte(body), &listing); err != nil {
		t.Fatal(err)
	}
	if len(listing.Responses) != 1 || listing.Responses[0].Prop.Length == nil ||
		*listing.Responses[0].Prop.Length != 12 {
		t.Fatalf("PROPFIND file: %+v", listing.Responses)
	}

	// PROPFIND missing -> 404.
	if code, _, _ := req(t, "PROPFIND", dav.URL+"/missing", "", nil); code != 404 {
		t.Fatalf("PROPFIND missing: %d", code)
	}

	// GET full + Range (middle, open-ended, suffix, unsatisfiable).
	if code, _, body := req(t, "GET", dav.URL+"/docs/hello.txt", "", nil); code != 200 || body != "hello world!" {
		t.Fatalf("GET: %d %q", code, body)
	}
	code, hdr, body = req(t, "GET", dav.URL+"/docs/hello.txt", "", map[string]string{"Range": "bytes=6-10"})
	if code != 206 || body != "world" || hdr.Get("Content-Range") != "bytes 6-10/12" {
		t.Fatalf("Range: %d %q CR=%q", code, body, hdr.Get("Content-Range"))
	}
	if code, _, body := req(t, "GET", dav.URL+"/docs/hello.txt", "", map[string]string{"Range": "bytes=-6"}); code != 206 || body != "world!" {
		t.Fatalf("suffix Range: %d %q", code, body)
	}
	if code, hdr, _ := req(t, "GET", dav.URL+"/docs/hello.txt", "", map[string]string{"Range": "bytes=99-"}); code != 416 || hdr.Get("Content-Range") != "bytes */12" {
		t.Fatalf("unsatisfiable Range: %d CR=%q", code, hdr.Get("Content-Range"))
	}
	// HEAD: headers, no body.
	if code, hdr, body := req(t, "HEAD", dav.URL+"/docs/hello.txt", "", nil); code != 200 || body != "" || hdr.Get("Content-Length") != "12" {
		t.Fatalf("HEAD: %d len=%q body=%q", code, hdr.Get("Content-Length"), body)
	}

	// COPY file, MOVE directory recursively, Overwrite: F -> 412.
	if code, _, _ := req(t, "COPY", dav.URL+"/top.txt", "", map[string]string{
		"Destination": dav.URL + "/docs/copy.txt"}); code != 201 {
		t.Fatalf("COPY file: %d", code)
	}
	if code, _, _ := req(t, "COPY", dav.URL+"/top.txt", "", map[string]string{
		"Destination": dav.URL + "/docs/copy.txt", "Overwrite": "F"}); code != 412 {
		t.Fatalf("COPY Overwrite F: %d want 412", code)
	}
	if code, _, _ := req(t, "MOVE", dav.URL+"/docs", "", map[string]string{
		"Destination": dav.URL + "/moved"}); code != 201 {
		t.Fatalf("MOVE dir: %d", code)
	}
	if code, _, body := req(t, "GET", dav.URL+"/moved/sub/deep.txt", "", nil); code != 200 || body != "deep" {
		t.Fatalf("GET after MOVE: %d %q", code, body)
	}
	if code, _, _ := req(t, "GET", dav.URL+"/docs/hello.txt", "", nil); code != 404 {
		t.Fatalf("source after MOVE: %d want 404", code)
	}

	// DELETE recursive, then 404 on repeat; root delete forbidden.
	if code, _, _ := req(t, "DELETE", dav.URL+"/moved", "", nil); code != 204 {
		t.Fatalf("DELETE dir: %d", code)
	}
	if code, _, _ := req(t, "GET", dav.URL+"/moved/sub/deep.txt", "", nil); code != 404 {
		t.Fatalf("child after recursive DELETE: %d", code)
	}
	if code, _, _ := req(t, "DELETE", dav.URL+"/moved", "", nil); code != 404 {
		t.Fatalf("DELETE missing: %d want 404", code)
	}
	if code, _, _ := req(t, "DELETE", dav.URL+"/", "", nil); code != 403 {
		t.Fatalf("DELETE root: %d want 403", code)
	}
}

func TestShareLinks(t *testing.T) {
	dav, share := testServers(t)
	req(t, "PUT", dav.URL+"/report.pdf", "PDFDATA", nil)

	// Create share (authenticated).
	code, _, body := req(t, "POST", share.URL+"/share",
		`{"key":"report.pdf","ttl_seconds":3600}`, map[string]string{"Content-Type": "application/json"})
	if code != 200 {
		t.Fatalf("POST /share: %d %s", code, body)
	}
	var out struct {
		URL string `json:"url"`
	}
	if err := json.Unmarshal([]byte(body), &out); err != nil || !strings.HasPrefix(out.URL, "/s/") {
		t.Fatalf("share response: %s err=%v", body, err)
	}

	// Download without any auth header.
	resp, err := http.Get(share.URL + out.URL)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || string(b) != "PDFDATA" {
		t.Fatalf("share GET: %d %q", resp.StatusCode, b)
	}

	// Range through share link.
	r, _ := http.NewRequest("GET", share.URL+out.URL, nil)
	r.Header.Set("Range", "bytes=0-2")
	resp, err = http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	b, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 206 || string(b) != "PDF" {
		t.Fatalf("share Range: %d %q", resp.StatusCode, b)
	}

	// Tampered token -> 403.
	tampered := out.URL[:len(out.URL)-2] + "AA"
	resp, err = http.Get(share.URL + tampered)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 403 {
		t.Fatalf("tampered: %d want 403", resp.StatusCode)
	}

	// Expired token -> 410 (sign directly with a past expiry).
	h := NewShareHandler(Config{Bucket: "files"}, "share-secret").(*shareHandler)
	token, err := h.sign(sharePayload{Bucket: "files", Key: "report.pdf",
		Expires: time.Now().Add(-time.Minute).Unix()})
	if err != nil {
		t.Fatal(err)
	}
	resp, err = http.Get(share.URL + "/s/" + token)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 410 {
		t.Fatalf("expired: %d want 410", resp.StatusCode)
	}

	// Share creation without auth -> 401; missing key -> 404.
	resp, err = http.Post(share.URL+"/share", "application/json",
		strings.NewReader(`{"key":"report.pdf"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 401 {
		t.Fatalf("unauthenticated share create: %d want 401", resp.StatusCode)
	}
	if code, _, _ := req(t, "POST", share.URL+"/share", `{"key":"nope.txt"}`, nil); code != 404 {
		t.Fatalf("share missing key: %d want 404", code)
	}
}
