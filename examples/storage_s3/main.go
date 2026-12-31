// Command storage_s3 talks to the object store over raw HTTP with real SigV4
// signing, the same wire protocol aws-cli, boto3 and rclone speak. A course
// site creates a bucket, uploads an object with metadata, reads it back and a
// byte range of it, lists a prefix, completes a multipart upload, and uses a
// presigned URL.
//
// Expect: the object and its x-amz-meta header read back, a range read, a
// listing, a 150000-byte multipart object, a presigned GET that works, an
// unsigned GET refused with 403, and "OK" at the end.
//
// Run: go run ./examples/storage_s3
package main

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
	"os"
	"sort"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/objectstore"
	"github.com/oarkflow/cqlite/server/s3api"
)

const (
	accessKey = "AKIDEXAMPLE"
	secretKey = "example-secret-key"
	region    = "us-east-1"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func check(cond bool, msg string, args ...any) {
	if !cond {
		panic(fmt.Sprintf(msg, args...))
	}
}

// sign applies AWS Signature Version 4 header signing to req.
func sign(req *http.Request, body []byte) {
	now := time.Now().UTC()
	amzDate, date := now.Format("20060102T150405Z"), now.Format("20060102")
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
	canon := strings.Join([]string{req.Method, path, strings.Join(cq, "&"),
		canonHeaders.String(), strings.Join(signed, ";"),
		hex.EncodeToString(payloadHash[:])}, "\n")
	scope := date + "/" + region + "/s3/aws4_request"
	sum := sha256.Sum256([]byte(canon))
	sts := "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + hex.EncodeToString(sum[:])
	hmacSHA := func(key []byte, data string) []byte {
		h := hmac.New(sha256.New, key)
		h.Write([]byte(data))
		return h.Sum(nil)
	}
	k := hmacSHA([]byte("AWS4"+secretKey), date)
	k = hmacSHA(k, region)
	k = hmacSHA(k, "s3")
	k = hmacSHA(k, "aws4_request")
	req.Header.Set("Authorization", fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		accessKey, scope, strings.Join(signed, ";"), hex.EncodeToString(hmacSHA(k, sts))))
}

func uriEncode(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' ||
			c == '-' || c == '_' || c == '.' || c == '~' {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

var base string

func do(method, path string, body []byte, headers map[string]string) (*http.Response, []byte) {
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, base+path, rd)
	must(err)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	sign(req, body)
	resp, err := http.DefaultClient.Do(req)
	must(err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	must(err)
	return resp, data
}

func main() {
	dir, err := os.MkdirTemp("", "storage-s3-example-*")
	must(err)
	defer os.RemoveAll(dir)
	store, err := objectstore.Open(dir, objectstore.Options{Compression: true})
	must(err)
	defer store.Close()

	srv := httptest.NewServer(s3api.New(s3api.Config{
		Store:       store,
		Credentials: []s3api.Credentials{{AccessKey: accessKey, SecretKey: secretKey}},
		Region:      region,
	}))
	defer srv.Close()
	base = srv.URL
	fmt.Println("s3 endpoint:", base)

	// Create bucket + put object with user metadata.
	resp, body := do(http.MethodPut, "/media", nil, nil)
	check(resp.StatusCode == 200, "create bucket: %d %s", resp.StatusCode, body)
	resp, body = do(http.MethodPut, "/media/courses/intro.txt", []byte("hello s3"),
		map[string]string{"Content-Type": "text/plain", "X-Amz-Meta-Course": "go-101"})
	check(resp.StatusCode == 200, "put: %d %s", resp.StatusCode, body)
	fmt.Println("put courses/intro.txt etag:", resp.Header.Get("ETag"))

	// Get it back; metadata round-trips.
	resp, body = do(http.MethodGet, "/media/courses/intro.txt", nil, nil)
	check(resp.StatusCode == 200 && string(body) == "hello s3", "get: %d %q", resp.StatusCode, body)
	check(resp.Header.Get("X-Amz-Meta-Course") == "go-101", "metadata lost: %v", resp.Header)
	fmt.Println("get ok, x-amz-meta-course =", resp.Header.Get("X-Amz-Meta-Course"))

	// Range read.
	resp, body = do(http.MethodGet, "/media/courses/intro.txt", nil,
		map[string]string{"Range": "bytes=6-7"})
	check(resp.StatusCode == 206 && string(body) == "s3", "range: %d %q", resp.StatusCode, body)
	fmt.Println("range bytes=6-7 ->", string(body))

	// ListObjects V2.
	resp, body = do(http.MethodGet, "/media?list-type=2&prefix=courses/", nil, nil)
	check(resp.StatusCode == 200 && strings.Contains(string(body), "courses/intro.txt"),
		"list: %d %s", resp.StatusCode, body)
	fmt.Println("list courses/ contains intro.txt")

	// Multipart upload: initiate -> 2 parts -> complete.
	resp, body = do(http.MethodPost, "/media/big.bin?uploads=", nil, nil)
	check(resp.StatusCode == 200, "initiate multipart: %d %s", resp.StatusCode, body)
	var init struct {
		UploadID string `xml:"UploadId"`
	}
	must(xml.Unmarshal(body, &init))
	check(init.UploadID != "", "no upload id in %s", body)
	var partsXML strings.Builder
	partsXML.WriteString("<CompleteMultipartUpload>")
	for i, chunk := range []string{strings.Repeat("A", 100_000), strings.Repeat("B", 50_000)} {
		resp, body = do(http.MethodPut,
			fmt.Sprintf("/media/big.bin?partNumber=%d&uploadId=%s", i+1, init.UploadID),
			[]byte(chunk), nil)
		check(resp.StatusCode == 200, "upload part %d: %d %s", i+1, resp.StatusCode, body)
		fmt.Fprintf(&partsXML, "<Part><PartNumber>%d</PartNumber><ETag>%s</ETag></Part>",
			i+1, resp.Header.Get("ETag"))
	}
	partsXML.WriteString("</CompleteMultipartUpload>")
	resp, body = do(http.MethodPost, "/media/big.bin?uploadId="+init.UploadID,
		[]byte(partsXML.String()), nil)
	check(resp.StatusCode == 200, "complete multipart: %d %s", resp.StatusCode, body)
	resp, body = do(http.MethodHead, "/media/big.bin", nil, nil)
	check(resp.StatusCode == 200 && resp.ContentLength == 150_000,
		"multipart head: %d len=%d", resp.StatusCode, resp.ContentLength)
	fmt.Println("multipart complete: big.bin = 150000 bytes")

	// Presigned URL: no credentials needed by the fetcher.
	signed, err := s3api.Presign(secretKey, http.MethodGet, base+"/media/courses/intro.txt", time.Hour)
	must(err)
	presp, err := http.Get(signed)
	must(err)
	pbody, _ := io.ReadAll(presp.Body)
	presp.Body.Close()
	check(presp.StatusCode == 200 && string(pbody) == "hello s3",
		"presigned: %d %q", presp.StatusCode, pbody)
	fmt.Println("presigned GET ok")

	// Unsigned request to a private bucket is refused.
	uresp, err := http.Get(base + "/media/courses/intro.txt")
	must(err)
	uresp.Body.Close()
	check(uresp.StatusCode == 403, "unsigned: want 403 got %d", uresp.StatusCode)
	fmt.Println("unsigned GET refused with 403")
	fmt.Println("OK")
}
