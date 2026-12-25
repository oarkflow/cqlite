// Package s3api implements an S3-compatible HTTP API over objectstore.
//
// Authentication is AWS Signature Version 4, both header-signed requests and
// presigned URLs (query-string signing). Path-style and virtual-host-style
// addressing are both supported. If Config.Credentials is empty the server
// allows anonymous access to everything: that is a development convenience
// only and must never be used on a network-reachable listener. With
// credentials configured, anonymous requests are allowed only for reads on
// buckets marked Public (directly or via a public-read bucket policy) and
// for website buckets.
//
// Config.Credentials are full admins. Config.Users (and users created via
// POST /admin/users, persisted in the store) are IAM-style principals
// governed by a policy JSON document: deny wins, no matching allow denies.
// Per-bucket CORS/policy/tags/website/lifecycle configuration is persisted
// in objectstore's config KV and survives restart. The admin API lives
// under /admin/ (users, usage metering, bucket quotas); NewWithAdmin also
// exposes RunLifecycleNow and Usage programmatically.
package s3api

import (
	"bufio"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Credentials is one access-key/secret-key pair accepted by the server.
type Credentials struct {
	AccessKey string
	SecretKey string
}

const (
	sigAlgorithm   = "AWS4-HMAC-SHA256"
	unsignedPayld  = "UNSIGNED-PAYLOAD"
	streamingPayld = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
	presignAccess  = "presigned" // placeholder access key used by Presign
)

var (
	errBadSignature = errors.New("signature does not match")
	errExpired      = errors.New("request has expired")
	errNoAuth       = errors.New("no credentials provided")
	errUnknownKey   = errors.New("unknown access key")
)

// uriEncode percent-encodes s per SigV4 rules: unreserved characters
// (A-Z a-z 0-9 - _ . ~) pass through, everything else becomes %XX.
// Slash is encoded too; callers handling paths encode per segment or use
// the already-escaped path.
func uriEncode(s string) string {
	var b strings.Builder
	b.Grow(len(s))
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

// canonicalURI returns the SigV4 canonical URI. For S3 the path is not
// normalized and not double-encoded, so the escaped path is used as-is.
func canonicalURI(u *url.URL) string {
	p := u.EscapedPath()
	if p == "" {
		return "/"
	}
	return p
}

func canonicalQuery(q url.Values, excludeSignature bool) string {
	keys := make([]string, 0, len(q))
	for k := range q {
		if excludeSignature && k == "X-Amz-Signature" {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		vals := append([]string(nil), q[k]...)
		sort.Strings(vals)
		for j, v := range vals {
			if i > 0 || j > 0 {
				b.WriteByte('&')
			}
			b.WriteString(uriEncode(k))
			b.WriteByte('=')
			b.WriteString(uriEncode(v))
		}
	}
	return b.String()
}

func canonicalHeaders(r *http.Request, signed []string) string {
	var b strings.Builder
	for _, name := range signed {
		var val string
		if name == "host" {
			val = r.Host
		} else {
			val = strings.Join(r.Header.Values(name), ",")
		}
		// Trim and collapse sequential spaces per SigV4.
		val = strings.Join(strings.Fields(val), " ")
		b.WriteString(name)
		b.WriteByte(':')
		b.WriteString(val)
		b.WriteByte('\n')
	}
	return b.String()
}

func signingKey(secret, date, region string) []byte {
	hmacSHA := func(key []byte, data string) []byte {
		h := hmac.New(sha256.New, key)
		h.Write([]byte(data))
		return h.Sum(nil)
	}
	k := hmacSHA([]byte("AWS4"+secret), date)
	k = hmacSHA(k, region)
	k = hmacSHA(k, "s3")
	k = hmacSHA(k, "aws4_request")
	return k
}

func signature(secret, date, region, scope, canonicalRequest, amzDate string) string {
	sum := sha256.Sum256([]byte(canonicalRequest))
	stringToSign := sigAlgorithm + "\n" + amzDate + "\n" + scope + "\n" + hex.EncodeToString(sum[:])
	h := hmac.New(sha256.New, signingKey(secret, date, region))
	h.Write([]byte(stringToSign))
	return hex.EncodeToString(h.Sum(nil))
}

// parseCredential splits "AKID/20260101/us-east-1/s3/aws4_request".
func parseCredential(cred string) (access, date, region, scope string, ok bool) {
	parts := strings.Split(cred, "/")
	if len(parts) != 5 || parts[3] != "s3" || parts[4] != "aws4_request" {
		return "", "", "", "", false
	}
	return parts[0], parts[1], parts[2], strings.Join(parts[1:], "/"), true
}

// verify checks the request signature. It returns the access key used.
// A request with no signature at all returns errNoAuth so the caller can
// apply anonymous-access rules.
func (h *handler) verify(r *http.Request) (string, error) {
	id, err := h.verifyIdentity(r)
	return id.access, err
}

// verifyIdentity is verify plus principal attribution (admin vs IAM user),
// determined by which configured secret actually matched the signature.
func (h *handler) verifyIdentity(r *http.Request) (identity, error) {
	q := r.URL.Query()
	if q.Get("X-Amz-Signature") != "" || q.Get("X-Amz-Algorithm") != "" {
		return h.verifyPresigned(r, q)
	}
	auth := r.Header.Get("Authorization")
	if auth == "" {
		return identity{}, errNoAuth
	}
	if !strings.HasPrefix(auth, sigAlgorithm+" ") {
		return identity{}, errBadSignature
	}
	var credential, signedHeaders, sig string
	for _, part := range strings.Split(strings.TrimPrefix(auth, sigAlgorithm+" "), ",") {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) != 2 {
			continue
		}
		switch kv[0] {
		case "Credential":
			credential = kv[1]
		case "SignedHeaders":
			signedHeaders = kv[1]
		case "Signature":
			sig = kv[1]
		}
	}
	access, date, region, scope, ok := parseCredential(credential)
	if !ok || signedHeaders == "" || sig == "" {
		return identity{}, errBadSignature
	}
	amzDate := r.Header.Get("X-Amz-Date")
	if amzDate == "" {
		amzDate = r.Header.Get("Date")
		if t, err := http.ParseTime(amzDate); err == nil {
			amzDate = t.UTC().Format("20060102T150405Z")
		}
	}
	if amzDate != "" {
		if t, err := time.Parse("20060102T150405Z", amzDate); err == nil {
			if d := time.Since(t); d > 15*time.Minute || d < -15*time.Minute {
				return identity{}, errExpired
			}
		}
	}
	payloadHash := r.Header.Get("X-Amz-Content-Sha256")
	if payloadHash == "" {
		payloadHash = unsignedPayld
	}
	signed := strings.Split(signedHeaders, ";")
	canon := strings.Join([]string{
		r.Method,
		canonicalURI(r.URL),
		canonicalQuery(q, false),
		canonicalHeaders(r, signed),
		signedHeaders,
		payloadHash,
	}, "\n")
	return h.checkSignature(access, date, region, scope, canon, amzDate, sig)
}

func (h *handler) verifyPresigned(r *http.Request, q url.Values) (identity, error) {
	if q.Get("X-Amz-Algorithm") != sigAlgorithm {
		return identity{}, errBadSignature
	}
	access, date, region, scope, ok := parseCredential(q.Get("X-Amz-Credential"))
	if !ok {
		return identity{}, errBadSignature
	}
	amzDate := q.Get("X-Amz-Date")
	expires, err := strconv.ParseInt(q.Get("X-Amz-Expires"), 10, 64)
	if err != nil || expires > 7*24*3600 {
		return identity{}, errBadSignature
	}
	t, err := time.Parse("20060102T150405Z", amzDate)
	if err != nil {
		return identity{}, errBadSignature
	}
	if time.Now().UTC().After(t.Add(time.Duration(expires) * time.Second)) {
		return identity{}, errExpired
	}
	signedHeaders := q.Get("X-Amz-SignedHeaders")
	if signedHeaders == "" {
		signedHeaders = "host"
	}
	signed := strings.Split(signedHeaders, ";")
	canon := strings.Join([]string{
		r.Method,
		canonicalURI(r.URL),
		canonicalQuery(q, true),
		canonicalHeaders(r, signed),
		signedHeaders,
		unsignedPayld,
	}, "\n")
	return h.checkSignature(access, date, region, scope, canon, amzDate, q.Get("X-Amz-Signature"))
}

// principal is one signable identity: an admin credential or an IAM user.
type principal struct {
	access string
	secret string
	admin  bool
	user   *User
}

// principals lists every configured/persisted principal.
func (h *handler) principals() []principal {
	var out []principal
	for _, c := range h.cfg.Credentials {
		out = append(out, principal{access: c.AccessKey, secret: c.SecretKey, admin: true})
	}
	for i := range h.cfg.Users {
		u := h.cfg.Users[i]
		out = append(out, principal{access: u.AccessKey, secret: u.SecretKey, user: &u})
	}
	h.mu.Lock()
	for _, u := range h.users {
		uu := u
		out = append(out, principal{access: uu.AccessKey, secret: uu.SecretKey, user: &uu})
	}
	h.mu.Unlock()
	return out
}

// checkSignature verifies sig and returns the matched principal. If the
// access key names a known principal, only that secret is tried (strict
// attribution: an IAM user cannot borrow an admin signature). If the
// access key is unknown (including the placeholder used by Presign, whose
// contract signature carries no access key), every configured secret is
// tried and the identity is whichever principal's secret matched, so a
// presigned URL minted with a user's secret is still policy-checked.
func (h *handler) checkSignature(access, date, region, scope, canon, amzDate, sig string) (identity, error) {
	all := h.principals()
	var candidates []principal
	for _, pr := range all {
		if pr.access == access {
			candidates = []principal{pr}
			break
		}
	}
	if candidates == nil {
		candidates = all
	}
	if len(candidates) == 0 {
		return identity{}, errUnknownKey
	}
	for _, pr := range candidates {
		want := signature(pr.secret, date, region, scope, canon, amzDate)
		if hmac.Equal([]byte(want), []byte(strings.ToLower(sig))) {
			return identity{access: pr.access, admin: pr.admin, user: pr.user}, nil
		}
	}
	return identity{}, errBadSignature
}

// Presign returns rawURL with SigV4 query-string authentication added,
// valid for expiry. It is a helper for tests and simple clients of this
// server. The contract signature carries only the secret, so the credential
// scope uses a placeholder access key and the server verifies the signature
// against its configured secrets; URLs produced here are therefore for this
// server, not for AWS. Region is us-east-1 and only the host header is signed.
func Presign(secret, method, rawURL string, expiry time.Duration) (string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", err
	}
	now := time.Now().UTC()
	amzDate := now.Format("20060102T150405Z")
	date := now.Format("20060102")
	region := "us-east-1"
	scope := date + "/" + region + "/s3/aws4_request"
	q := u.Query()
	q.Set("X-Amz-Algorithm", sigAlgorithm)
	q.Set("X-Amz-Credential", presignAccess+"/"+scope)
	q.Set("X-Amz-Date", amzDate)
	q.Set("X-Amz-Expires", strconv.FormatInt(int64(expiry/time.Second), 10))
	q.Set("X-Amz-SignedHeaders", "host")
	// Canonical request needs a Host header value; synthesize a request.
	req := &http.Request{Method: method, URL: u, Host: u.Host, Header: http.Header{}}
	canon := strings.Join([]string{
		method,
		canonicalURI(u),
		canonicalQuery(q, true),
		canonicalHeaders(req, []string{"host"}),
		"host",
		unsignedPayld,
	}, "\n")
	q.Set("X-Amz-Signature", signature(secret, date, region, scope, canon, amzDate))
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// awsChunkedReader decodes STREAMING-AWS4-HMAC-SHA256-PAYLOAD bodies:
// a sequence of "<hex-size>;chunk-signature=<sig>\r\n<data>\r\n" frames
// terminated by a zero-size frame with optional trailer headers.
// Chunk signatures are not verified (the header signature over the
// streaming payload marker already authenticated the request); the decoded
// bytes are what objectstore stores.
type awsChunkedReader struct {
	br        *bufio.Reader
	remaining int64 // bytes left in current chunk
	done      bool
	err       error
}

func newAWSChunkedReader(r io.Reader) *awsChunkedReader {
	return &awsChunkedReader{br: bufio.NewReaderSize(r, 32<<10)}
}

func (a *awsChunkedReader) Read(p []byte) (int, error) {
	if a.err != nil {
		return 0, a.err
	}
	for a.remaining == 0 {
		if a.done {
			return 0, io.EOF
		}
		line, err := a.br.ReadString('\n')
		if err != nil {
			a.err = err
			return 0, err
		}
		sizeStr := strings.TrimSpace(strings.SplitN(line, ";", 2)[0])
		size, err := strconv.ParseInt(sizeStr, 16, 64)
		if err != nil {
			a.err = fmt.Errorf("s3api: bad aws-chunked size %q", sizeStr)
			return 0, a.err
		}
		if size == 0 {
			a.done = true
			// Consume trailer headers up to the blank line, best effort.
			for {
				tl, err := a.br.ReadString('\n')
				if err != nil || tl == "\r\n" || tl == "\n" {
					break
				}
			}
			return 0, io.EOF
		}
		a.remaining = size
	}
	if int64(len(p)) > a.remaining {
		p = p[:a.remaining]
	}
	n, err := a.br.Read(p)
	a.remaining -= int64(n)
	if a.remaining == 0 && err == nil {
		// Consume the CRLF after chunk data.
		if _, err := a.br.Discard(2); err != nil {
			a.err = err
		}
	}
	return n, err
}
