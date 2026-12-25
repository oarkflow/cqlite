package fsapi

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"mime"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"
)

// Share links: POST /share {"key":"docs/a.pdf","ttl_seconds":3600}
// returns {"url":"/s/<token>","expires_at":"..."} where token is
// base64url(payload).base64url(HMAC-SHA256(secret, payloadB64)) and payload
// is {"b":bucket,"k":key,"e":expiry-unix}. GET /s/<token> serves the object
// (Range supported) until expiry; tampered tokens get 403, expired 410.

const (
	defaultShareTTL = time.Hour
	maxShareTTL     = 30 * 24 * time.Hour
)

type shareHandler struct {
	*handler
	secret []byte
}

type sharePayload struct {
	Bucket  string `json:"b"`
	Key     string `json:"k"`
	Expires int64  `json:"e"`
}

// NewShareHandler returns a handler with POST /share (bearer auth when
// cfg.Token is set) and GET|HEAD /s/<token> (authenticated by the signed
// token). If secret is empty, cfg.Token is used; if both are empty a random
// secret is generated, so links stop working when the process restarts.
func NewShareHandler(cfg Config, secret string) http.Handler {
	if secret == "" {
		secret = cfg.Token
	}
	var key []byte
	if secret != "" {
		sum := sha256.Sum256([]byte("fsapi-share:" + secret))
		key = sum[:]
	} else {
		key = make([]byte, 32)
		if _, err := rand.Read(key); err != nil {
			panic(err)
		}
	}
	return &shareHandler{handler: &handler{cfg: cfg}, secret: key}
}

func (s *shareHandler) sign(payload sharePayload) (string, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	body := base64.RawURLEncoding.EncodeToString(raw)
	mac := hmac.New(sha256.New, s.secret)
	mac.Write([]byte(body))
	return body + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

var (
	errShareTampered = errors.New("invalid share token")
	errShareExpired  = errors.New("share link expired")
)

func (s *shareHandler) verify(token string) (sharePayload, error) {
	body, sig, found := strings.Cut(token, ".")
	if !found || body == "" || sig == "" {
		return sharePayload{}, errShareTampered
	}
	gotSig, err := base64.RawURLEncoding.DecodeString(sig)
	if err != nil {
		return sharePayload{}, errShareTampered
	}
	mac := hmac.New(sha256.New, s.secret)
	mac.Write([]byte(body))
	if !hmac.Equal(gotSig, mac.Sum(nil)) {
		return sharePayload{}, errShareTampered
	}
	raw, err := base64.RawURLEncoding.DecodeString(body)
	if err != nil {
		return sharePayload{}, errShareTampered
	}
	var payload sharePayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return sharePayload{}, errShareTampered
	}
	if payload.Bucket != s.cfg.Bucket || payload.Key == "" {
		return sharePayload{}, errShareTampered
	}
	if time.Now().Unix() >= payload.Expires {
		return sharePayload{}, errShareExpired
	}
	return payload, nil
}

func (s *shareHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/share" && r.Method == http.MethodPost:
		s.create(w, r)
	case strings.HasPrefix(r.URL.Path, "/s/") &&
		(r.Method == http.MethodGet || r.Method == http.MethodHead):
		s.serve(w, r, strings.TrimPrefix(r.URL.Path, "/s/"))
	default:
		http.NotFound(w, r)
	}
}

func (s *shareHandler) create(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="fsapi"`)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	var req struct {
		Key        string `json:"key"`
		TTLSeconds int64  `json:"ttl_seconds"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	if err := dec.Decode(&req); err != nil {
		http.Error(w, "bad JSON body", http.StatusBadRequest)
		return
	}
	key := strings.TrimPrefix(path.Clean("/"+req.Key), "/")
	if key == "" || key == "." || strings.HasSuffix(req.Key, "/") {
		http.Error(w, "key must name a file", http.StatusBadRequest)
		return
	}
	ttl := time.Duration(req.TTLSeconds) * time.Second
	if ttl <= 0 {
		ttl = defaultShareTTL
	}
	if ttl > maxShareTTL {
		http.Error(w, "ttl_seconds exceeds maximum of 2592000", http.StatusBadRequest)
		return
	}
	if err := s.ensureBucket(r.Context()); err != nil {
		s.fail(w, err)
		return
	}
	n, exists, err := s.resolve(r.Context(), key)
	if err != nil {
		s.fail(w, err)
		return
	}
	if !exists || n.isDir {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	expires := time.Now().Add(ttl)
	token, err := s.sign(sharePayload{Bucket: s.cfg.Bucket, Key: key, Expires: expires.Unix()})
	if err != nil {
		s.fail(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"url":        "/s/" + token,
		"expires_at": expires.UTC().Format(time.RFC3339),
	})
}

func (s *shareHandler) serve(w http.ResponseWriter, r *http.Request, token string) {
	payload, err := s.verify(token)
	if errors.Is(err, errShareExpired) {
		http.Error(w, "share link expired", http.StatusGone)
		return
	}
	if err != nil {
		http.Error(w, "invalid share link", http.StatusForbidden)
		return
	}
	if err := s.ensureBucket(r.Context()); err != nil {
		s.fail(w, err)
		return
	}
	name := baseOf(payload.Key)
	disposition := "inline"
	if mime.TypeByExtension(path.Ext(name)) == "" {
		disposition = "attachment"
	}
	w.Header().Set("Content-Disposition",
		disposition+"; filename="+strconv.Quote(name))
	s.serveObject(w, r, payload.Key)
}
