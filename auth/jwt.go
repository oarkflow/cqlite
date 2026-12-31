package auth

import (
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

// Claims are the parts of a token this package reads and writes.
type Claims struct {
	Subject   string   `json:"sub"`
	Roles     []string `json:"roles,omitempty"`
	Issuer    string   `json:"iss,omitempty"`
	Audience  string   `json:"aud,omitempty"`
	IssuedAt  int64    `json:"iat,omitempty"`
	NotBefore int64    `json:"nbf,omitempty"`
	Expires   int64    `json:"exp"`
	ID        string   `json:"jti,omitempty"`
}

// ErrToken covers every reason to refuse a token.
var ErrToken = errors.New("auth: invalid token")

type signingKey struct {
	alg     string // HS256 or EdDSA; a token must use its key's algorithm
	secret  []byte
	private ed25519.PrivateKey
	public  ed25519.PublicKey
}

// Keyring issues and verifies tokens. The key added last signs; every key in
// the ring verifies, so rotating is adding a key and later removing the old.
type Keyring struct {
	Issuer   string // required of tokens when set
	Audience string // required of tokens when set

	mu     sync.RWMutex
	keys   map[string]signingKey
	active string
	now    func() time.Time
}

// NewKeyring returns an empty ring, which can neither issue nor verify.
func NewKeyring() *Keyring { return &Keyring{keys: map[string]signingKey{}, now: time.Now} }

func (k *Keyring) add(id string, key signingKey, sign bool) error {
	if id == "" {
		return errors.New("auth: a key needs an id")
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	k.keys[id] = key
	if sign {
		k.active = id
	}
	return nil
}

// AddHMAC adds an HS256 key of at least 32 bytes and signs with it from now.
func (k *Keyring) AddHMAC(id string, secret []byte) error {
	if len(secret) < 32 {
		return errors.New("auth: an HS256 secret needs at least 32 bytes")
	}
	return k.add(id, signingKey{alg: "HS256", secret: slices.Clone(secret)}, true)
}

// AddEd25519 adds a private key and signs with it from now.
func (k *Keyring) AddEd25519(id string, private ed25519.PrivateKey) error {
	if len(private) != ed25519.PrivateKeySize {
		return errors.New("auth: not an Ed25519 private key")
	}
	pub := private.Public().(ed25519.PublicKey)
	return k.add(id, signingKey{alg: "EdDSA", private: private, public: pub}, true)
}

// AddEd25519Public adds a key that only verifies.
func (k *Keyring) AddEd25519Public(id string, public ed25519.PublicKey) error {
	if len(public) != ed25519.PublicKeySize {
		return errors.New("auth: not an Ed25519 public key")
	}
	return k.add(id, signingKey{alg: "EdDSA", public: public}, false)
}

// Remove forgets a key; tokens signed with it are refused from then on.
func (k *Keyring) Remove(id string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.keys, id)
	if k.active == id {
		k.active = ""
	}
}

var b64 = base64.RawURLEncoding

type header struct {
	Alg string `json:"alg"`
	Typ string `json:"typ,omitempty"`
	Kid string `json:"kid,omitempty"`
}

// Issue signs a token for p that expires after ttl.
func (k *Keyring) Issue(p Principal, ttl time.Duration) (string, error) {
	if ttl <= 0 {
		return "", errors.New("auth: a token needs a positive lifetime")
	}
	k.mu.RLock()
	key, ok := k.keys[k.active]
	id := k.active
	k.mu.RUnlock()
	if !ok {
		return "", errors.New("auth: no signing key")
	}
	jti := make([]byte, 16)
	if _, err := rand.Read(jti); err != nil {
		return "", err
	}
	now := k.now()
	head, err := json.Marshal(header{Alg: key.alg, Typ: "JWT", Kid: id})
	if err != nil {
		return "", err
	}
	body, err := json.Marshal(Claims{Subject: p.ID, Roles: p.Roles, Issuer: k.Issuer, Audience: k.Audience,
		IssuedAt: now.Unix(), Expires: now.Add(ttl).Unix(), ID: b64.EncodeToString(jti)})
	if err != nil {
		return "", err
	}
	input := b64.EncodeToString(head) + "." + b64.EncodeToString(body)
	var sig []byte
	if key.alg == "HS256" {
		mac := hmac.New(sha256.New, key.secret)
		mac.Write([]byte(input))
		sig = mac.Sum(nil)
	} else {
		sig = ed25519.Sign(key.private, []byte(input))
	}
	return input + "." + b64.EncodeToString(sig), nil
}

// Verify checks the signature, algorithm, times, issuer and audience.
func (k *Keyring) Verify(token string) (Claims, error) {
	var c Claims
	fail := func(why string) (Claims, error) { return Claims{}, fmt.Errorf("%w: %s", ErrToken, why) }
	if len(token) > 16<<10 {
		return fail("too long")
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return fail("malformed")
	}
	var h header
	for i, into := range []any{&h, &c} {
		raw, err := b64.DecodeString(parts[i])
		if err != nil || json.Unmarshal(raw, into) != nil {
			return fail("malformed")
		}
	}
	sig, err := b64.DecodeString(parts[2])
	if err != nil {
		return fail("malformed")
	}
	k.mu.RLock()
	key, ok := k.keys[h.Kid]
	k.mu.RUnlock()
	// The algorithm comes from the key, never from the token.
	if !ok || h.Alg != key.alg {
		return fail("unknown key or algorithm")
	}
	input := []byte(parts[0] + "." + parts[1])
	switch key.alg {
	case "HS256":
		mac := hmac.New(sha256.New, key.secret)
		mac.Write(input)
		ok = hmac.Equal(sig, mac.Sum(nil))
	default:
		ok = ed25519.Verify(key.public, input, sig)
	}
	now := k.now().Unix()
	switch {
	case !ok:
		return fail("bad signature")
	case c.Expires == 0 || now >= c.Expires:
		return fail("expired")
	case c.NotBefore != 0 && now < c.NotBefore:
		return fail("not yet valid")
	case k.Issuer != "" && c.Issuer != k.Issuer:
		return fail("wrong issuer")
	case k.Audience != "" && c.Audience != k.Audience:
		return fail("wrong audience")
	case c.Subject == "":
		return fail("no subject")
	}
	return c, nil
}

func randomFill(b []byte) { rand.Read(b) }
