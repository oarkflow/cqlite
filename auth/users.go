package auth

import (
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/oarkflow/cqlite/kv"
)

// UserOptions tunes a Store. Zero values are defaults.
type UserOptions struct {
	Iterations  int           // PBKDF2-SHA256 rounds; default 600000
	MaxFailures int           // consecutive failures before a lockout; default 5
	LockFor     time.Duration // default 15 minutes
}

// Store keeps users and policies in a kv store of its own.
type Store struct {
	db   *kv.DB
	opts UserOptions
	now  func() time.Time

	// hashing bounds concurrent password derivations, which are slow by
	// design and would otherwise let logins starve everything else.
	hashing chan struct{}

	mu       sync.RWMutex
	policies map[string]Policy   // by name
	attached map[string][]string // subject -> policy names
}

// NewStore returns the users and policies held in db.
func NewStore(db *kv.DB, opts UserOptions) (*Store, error) {
	if opts.Iterations <= 0 {
		opts.Iterations = 600_000
	}
	if opts.MaxFailures <= 0 {
		opts.MaxFailures = 5
	}
	if opts.LockFor <= 0 {
		opts.LockFor = 15 * time.Minute
	}
	s := &Store{db: db, opts: opts, now: time.Now, hashing: make(chan struct{}, 4)}
	return s, s.loadPolicies()
}

// User describes an account; it holds no secret.
type User struct {
	Name     string
	Roles    []string
	Disabled bool
	MFA      bool
	Created  time.Time
}

type userRecord struct {
	Roles       []string  `json:"roles,omitempty"`
	Disabled    bool      `json:"disabled,omitempty"`
	Salt        []byte    `json:"salt"`
	Hash        []byte    `json:"hash"`
	Iterations  int       `json:"iterations"`
	Failures    int       `json:"failures,omitempty"`
	LockedUntil int64     `json:"locked_until,omitempty"`
	TOTP        []byte    `json:"totp,omitempty"`
	TOTPStep    uint64    `json:"totp_step,omitempty"` // last step used
	Created     time.Time `json:"created"`
}

func userKey(name string) string { return "u/" + name }

func (s *Store) derive(password string, salt []byte, iterations int) ([]byte, error) {
	s.hashing <- struct{}{}
	defer func() { <-s.hashing }()
	return pbkdf2.Key(sha256.New, password, salt, iterations, 32)
}

func (s *Store) setPassword(r *userRecord, password string) error {
	if len(password) < 8 {
		return errors.New("auth: a password needs at least 8 characters")
	}
	r.Salt = make([]byte, 16)
	if _, err := rand.Read(r.Salt); err != nil {
		return err
	}
	var err error
	r.Iterations = s.opts.Iterations
	r.Hash, err = s.derive(password, r.Salt, r.Iterations)
	return err
}

func decodeUser(raw []byte) (*userRecord, error) {
	r := &userRecord{}
	return r, json.Unmarshal(raw, r)
}

// update changes one user's record with no other writer of it.
func (s *Store) update(name string, change func(*userRecord) error) error {
	return s.db.Update([]string{userKey(name)}, func(t *kv.Tx) error {
		raw, err := t.Get(userKey(name))
		if errors.Is(err, kv.ErrNotFound) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		r, err := decodeUser(raw)
		if err != nil {
			return err
		}
		if err := change(r); err != nil {
			return err
		}
		out, err := json.Marshal(r)
		if err != nil {
			return err
		}
		return t.Set(userKey(name), out)
	})
}

// Create adds a user.
func (s *Store) Create(name, password string, roles ...string) error {
	if name == "" || len(name) > 256 {
		return errors.New("auth: a user name has 1 to 256 bytes")
	}
	r := &userRecord{Roles: roles, Created: s.now().UTC()}
	if err := s.setPassword(r, password); err != nil {
		return err
	}
	out, err := json.Marshal(r)
	if err != nil {
		return err
	}
	done, err := s.db.SetWith(userKey(name), out, kv.SetOptions{NX: true})
	if err == nil && !done {
		return ErrExists
	}
	return err
}

// SetPassword replaces a password and clears any lockout.
func (s *Store) SetPassword(name, password string) error {
	var fresh userRecord
	if err := s.setPassword(&fresh, password); err != nil {
		return err
	}
	return s.update(name, func(r *userRecord) error {
		r.Salt, r.Hash, r.Iterations = fresh.Salt, fresh.Hash, fresh.Iterations
		r.Failures, r.LockedUntil = 0, 0
		return nil
	})
}

// SetRoles replaces a user's roles.
func (s *Store) SetRoles(name string, roles ...string) error {
	return s.update(name, func(r *userRecord) error { r.Roles = roles; return nil })
}

// SetDisabled blocks or restores a user.
func (s *Store) SetDisabled(name string, disabled bool) error {
	return s.update(name, func(r *userRecord) error { r.Disabled = disabled; return nil })
}

// Delete removes a user.
func (s *Store) Delete(name string) error {
	found, err := s.db.Delete(userKey(name))
	if err == nil && !found {
		return ErrNotFound
	}
	return err
}

// Get describes a user.
func (s *Store) Get(name string) (User, error) {
	raw, err := s.db.Get(userKey(name))
	if errors.Is(err, kv.ErrNotFound) {
		return User{}, ErrNotFound
	}
	if err != nil {
		return User{}, err
	}
	r, err := decodeUser(raw)
	if err != nil {
		return User{}, err
	}
	return User{Name: name, Roles: r.Roles, Disabled: r.Disabled, MFA: len(r.TOTP) > 0, Created: r.Created}, nil
}

// List describes all users in name order.
func (s *Store) List() ([]User, error) {
	var names []string
	if err := s.db.Scan("u/", "", func(k string, _ []byte) bool { names = append(names, k[2:]); return true }); err != nil {
		return nil, err
	}
	users := make([]User, 0, len(names))
	for _, n := range names {
		u, err := s.Get(n)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		users = append(users, u)
	}
	return users, nil
}

// EnrollTOTP turns on the second factor and returns the secret and the URI an
// authenticator app reads. The caller shows them once.
func (s *Store) EnrollTOTP(name, issuer string) (secret, uri string, err error) {
	key := make([]byte, 20)
	if _, err := rand.Read(key); err != nil {
		return "", "", err
	}
	if err := s.update(name, func(r *userRecord) error {
		r.TOTP, r.TOTPStep = key, 0
		return nil
	}); err != nil {
		return "", "", err
	}
	secret = EncodeSecret(key)
	return secret, TOTPURI(issuer, name, key), nil
}

// DisableTOTP turns the second factor off.
func (s *Store) DisableTOTP(name string) error {
	return s.update(name, func(r *userRecord) error { r.TOTP, r.TOTPStep = nil, 0; return nil })
}

// Authenticate checks a password, and a TOTP code for users who have one.
// Each code is accepted once. Wrong passwords and codes count towards a
// lockout; every refusal is ErrUnauthenticated.
func (s *Store) Authenticate(name, password, code string) (Principal, error) {
	raw, err := s.db.Get(userKey(name))
	if errors.Is(err, kv.ErrNotFound) {
		// Spend the same time as for a user that exists.
		_, _ = s.derive(password, make([]byte, 16), s.opts.Iterations)
		return Principal{}, ErrUnauthenticated
	}
	if err != nil {
		return Principal{}, err
	}
	seen, err := decodeUser(raw)
	if err != nil {
		return Principal{}, err
	}
	hash, err := s.derive(password, seen.Salt, seen.Iterations)
	if err != nil {
		return Principal{}, err
	}
	var result error
	var p Principal
	err = s.update(name, func(r *userRecord) error {
		now := s.now()
		switch {
		case r.Disabled || r.LockedUntil > now.UnixNano():
			result = ErrUnauthenticated
			return nil
		// The password may have changed while the hash was computed.
		case !slices.Equal(r.Salt, seen.Salt) || subtle.ConstantTimeCompare(hash, r.Hash) != 1:
			result = ErrUnauthenticated
		case len(r.TOTP) > 0 && code == "":
			result = ErrCodeRequired
			return nil
		case len(r.TOTP) > 0:
			step, ok := VerifyTOTP(r.TOTP, code, now)
			if !ok || step <= r.TOTPStep {
				result = ErrUnauthenticated
			} else {
				r.TOTPStep = step
			}
		}
		if result == nil {
			r.Failures, r.LockedUntil = 0, 0
			p = Principal{ID: name, Roles: slices.Clone(r.Roles)}
			return nil
		}
		if r.Failures++; r.Failures >= s.opts.MaxFailures {
			r.Failures, r.LockedUntil = 0, now.Add(s.opts.LockFor).UnixNano()
		}
		return nil
	})
	if errors.Is(err, ErrNotFound) {
		err = ErrUnauthenticated
	}
	if err == nil {
		err = result
	}
	if err != nil {
		return Principal{}, err
	}
	return p, nil
}

// Lookup returns the principal for an already verified identity, such as the
// subject of a token; a disabled or deleted user is refused.
func (s *Store) Lookup(name string) (Principal, error) {
	u, err := s.Get(name)
	if err != nil || u.Disabled {
		return Principal{}, errors.Join(ErrUnauthenticated, err)
	}
	return Principal{ID: name, Roles: u.Roles}, nil
}

func (u User) String() string { return fmt.Sprintf("%s %v", u.Name, u.Roles) }
