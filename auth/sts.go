package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/oarkflow/cqlite/kv"
)

// MaxSession bounds the life of temporary credentials.
const MaxSession = 12 * time.Hour

// Session is what temporary credentials stand for: a role taken on for a while,
// optionally narrowed further by a policy of its own.
type Session struct {
	User    string    `json:"user"`
	Role    string    `json:"role"`
	Scope   *Policy   `json:"scope,omitempty"`
	Expires time.Time `json:"expires"`
}

func sessionKey(token string) string {
	sum := sha256.Sum256([]byte(token))
	return "t/" + hex.EncodeToString(sum[:])
}

// AllowAssume says who may take on a role: the users and the roles listed.
func (s *Store) AllowAssume(role string, subjects ...string) error {
	raw, err := json.Marshal(subjects)
	if err != nil {
		return err
	}
	return s.db.Set("r/"+role, raw)
}

// AssumeRole issues a temporary token for a role the principal may take on. The
// token is stored only as a digest.
func (s *Store) AssumeRole(p Principal, role string, ttl time.Duration, scope *Policy) (string, error) {
	if ttl <= 0 || ttl > MaxSession {
		return "", fmt.Errorf("auth: a session lasts up to %v", MaxSession)
	}
	raw, err := s.db.Get("r/" + role)
	if errors.Is(err, kv.ErrNotFound) {
		return "", ErrDenied
	}
	if err != nil {
		return "", err
	}
	var trusted []string
	if err := json.Unmarshal(raw, &trusted); err != nil {
		return "", err
	}
	may := slices.Contains(trusted, UserSubject(p.ID)) ||
		slices.ContainsFunc(p.Roles, func(r string) bool { return slices.Contains(trusted, RoleSubject(r)) })
	if !may {
		return "", ErrDenied
	}
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	token := "sts_" + b64.EncodeToString(b)
	out, err := json.Marshal(Session{User: p.ID, Role: role, Scope: scope, Expires: s.now().Add(ttl)})
	if err != nil {
		return "", err
	}
	_, err = s.db.SetWith(sessionKey(token), out, kv.SetOptions{TTL: ttl})
	return token, err
}

// Session returns what a temporary token stands for. It ends when the token
// expires, is revoked, or the user behind it is disabled or deleted.
func (s *Store) Session(token string) (Session, error) {
	raw, err := s.db.Get(sessionKey(token))
	if errors.Is(err, kv.ErrNotFound) {
		return Session{}, ErrUnauthenticated
	}
	if err != nil {
		return Session{}, err
	}
	var se Session
	if err := json.Unmarshal(raw, &se); err != nil {
		return Session{}, err
	}
	if _, err := s.Lookup(se.User); err != nil || !s.now().Before(se.Expires) {
		return Session{}, ErrUnauthenticated
	}
	return se, nil
}

// Revoke ends a temporary token now.
func (s *Store) Revoke(token string) error {
	_, err := s.db.Delete(sessionKey(token))
	return err
}

// AuthorizeSession allows what the assumed role allows and, with a scope, only
// what the scope allows too. The user's own permissions do not carry over.
func (s *Store) AuthorizeSession(ctx context.Context, se Session, action, resource string) error {
	if se.Scope != nil && !Evaluate([]Policy{*se.Scope}, action, resource) {
		return fmt.Errorf("%w: outside the session's scope", ErrDenied)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	var apply []Policy
	for _, name := range s.attached[RoleSubject(se.Role)] {
		if p, ok := s.policies[name]; ok {
			apply = append(apply, p)
		}
	}
	if Evaluate(apply, action, resource) {
		return nil
	}
	return fmt.Errorf("%w: role %s may not %s %s", ErrDenied, se.Role, action, resource)
}

// ---- segregation of duties and access review ----

// Conflict names two roles no one person may hold together.
type Conflict struct{ A, B string }

// Review is what one account can do, for a periodic look at access.
type Review struct {
	User     User
	Policies []string // attached directly or through roles
	// Conflicts are the forbidden role pairs the account holds.
	Conflicts []Conflict
	// SecondFactorMissing marks accounts with policies and no TOTP.
	SecondFactorMissing bool
}

// AccessReview reports every account against the forbidden role pairs.
func (s *Store) AccessReview(forbidden ...Conflict) ([]Review, error) {
	users, err := s.List()
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []Review
	for _, u := range users {
		r := Review{User: u, Policies: slices.Clone(s.attached[UserSubject(u.Name)])}
		for _, role := range u.Roles {
			r.Policies = append(r.Policies, s.attached[RoleSubject(role)]...)
		}
		slices.Sort(r.Policies)
		r.Policies = slices.Compact(r.Policies)
		for _, c := range forbidden {
			if slices.Contains(u.Roles, c.A) && slices.Contains(u.Roles, c.B) {
				r.Conflicts = append(r.Conflicts, c)
			}
		}
		r.SecondFactorMissing = !u.MFA && !u.Disabled && len(r.Policies) > 0
		out = append(out, r)
	}
	return out, nil
}
