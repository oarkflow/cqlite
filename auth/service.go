package auth

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/auditlog"
	"github.com/oarkflow/cqlite/kv"
)

// Service is the identity layer a server opens: users and policies, tokens and
// the audit log of what was tried.
type Service struct {
	Users    *Store
	Keys     *Keyring
	Log      *auditlog.Log
	TokenTTL time.Duration // default one hour

	db *kv.DB
}

// ServiceOptions configure Open.
type ServiceOptions struct {
	Users UserOptions
	// TokenSecret signs login tokens (at least 32 bytes). Without one a
	// random key is made, and tokens do not outlive the process.
	TokenSecret []byte
	// AuditKey makes the audit chain an HMAC chain.
	AuditKey []byte
}

// OpenService keeps users in dir/users and the audit log in dir/audit.
func OpenService(dir string, opts ServiceOptions) (*Service, error) {
	db, err := kv.Open(filepath.Join(dir, "users"), kv.Options{})
	if err != nil {
		return nil, err
	}
	s := &Service{db: db, Keys: NewKeyring(), TokenTTL: time.Hour}
	s.Keys.Issuer = "cqlite"
	secret := opts.TokenSecret
	if len(secret) == 0 {
		secret = make([]byte, 32)
		randomFill(secret)
	}
	if err = s.Keys.AddHMAC("k1", secret); err == nil {
		s.Users, err = NewStore(db, opts.Users)
	}
	if err == nil {
		s.Log, err = auditlog.Open(filepath.Join(dir, "audit"), auditlog.Options{Key: opts.AuditKey})
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

// Close closes both stores.
func (s *Service) Close() error { return errors.Join(s.Log.Close(), s.db.Close()) }

// Record appends an audit event; a failure to record is returned.
func (s *Service) Record(actor, action, resource, outcome string, detail map[string]string) error {
	if actor == "" {
		actor = "anonymous"
	}
	_, err := s.Log.Append(auditlog.Event{Actor: actor, Action: action, Resource: resource, Outcome: outcome, Detail: detail})
	return err
}

// Login checks credentials and returns a token. Both outcomes are recorded.
func (s *Service) Login(user, password, code, from string) (string, Principal, error) {
	detail := map[string]string{"from": from}
	p, err := s.Users.Authenticate(user, password, code)
	if err != nil {
		if errors.Is(err, ErrCodeRequired) {
			return "", Principal{}, err
		}
		return "", Principal{}, errors.Join(err, s.Record(user, "auth:login", "login", auditlog.Denied, detail))
	}
	// A login that cannot be recorded does not happen.
	if err := s.Record(p.ID, "auth:login", "login", auditlog.Allowed, detail); err != nil {
		return "", Principal{}, err
	}
	token, err := s.Keys.Issue(p, s.TokenTTL)
	return token, p, err
}

// Token returns the principal of a token whose user still exists and is
// enabled, with the roles the user has now.
func (s *Service) Token(token string) (Principal, error) {
	c, err := s.Keys.Verify(token)
	if err != nil {
		return Principal{}, err
	}
	return s.Users.Lookup(c.Subject)
}

// Request returns the principal of a request's bearer token.
func (s *Service) Request(r *http.Request) (Principal, error) {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return Principal{}, ErrUnauthenticated
	}
	return s.Token(token)
}

// Authorize implements Authorizer and records the decision.
func (s *Service) Authorize(ctx context.Context, p Principal, action, resource string) error {
	err := s.Users.Authorize(ctx, p, action, resource)
	outcome := auditlog.Allowed
	if err != nil {
		outcome = auditlog.Denied
	}
	if rerr := s.Record(p.ID, action, resource, outcome, nil); rerr != nil {
		return errors.Join(ErrDenied, rerr)
	}
	return err
}

// LoginHandler serves POST {"user","password","code"} and answers with
// {"token"}.
func (s *Service) LoginHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var in struct{ User, Password, Code string }
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<10)).Decode(&in); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		from, _, _ := net.SplitHostPort(r.RemoteAddr)
		token, _, err := s.Login(in.User, in.Password, in.Code, from)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		switch {
		case errors.Is(err, ErrCodeRequired):
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "code_required"})
		case errors.Is(err, ErrUnauthenticated):
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid_credentials"})
		case err != nil:
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "internal"})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"token": token, "expires_in": int(s.TokenTTL.Seconds())})
		}
	})
}
