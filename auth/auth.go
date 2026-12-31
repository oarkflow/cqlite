// Package auth provides the identity layer shared by the servers: principals,
// a user store with hashed passwords and lockout, TOTP second factors, signed
// tokens (JWT) and allow/deny policies.
//
// Nothing has a default secret or a default permission: a store with no users
// authenticates no one, and an action no policy allows is denied.
package auth

import (
	"context"
	"errors"
)

var (
	// ErrUnauthenticated covers every failed login, so that a caller cannot
	// tell an unknown name from a wrong password, a disabled or a locked user.
	ErrUnauthenticated = errors.New("auth: invalid credentials")
	// ErrCodeRequired reports a correct password for a user with TOTP on,
	// given without a code.
	ErrCodeRequired = errors.New("auth: a one-time code is required")
	ErrDenied       = errors.New("auth: permission denied")
	ErrExists       = errors.New("auth: already exists")
	ErrNotFound     = errors.New("auth: not found")
)

// Principal is who is acting.
type Principal struct {
	ID    string   // user name, or a service's identifier
	Roles []string // names that policies may be attached to
}

type principalKey struct{}

// WithPrincipal returns a context that carries p.
func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// FromContext returns the principal a context carries.
func FromContext(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(Principal)
	return p, ok
}

// Authorizer decides whether a principal may do an action on a resource. It
// returns nil or an error that wraps ErrDenied.
type Authorizer interface {
	Authorize(ctx context.Context, p Principal, action, resource string) error
}
