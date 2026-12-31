package governance

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/oarkflow/cqlite/auth"
)

// Rule restricts actions on data by what the data is. It applies when the
// resource has at least MinLevel and one of Tags (if given) and the action
// matches; then every requirement must be met. Rules only take away: they are
// checked after the ordinary authorizer has said yes.
type Rule struct {
	Name     string   `json:"name"`
	MinLevel Level    `json:"min_level"`
	Tags     []string `json:"tags,omitempty"`
	Actions  []string `json:"actions"` // suffix "*" matches any tail

	Deny          bool     `json:"deny,omitempty"`
	RequireRoles  []string `json:"require_roles,omitempty"` // one of them
	RequireReason bool     `json:"require_reason,omitempty"`
}

func (r Rule) applies(l Labels, action string) bool {
	if l.Level < r.MinLevel {
		return false
	}
	if len(r.Tags) > 0 && !slices.ContainsFunc(r.Tags, func(t string) bool { return slices.Contains(l.Tags, t) }) {
		return false
	}
	return slices.ContainsFunc(r.Actions, func(a string) bool {
		prefix, wild := strings.CutSuffix(a, "*")
		return a == action || wild && strings.HasPrefix(action, prefix)
	})
}

// PutRule adds or replaces a rule by name.
func (s *Store) PutRule(rules ...Rule) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := slices.Clone(s.rules)
	for _, r := range rules {
		if r.Name == "" || len(r.Actions) == 0 {
			return errors.New("governance: a rule needs a name and actions")
		}
		if i := slices.IndexFunc(next, func(x Rule) bool { return x.Name == r.Name }); i >= 0 {
			next[i] = r
		} else {
			next = append(next, r)
		}
	}
	if err := s.put("rules", next); err != nil {
		return err
	}
	s.rules = next
	return nil
}

// Rules lists the rules in force.
func (s *Store) Rules() []Rule {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.rules)
}

type reasonKey struct{}

// WithReason states why the caller is doing what follows.
func WithReason(ctx context.Context, reason string) context.Context {
	return context.WithValue(ctx, reasonKey{}, reason)
}

// Check applies the rules to an action of p on a resource. An active
// break-glass grant lifts role and reason requirements, never a Deny.
func (s *Store) Check(ctx context.Context, p auth.Principal, action, resource string) error {
	labels, err := s.LabelsOf(resource)
	if err != nil {
		return errors.Join(ErrBlocked, err)
	}
	reason, _ := ctx.Value(reasonKey{}).(string)
	glass, err := s.glassOpen(p.ID, resource)
	if err != nil {
		return errors.Join(ErrBlocked, err)
	}
	for _, r := range s.Rules() {
		if !r.applies(labels, action) {
			continue
		}
		roleOK := len(r.RequireRoles) == 0 || slices.ContainsFunc(r.RequireRoles, func(x string) bool { return slices.Contains(p.Roles, x) })
		if r.Deny || !glass && (!roleOK || r.RequireReason && reason == "") {
			s.Violation(p.ID, action, resource, "rule "+r.Name)
			return fmt.Errorf("%w: rule %s", ErrBlocked, r.Name)
		}
	}
	return nil
}

type authorizer struct {
	base auth.Authorizer
	s    *Store
}

// Authorizer narrows base by the data rules, so that every server that takes an
// auth.Authorizer enforces both.
func (s *Store) Authorizer(base auth.Authorizer) auth.Authorizer { return authorizer{base, s} }

func (a authorizer) Authorize(ctx context.Context, p auth.Principal, action, resource string) error {
	if err := a.base.Authorize(ctx, p, action, resource); err != nil {
		return err
	}
	if err := a.s.Check(ctx, p, action, resource); err != nil {
		return errors.Join(auth.ErrDenied, err)
	}
	return nil
}

//go:embed packs/*.json
var packs embed.FS

// ImportPack adds the starter rules of "gdpr", "hipaa" or "pci". They are a
// starting point to review, not a certification.
func (s *Store) ImportPack(name string) error {
	raw, err := packs.ReadFile("packs/" + name + ".json")
	if err != nil {
		return fmt.Errorf("%w: rule pack %q", ErrNotFound, name)
	}
	var rules []Rule
	if err := json.Unmarshal(raw, &rules); err != nil {
		return err
	}
	return s.PutRule(rules...)
}
