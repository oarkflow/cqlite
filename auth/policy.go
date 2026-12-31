package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
)

// Effect of a statement.
type Effect string

const (
	Allow Effect = "allow"
	Deny  Effect = "deny"
)

// Statement allows or denies actions on resources. In both lists "*" matches
// any run of characters and "?" one; "kv:*" is every KV action.
type Statement struct {
	Effect    Effect   `json:"effect"`
	Actions   []string `json:"actions"`
	Resources []string `json:"resources"`
}

// Policy is a named list of statements.
type Policy struct {
	Name       string      `json:"name"`
	Statements []Statement `json:"statements"`
}

// match reports whether pattern matches all of s. It runs in O(len*len) at
// worst, whatever the pattern.
func match(pattern, s string) bool {
	p, i, star, from := 0, 0, -1, 0
	for i < len(s) {
		switch {
		case p < len(pattern) && pattern[p] == '*':
			star, from = p, i
			p++
		case p < len(pattern) && (pattern[p] == '?' || pattern[p] == s[i]):
			p++
			i++
		case star >= 0:
			from++
			p, i = star+1, from
		default:
			return false
		}
	}
	for p < len(pattern) && pattern[p] == '*' {
		p++
	}
	return p == len(pattern)
}

func (st Statement) covers(action, resource string) bool {
	has := func(list []string, v string) bool {
		return slices.ContainsFunc(list, func(p string) bool { return match(p, v) })
	}
	return has(st.Actions, action) && has(st.Resources, resource)
}

// Evaluate applies policies: any matching deny wins, otherwise a matching
// allow, otherwise the answer is no.
func Evaluate(policies []Policy, action, resource string) bool {
	allowed := false
	for _, p := range policies {
		for _, st := range p.Statements {
			if st.covers(action, resource) {
				if st.Effect == Deny {
					return false
				}
				allowed = allowed || st.Effect == Allow
			}
		}
	}
	return allowed
}

// Subjects that policies are attached to.
func UserSubject(name string) string { return "user:" + name }
func RoleSubject(name string) string { return "role:" + name }

func (s *Store) loadPolicies() error {
	policies, attached := map[string]Policy{}, map[string][]string{}
	var failed error
	err := s.db.Scan("p/", "", func(k string, v []byte) bool {
		var p Policy
		failed = json.Unmarshal(v, &p)
		policies[k[2:]] = p
		return failed == nil
	})
	err = errors.Join(err, failed)
	if err == nil {
		err = s.db.Scan("a/", "", func(k string, v []byte) bool {
			var names []string
			failed = json.Unmarshal(v, &names)
			attached[k[2:]] = names
			return failed == nil
		})
		err = errors.Join(err, failed)
	}
	if err != nil {
		return fmt.Errorf("auth: load policies: %w", err)
	}
	s.mu.Lock()
	s.policies, s.attached = policies, attached
	s.mu.Unlock()
	return nil
}

// PutPolicy adds or replaces a policy.
func (s *Store) PutPolicy(p Policy) error {
	if p.Name == "" {
		return errors.New("auth: a policy needs a name")
	}
	for _, st := range p.Statements {
		if st.Effect != Allow && st.Effect != Deny {
			return fmt.Errorf("auth: policy %s: effect must be allow or deny", p.Name)
		}
		if len(st.Actions) == 0 || len(st.Resources) == 0 {
			return fmt.Errorf("auth: policy %s: a statement needs actions and resources", p.Name)
		}
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.db.Set("p/"+p.Name, raw); err != nil {
		return err
	}
	s.policies[p.Name] = p
	return nil
}

// DeletePolicy removes a policy; attachments to it then have no effect.
func (s *Store) DeletePolicy(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	found, err := s.db.Delete("p/" + name)
	if err == nil && !found {
		return ErrNotFound
	}
	if err == nil {
		delete(s.policies, name)
	}
	return err
}

// Policies returns all policies in name order.
func (s *Store) Policies() []Policy {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []Policy
	for _, name := range slices.Sorted(maps.Keys(s.policies)) {
		out = append(out, s.policies[name])
	}
	return out
}

func (s *Store) setAttached(subject string, change func([]string) []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	names := change(slices.Clone(s.attached[subject]))
	raw, err := json.Marshal(names)
	if err != nil {
		return err
	}
	if len(names) == 0 {
		_, err = s.db.Delete("a/" + subject)
	} else {
		err = s.db.Set("a/"+subject, raw)
	}
	if err == nil {
		s.attached[subject] = names
	}
	return err
}

// Attach gives a subject (UserSubject or RoleSubject) a policy.
func (s *Store) Attach(subject, policy string) error {
	s.mu.RLock()
	_, ok := s.policies[policy]
	s.mu.RUnlock()
	if !ok {
		return ErrNotFound
	}
	return s.setAttached(subject, func(names []string) []string {
		if !slices.Contains(names, policy) {
			names = append(names, policy)
		}
		return names
	})
}

// Detach takes a policy from a subject.
func (s *Store) Detach(subject, policy string) error {
	return s.setAttached(subject, func(names []string) []string {
		return slices.DeleteFunc(names, func(n string) bool { return n == policy })
	})
}

// Authorize implements Authorizer from the policies of the principal and of
// its roles.
func (s *Store) Authorize(_ context.Context, p Principal, action, resource string) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var apply []Policy
	add := func(subject string) {
		for _, name := range s.attached[subject] {
			if policy, ok := s.policies[name]; ok {
				apply = append(apply, policy)
			}
		}
	}
	add(UserSubject(p.ID))
	for _, r := range p.Roles {
		add(RoleSubject(r))
	}
	if p.ID != "" && Evaluate(apply, action, resource) {
		return nil
	}
	return fmt.Errorf("%w: %s may not %s %s", ErrDenied, p.ID, action, resource)
}

var _ Authorizer = (*Store)(nil)
