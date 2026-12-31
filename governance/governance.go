// Package governance holds what an organization has decided about its data —
// how sensitive it is, who may use it for what, where it may live, how long it
// is kept — and enforces those decisions.
//
// It helps with controls that laws ask for. Using it does not make a
// deployment compliant.
//
// Resources are slash-separated paths, such as "sql/patients/diagnosis",
// "s3/records/2024/x.pdf" or "kv/session/ann". Labels on a path cover
// everything below it.
package governance

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/oarkflow/cqlite/kv"
)

// Level of sensitivity; higher is more sensitive.
type Level int

const (
	Public Level = iota
	Internal
	Confidential
	Restricted
)

var levelNames = []string{"public", "internal", "confidential", "restricted"}

func (l Level) String() string {
	if l < 0 || int(l) >= len(levelNames) {
		return "unknown"
	}
	return levelNames[l]
}

// MarshalText writes the level's name.
func (l Level) MarshalText() ([]byte, error) { return []byte(l.String()), nil }

// UnmarshalText reads a level's name.
func (l *Level) UnmarshalText(b []byte) error {
	i := slices.Index(levelNames, strings.ToLower(string(b)))
	if i < 0 {
		return fmt.Errorf("governance: unknown level %q", b)
	}
	*l = Level(i)
	return nil
}

var (
	ErrBlocked   = errors.New("governance: not permitted")
	ErrNoConsent = errors.New("governance: no consent")
	ErrResidency = errors.New("governance: data may not be kept in this region")
	ErrHeld      = errors.New("governance: under legal hold")
	ErrNotFound  = errors.New("governance: not found")
)

// Labels describe a resource.
type Labels struct {
	Level   Level    `json:"level"`
	Tags    []string `json:"tags,omitempty"`
	Regions []string `json:"regions,omitempty"` // where it may live; empty = anywhere
}

// Store keeps the decisions in a kv store of its own.
type Store struct {
	db  *kv.DB
	now func() time.Time

	mu    sync.RWMutex
	rules []Rule

	alertMu   sync.Mutex
	alert     func(Violation)
	alertGap  time.Duration
	lastAlert map[string]time.Time
}

// New returns the governance data held in db.
func New(db *kv.DB) (*Store, error) {
	s := &Store{db: db, now: time.Now, alertGap: time.Minute, lastAlert: map[string]time.Time{}}
	raw, err := db.Get("rules")
	if errors.Is(err, kv.ErrNotFound) {
		return s, nil
	}
	if err == nil {
		err = json.Unmarshal(raw, &s.rules)
	}
	return s, err
}

func (s *Store) put(key string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return s.db.Set(key, raw)
}

func (s *Store) get(key string, v any) (bool, error) {
	raw, err := s.db.Get(key)
	if errors.Is(err, kv.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, json.Unmarshal(raw, v)
}

// each decodes every record under prefix.
func each[T any](s *Store, prefix string, fn func(key string, v T) bool) error {
	var failed error
	err := s.db.Scan(prefix, "", func(k string, raw []byte) bool {
		var v T
		if failed = json.Unmarshal(raw, &v); failed != nil {
			return false
		}
		return fn(k[len(prefix):], v)
	})
	return errors.Join(err, failed)
}

// ancestors are a resource and each path above it, outermost first.
func ancestors(resource string) []string {
	var out []string
	for i, c := range resource {
		if c == '/' && i > 0 {
			out = append(out, resource[:i])
		}
	}
	return append(out, resource)
}

func union(a, b []string) []string {
	for _, v := range b {
		if !slices.Contains(a, v) {
			a = append(a, v)
		}
	}
	return a
}

// ---- classification ----

// Label sets the labels of a resource and everything below it.
func (s *Store) Label(resource string, l Labels) error {
	if resource == "" {
		return errors.New("governance: labels need a resource")
	}
	return s.put("label/"+resource, l)
}

// LabelsOf combines the labels along a resource's path: the highest level, all
// tags, and only the regions every labelled ancestor allows.
func (s *Store) LabelsOf(resource string) (Labels, error) {
	var out Labels
	restricted := false
	for _, p := range ancestors(resource) {
		var l Labels
		ok, err := s.get("label/"+p, &l)
		if err != nil {
			return Labels{}, err
		}
		if !ok {
			continue
		}
		out.Level = max(out.Level, l.Level)
		out.Tags = union(out.Tags, l.Tags)
		if len(l.Regions) > 0 {
			if !restricted {
				out.Regions, restricted = slices.Clone(l.Regions), true
			} else {
				out.Regions = slices.DeleteFunc(out.Regions, func(r string) bool { return !slices.Contains(l.Regions, r) })
			}
		}
	}
	if restricted && len(out.Regions) == 0 {
		out.Regions = []string{"nowhere"} // the constraints contradict each other
	}
	return out, nil
}

// Classify detects personal data in samples of a resource and raises its labels
// accordingly, never lowering them.
func (s *Store) Classify(resource string, samples ...string) (Labels, error) {
	var own Labels
	if _, err := s.get("label/"+resource, &own); err != nil {
		return own, err
	}
	for _, sample := range samples {
		for _, f := range Detect(sample) {
			own.Tags = union(own.Tags, []string{"pii", "pii:" + f.Kind})
			own.Level = max(own.Level, levelOf(f.Kind))
		}
	}
	return own, s.Label(resource, own)
}

// CheckResidency refuses keeping a resource in a region its labels exclude.
func (s *Store) CheckResidency(resource, region string) error {
	l, err := s.LabelsOf(resource)
	if err != nil {
		return err
	}
	if len(l.Regions) > 0 && !slices.Contains(l.Regions, region) {
		s.Violation("system", "residency", resource, "region "+region)
		return fmt.Errorf("%w: %s in %s", ErrResidency, resource, region)
	}
	return nil
}
