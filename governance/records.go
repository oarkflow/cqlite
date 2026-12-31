package governance

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// id is time-ordered, so records scan oldest first.
func (s *Store) id() string {
	var b [6]byte
	rand.Read(b[:])
	return fmt.Sprintf("%016x-%s", s.now().UnixNano(), hex.EncodeToString(b[:]))
}

// ---- consent ----

// Consent is a subject's agreement to one purpose.
type Consent struct {
	Subject, Purpose string
	Source           string    `json:",omitempty"` // how it was obtained
	Granted          time.Time `json:",omitzero"`
	Expires          time.Time `json:",omitzero"`
	Withdrawn        time.Time `json:",omitzero"`
}

func consentKey(subject, purpose string) string { return "consent/" + subject + "\x00" + purpose }

// Grant records consent; expires may be zero.
func (s *Store) Grant(subject, purpose, source string, expires time.Time) error {
	if subject == "" || purpose == "" {
		return errors.New("governance: consent needs a subject and a purpose")
	}
	return s.put(consentKey(subject, purpose), Consent{Subject: subject, Purpose: purpose, Source: source, Granted: s.now(), Expires: expires})
}

// Withdraw ends a consent, keeping the record of it.
func (s *Store) Withdraw(subject, purpose string) error {
	var c Consent
	ok, err := s.get(consentKey(subject, purpose), &c)
	if err != nil || !ok {
		return errors.Join(ErrNoConsent, err)
	}
	c.Withdrawn = s.now()
	return s.put(consentKey(subject, purpose), c)
}

// Require returns nil only while the subject's consent to purpose is in force.
func (s *Store) Require(subject, purpose string) error {
	var c Consent
	ok, err := s.get(consentKey(subject, purpose), &c)
	if err != nil {
		return err
	}
	if !ok || !c.Withdrawn.IsZero() || !c.Expires.IsZero() && !s.now().Before(c.Expires) {
		return fmt.Errorf("%w: %s for %s", ErrNoConsent, subject, purpose)
	}
	return nil
}

// Consents lists a subject's records.
func (s *Store) Consents(subject string) ([]Consent, error) {
	var out []Consent
	err := each(s, "consent/"+subject+"\x00", func(_ string, c Consent) bool { out = append(out, c); return true })
	return out, err
}

// ---- violations ----

// Violation is a refused or broken rule.
type Violation struct {
	At       time.Time
	Actor    string
	Action   string
	Resource string
	Why      string
}

// OnViolation calls fn for violations, at most once per gap for the same actor
// and rule, so that a retry loop cannot flood whoever is alerted. fn runs on
// its own goroutine; post it to a webhook there.
func (s *Store) OnViolation(gap time.Duration, fn func(Violation)) {
	s.alertMu.Lock()
	defer s.alertMu.Unlock()
	s.alertGap, s.alert = gap, fn
}

// Violation records one.
func (s *Store) Violation(actor, action, resource, why string) {
	v := Violation{At: s.now(), Actor: actor, Action: action, Resource: resource, Why: why}
	_ = s.put("violation/"+s.id(), v)
	s.alertMu.Lock()
	defer s.alertMu.Unlock()
	key := actor + "\x00" + why
	if s.alert != nil && s.now().Sub(s.lastAlert[key]) >= s.alertGap {
		if len(s.lastAlert) > 10_000 {
			clear(s.lastAlert)
		}
		s.lastAlert[key] = s.now()
		go s.alert(v)
	}
}

// Violations returns those since a time, oldest first.
func (s *Store) Violations(since time.Time) ([]Violation, error) {
	var out []Violation
	err := each(s, "violation/", func(_ string, v Violation) bool {
		if !v.At.Before(since) {
			out = append(out, v)
		}
		return true
	})
	return out, err
}

// ---- lineage ----

// Step says that an output was made from inputs by an operation.
type Step struct {
	Output    string
	Inputs    []string
	Operation string
	At        time.Time
}

// Derived records a lineage step.
func (s *Store) Derived(output, operation string, inputs ...string) error {
	if output == "" || len(inputs) == 0 {
		return errors.New("governance: lineage needs an output and inputs")
	}
	return s.put("lineage/"+output+"\x00"+s.id(), Step{Output: output, Inputs: inputs, Operation: operation, At: s.now()})
}

// Lineage returns every step that led to a resource.
func (s *Store) Lineage(resource string) ([]Step, error) {
	var out []Step
	seen := map[string]bool{}
	for queue := []string{resource}; len(queue) > 0; queue = queue[1:] {
		if seen[queue[0]] {
			continue
		}
		seen[queue[0]] = true
		err := each(s, "lineage/"+queue[0]+"\x00", func(_ string, st Step) bool {
			out = append(out, st)
			queue = append(queue, st.Inputs...)
			return true
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// ---- breaches ----

// NotifyWithin is how long GDPR article 33 allows to tell the authority.
const NotifyWithin = 72 * time.Hour

// Breach is a personal data incident.
type Breach struct {
	ID, Description string
	Subjects        int
	Discovered      time.Time
	Deadline        time.Time
	Notified        time.Time `json:",omitzero"`
}

// Overdue reports a breach not notified in time.
func (b Breach) Overdue(now time.Time) bool {
	if b.Notified.IsZero() {
		return now.After(b.Deadline)
	}
	return b.Notified.After(b.Deadline)
}

// ReportBreach opens a record with its notification deadline.
func (s *Store) ReportBreach(description string, subjects int, discovered time.Time) (Breach, error) {
	b := Breach{ID: s.id(), Description: description, Subjects: subjects, Discovered: discovered, Deadline: discovered.Add(NotifyWithin)}
	return b, s.put("breach/"+b.ID, b)
}

// MarkNotified records when the authority was told.
func (s *Store) MarkNotified(id string, at time.Time) error {
	var b Breach
	ok, err := s.get("breach/"+id, &b)
	if err != nil || !ok {
		return errors.Join(ErrNotFound, err)
	}
	b.Notified = at
	return s.put("breach/"+id, b)
}

// Breaches lists the records.
func (s *Store) Breaches() ([]Breach, error) {
	var out []Breach
	err := each(s, "breach/", func(_ string, b Breach) bool { out = append(out, b); return true })
	return out, err
}

// ---- break-glass ----

// Glass is emergency access, asked for with a reason by one person and approved
// by another, for a short time.
type Glass struct {
	ID, Actor, Resource, Reason, Approver string
	For                                   time.Duration
	Until                                 time.Time // zero until approved
}

// RequestBreakGlass asks for emergency access below a resource for up to four
// hours. Nothing is granted until someone else approves.
func (s *Store) RequestBreakGlass(actor, resource, reason string, d time.Duration) (Glass, error) {
	if actor == "" || resource == "" || strings.TrimSpace(reason) == "" || d <= 0 || d > 4*time.Hour {
		return Glass{}, errors.New("governance: break-glass needs an actor, a resource, a reason and at most four hours")
	}
	g := Glass{ID: s.id(), Actor: actor, Resource: resource, Reason: reason, For: d}
	return g, s.put("glassreq/"+g.ID, g)
}

// ApproveBreakGlass grants a request. The approver must not be the requester.
// Whether the approver may approve is the caller's authorization to check. The
// grant is recorded and alerted like a violation.
func (s *Store) ApproveBreakGlass(id, approver string) (Glass, error) {
	var g Glass
	ok, err := s.get("glassreq/"+id, &g)
	if err != nil || !ok {
		return Glass{}, errors.Join(ErrNotFound, err)
	}
	if approver == "" || approver == g.Actor {
		return Glass{}, fmt.Errorf("%w: break-glass needs a second person", ErrBlocked)
	}
	g.Approver, g.Until = approver, s.now().Add(g.For)
	if err := s.put("glass/"+g.Actor+"\x00"+g.Resource, g); err != nil {
		return Glass{}, err
	}
	if _, err := s.db.Delete("glassreq/" + id); err != nil {
		return Glass{}, err
	}
	s.Violation(g.Actor, "break-glass", g.Resource, g.Reason+" (approved by "+approver+")")
	return g, nil
}

func (s *Store) glassOpen(actor, resource string) (bool, error) {
	for _, p := range ancestors(resource) {
		var g Glass
		ok, err := s.get("glass/"+actor+"\x00"+p, &g)
		if err != nil {
			return false, err
		}
		if ok && s.now().Before(g.Until) {
			return true, nil
		}
	}
	return false, nil
}

// ---- report ----

// Report summarizes the state for a reviewer.
type Report struct {
	At          time.Time
	Labelled    map[string]Labels
	Rules       []Rule
	Holds       []Hold
	Schedules   []Schedule
	Breaches    []Breach
	Overdue     []string // breach ids
	Violations  int      // in the last 30 days
	BreakGlass  []Glass  // open now
	ConsentsNow int      // in force
}

// Report gathers it.
func (s *Store) Report() (Report, error) {
	now := s.now()
	r := Report{At: now, Labelled: map[string]Labels{}, Rules: s.Rules()}
	var errs []error
	errs = append(errs, each(s, "label/", func(k string, l Labels) bool { r.Labelled[k] = l; return true }))
	var err error
	r.Holds, err = s.Holds()
	errs = append(errs, err)
	r.Schedules, err = s.Schedules()
	errs = append(errs, err)
	r.Breaches, err = s.Breaches()
	errs = append(errs, err)
	for _, b := range r.Breaches {
		if b.Overdue(now) {
			r.Overdue = append(r.Overdue, b.ID)
		}
	}
	v, err := s.Violations(now.Add(-30 * 24 * time.Hour))
	errs = append(errs, err)
	r.Violations = len(v)
	errs = append(errs, each(s, "glass/", func(_ string, g Glass) bool {
		if now.Before(g.Until) {
			r.BreakGlass = append(r.BreakGlass, g)
		}
		return true
	}))
	errs = append(errs, each(s, "consent/", func(_ string, c Consent) bool {
		if c.Withdrawn.IsZero() && (c.Expires.IsZero() || now.Before(c.Expires)) {
			r.ConsentsNow++
		}
		return true
	}))
	slices.Sort(r.Overdue)
	return r, errors.Join(errs...)
}
