package governance

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/keys"
)

// ---- legal hold and retention ----

// Hold stops anything below Resource being removed until released.
type Hold struct {
	Resource, Reason string
	Since            time.Time
}

// PlaceHold starts a hold.
func (s *Store) PlaceHold(resource, reason string) error {
	if resource == "" || reason == "" {
		return errors.New("governance: a hold needs a resource and a reason")
	}
	return s.put("hold/"+resource, Hold{resource, reason, s.now()})
}

// ReleaseHold ends one.
func (s *Store) ReleaseHold(resource string) error {
	found, err := s.db.Delete("hold/" + resource)
	if err == nil && !found {
		return ErrNotFound
	}
	return err
}

// Holds lists the holds in force.
func (s *Store) Holds() ([]Hold, error) {
	var out []Hold
	err := each(s, "hold/", func(_ string, h Hold) bool { out = append(out, h); return true })
	return out, err
}

// Held reports a hold on a resource, above it, or on anything below it.
func (s *Store) Held(resource string) error {
	holds, err := s.Holds()
	if err != nil {
		return err
	}
	for _, h := range holds {
		if h.Resource == resource || strings.HasPrefix(resource, h.Resource+"/") || strings.HasPrefix(h.Resource, resource+"/") {
			return fmt.Errorf("%w: %s (%s)", ErrHeld, h.Resource, h.Reason)
		}
	}
	return nil
}

// Schedule disposes of what is older than After below Prefix.
type Schedule struct {
	Name, Prefix string
	After        time.Duration
	Archive      bool // archive instead of delete
}

// PutSchedule adds or replaces a schedule.
func (s *Store) PutSchedule(sc Schedule) error {
	if sc.Name == "" || sc.Prefix == "" || sc.After <= 0 {
		return errors.New("governance: a schedule needs a name, a prefix and a positive age")
	}
	return s.put("schedule/"+sc.Name, sc)
}

// Schedules lists them.
func (s *Store) Schedules() ([]Schedule, error) {
	var out []Schedule
	err := each(s, "schedule/", func(_ string, sc Schedule) bool { out = append(out, sc); return true })
	return out, err
}

// Item is one thing a source holds.
type Item struct {
	Resource string
	Created  time.Time
}

// Source is a place schedules act on. Dispose with archive set must keep a copy.
type Source interface {
	Items(ctx context.Context, prefix string) ([]Item, error)
	Dispose(ctx context.Context, item Item, archive bool) error
}

// Disposal is what one run did.
type Disposal struct {
	Removed, Archived []string
	Held              []string
	Failed            map[string]error
}

// Run applies every schedule to a source. Held items are left and reported.
func (s *Store) Run(ctx context.Context, src Source) (Disposal, error) {
	out := Disposal{Failed: map[string]error{}}
	schedules, err := s.Schedules()
	if err != nil {
		return out, err
	}
	for _, sc := range schedules {
		items, err := src.Items(ctx, sc.Prefix)
		if err != nil {
			return out, fmt.Errorf("governance: schedule %s: %w", sc.Name, err)
		}
		for _, it := range items {
			if s.now().Sub(it.Created) < sc.After {
				continue
			}
			if err := s.Held(it.Resource); err != nil {
				out.Held = append(out.Held, it.Resource)
				continue
			}
			if err := src.Dispose(ctx, it, sc.Archive); err != nil {
				out.Failed[it.Resource] = err
			} else if sc.Archive {
				out.Archived = append(out.Archived, it.Resource)
			} else {
				out.Removed = append(out.Removed, it.Resource)
			}
		}
	}
	return out, ctx.Err()
}

// ---- data subjects ----

// Vault encrypts each data subject's personal data under that subject's own
// key. Destroying the key makes every copy unreadable — in history, branches,
// indexes, logs and backups alike — which deleting rows cannot do.
//
// It covers what was written through Seal. Plaintext written elsewhere, and
// copies of values derived from it, are not reached.
type Vault struct{ Ring *keys.Ring }

func subjectKey(subject string) string {
	sum := sha256.Sum256([]byte(subject))
	return "subject/" + hex.EncodeToString(sum[:16])
}

// Seal encrypts a subject's value; field (a column, say) must be given again to
// Open.
func (v Vault) Seal(subject, field string, plain []byte) ([]byte, error) {
	name := subjectKey(subject)
	sealed, err := v.Ring.Seal(name, plain, []byte(field))
	if errors.Is(err, keys.ErrNoKey) {
		if _, err = v.Ring.Rotate(name); err == nil {
			sealed, err = v.Ring.Seal(name, plain, []byte(field))
		}
	}
	return sealed, err
}

// Open decrypts it; after erasure it returns keys.ErrNoKey.
func (v Vault) Open(subject, field string, sealed []byte) ([]byte, error) {
	return v.Ring.Unseal(subjectKey(subject), sealed, []byte(field))
}

// Eraser removes or anonymizes a subject in one store and reports how much.
type Eraser struct {
	Name  string
	Erase func(ctx context.Context, subject string) (int, error)
}

// Certificate is the record of an erasure. It names the subject by digest so
// that the certificate is not itself personal data in plain form.
type Certificate struct {
	ID, Subject  string
	At           time.Time
	Removed      map[string]int
	KeyDestroyed bool
	Complete     bool
}

// Erase refuses for a held subject (resource "subject/<id>"), runs every
// eraser, then destroys the subject's key. If an eraser fails the key is kept,
// the certificate is marked incomplete and the call can be repeated.
func (s *Store) Erase(ctx context.Context, subject string, vault *Vault, erasers ...Eraser) (Certificate, error) {
	if err := s.Held("subject/" + subject); err != nil {
		return Certificate{}, err
	}
	sum := sha256.Sum256([]byte(subject))
	c := Certificate{ID: s.id(), Subject: hex.EncodeToString(sum[:]), At: s.now(), Removed: map[string]int{}}
	var errs []error
	for _, e := range erasers {
		n, err := e.Erase(ctx, subject)
		c.Removed[e.Name] = n
		if err != nil {
			errs = append(errs, fmt.Errorf("governance: erase %s: %w", e.Name, err))
		}
	}
	if vault != nil && len(errs) == 0 {
		switch err := vault.Ring.Destroy(subjectKey(subject)); {
		case err == nil:
			c.KeyDestroyed = true
		case !errors.Is(err, keys.ErrNoKey):
			errs = append(errs, err)
		}
	}
	if len(errs) == 0 {
		consents, err := s.Consents(subject)
		errs = append(errs, err)
		for _, consent := range consents {
			_, err := s.db.Delete(consentKey(subject, consent.Purpose))
			errs = append(errs, err)
		}
	}
	err := errors.Join(errs...)
	c.Complete = err == nil
	return c, errors.Join(err, s.put("erasure/"+c.ID, c))
}
