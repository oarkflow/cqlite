package objectstore

// Object Lock: a version under retention or legal hold cannot be destroyed,
// whichever way it is asked for (delete, overwrite, lifecycle). It is enforced
// here, below every protocol server.
//
// Retention is compared with this machine's clock. Lock records are metadata
// like any other: someone who can rewrite the files on disk can remove them.

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Retention modes.
const (
	// Governance retention can be lifted by a caller allowed to bypass it.
	Governance = "GOVERNANCE"
	// Compliance retention can be extended and nothing else, by anyone.
	Compliance = "COMPLIANCE"
)

var (
	ErrObjectLocked     = errors.New("objectstore: object version is locked")
	ErrInvalidRetention = errors.New("objectstore: invalid retention")
)

const (
	nsObjectLock    = "_objlock"    // bucket\x00key\x00version -> ObjectLock
	nsBucketDefault = "_objlockdef" // bucket -> DefaultRetention
)

// ObjectLock is what holds one version.
type ObjectLock struct {
	Mode      string    `json:"mode,omitempty"`
	Until     time.Time `json:"until,omitzero"`
	LegalHold bool      `json:"legal_hold,omitempty"`
}

// DefaultRetention is applied to new versions in a bucket.
type DefaultRetention struct {
	Mode string        `json:"mode"`
	For  time.Duration `json:"for"`
}

func (l ObjectLock) retained(now time.Time) bool { return l.Mode != "" && now.Before(l.Until) }

func lockKey(bucket, key, versionID string) string { return bucket + "\x00" + key + "\x00" + versionID }

// reservedNamespace reports config namespaces that only this package writes.
func reservedNamespace(ns string) bool { return ns == nsObjectLock || ns == nsBucketDefault }

func (s *Store) lockOfLocked(bucket, key, versionID string) ObjectLock {
	var l ObjectLock
	if raw := s.config[nsObjectLock][lockKey(bucket, key, versionID)]; raw != nil {
		// A record that cannot be read locks for good rather than not at all.
		if json.Unmarshal(raw, &l) != nil {
			return ObjectLock{LegalHold: true}
		}
	}
	return l
}

// destroyable reports whether a version may be removed. Caller holds mu.
func (s *Store) destroyable(bucket, key, versionID string, bypass bool) error {
	l := s.lockOfLocked(bucket, key, versionID)
	switch {
	case l.LegalHold:
		return fmt.Errorf("%w: legal hold", ErrObjectLocked)
	case l.retained(time.Now()) && !(bypass && l.Mode == Governance):
		return fmt.Errorf("%w: %s retention until %s", ErrObjectLocked, l.Mode, l.Until.UTC().Format(time.RFC3339))
	}
	return nil
}

// allDestroyable checks every version of a key. Caller holds mu.
func (s *Store) allDestroyable(bs *bucketState, key string, bypass bool) error {
	for _, ve := range bs.objects[key] {
		if err := s.destroyable(bs.bucket.Name, key, ve.obj.VersionID, bypass); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) putConfigLocked(ctx context.Context, ns, key string, val []byte) error {
	if _, err := s.db.Exec(ctx, `INSERT INTO _config (ns, cfg_key, val) VALUES (?,?,?) ON CONFLICT(ns, cfg_key) DO UPDATE SET val=excluded.val`,
		ns, key, base64.StdEncoding.EncodeToString(val)); err != nil {
		return err
	}
	if s.config[ns] == nil {
		s.config[ns] = make(map[string][]byte)
	}
	s.config[ns][key] = append([]byte(nil), val...)
	return s.appendMetaLocked(ctx, "config", configPayload{NS: ns, Key: key, Val: val})
}

// changeLock edits the lock of a version ("" is the latest) under the store lock.
func (s *Store) changeLock(ctx context.Context, bucket, key, versionID string, change func(*ObjectLock) error) error {
	if err := s.checkWritable(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ve, err := s.resolveLocked(bucket, key, versionID)
	if err != nil {
		return err
	}
	if ve.obj.DeleteMarker {
		return ErrNoSuchKey
	}
	l := s.lockOfLocked(bucket, key, ve.obj.VersionID)
	if err := change(&l); err != nil {
		return err
	}
	raw, err := json.Marshal(l)
	if err != nil {
		return err
	}
	return s.putConfigLocked(ctx, nsObjectLock, lockKey(bucket, key, ve.obj.VersionID), raw)
}

// ObjectLockOf returns what holds a version ("" is the latest).
func (s *Store) ObjectLockOf(ctx context.Context, bucket, key, versionID string) (ObjectLock, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ve, err := s.resolveLocked(bucket, key, versionID)
	if err != nil {
		return ObjectLock{}, err
	}
	return s.lockOfLocked(bucket, key, ve.obj.VersionID), nil
}

// SetRetention sets the retention of a version; mode "" removes it. Weakening
// (removing, shortening or leaving compliance) a retention still in force needs
// bypassGovernance, and is refused outright for compliance retention.
func (s *Store) SetRetention(ctx context.Context, bucket, key, versionID, mode string, until time.Time, bypassGovernance bool) error {
	if mode != "" && mode != Governance && mode != Compliance {
		return fmt.Errorf("%w: unknown mode %q", ErrInvalidRetention, mode)
	}
	if mode != "" && !until.After(time.Now()) {
		return fmt.Errorf("%w: the date must be in the future", ErrInvalidRetention)
	}
	return s.changeLock(ctx, bucket, key, versionID, func(l *ObjectLock) error {
		if l.retained(time.Now()) {
			weaker := mode == "" || until.Before(l.Until) || l.Mode == Compliance && mode != Compliance
			if weaker && (l.Mode == Compliance || !bypassGovernance) {
				return fmt.Errorf("%w: %s retention cannot be weakened", ErrObjectLocked, l.Mode)
			}
		}
		l.Mode, l.Until = mode, until.UTC()
		if mode == "" {
			l.Until = time.Time{}
		}
		return nil
	})
}

// SetLegalHold places or releases a hold with no end date.
func (s *Store) SetLegalHold(ctx context.Context, bucket, key, versionID string, on bool) error {
	return s.changeLock(ctx, bucket, key, versionID, func(l *ObjectLock) error {
		l.LegalHold = on
		return nil
	})
}

// SetDefaultRetention makes every new version in a bucket retained; mode ""
// stops that. Versions already locked stay locked.
func (s *Store) SetDefaultRetention(ctx context.Context, bucket, mode string, keep time.Duration) error {
	if mode != "" && (mode != Governance && mode != Compliance || keep <= 0) {
		return fmt.Errorf("%w: a default needs a mode and a positive duration", ErrInvalidRetention)
	}
	if err := s.checkWritable(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.buckets[bucket] == nil {
		return ErrNoSuchBucket
	}
	raw, err := json.Marshal(DefaultRetention{Mode: mode, For: keep})
	if err != nil {
		return err
	}
	return s.putConfigLocked(ctx, nsBucketDefault, bucket, raw)
}

// DefaultRetentionOf returns a bucket's default; Mode "" means none.
func (s *Store) DefaultRetentionOf(ctx context.Context, bucket string) (DefaultRetention, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.buckets[bucket] == nil {
		return DefaultRetention{}, ErrNoSuchBucket
	}
	var d DefaultRetention
	if raw := s.config[nsBucketDefault][bucket]; raw != nil {
		if err := json.Unmarshal(raw, &d); err != nil {
			return DefaultRetention{}, err
		}
	}
	return d, nil
}

// applyDefaultRetention locks a version just published. Caller holds mu.
func (s *Store) applyDefaultRetention(ctx context.Context, obj Object) error {
	raw := s.config[nsBucketDefault][obj.Bucket]
	if raw == nil || obj.DeleteMarker {
		return nil
	}
	var d DefaultRetention
	if err := json.Unmarshal(raw, &d); err != nil || d.Mode == "" {
		return err
	}
	out, err := json.Marshal(ObjectLock{Mode: d.Mode, Until: obj.CreatedAt.Add(d.For)})
	if err != nil {
		return err
	}
	return s.putConfigLocked(ctx, nsObjectLock, lockKey(obj.Bucket, obj.Key, obj.VersionID), out)
}

// HeldVersions lists the locked versions of a bucket whose lock is in force.
func (s *Store) HeldVersions(bucket string) map[string]ObjectLock {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := map[string]ObjectLock{}
	for k := range s.config[nsObjectLock] {
		rest, ok := strings.CutPrefix(k, bucket+"\x00")
		if !ok {
			continue
		}
		key, version, _ := strings.Cut(rest, "\x00")
		if l := s.lockOfLocked(bucket, key, version); l.LegalHold || l.retained(time.Now()) {
			out[key+"\x00"+version] = l
		}
	}
	return out
}
