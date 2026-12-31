package objectstore

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestObjectLockCannotBeBypassed(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	locked := func(err error) {
		t.Helper()
		if !errors.Is(err, ErrObjectLocked) {
			t.Fatalf("want a locked error, got %v", err)
		}
	}
	put := func(bucket, key, body string) (Object, error) {
		return s.PutObject(ctx, bucket, key, strings.NewReader(body), int64(len(body)), PutOptions{})
	}
	must(s.CreateBucket(ctx, "plain"))
	_, err = put("plain", "held", "v1")
	must(err)
	must(s.SetLegalHold(ctx, "plain", "held", "", true))

	// Unversioned: neither delete, overwrite nor expiry destroys it.
	locked(s.DeleteObject(ctx, "plain", "held", ""))
	_, err = put("plain", "held", "v2")
	locked(err)
	_, err = put("plain", "held", strings.Repeat("x", 100_000))
	locked(err)
	time.Sleep(2 * time.Millisecond)
	expired, _, err := s.RunLifecycle(ctx, "plain", time.Millisecond, 0)
	must(err)
	if expired != 0 {
		t.Fatal("lifecycle removed a held object")
	}

	must(s.CreateBucket(ctx, "records"))
	must(s.SetBucketVersioning(ctx, "records", true))
	must(s.SetDefaultRetention(ctx, "records", Compliance, time.Hour))
	c, err := put("records", "r", "final")
	must(err)
	l, err := s.ObjectLockOf(ctx, "records", "r", c.VersionID)
	must(err)
	if l.Mode != Compliance || time.Until(l.Until) < 50*time.Minute {
		t.Fatal(l)
	}
	locked(s.DeleteObject(ctx, "records", "r", c.VersionID))
	locked(s.SetRetention(ctx, "records", "r", c.VersionID, "", time.Time{}, true))
	locked(s.SetRetention(ctx, "records", "r", c.VersionID, Governance, time.Now().Add(2*time.Hour), true))
	locked(s.SetRetention(ctx, "records", "r", c.VersionID, Compliance, time.Now().Add(time.Minute), true))
	must(s.SetRetention(ctx, "records", "r", c.VersionID, Compliance, time.Now().Add(2*time.Hour), false))
	must(s.DeleteObject(ctx, "records", "r", "")) // a delete marker hides, but keeps
	// Turning versioning off must not open a way to overwrite.
	must(s.SetBucketVersioning(ctx, "records", false))
	_, err = put("records", "r", "replaced")
	locked(err)
	if s.SetConfig(ctx, nsObjectLock, lockKey("records", "r", c.VersionID), []byte("{}")) == nil ||
		s.DeleteConfig(ctx, nsObjectLock, lockKey("records", "r", c.VersionID)) == nil {
		t.Fatal("lock records are writable through the config API")
	}

	must(s.CreateBucket(ctx, "gov"))
	_, err = put("gov", "g", "x")
	must(err)
	must(s.SetRetention(ctx, "gov", "g", "", Governance, time.Now().Add(time.Hour), false))
	locked(s.DeleteObject(ctx, "gov", "g", ""))

	// Locks survive a restart.
	must(s.Close())
	s, err = Open(dir, Options{})
	must(err)
	defer s.Close()
	locked(s.DeleteObject(ctx, "plain", "held", ""))
	locked(s.DeleteObject(ctx, "records", "r", c.VersionID))
	locked(s.DeleteObject(ctx, "gov", "g", ""))
	must(s.DeleteObjectBypass(ctx, "gov", "g", ""))
	must(s.SetLegalHold(ctx, "plain", "held", "", false))
	must(s.DeleteObject(ctx, "plain", "held", ""))
}
