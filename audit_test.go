package cqlite

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestAuditFileLoggerHashChain(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	logger, err := NewFileAuditLogger(path)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	for i, action := range []string{"exec", "exec", "query"} {
		logger.LogAudit(AuditEvent{
			Time:         base.Add(time.Duration(i) * time.Second),
			Action:       action,
			SQL:          "INSERT INTO t VALUES (" + string(rune('1'+i)) + ")",
			RowsAffected: 1,
			Duration:     time.Millisecond,
		})
	}
	if err := logger.Err(); err != nil {
		t.Fatal(err)
	}
	if err := logger.Close(); err != nil {
		t.Fatal(err)
	}

	count, err := VerifyAuditLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if count != 3 {
		t.Fatalf("VerifyAuditLog count = %d, want 3", count)
	}

	// Reopening continues the chain instead of restarting it.
	logger, err = NewFileAuditLogger(path)
	if err != nil {
		t.Fatal(err)
	}
	logger.LogAudit(AuditEvent{Time: base.Add(time.Minute), Action: "exec", SQL: "DELETE FROM t", RowsAffected: 3})
	if err := logger.Close(); err != nil {
		t.Fatal(err)
	}
	count, err = VerifyAuditLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if count != 4 {
		t.Fatalf("VerifyAuditLog count after reopen = %d, want 4", count)
	}
}

func TestAuditTamperDetection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	logger, err := NewFileAuditLogger(path)
	if err != nil {
		t.Fatal(err)
	}
	logger.LogAudit(AuditEvent{Action: "exec", SQL: "INSERT INTO t VALUES (1)", RowsAffected: 1})
	logger.LogAudit(AuditEvent{Action: "exec", SQL: "DELETE FROM t", RowsAffected: 1})
	if err := logger.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyAuditLog(path); err != nil {
		t.Fatalf("untampered log failed verification: %v", err)
	}

	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	// Editing a stored event breaks its hash.
	tampered := strings.Replace(string(original), "DELETE FROM t", "DELETE FROM u", 1)
	if tampered == string(original) {
		t.Fatal("tamper replacement did not apply")
	}
	if err := os.WriteFile(path, []byte(tampered), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyAuditLog(path); err == nil {
		t.Fatal("VerifyAuditLog accepted an edited event")
	} else if !strings.Contains(err.Error(), "line 2") {
		t.Fatalf("error = %v, want it to name line 2", err)
	}

	// Deleting an event breaks the prev-hash link of the next one.
	lines := strings.Split(strings.TrimSpace(string(original)), "\n")
	if len(lines) != 2 {
		t.Fatalf("log lines = %d, want 2", len(lines))
	}
	if err := os.WriteFile(path, []byte(lines[1]+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyAuditLog(path); err == nil {
		t.Fatal("VerifyAuditLog accepted a log with a deleted event")
	}
}

func TestAuditRingLoggerAndRegistry(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "db"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// No logger installed: auditEvent is a no-op.
	db.auditEvent(AuditEvent{Action: "exec", SQL: "SELECT 1"})

	ring := NewRingAuditLogger(2)
	db.SetAuditLogger(ring)
	db.auditEvent(AuditEvent{Action: "exec", SQL: "one", RowsAffected: 1})
	db.auditEvent(AuditEvent{Action: "exec", SQL: "two", RowsAffected: 2})
	db.auditEvent(AuditEvent{Action: "query", SQL: "three"})

	if ring.Len() != 2 || ring.Dropped() != 1 {
		t.Fatalf("ring Len=%d Dropped=%d, want 2/1", ring.Len(), ring.Dropped())
	}
	events := ring.Events()
	if events[0].SQL != "two" || events[1].SQL != "three" {
		t.Fatalf("ring events = %+v", events)
	}
	if events[0].Time.IsZero() {
		t.Fatal("auditEvent did not fill in Time")
	}

	// Removing the logger stops delivery.
	db.SetAuditLogger(nil)
	db.auditEvent(AuditEvent{Action: "exec", SQL: "four"})
	if ring.Len() != 2 {
		t.Fatal("event delivered after SetAuditLogger(nil)")
	}

	// A panicking logger must not break the caller.
	db.SetAuditLogger(panickingAuditLogger{})
	db.auditEvent(AuditEvent{Action: "exec", SQL: "boom"})
	db.SetAuditLogger(nil)
}

type panickingAuditLogger struct{}

func (panickingAuditLogger) LogAudit(AuditEvent) { panic("logger exploded") }
