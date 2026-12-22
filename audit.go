package cqlite

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// AuditGenesisHash is the PrevHash of the first event in a hash-chained
// audit log.
const AuditGenesisHash = "0000000000000000000000000000000000000000000000000000000000000000"

// AuditEvent is one auditable action. PrevHash and Hash are filled in by
// hash-chaining loggers (FileAuditLogger); other loggers store the event as
// given.
type AuditEvent struct {
	Time         time.Time     `json:"time"`
	Action       string        `json:"action"`
	SQL          string        `json:"sql,omitempty"`
	RowsAffected int64         `json:"rows_affected"`
	Err          string        `json:"error,omitempty"`
	Duration     time.Duration `json:"duration_ns"`
	PrevHash     string        `json:"prev_hash,omitempty"`
	Hash         string        `json:"hash,omitempty"`
}

// AuditLogger receives audit events. LogAudit must be safe for concurrent
// use and should not block for long; it is called on the statement path.
type AuditLogger interface {
	LogAudit(AuditEvent)
}

// auditRegistry holds the per-database audit logger, keyed by *DB, so audit
// logging works without extra DB fields.
var auditRegistry sync.Map // map[*DB]*auditLoggerHolder

type auditLoggerHolder struct {
	logger AuditLogger
}

// SetAuditLogger installs (or, with nil, removes) the audit logger for this
// database. The core statement path reports each executed statement through
// auditEvent.
func (d *DB) SetAuditLogger(l AuditLogger) {
	if l == nil {
		auditRegistry.Delete(d)
		return
	}
	auditRegistry.Store(d, &auditLoggerHolder{logger: l})
}

// auditLogger returns the installed logger, or nil.
func (d *DB) auditLogger() AuditLogger {
	if v, ok := auditRegistry.Load(d); ok {
		return v.(*auditLoggerHolder).logger
	}
	return nil
}

// auditEvent delivers one event to the installed logger, if any. It fills in
// Time when unset and never panics or fails the caller: a broken logger must
// not break database operations.
func (d *DB) auditEvent(ev AuditEvent) {
	logger := d.auditLogger()
	if logger == nil {
		return
	}
	if ev.Time.IsZero() {
		ev.Time = time.Now().UTC()
	}
	defer func() { _ = recover() }()
	logger.LogAudit(ev)
}

// auditEventHash computes the chain hash of an event given the previous
// event's hash. The encoding is canonical (UTC RFC3339Nano time, explicit
// field separators) so VerifyAuditLog can recompute it from the stored JSON.
func auditEventHash(prevHash string, ev AuditEvent) string {
	b := make([]byte, 0, len(prevHash)+len(ev.Action)+len(ev.SQL)+len(ev.Err)+64)
	b = append(b, prevHash...)
	b = append(b, 0)
	b = ev.Time.UTC().AppendFormat(b, time.RFC3339Nano)
	b = append(b, 0)
	b = append(b, ev.Action...)
	b = append(b, 0)
	b = append(b, ev.SQL...)
	b = append(b, 0)
	b = strconv.AppendInt(b, ev.RowsAffected, 10)
	b = append(b, 0)
	b = append(b, ev.Err...)
	b = append(b, 0)
	b = strconv.AppendInt(b, int64(ev.Duration), 10)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// ---------------------------------------------------------------------------
// File audit logger (JSON lines, hash-chained)
// ---------------------------------------------------------------------------

// FileAuditLogger appends audit events to a file as JSON lines. Each event
// carries PrevHash and Hash forming a SHA-256 hash chain over all previous
// events, so editing, deleting or reordering any stored event is detected
// by VerifyAuditLog. Every event is fsynced before LogAudit returns.
type FileAuditLogger struct {
	mu       sync.Mutex
	file     *os.File
	path     string
	prevHash string
	err      error // first write error, if any
	closed   bool
	buf      bytes.Buffer // reused JSON line buffer, under mu
}

// NewFileAuditLogger opens (creating if needed) the audit log at path. If
// the file already contains events, the hash chain continues from the last
// stored event.
func NewFileAuditLogger(path string) (*FileAuditLogger, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("audit log path is required")
	}
	if dir := filepath.Dir(path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
	}
	prevHash, err := lastAuditHash(path)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	return &FileAuditLogger{file: f, path: path, prevHash: prevHash}, nil
}

// lastAuditHash returns the Hash of the last event in an existing log, or
// the genesis hash for a missing/empty log.
func lastAuditHash(path string) (string, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return AuditGenesisHash, nil
	}
	if err != nil {
		return "", err
	}
	defer f.Close()
	last := AuditGenesisHash
	err = scanAuditLines(f, func(line []byte) error {
		var ev AuditEvent
		if err := json.Unmarshal(line, &ev); err != nil {
			return fmt.Errorf("existing audit log %s is corrupt: %w", path, err)
		}
		if ev.Hash == "" {
			return fmt.Errorf("existing audit log %s contains an event without a hash", path)
		}
		last = ev.Hash
		return nil
	})
	if err != nil {
		return "", err
	}
	return last, nil
}

// LogAudit appends the event to the log with its chain hashes filled in.
// Write failures are remembered and reported by Err; LogAudit itself never
// panics.
func (l *FileAuditLogger) LogAudit(ev AuditEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || l.err != nil {
		if l.closed && l.err == nil {
			l.err = errors.New("audit log is closed")
		}
		return
	}
	if ev.Time.IsZero() {
		ev.Time = time.Now().UTC()
	}
	ev.PrevHash = l.prevHash
	ev.Hash = auditEventHash(l.prevHash, ev)
	l.buf.Reset()
	if err := json.NewEncoder(&l.buf).Encode(ev); err != nil {
		l.err = err
		return
	}
	if _, err := l.file.Write(l.buf.Bytes()); err != nil {
		l.err = err
		return
	}
	if err := l.file.Sync(); err != nil {
		l.err = err
		return
	}
	l.prevHash = ev.Hash
}

// Err returns the first write error encountered, if any.
func (l *FileAuditLogger) Err() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.err
}

// Close flushes and closes the audit log file.
func (l *FileAuditLogger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return l.err
	}
	l.closed = true
	syncErr := l.file.Sync()
	closeErr := l.file.Close()
	if l.err != nil {
		return l.err
	}
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// VerifyAuditLog checks the hash chain of the audit log at path and returns
// the number of events. It returns an error naming the first line whose
// stored hash or previous-hash link does not verify, which detects edited,
// deleted, inserted or reordered events. An empty log verifies as 0 events.
func VerifyAuditLog(path string) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	count := 0
	prevHash := AuditGenesisHash
	err = scanAuditLines(f, func(line []byte) error {
		count++
		var ev AuditEvent
		if err := json.Unmarshal(line, &ev); err != nil {
			return fmt.Errorf("audit log line %d: invalid JSON: %w", count, err)
		}
		if ev.PrevHash != prevHash {
			return fmt.Errorf("audit log line %d: prev_hash mismatch (event deleted, inserted or reordered)", count)
		}
		if want := auditEventHash(prevHash, ev); ev.Hash != want {
			return fmt.Errorf("audit log line %d: hash mismatch (event tampered)", count)
		}
		prevHash = ev.Hash
		return nil
	})
	if err != nil {
		return count, err
	}
	return count, nil
}

// scanAuditLines calls fn for each non-empty line, without a line-length cap
// (audit lines embed SQL text).
func scanAuditLines(r io.Reader, fn func(line []byte) error) error {
	reader := bufio.NewReader(r)
	for {
		line, err := reader.ReadBytes('\n')
		if trimmed := strings.TrimSpace(string(line)); trimmed != "" {
			if fnErr := fn([]byte(trimmed)); fnErr != nil {
				return fnErr
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

// ---------------------------------------------------------------------------
// In-memory ring audit logger
// ---------------------------------------------------------------------------

// RingAuditLogger keeps the most recent events in memory, discarding the
// oldest once capacity is reached. It is intended for tests, admin UIs and
// recent-activity views.
type RingAuditLogger struct {
	mu       sync.Mutex
	capacity int
	events   []AuditEvent // oldest first
	dropped  uint64
}

// NewRingAuditLogger creates a ring logger holding up to capacity events
// (minimum 1).
func NewRingAuditLogger(capacity int) *RingAuditLogger {
	if capacity < 1 {
		capacity = 1
	}
	return &RingAuditLogger{capacity: capacity}
}

// LogAudit records the event, evicting the oldest event when full.
func (l *RingAuditLogger) LogAudit(ev AuditEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if ev.Time.IsZero() {
		ev.Time = time.Now().UTC()
	}
	if len(l.events) >= l.capacity {
		copy(l.events, l.events[1:])
		l.events = l.events[:len(l.events)-1]
		l.dropped++
	}
	l.events = append(l.events, ev)
}

// Events returns a copy of the retained events, oldest first.
func (l *RingAuditLogger) Events() []AuditEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]AuditEvent(nil), l.events...)
}

// Len returns how many events are currently retained.
func (l *RingAuditLogger) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.events)
}

// Dropped returns how many events were evicted because the ring was full.
func (l *RingAuditLogger) Dropped() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.dropped
}
