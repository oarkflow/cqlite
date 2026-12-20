package cqlite

import "errors"

var (
	ErrDatabaseLocked       = errors.New("database is locked")
	ErrTransactionActive    = errors.New("transaction already active")
	ErrReadOnlyUnsupported  = errors.New("read-only transactions are not supported")
	ErrIsolationUnsupported = errors.New("unsupported transaction isolation level")
	// ErrReadOnly is returned for writes against a read-only database or
	// read-only transaction.
	ErrReadOnly = errors.New("database is read-only")
	// ErrConflict is returned when a transaction's write set overlaps rows
	// committed by another transaction since its snapshot.
	ErrConflict = errors.New("transaction conflict: rows changed since snapshot")
	// ErrUnauthorized wraps authorizer rejections.
	ErrUnauthorized = errors.New("unauthorized")
	// ErrLimitExceeded wraps resource-limit rejections.
	ErrLimitExceeded = errors.New("resource limit exceeded")
	// ErrWrongKey is returned when an encrypted database is opened with a
	// missing or incorrect key/passphrase.
	ErrWrongKey = errors.New("wrong or missing encryption key")
	// ErrCorrupt wraps structural corruption detected by integrity checks.
	ErrCorrupt = errors.New("database corruption detected")
	// ErrClosed is returned by operations on a closed database.
	ErrClosed = errors.New("database is closed")
)
