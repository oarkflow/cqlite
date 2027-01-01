package cqlite

import (
	"database/sql"
	"sort"
	"time"

	"github.com/oarkflow/cqlite/internal/catalog"
	isql "github.com/oarkflow/cqlite/internal/sql"
	"github.com/oarkflow/cqlite/internal/txn"
)

// Version is the cQlite release version. It is the single source of truth;
// the CLI, server and backup manifest all report it.
const Version = "2.12.0"

type SyncPolicy string

const (
	SyncFull   SyncPolicy = "FULL"
	SyncNormal SyncPolicy = "NORMAL"
	SyncOff    SyncPolicy = "OFF"
)

// Compression selects the codec applied to large WAL records and pager
// record payloads. CompressionNone stores bytes verbatim; CompressionFlate
// uses the standard library DEFLATE codec and is applied only when it
// actually shrinks the payload.
type Compression string

const (
	CompressionNone  Compression = "none"
	CompressionFlate Compression = "flate"
)

// Authorizer is consulted before a statement executes. action is one of
// "read", "write", "ddl", "pragma", "attach", "vacuum"; table is the
// best-effort target table name ("" when unknown). Returning an error
// rejects the statement with that error wrapped in ErrUnauthorized.
type Authorizer func(action, table, sql string) error

type Options struct {
	// CompatibilityMode is retained for source compatibility. The only
	// supported value is "" or "sqlite"; anything else is an error at Open.
	CompatibilityMode string
	PageSize          int
	CacheSize         int
	JournalMode       string
	Synchronous       string
	BufferPoolSize    int
	SyncPolicy        SyncPolicy
	DisableFileLock   bool
	// CheckpointIntervalBytes / Tx trigger an automatic checkpoint (which
	// also truncates the WAL) once the WAL grows past the threshold.
	// Zero disables that trigger; the default byte threshold is 4 MiB.
	CheckpointIntervalBytes int64
	CheckpointIntervalTx    uint64
	// BusyTimeout bounds how long a writer waits for another process to release
	// the database writer lock. Zero waits until the lock is released; the
	// operation context can still cancel the wait.
	BusyTimeout time.Duration

	// ReadOnly opens an existing database without taking the writer lock,
	// without checkpointing on Close, and rejects write statements.
	ReadOnly bool
	// EncryptionKey is a raw 32-byte AES-256 key. When set (or Passphrase),
	// WAL records and pager pages are encrypted with AES-256-GCM.
	EncryptionKey []byte
	// PagedStorage keeps tables on disk as row chunks and index nodes that are
	// read when first used, so opening and updating do not grow with table
	// size. A database stays paged once checkpointed this way. What is read is
	// cached up to MemoryLimit, 128 MiB by default.
	PagedStorage bool
	// Passphrase derives the encryption key with PBKDF2-HMAC-SHA256
	// (600k iterations, per-database random salt stored in db.meta.json).
	Passphrase string
	// Compression selects payload compression for WAL/pager records.
	Compression Compression
	// MemoryLimit bounds the bytes of table rows and index leaves held in
	// memory (an estimate). Beyond it, row chunks and index leaves that cannot
	// change are written to a spill file next to the database and read back on
	// demand, so a table can be larger than RAM. Zero keeps everything in
	// memory, except with paged storage, where it means a 128 MiB cache (which
	// leaves the GC target alone). A negative value means no bound at all.
	//
	// The bound is soft: index leaves stay resident while their index is being
	// built (the first query after open, unless a persisted index file is
	// used, see index_sidecar.go), and the Go runtime keeps headroom of its
	// own. While a database opened with a limit is open the process GC target
	// is lowered to 25% (restored by Close; it never loosens a lower or
	// disabled GOGC), so close such databases rather than abandoning them.
	MemoryLimit int64
	// Resource limits. Zero means the documented default.
	MaxSQLBytes   int           // default 1 MiB
	MaxParams     int           // default 32766
	MaxResultRows int           // default 0 = unlimited
	QueryTimeout  time.Duration // default 0 = no timeout
	// Authorizer, when set, gates every statement.
	Authorizer Authorizer
	// EnforcePolicies makes plain DB and Tx handles obey row-level security:
	// a statement that mentions a table protected by a policy or mask (or the
	// policy tables, change log or history of one) fails with
	// ErrProtectedTable unless it comes through a Session or carries a Trusted
	// context. Without it, DB handles are trusted and only Sessions enforce.
	EnforcePolicies bool
	// NonAtomicScripts runs multi-statement scripts statement by statement, as
	// sqlite3_exec does: a failing statement leaves the earlier ones applied.
	// By default a script of plain data statements is atomic, which costs a
	// transaction per script.
	NonAtomicScripts bool
	// ArchiveDir, when set, receives a copy of each WAL segment before it
	// is truncated at checkpoint, enabling point-in-time recovery.
	ArchiveDir string
}

type TxOptions struct {
	// Isolation is SnapshotIsolation (the default) or SerializableIsolation.
	//
	// Snapshot: a transaction sees the database as it was when it began, and
	// commits unless another commit changed or deleted a row it also changed or
	// deleted (first committer wins; ErrConflict, retry). Two transactions that
	// each read something the other writes can both commit (write skew).
	//
	// Serializable: additionally, a transaction that writes commits only if
	// nothing else committed since it began, so everything it read is still true.
	// Retry on ErrConflict.
	Isolation txn.Isolation
	// ReadOnly makes the transaction reject writes. It reads a stable
	// snapshot taken at Begin.
	ReadOnly bool
}

type Result = isql.Result
type Rows = isql.Rows

type Value any

type NamedArg struct {
	Name  string
	Value any
}

func Named(name string, value any) NamedArg {
	return NamedArg{Name: name, Value: value}
}

// Stats is a point-in-time snapshot of engine counters.
type Stats struct {
	Tables       int
	Transactions uint64
	OpenedAt     time.Time
	// CheckpointedTx is the newest transaction included in the checkpoint.
	CheckpointedTx uint64
	// ResidentRowBytes and SpillBytes describe row-chunk spilling when
	// Options.MemoryLimit is set: the estimated bytes of rows in memory and
	// the size of the spill file.
	ResidentRowBytes int64
	SpillBytes       int64
	// WALBytes is the current write-ahead log size.
	WALBytes int64
	// PageSize and CachePages describe the pager configuration in effect.
	PageSize   int
	CachePages int
	// Rows is the total live row count across tables (materialized tables).
	Rows int64
	// Encrypted reports whether encryption at rest is active.
	Encrypted bool
	// ReadOnly reports whether the handle rejects writes.
	ReadOnly bool
}

// ExpandNamedSources replaces each named source in args (a string-keyed map, a
// struct, or a pointer to one) by one NamedArg per key or field, using the same
// rules the engine applies when it binds :name from that source locally (db/sql/
// json tags, then the field name). Other arguments, including NamedArg values and
// positional scalars, are left as they are and keep their order. A client uses it
// to send what the local API would accept: the wire carries only positional values
// and named arguments.
func ExpandNamedSources(args []any) []any {
	out := make([]any, 0, len(args))
	for _, a := range args {
		if sn, ok := a.(sql.NamedArg); ok { // database/sql's own named argument
			out = append(out, NamedArg{Name: sn.Name, Value: sn.Value})
			continue
		}
		if _, ok := namedArg(a); ok || !isNamedSource(a) {
			out = append(out, a)
			continue
		}
		values := map[string]any{}
		addNamedSource(values, a)
		names := make([]string, 0, len(values))
		for k := range values {
			if k == catalog.Normalize(k) { // each value is stored under its name and its normalized name
				names = append(names, k)
			}
		}
		sort.Strings(names)
		for _, k := range names {
			out = append(out, NamedArg{Name: k, Value: values[k]})
		}
	}
	return out
}
