# Security Policy

## Supported versions

Security fixes go to the latest released minor version (`v1.0.x` today). Older
releases are not patched; please upgrade.

## Reporting a vulnerability

**Do not open a public issue for a security problem.**

Report it privately through GitHub's *Security → Report a vulnerability*
(private advisory) on <https://github.com/oarkflow/cqlite>. Include:

- the affected version or commit,
- a minimal reproduction (SQL, Go snippet, or request),
- the impact you expect (data loss, corruption, auth bypass, DoS, ...).

You can expect an acknowledgement within 7 days and a status update within 30
days. We will credit reporters in the release notes unless asked not to.

## Scope

In scope: data corruption or loss, crash-recovery bugs, memory-safety issues
in the arena-backed parser, SQL execution bugs that bypass policies, masks or
row-level security, and authentication or authorization flaws in `server/*` and
`cmd/cqlited`.

Out of scope: results that differ from SQLite in documented, non-security
edge cases (open a normal issue), and denial of service by a client that holds
the admin token.

## Deploying the network servers safely

The HTTP, PostgreSQL-wire and binary servers (`server/httpapi`,
`server/postgres`, `server/binaryproto`, `cmd/cqlited`) are meant to sit behind
your own network controls.

- **Set `Token` (and `AdminToken`) on the HTTP API.** Without a token every
  endpoint except `/health` is open, including `/exec`.
- **Enable TLS** (`TLSConfig`) or terminate TLS in a proxy. Bearer tokens are
  sent in clear text otherwise.
- **Bind to loopback or a private interface** unless you front it with a
  gateway; do not expose it directly to the internet.
- **Use a `SessionResolver` that derives identity from authenticated facts**,
  never from client-supplied fields.
- **Treat database files, WAL/segment files and backups as sensitive**; protect
  them with filesystem permissions and encrypt at rest at the disk level.
- Run the process as an unprivileged user and cap resources
  (`MemoryLimit`, container limits).

## Known limitations

cqlite is a SQLite-compatible engine, not SQLite. Compatibility gaps are
tracked in the parity tests (`sqlite_unsupported_test.go`). Evaluate
durability and concurrency behaviour against your workload before relying on
it for critical data.
