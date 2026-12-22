# Security Policy

## Supported versions

Security fixes target the current supported release line. This repository does
not define a multi-version support window: deploy the latest release and check
the project's GitHub Releases page for the current version. If you cannot
confirm that a release is maintained, treat it as unsupported and upgrade to a
maintained release before exposing it to untrusted clients.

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
- The `cqlited` command refuses to bind any protocol to a non-loopback address
  unless authentication and TLS certificate/key are configured. HTTP may use
  `-sessions-file`; binary and PostgreSQL-wire use the shared token. To use a
  TLS-terminating proxy, bind cqlited to loopback and let the proxy enforce
  authentication and TLS.
- **Enable TLS** (`TLSConfig`) or terminate TLS in a proxy. Bearer tokens are
  sent in clear text otherwise.
- **Bind to loopback or a private interface** unless you front it with a
  gateway; do not expose it directly to the internet.
- **Use a `SessionResolver` that derives identity from authenticated facts**,
  never from client-supplied fields.
- `cqlited -sessions-file` maps per-user HTTP bearer tokens to policy roles and
  session values. Protect the file with mode 0600 or 0400. Session tokens are
  limited to `/query` and `/exec`; use a separate `-admin-token` for admin
  operations. Applications needing federated identity can embed
  `server/httpapi` with a trusted `SessionResolver`.
- Configure query, result, body, frame, and concurrency limits for the
  expected workload. The cqlited defaults include a 30-second query timeout,
  100,000 result rows, 1 MiB HTTP bodies, 16 MiB binary frames, and 128
  concurrent HTTP requests. `-memory-limit` bounds estimated resident row
  memory only; indexes and query intermediates can still consume additional
  memory.
- **Treat database files, WAL/segment files and backups as sensitive**; protect
  them with filesystem permissions and encrypt at rest at the disk level.
- Run the process as an unprivileged user and cap resources
  (`MemoryLimit`, container limits).

## Known limitations

cqlite is a SQLite-compatible engine, not SQLite, and its files are not
interchangeable with SQLite. Compatibility gaps are tracked in
`sqlite_unsupported_test.go`. The HTTP, PostgreSQL-wire, binary, cluster, and
shard packages have different protocol and consistency limits; review the
README's “Honest limits” section before selecting a deployment mode. Before
using it for critical data, rehearse backup restoration and point-in-time
recovery on representative data and validate crash recovery on the storage
platform you will deploy.
