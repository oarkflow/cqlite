# Backup restore drill

Run this drill on a disposable copy of representative data before using cQlite
for critical data. Repeat it after changing cQlite versions, filesystem or
storage configuration, encryption settings, or backup transfer tooling.

## Make a backup

Use cQlite's backup API or shell command so the database is captured
consistently. For example:

```sh
go run ./cmd/cqlite -data /path/to/database -cmd '.backup /staging/cq-restore-drill.cqbak'
sha256sum /staging/cq-restore-drill.cqbak > /staging/cq-restore-drill.cqbak.sha256
```

Keep the backup and its checksum sidecar together during transfer. The backup
archive also carries a manifest that `RestoreBackup` validates, including file
sizes and SHA-256 digests.

## Restore and validate

The destination must be a new path. Set `CQLITE_PASSPHRASE` when restoring an
encrypted database:

```sh
go run ./cmd/cqlite-restore \
  -backup /staging/cq-restore-drill.cqbak \
  -to /restore-test/cqlite-db
```

The command validates the archive, opens the restored database, and requires
`PRAGMA integrity_check` to return exactly `ok`. Also run application-specific
checks for important tables, row counts, and representative records. Keep the
restored copy isolated from production writes during the drill.

## Storage targets

- **Local filesystem:** create the archive and restore into separate sibling
  directories on the same filesystem. Record elapsed backup and restore time.
- **Attached volume:** create the archive on the mounted volume, then restore
  into a new directory on a newly attached or separately mounted volume. This
  checks volume remount and permissions as well as the archive.
- **S3-compatible object storage:** create the archive on local staging disk,
  upload the archive and checksum sidecar with your storage client's normal
  object verification, then download both to staging on the restore host.
  Compare the downloaded archive's SHA-256 with the sidecar before running
  `cqlite-restore`. Restore database files onto a filesystem supported by the
  host; the object store is backup transport, not a directly mounted database
  filesystem.

Record the cQlite version, storage class or volume type, encryption settings,
backup size, transfer size, elapsed times, and application-check results.
Production qualification is complete only when the drill succeeds on the
actual target storage and the measured recovery time meets the workload's
recovery objective.
