# storage_filesystem — One bucket as a filesystem: WebDAV + share links + FTP (+ SFTP/FUSE in the server)

Exposes one bucket three ways over the same data: WebDAV (MKCOL, PUT, PROPFIND Depth 1, MOVE rename, GET), HMAC-signed expiring share links (create with bearer auth, download without), and a raw FTP session in passive mode (login with the token as password, MKD, STOR, LIST, RETR, RNFR/RNTO, DELE, RMD).

## Run

```sh
go run ./examples/storage_filesystem
```

Expected output ends with `OK`. Everything runs in-process against a
temporary data directory; no external services or credentials needed.

## Test

```sh
./examples/storage_filesystem/test.sh
```

Runs the example and checks exit code 0 plus the `OK` marker.

## Also available in cmd/cqlite-storage (not exercised by this example)

The same bucket can be served over two more filesystem protocols by the
server command:

```sh
# SFTP (OpenSSH-compatible; password = secret key; host key persisted in <data>/sftp-host-key)
cqlite-storage -data ./storage-data -access-key K -secret-key S -sftp-addr 127.0.0.1:2222
sftp -P 2222 user@127.0.0.1

# FUSE mount (Linux only; loud error on other OSes — no stub mount)
cqlite-storage -data ./storage-data -access-key K -secret-key S -fuse-mount ~/mnt/files
```

SFTP is verified against the real OpenSSH `sftp` client in
`server/sftpapi` tests. FUSE speaks the raw `/dev/fuse` kernel protocol
(protocol unit-tested; mounting needs a Linux host with FUSE available).
