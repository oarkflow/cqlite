#!/bin/sh
# Usage: ./run-linux.sh <output-dir> [count]
set -eu
cd "$(dirname "$0")"
mkdir -p "$1"
out=$(cd "$1" && pwd)
count=${2:-5}
image=${IMAGE:-redis:latest}
CGO_ENABLED=1 GOOS=linux GOARCH=arm64 CC="zig cc -target aarch64-linux-musl" \
	go test -c -ldflags '-linkmode external -extldflags -static' -o "$out/bench.test" .
# Data lives on the container's own filesystem, not on a slow host mount.
run() {
	docker run --rm -v "$out:/out:ro" -w /tmp --entrypoint /out/bench.test "$@"
}
for e in sqlite badger cqlite cqlite-kv; do
	run -e ENGINE=$e -e RECORDS="${RES_RECORDS:-1000000}" "$image" \
		-test.run '^TestResources$' -test.v | grep '^RES|' || echo "RES|$e|FAILED"
done | tee "$out/resources.txt"
run "$image" -test.run '^$' -test.bench 'KV|Durable/(sqlite|badger|cqlite|cqlite-kv)$' \
	-test.benchtime 1s -test.count "$count" -test.timeout 90m >"$out/bench.txt" 2>&1
tail -3 "$out/bench.txt"
