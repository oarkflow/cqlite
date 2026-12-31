#!/bin/sh
# Usage: ./run.sh <output-dir> [count]
# Runs every comparison sequentially and writes one file per group.
set -u
cd "$(dirname "$0")"
out=$1
count=${2:-5}
mkdir -p "$out"
export GOWORK=off
go test -c -o "$out/vb.test" . || exit 1
# Velocity v2's kernel logs on the same line as the benchmark name; cut the log
# text off and keep the name so the result that follows stays attached to it.
strip='/kernel booted/ { sub(/[0-9]{4}\/[0-9]{2}\/[0-9]{2} .*/, ""); if ($0 ~ /^Benchmark/) printf "%s", $0; next } { print }'
for group in KVPut KVPutParallel KVBatch100 KVRead SQLRead SQLWrite ObjectPut ObjectGet ObjectList1000 Secret FTSIndex FTSQuery FTSQueryAfterWrite VectorSearch Graph Erasure Audit; do
	echo "== $group $(date +%T) $(uptime | sed 's/.*averages: //')"
	"$out/vb.test" -test.run '^$' -test.bench "^Benchmark$group\$" -test.count "$count" -test.benchtime "$([ "$group" = FTSQueryAfterWrite ] && echo 30x || echo "${BENCHTIME:-500ms}")" \
		-test.timeout 60m 2>&1 | awk "$strip" >"$out/$group.txt"
	grep -E '^(FAIL|panic)|--- FAIL' "$out/$group.txt" | head -3
done
echo "== done $(date +%T)"
