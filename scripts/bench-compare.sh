#!/usr/bin/env bash
# A/B benchmark: run the core and geo benchmarks on a baseline git ref and on the
# working tree, interleaved to cancel machine drift, then compare with benchstat.
#
#   scripts/bench-compare.sh [BASE_REF] [ROUNDS]
#
# BASE_REF defaults to HEAD. Benchmarks in bench_core_test.go and
# internal/geo/bench_test.go use only API present in both trees, so they are
# copied into the baseline checkout before running.
set -euo pipefail
BASE_REF="${1:-HEAD}"
ROUNDS="${2:-3}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WORK="$(mktemp -d)"
trap 'git -C "$ROOT" worktree remove --force "$WORK/base" >/dev/null 2>&1 || true; rm -rf "$WORK"' EXIT
command -v benchstat >/dev/null || { echo "install benchstat: go install golang.org/x/perf/cmd/benchstat@latest"; exit 1; }

git -C "$ROOT" worktree add -f "$WORK/base" "$BASE_REF" >/dev/null
cp "$ROOT/bench_core_test.go" "$WORK/base/"
mkdir -p "$WORK/base/internal/geo" && cp "$ROOT/internal/geo/bench_test.go" "$WORK/base/internal/geo/"

run() { (cd "$1" && go test -run '^$' -bench "$2" -benchmem -benchtime=300ms -count=2 "${@:3}"); }
for i in $(seq "$ROUNDS"); do
  echo "round $i/$ROUNDS" >&2
  run "$WORK/base" 'BenchmarkCore|BenchmarkGeo|BenchmarkContains' . ./internal/geo >>"$WORK/base.txt"
  run "$ROOT"      'BenchmarkCore|BenchmarkGeo|BenchmarkContains' . ./internal/geo >>"$WORK/new.txt"
done
benchstat "$WORK/base.txt" "$WORK/new.txt"
