#!/usr/bin/env bash
# Run every Fuzz* target for FUZZTIME (default 30s each). `go test -fuzz`
# accepts one target in one package per run, so discover and loop.
set -euo pipefail
FUZZTIME="${FUZZTIME:-30s}"
fail=0
while IFS=: read -r file name; do
  pkg="./$(dirname "$file")"
  echo "== $pkg $name ($FUZZTIME)"
  go test "$pkg" -run '^$' -fuzz "^${name}\$" -fuzztime "$FUZZTIME" || fail=1
done < <(grep -rn '^func Fuzz' --include='*_test.go' . | sed -E 's#^\./##; s#^([^:]+):[0-9]+:func (Fuzz[A-Za-z0-9_]*)\(.*#\1:\2#')
exit $fail
