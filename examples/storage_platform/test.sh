#!/bin/sh
# Runs the storage_platform example and checks it exits 0 and prints OK.
set -eu
cd "$(dirname "$0")/../.."
GO="${GO:-go}"
out="$("$GO" run ./examples/storage_platform)"
echo "$out"
echo "$out" | grep -qx "OK"
