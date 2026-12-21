#!/bin/sh
# Use the same deterministic requests and fault points on both sides.
set -eu
cd "$(dirname "$0")"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export TARP_LEAN_CASES="$tmp/cases.json"
lake env lean -DwarningAsError=true --run Differential.lean > "$TARP_LEAN_CASES" || {
  cat "$TARP_LEAN_CASES" >&2
  exit 1
}
cd ..
go test -race -count=1 -v -tags leandiff -run '^TestLeanGroupCommit$' ./internal/engine > "$tmp/actual" 2>&1 || {
  cat "$tmp/actual" >&2
  exit 1
}
cat "$tmp/actual"
grep -q '^--- PASS: TestLeanGroupCommit (' "$tmp/actual"
