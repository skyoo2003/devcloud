#!/usr/bin/env bash
# Runs TestVerify from each of the three starting tables at the same time.
# Arguments go to the test binary, for example -test.short or -show-known.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
CGO_ENABLED=0 go test -c -tags verify -o "$out/verify.test" ./internal/services/dynamodb
cd internal/services/dynamodb # the known list is read from testdata/
pids=()
for start in 1 2 3; do
  "$out/verify.test" -test.v -test.run TestVerify -start "$start" "$@" >"$out/$start.log" 2>&1 &
  pids+=($!)
done
status=0
for start in 1 2 3; do
  wait "${pids[start - 1]}" || status=1
  echo "== starting table $start"
  grep -v '^=== RUN' "$out/$start.log"
done
exit $status
