#!/usr/bin/env bash
# Recreate the layout expected by the original, checksum-pinned validation script.
set -euo pipefail
umask 077
root=$(cd -- "$(dirname -- "$0")/.." && pwd -P)
bench="$root/packages/benchmarks"
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
mkdir -p "$stage/scripts" "$stage/src/streampilot/adapters"
ln -s "$root/reports" "$stage/reports"
cp "$bench/src/streampilot_benchmarks/__init__.py" "$stage/src/streampilot/"
cp "$bench/src/streampilot_benchmarks/adapters/"*.py "$stage/src/streampilot/adapters/"
cp "$bench/scripts/validate_upstream.sh" "$stage/scripts/"
bash "$stage/scripts/validate_upstream.sh" "$@"
