#!/usr/bin/env bash
# Check the reviewed historical bundles before running their included analysis.
set -euo pipefail
umask 077
repo=$(cd "$(dirname "$0")/.." && pwd)
bundles=$(cd "${1:-$repo/dist/performance}" && pwd)
mkdir -p "$repo/dist"
work=$(mktemp -d "$repo/dist/.recheck.XXXXXXXX")
export TMPDIR="$work"
trap 'rm -rf -- "$work"' EXIT
(cd "$bundles" && sha256sum --check "$repo/reports/experiments.sha256")
for study in qwen4-h1 qwen4-h2 qwen4-h3; do
    unzip -q "$bundles/$study.zip" -d "$work"
    if ! bash "$work/$study/reproduce.sh" > "$work/$study.log" 2>&1; then
        tail -n 20 "$work/$study.log" >&2
        exit 1
    fi
    tail -n 1 "$work/$study.log"
done
