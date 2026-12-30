#!/usr/bin/env bash
# Rebuild the five SDK reports from archived sessions. No model or benchmark needed.
set -euo pipefail
umask 077
cd "$(dirname "$0")/../.."
unset VIRTUAL_ENV UV_PROJECT_ENVIRONMENT PYTHONPATH UV_PROJECT
work=$(mktemp -d)
work=$(cd "$work" && pwd -P)
trap 'rm -rf -- "$work"' EXIT
trap 'if [[ -f $work/log ]]; then tail -n 15 "$work/log" >&2; fi' ERR
export TMPDIR="$work"
root=$PWD
for stage in partial-reads-live coalesce-live adaptive-live pending-refresh-live adaptive-wake-live; do
    r=reports/$stage
    d=$(bash reports/archive-2026-12-30/restore-sdk.sh "$stage")
    (
        cd "$d"
        uv sync --locked --no-dev --no-editable -q
        py=$d/.venv/bin/python
        out=$r
        case "$stage" in
            partial-reads-live)
                (cd "$r" && "$py" -I summarize.py && "$py" -I timeline.py) ;;
            adaptive-wake-live)
                out=$work/review
                "$py" -I "$r/analyze.py" "$r" "$out"
                "$py" -I "$r/timeline.py" "$r" "$out" ;;
            *)
                "$py" -I "$r/analyze.py"
                "$py" -I "$r/timeline.py" ;;
        esac
        if [[ $stage == pending-refresh-live ]]; then
            "$py" -I "$r/crossover.py"
            envdir=$(bash "$r/prepare.sh")
            "$envdir/.venv/bin/python" -I "$r/audit_prompts.py" --snapshot "$envdir/snapshot"
        elif [[ $stage == adaptive-live ]]; then
            "$py" -I "$r/wait/reconstruct.py"
            "$py" -I "$r/wait/records.py"
            cmp "$root/$r/wait/inputs.jsonl" "$r/wait/inputs.jsonl"
            cmp "$root/$r/wait/records.csv" "$r/wait/records.csv"
        fi
        for f in "$root/$r"/*.csv "$root/$r/timeline.html"; do
            cmp "$f" "$out/${f##*/}"
        done
    ) > "$work/log" 2>&1
    printf 'PASS %s · %s sessions\n' "$stage" "$(wc -l < "$r/sessions.jsonl")"
done
