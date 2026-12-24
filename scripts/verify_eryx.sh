#!/usr/bin/env bash
# Offline replay of the published Pi and M6-load evidence. No SSH or model.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
repo=$PWD
root=reports/eryx-32
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
export PYTHONPATH="$repo/src:$repo/packages/benchmarks/src:$repo/eval" PYTHONHASHSEED=10 PYTHONNOUSERSITE=1
export PYTHON_DOTENV_DISABLED=1 PYTHONDONTWRITEBYTECODE=1
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1

for run in pi stagger; do
    echo "Pi $run"
    .venv/bin/python -P eval/pi_report.py --root "$root/$run"
done
.venv/bin/python -P eval/eryx_evidence.py --root "$root"

# The verifier hashes archived sources in place. Only trial data is unpacked.
py="$repo/runs/benchmarks/asynctool/.venv/bin/python"
mkdir "$work"/{e1,e2-paused}
cp "$root/e1"/{backend.json,manifest.json,grades.json,summary.json,sessions.csv} "$work/e1/"
gzip -cd "$root/e1/trials.jsonl.gz" > "$work/e1/trials.jsonl"
cp "$root/e2-paused"/{backend.json,manifest.json} "$work/e2-paused/"
gzip -cd "$root/e2-paused/journal.jsonl.gz" > "$work/e2-paused/journal.jsonl"
"$py" -P eval/architecture_load.py --verify --root "$work/e1"
"$py" -P eval/architecture_load.py --verify-prefix --root "$work/e2-paused"
.venv/bin/python -P eval/eryx_diagnosis.py --root "$root"
