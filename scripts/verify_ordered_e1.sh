#!/usr/bin/env bash
# Recheck scored E1 data locally. No inference, no SSH, no writes to the reports.
set -euo pipefail
umask 077
if [[ ${1:-} != --archived ]]; then
    cd "$(dirname "$0")/.."
    exec bash scripts/replay_pre_progress.sh bash scripts/verify_ordered_e1.sh --archived
fi
export PYTHONPATH="$PWD/src:$PWD/eval" PYTHONHASHSEED=10 PYTHONNOUSERSITE=1
export PYTHON_DOTENV_DISABLED=1 PYTHONDONTWRITEBYTECODE=1
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
py="$PWD/runs/benchmarks/asynctool/.venv/bin/python"
root=reports/protocol-e1/ordered
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT

"$py" -P eval/protocol_e1.py --verify --root "$root/protocol"
for i in 1 2; do
    echo "JSONL handoff pair $i"
    "$py" -P eval/protocol_handoff.py --verify --repeat "$i" --root "$root/hint$i"
    echo "M6-load E1 repetition $i"
    recorded="$root/rep$i"
    dest="$work/rep$i"
    mkdir "$dest"
    cp "$recorded"/{backend.json,manifest.json,grades.json,summary.json,sessions.csv} "$dest/"
    gzip -cd "$recorded/trials.jsonl.gz" > "$dest/trials.jsonl"
    "$py" -P eval/architecture_load.py --verify --root "$dest"
    "$py" -P eval/architecture_overlap.py --root "$recorded"
done

for arm in Message Finish; do
    echo "Native handoff pair $arm"
    "$py" -P "$root/transfer.py" --verify --arm "$arm" --root "$root/transfer-$arm"
done
"$py" -P "$root/audit_misses.py"
"$py" -P "$root/analysis.py"

# Optional independent check against the public parameter type annotations.
if [[ -n "${SCHEMA_PATH:-}" ]]; then
    PYTHONPATH="$SCHEMA_PATH:$PYTHONPATH" "$py" -P "$root/audit_catalog.py" > "$work/contracts.json"
    cmp "$work/contracts.json" "$root/contracts.json"
    echo "Catalog and zero-argument calls verified"
fi
