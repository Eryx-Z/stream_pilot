#!/usr/bin/env bash
# Offline replay only. The synthetic suite needs no external benchmark checkout.
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH="$PWD/src:$PWD/eval" PYTHONHASHSEED=10 PYTHONNOUSERSITE=1
export PYTHON_DOTENV_DISABLED=1 PYTHONDONTWRITEBYTECODE=1
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
if [[ $# -eq 1 && $1 == novel ]]; then
    exec bash scripts/replay_pre_progress.sh .venv/bin/python -P eval/handoff_report.py --verify --suite novel
elif [[ $# -ne 0 ]]; then
    echo "Usage: bash scripts/verify_handoff.sh [novel]" >&2
    exit 2
fi
py=runs/benchmarks/asynctool/.venv/bin/python
if [[ ! -x $py ]]; then
    echo "Prepare AsyncTool as described in reports/m6/README.md or use the novel option." >&2
    exit 1
fi
exec bash scripts/replay_pre_progress.sh "$py" -P eval/handoff_report.py --verify
