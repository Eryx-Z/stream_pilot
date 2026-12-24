#!/usr/bin/env bash
# Replay captured model responses against the pinned AsyncTool installation.
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONHASHSEED=10 PYTHONNOUSERSITE=1
export PYTHON_DOTENV_DISABLED=1 PYTHONDONTWRITEBYTECODE=1
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
if [[ ${1:-} == completion ]]; then
    exec bash scripts/replay_pre_progress.sh --completion runs/benchmarks/asynctool/.venv/bin/python -P eval/asynctool_completion_report.py
fi
if [[ ${1:-} == progress ]]; then
    exec bash scripts/replay_pre_progress.sh --progress runs/benchmarks/asynctool/.venv/bin/python -P eval/asynctool_progress_report.py
fi
exec bash scripts/replay_pre_progress.sh runs/benchmarks/asynctool/.venv/bin/python -P eval/asynctool_revision_report.py
