#!/usr/bin/env bash
# Build the SDK and Pi from a product-only source tree, including uncommitted edits.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
tar --exclude='__pycache__' --exclude='*.py[co]' --exclude='.pytest_cache' \
    --exclude='node_modules' --exclude='.venv' -cf - \
    .gitignore .python-version pyproject.toml uv.lock README.md src examples tests integrations/pi \
    docs/{event-runtime.md,runtime.md,images/playground.png} scripts/verify_release.sh \
    | tar -xf - -C "$work"
cd "$work"
# Reject links back to a checkout, sibling projects, or an existing environment.
if find . -type l -print | grep .; then
    echo "Expected a self-contained SDK and Pi source tree" >&2
    exit 1
fi
unset PYTHONPATH NODE_PATH VIRTUAL_ENV UV_PROJECT_ENVIRONMENT UV_PROJECT
uv sync --locked --no-dev --no-editable
.venv/bin/python -I - <<'PY'
from importlib.util import find_spec
from pathlib import Path
import streampilot

assert Path(streampilot.__file__).resolve().is_relative_to(Path(".venv").resolve())
for name in ("streampilot_benchmarks", "streampilot.execution.inbox", "eval", "pytest", "fastapi"):
    assert find_spec(name) is None, name
PY
.venv/bin/python -I examples/quickstart.py | grep -Fx 'COMPLETED 雪松'
.venv/bin/python -I examples/partial_reads.py | grep -Fx 'COMPLETED app.py:42 · passed'
npm --prefix integrations/pi ci --ignore-scripts --no-audit --no-fund
npm --prefix integrations/pi run check
npm --prefix integrations/pi test
npm --prefix integrations/pi run demo

uv sync --locked
uv run --frozen ruff check src tests examples
uv run --frozen ruff format --check src tests examples
if [[ "${WITH_BROWSER:-0}" == 1 ]]; then
    uv run --frozen --with playwright==1.64.0 python -m pytest -q -rs
else
    uv run --frozen pytest -q -rs
fi
bash scripts/verify_release.sh
echo "PASS · 独立源码目录内完成 SDK 与 Pi 验收"
