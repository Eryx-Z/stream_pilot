#!/usr/bin/env bash
# Build the original inspection target as data and a separate, live SDK install.
# Only this temporary copy is patched. No models are contacted.
set -euo pipefail
cd "$(dirname "$0")/../.."
unset PYTHONPATH VIRTUAL_ENV UV_PROJECT_ENVIRONMENT UV_PROJECT
d=$(mktemp -d)
p=reports/pending-refresh-live
mkdir "$d/old"
tar --exclude='__pycache__' --exclude='*.py[co]' -cf - \
    .gitignore .python-version pyproject.toml uv.lock README.md src examples \
    docs/{event-runtime.md,runtime.md,images/playground.png} \
    | tar -xf - -C "$d/old"
cp -R "$d/old/." "$d/"
patch --batch --fuzz=0 -s -d "$d/old" -p1 < "$p/inspection-source.patch"
tar -cf - reports/partial-reads-live/run.py \
    reports/adaptive-live/{environment.json,collect.py,design.py} "$p/rerun.py" \
    | tar -xf - -C "$d"
cd "$d"
uv sync --locked --no-dev --no-editable >&2
uv build --wheel --out-dir "$d/wheels" "$d/old" >&2
.venv/bin/python -I -m zipfile -e wheels/streampilot-*.whl snapshot
.venv/bin/python -I - <<'PY'
import sys
from pathlib import Path
sys.path.insert(0, "reports/pending-refresh-live")
import rerun
rerun.prepare(Path("snapshot"))
PY
printf '%s\n' "$d"
