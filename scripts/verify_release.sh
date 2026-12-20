#!/usr/bin/env bash
# Run after uv sync --locked and uv build --wheel have populated the cache.
set -euo pipefail
umask 077
export UV_OFFLINE=1
cd "$(dirname "$0")/.."
proof=reports/public_validation
for dir in "$proof" "$proof/docker" "$proof/bridge"; do
    (cd "$dir" && sha256sum --quiet --check SHA256SUMS)
done
sha256sum --quiet --check "$proof/bridge/sources.sha256"

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
uv build --wheel --out-dir "$work/wheels"
UV_PROJECT_ENVIRONMENT="$work/venv" uv sync --frozen --no-dev --no-install-project --python 3.12
python="$work/venv/bin/python"
uv pip install --python "$python" --no-deps "$work"/wheels/*.whl
uv pip check --python "$python"

# No editable import, PYTHONPATH, repository working directory or network service.
cp "$proof"/bridge/*audit.synthetic.jsonl "$work/"
cd "$work"
audit_trace() {
    "$python" -I -m streampilot.adapters.async_rbench_audit < "$1" \
        | "$python" -I -c 'import sys,json
assert json.load(sys.stdin) == dict(artifacts=1, consumed=3, presentations=int(sys.argv[1]))' "$2"
}
audit_trace audit.synthetic.jsonl 3
audit_trace after-consumed.audit.synthetic.jsonl 4
run_cli() {
    "$python" -I -m streampilot "$@"
}
for suite in asynctool swe-shift contrast; do
    run_cli benchmarks "$suite" --help >/dev/null
done
run_cli benchmarks asynctool sample --help >/dev/null
demo=(demo --case report-switch-01.B --provider fixture-replay)
run_cli "${demo[@]}" --out forward
run_cli "${demo[@]}" --reverse --out reverse
run_cli "${demo[@]}" --clarify --out clarify
for dir in forward reverse; do
    run_cli replay --run-dir "$dir" --case report-switch-01.B --policy patch_async --repeat 1
done
run_cli report --run-dir forward --out report
run_cli view --run-dir forward reverse --out replay.html
"$python" -I - <<'PY'
import json
from pathlib import Path

from streampilot.evaluation import manifest

assert manifest.code_identity()["origin"] == "installed"
assert Path("replay.html").stat().st_size > 0
summary = json.loads(Path("report/report.json").read_text())["summary"]["patch_async"]
assert summary["strict_success"] == summary["planned"] == 1
reports = []
for name in ("forward", "reverse", "clarify"):
    folder = Path(name) / "runs/report-switch-01.B/patch_async/1"
    record = json.loads((folder / "run.json").read_text())
    score = json.loads((folder / "scores.json").read_text())
    state = record["state"]
    books = list(folder.rglob("report.xlsx"))
    if name == "clarify":
        assert state["status"] == "WAITING_USER" and state["freeze_reason"] == "CLARIFY"
        assert not score["strict_success"] and state["head_id"] is None and not books
    else:
        assert record["reverse"] == (name == "reverse")
        assert state["status"] == "SUCCEEDED" and score["strict_success"] and not score["violations"]
        assert len(books) == 1
        reports.append(books[0].read_bytes())
assert reports[0] == reports[1]
print("PASS · 公开协议轨迹、独立安装、两种回调顺序、澄清、重放、报告和离线查看器")
PY
