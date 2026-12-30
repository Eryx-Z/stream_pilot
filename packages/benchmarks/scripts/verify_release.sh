#!/usr/bin/env bash
# Warm the cache with uv sync --locked and uv build --wheel first.
set -euo pipefail
umask 077
export UV_OFFLINE=1
cd "$(dirname "$0")/../../.."
proof=reports/public_validation
for dir in "$proof" "$proof/docker" "$proof/bridge"; do
    (cd "$dir" && sha256sum --quiet --check SHA256SUMS)
done
# The original evidence pins file bytes under their historical import paths.
sed 's#  src/streampilot/#  src/streampilot_benchmarks/#' "$proof/bridge/sources.sha256" \
    | (cd packages/benchmarks && sha256sum --quiet --check -)

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
# Build the wheel from the source distribution so missing packaged files fail here.
uv build --out-dir "$work/wheels"
python="$work/venv/bin/python"
(cd packages/benchmarks && uv build --out-dir "$work/wheels")
uv venv --python 3.12 "$work/venv"
UV_PROJECT_ENVIRONMENT="$work/venv" uv sync --locked --project packages/benchmarks --no-dev --no-install-local
uv pip install --python "$python" --no-deps "$work"/wheels/*.whl
uv pip check --python "$python"
cp "$proof"/bridge/*audit.synthetic.jsonl "$work/"
cp examples/quickstart.py "$work/"
"$python" -I - "$work"/wheels/*.whl <<'PY'
import sys
from zipfile import ZipFile

sdk, extension = sys.argv[1:]
with ZipFile(sdk) as base, ZipFile(extension) as extra:
    assert set(base.namelist()).isdisjoint(extra.namelist())
    assert all(path.startswith(("streampilot_benchmarks/", "streampilot_benchmarks-")) for path in extra.namelist())
from streampilot_benchmarks._identity import code_identity
assert code_identity()["origin"] == "installed"
from importlib.util import find_spec
from streampilot_benchmarks import benchmarks
from streampilot_benchmarks.adapters import async_rbench, async_rbench_audit
from streampilot_benchmarks.execution.decisions import decide
from streampilot_benchmarks.execution.inbox import INBOX, Inbox, authorize
from streampilot.execution.limits import Limits
from streampilot_benchmarks.planning.online import EvidencePlan
from streampilot_benchmarks.planning.progress import assess_all
from streampilot_benchmarks.planning.requirements import derive_requirements

assert "streampilot.core" not in sys.modules
assert INBOX.completion_validator == "inbox.sent.v1"
assert "async_rbench" not in sys.modules
assert find_spec("streampilot_benchmarks.adapters._upstream_probe") is not None
for package in ("openpyxl", "streampilot.evaluation", "streampilot.runtime"):
    assert find_spec(package) is None, package
PY
"$python" -I -m streampilot_benchmarks integration manifest --experiment E0 --track local --seed 42 --split dev --out "$work/bench.json"
test -s "$work/bench.json"
UV_PROJECT_ENVIRONMENT="$work/venv" uv sync --locked --no-dev --extra web --no-install-project --inexact
uv pip check --python "$python"
cp -R reports/p05/{E0,E2} "$work/"
cp -R reports/p05-idle/{dev-v2,holdout-v2,holdout-v1} "$work/"
cp eval/stream_01.py "$work/"
cp reports/p05-idle/stream-01.json "$work/"
cp eval/{agent_02,architecture,architecture_fixtures}.py "$work/"
cp eval/{stream_benchmark,stream_score,stream_trial}.py "$work/"
cd "$work"
"$work/venv/bin/streampilot" --help >sdk-help-with-extension
"$work/venv/bin/streampilot" playground --help >/dev/null
"$work/venv/bin/streampilot-benchmarks" --help >/dev/null
"$python" -I -c 'from streampilot.demo import create_app; create_app()'
audit_trace() {
    "$python" -I -m streampilot_benchmarks.adapters.async_rbench_audit < "$1" \
        | "$python" -I -c 'import sys,json
assert json.load(sys.stdin) == dict(artifacts=1, consumed=3, presentations=int(sys.argv[1]))' "$2"
}
audit_trace audit.synthetic.jsonl 3
audit_trace after-consumed.audit.synthetic.jsonl 4
run_cli() {
    "$python" -I -m streampilot_benchmarks "$@"
}
for suite in asynctool swe-shift swe-verified contrast; do
    run_cli "$suite" --help >/dev/null
done
run_cli asynctool sample --help >/dev/null
"$python" -I stream_01.py
"$python" -I stream_01.py --verify stream-01.json
# Only the staged evaluation scripts may import each other. StreamPilot must
# resolve from the installed wheel, including its offline HTML, CSS and JS.
run_staged_eval() {
    "$python" -I -c 'import sys,runpy
sys.path.append(".")
runpy.run_module(sys.argv.pop(1), run_name="__main__")' "$@"
}
run_staged_eval architecture_fixtures --compare-protocols
for dataset in E0 E2 dev-v2 holdout-v2 holdout-v1; do
    experiment=E2
    if [[ "$dataset" == E0 ]]; then experiment=E0; fi
    run_cli integration compare --experiment "$experiment" --manifest "$dataset/manifest.json" \
        --results "$dataset" --out "verified-$dataset"
    for file in summary.json report.md trials.csv pairs.csv; do
        cmp "$dataset/$file" "verified-$dataset/$file"
    done
done
# Removing the add-on must leave the SDK CLI and imports intact.
uv pip uninstall --python "$python" streampilot-benchmarks
uv pip check --python "$python"
test ! -e "$work/venv/bin/streampilot-benchmarks"
"$python" -I -c 'from importlib.util import find_spec; assert find_spec("streampilot_benchmarks") is None'
"$work/venv/bin/streampilot" --help | cmp sdk-help-with-extension -
"$python" -I quickstart.py | grep -Fx 'COMPLETED 雪松'
echo "PASS · 双包安装与卸载、公开协议、流式调用、E0/E2 配对归档"
