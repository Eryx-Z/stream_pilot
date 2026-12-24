#!/usr/bin/env bash
# Run after uv sync --locked and uv build --all-packages --wheel have populated the cache.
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
# Build the wheel from the source distribution so missing packaged files fail here.
uv build --all-packages --out-dir "$work/wheels"
python="$work/venv/bin/python"
install_wheel() {
    local extra
    local -a flags=() wheels=("$work"/wheels/streampilot-[0-9]*.whl)
    for extra in "$@"; do
        flags+=(--extra "$extra")
        case "$extra" in
            reports) wheels+=("$work"/wheels/streampilot_evaluation-*.whl) ;;
            benchmarks) wheels+=("$work"/wheels/streampilot_benchmarks-*.whl) ;;
        esac
    done
    uv venv --clear --python 3.12 "$work/venv"
    UV_PROJECT_ENVIRONMENT="$work/venv" uv sync --frozen --no-dev --no-install-workspace "${flags[@]}"
    uv pip install --python "$python" --no-deps "${wheels[@]}"
    uv pip check --python "$python"
}
install_wheel

# No editable import, PYTHONPATH, repository working directory or network service.
cp "$proof"/bridge/*audit.synthetic.jsonl "$work/"
"$python" -I - "$work"/wheels/streampilot-[0-9]*.tar.gz "$work"/wheels/*.whl > "$work/quickstart.py" <<'PY'
import sys
import tarfile
from pathlib import PurePosixPath
from zipfile import ZipFile

assert len(sys.argv[2:]) == 3
owners = {}
for wheel in sys.argv[2:]:
    with ZipFile(wheel) as archive:
        for name in archive.namelist():
            if name.startswith("streampilot/") and not name.endswith("/"):
                assert name not in owners, (name, owners.get(name), wheel)
                owners[name] = wheel

with tarfile.open(sys.argv[1]) as archive:
    files = {}
    for member in archive:
        path = PurePosixPath(member.name)
        assert not {".venv", ".superpowers", "node_modules", "__pycache__"}.intersection(path.parts), path
        files[PurePosixPath(*path.parts[1:]).as_posix()] = member
    assert "docs/images/playground.png" in files
    assert "src/streampilot/sdk.py" in files
    assert not any(name.startswith(("packages/", "reports/", "eval/", "tests/", "integrations/", "scripts/")) for name in files)
    sys.stdout.buffer.write(archive.extractfile(files["examples/quickstart.py"]).read())
PY
# Exercise the SDK and CLI before installing any optional dependencies.
(
    cd "$work"
    "$python" -I quickstart.py | grep -Fx 'COMPLETED 雪松'
    "$python" -I - <<'PY'
from importlib.util import find_spec
from streampilot.replay_view import render_agent

for package in ("openpyxl", "fastapi", "uvicorn", "streampilot.evaluation",
                "streampilot.benchmarks", "streampilot.runtime", "streampilot.replay_view.projection"):
    assert find_spec(package) is None, package
PY
    "$python" -I -m streampilot --help >/dev/null
    for command in playground integration demo manifest serve evaluate replay report view; do
        "$python" -I -m streampilot "$command" --help >/dev/null
    done
    check_missing() {
        local extra=$1 code=0
        shift
        "$python" -I -m streampilot "$@" 2>err || code=$?
        [[ $code == 2 ]]
        grep -F "streampilot[$extra]" err
    }
    check_missing web playground
    check_missing benchmarks benchmarks
    check_missing benchmarks integration compare
    check_missing reports demo
    check_missing reports manifest --out manifest.json
    check_missing web,reports serve
)
install_wheel web
"$python" -I -c 'from streampilot.demo import create_app; create_app()'
install_wheel reports
"$python" -I -c 'from importlib.util import find_spec; assert find_spec("streampilot.benchmarks") is None'
"$python" -I -m streampilot demo --out "$work/reports-only" >/dev/null
install_wheel benchmarks
"$python" -I - <<'PY'
from importlib.util import find_spec
from streampilot import benchmarks
for package in ("openpyxl", "streampilot.evaluation", "streampilot.runtime"):
    assert find_spec(package) is None, package
PY
"$python" -I -m streampilot integration manifest --experiment E0 --track local --seed 42 --split dev --out "$work/bench.json"
test -s "$work/bench.json"
install_wheel web reports benchmarks
cp configs/integration.toml "$work/"
cp -R reports/p05/{E0,E2} "$work/"
cp -R reports/p05-idle/{dev-v2,holdout-v2,holdout-v1} "$work/"
cp eval/stream_01.py "$work/"
cp reports/p05-idle/stream-01.json "$work/"
cp eval/agent_02.py reports/m2-agent/{agent-02,transfer}.jsonl "$work/"
cp eval/archived_sdk.py eval/agent-v1.zip "$work/"
cp eval/{recovery_01,write_01,verify_paired,m3_report}.py "$work/"
cp -R reports/m3 "$work/"
cp eval/heartbeat_{01,cases,cadence,sensitivity}.py "$work/"
cp -R reports/{m2-agent,m4} "$work/"
cp eval/{architecture,architecture_controls,architecture_fixtures,architecture_plan}.py "$work/"
cp eval/{stream_benchmark,stream_score,stream_trial}.py "$work/"
cp -R reports/m6 "$work/"
cd "$work"
"$work/venv/bin/streampilot" playground --help >/dev/null
"$python" -I - <<'PY'
from importlib.resources import files

from streampilot.demo import create_app

create_app()
root = files("streampilot")
assert (root / "py.typed").is_file()
assert (root / "demo" / "reports.json").is_file()
assert (root / "planning" / "aliases.json").is_file()
assert not any((root.parent / name).exists() for name in ("archived_sdk.py", "agent-v1.zip"))
for name in ("index.html", "mark.svg", "playground.css", "playground.js"):
    assert (root / "demo" / "static" / name).read_bytes(), name
print("PASS · wheel 中的 SDK、终端入口与交互演示资源")
PY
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
run_cli integration demo --config integration.toml --case delivery-switch-01 --out delivery
"$python" -I stream_01.py
"$python" -I stream_01.py --verify stream-01.json
"$python" -I agent_02.py --verify agent-02.jsonl
"$python" -I agent_02.py --transfer --verify transfer.jsonl
# Only the staged evaluation scripts may import each other. StreamPilot must
# resolve from the installed wheel, including its offline HTML, CSS and JS.
run_staged_eval() {
    "$python" -I -c 'import sys,runpy
sys.path.append(".")
runpy.run_module(sys.argv.pop(1), run_name="__main__")' "$@"
}
run_staged_eval m3_report m3 --out m3-rebuilt.html
cmp m3/replay.html m3-rebuilt.html
run_staged_eval heartbeat_01 --root m4
run_staged_eval heartbeat_cadence --root m4
run_staged_eval heartbeat_sensitivity --root m4/sensitivity
run_staged_eval architecture_fixtures --verify m6
run_staged_eval architecture_fixtures --compare-protocols
run_staged_eval architecture_plan --verify m6
for dataset in E0 E2 dev-v2 holdout-v2 holdout-v1; do
    experiment=E2
    if [[ "$dataset" == E0 ]]; then experiment=E0; fi
    run_cli integration compare --experiment "$experiment" --manifest "$dataset/manifest.json" \
        --results "$dataset" --out "verified-$dataset"
    for file in summary.json report.md trials.csv pairs.csv; do
        cmp "$dataset/$file" "verified-$dataset/$file"
    done
done
"$python" -I - <<'PY'
import json
from hashlib import sha256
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
delivery = json.loads(Path("delivery/verdict.json").read_text())
assert delivery["passed"] and len(delivery["cases"]) == 4
assert delivery["cases"]["late"]["late_effects"] == 1
assert delivery["cases"]["before"]["late_effects"] == 0
book = sha256(Path("delivery/report.xlsx").read_bytes()).hexdigest()
assert book in Path("delivery/replay.html").read_text()
print("PASS · 公开协议轨迹、独立安装、流式事件循环、Agent 会话与增量恢复、写入对账、只读心跳、M6 脚本与题单、两种回调顺序、澄清、重放、报告、模拟收件箱、E0/E2 配对归档和离线查看器")
PY
