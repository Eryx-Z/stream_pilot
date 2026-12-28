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
(cd packages/benchmarks && sha256sum --quiet --check "../../$proof/bridge/sources.sha256")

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

assert len(sys.argv[2:]) == 2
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
    assert "docs/runtime.md" in files
    assert "src/streampilot/sdk.py" in files
    assert not any(name.startswith(("packages/", "reports/", "eval/", "tests/", "integrations/", "scripts/", "src/streampilot/adapters/")) for name in files)
    sys.stdout.buffer.write(archive.extractfile(files["examples/quickstart.py"]).read())
PY
# Exercise the SDK and CLI before installing any optional dependencies.
(
    cd "$work"
    "$python" -I quickstart.py | grep -Fx 'COMPLETED 雪松'
    "$python" -I - <<'PY'
import sys
from importlib.util import find_spec
from streampilot import Agent, VllmChat
from streampilot.execution import contracts
from streampilot.replay_view import render_agent

assert not hasattr(contracts, "INBOX")
assert "streampilot.optimizations" not in sys.modules
from streampilot.agent.protocol import ObservedAdapter
from streampilot.optimizations.prefill import AsyncPrefill
agent = Agent(VllmChat("http://127.0.0.1:18086/v1"), {}, protocol=AsyncPrefill(), verify=lambda *_: True)
assert isinstance(agent.adapter(), ObservedAdapter)

for package in ("openpyxl", "fastapi", "uvicorn", "streampilot.evaluation",
                "streampilot.benchmarks", "streampilot.adapters", "streampilot.planning", "streampilot.execution.decisions",
                "streampilot.execution.inbox",
                "streampilot.runtime", "streampilot.replay_view.projection"):
    assert find_spec(package) is None, package
PY
    "$python" -I -m streampilot --help >/dev/null
    for command in playground integration benchmarks; do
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
    for command in demo manifest serve evaluate replay report view; do
        if "$python" -I -m streampilot "$command" --help >/dev/null 2>&1; then exit 1; fi
    done
)
install_wheel web
"$python" -I -c 'from streampilot.demo import create_app; create_app()'
install_wheel benchmarks
"$python" -I - <<'PY'
import sys
from importlib.util import find_spec
from streampilot import benchmarks
from streampilot.adapters import async_rbench, async_rbench_audit
from streampilot.execution.decisions import decide
from streampilot.execution.inbox import INBOX, Inbox, authorize
from streampilot.execution.limits import Limits
from streampilot.planning.online import EvidencePlan
from streampilot.planning.progress import assess_all
from streampilot.planning.requirements import derive_requirements

assert "streampilot.core" not in sys.modules
assert INBOX.completion_validator == "inbox.sent.v1"
assert "async_rbench" not in sys.modules
assert find_spec("streampilot.adapters._upstream_probe") is not None
for package in ("openpyxl", "streampilot.evaluation", "streampilot.runtime"):
    assert find_spec(package) is None, package
PY
"$python" -I -m streampilot integration manifest --experiment E0 --track local --seed 42 --split dev --out "$work/bench.json"
test -s "$work/bench.json"
install_wheel web benchmarks
cp -R reports/p05/{E0,E2} "$work/"
cp -R reports/p05-idle/{dev-v2,holdout-v2,holdout-v1} "$work/"
cp eval/stream_01.py "$work/"
cp reports/p05-idle/stream-01.json "$work/"
cp eval/{agent_02,architecture,architecture_fixtures}.py "$work/"
cp eval/{stream_benchmark,stream_score,stream_trial}.py "$work/"
cd "$work"
"$work/venv/bin/streampilot" playground --help >/dev/null
"$python" -I - <<'PY'
from importlib.resources import files

from streampilot.demo import create_app

create_app()
root = files("streampilot")
assert (root / "py.typed").is_file()
assert (root / "demo" / "reports.json").is_file()
from streampilot._identity import code_identity
from importlib.util import find_spec
assert code_identity()["origin"] == "installed"
for name in ("api", "runtime", "evaluation", "agent.monitor", "agent._append", "agent.snapshot", "scheduling", "core.publication"):
    assert find_spec(f"streampilot.{name}") is None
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
"$python" -I - <<'PY'
import asyncio
import sys

sys.path.append(".")
from streampilot import Agent, Finish, ProposalProtocol, Text
from streampilot.agent import dump_trace, replay_trace
from streampilot.replay_view import render_agent

async def answer(turn):
    yield Text("ok")
    yield Finish()

async def smoke():
    agent = Agent(answer, {}, verify=lambda turn, text: text == "ok", protocol=ProposalProtocol())
    async with agent.start("test") as session:
        result = await session.result()
    raw = dump_trace(result)
    assert replay_trace(raw)[-1].kind == "run.completed"
    assert "test-run" in render_agent({"test-run": {"example": raw}})

asyncio.run(smoke())
PY
echo "PASS · 独立安装、SDK、交互演示、公开协议、流式调用、回放、E0/E2 配对归档"
