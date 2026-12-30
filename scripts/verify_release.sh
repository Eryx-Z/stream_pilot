#!/usr/bin/env bash
# Warm the cache with uv sync --locked and uv build --wheel first.
set -euo pipefail
umask 077
export UV_OFFLINE=1
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
# Build the wheel from the source distribution so missing packaged files fail here.
uv build --out-dir "$work/wheels"
python="$work/venv/bin/python"
install_wheel() {
    uv venv --clear --python 3.12 "$work/venv"
    UV_PROJECT_ENVIRONMENT="$work/venv" uv sync --locked --no-dev --no-install-project "$@"
    uv pip install --python "$python" --no-deps "$work"/wheels/streampilot-[0-9]*.whl
    uv pip check --python "$python"
}
install_wheel

"$python" -I - "$work"/wheels/streampilot-[0-9]*.tar.gz "$work"/wheels/*.whl <<'PY'
import sys
import tarfile
from pathlib import Path, PurePosixPath
from zipfile import ZipFile

assert len(sys.argv[2:]) == 1
with ZipFile(sys.argv[2]) as archive:
    assert all(name.startswith(("streampilot/", "streampilot-")) for name in archive.namelist())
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
    for example in ("quickstart.py", "partial_reads.py"):
        data = archive.extractfile(files[f"examples/{example}"]).read()
        (Path(sys.argv[1]).parent.parent / example).write_bytes(data)
PY
# Exercise the SDK and CLI before installing any optional dependencies.
(
    cd "$work"
    "$python" -I quickstart.py | grep -Fx 'COMPLETED 雪松'
    "$python" -I partial_reads.py | grep -Fx 'COMPLETED app.py:42 · passed'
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

for package in ("streampilot_benchmarks", "openpyxl", "fastapi", "uvicorn", "streampilot.evaluation",
                "streampilot._identity", "streampilot.asynctool", "streampilot.benchmarks", "streampilot.adapters", "streampilot.planning", "streampilot.execution.decisions",
                "streampilot.execution.inbox",
                "streampilot.runtime", "streampilot.replay_view.projection"):
    assert find_spec(package) is None, package
PY
    "$python" -I -m streampilot --help >/dev/null
    "$python" -I -m streampilot playground --help >/dev/null
    code=0
    "$python" -I -m streampilot playground 2>err || code=$?
    [[ $code == 2 ]]
    grep -F 'streampilot[web]' err
    for command in integration benchmarks demo manifest serve evaluate replay report view; do
        if "$python" -I -m streampilot "$command" --help >/dev/null 2>&1; then exit 1; fi
    done
)
install_wheel --extra web
cd "$work"
"$work/venv/bin/streampilot" playground --help >/dev/null
"$python" -I - <<'PY'
from importlib.resources import files

from streampilot.demo import create_app

create_app()
root = files("streampilot")
assert (root / "py.typed").is_file()
assert (root / "demo" / "reports.json").is_file()
from importlib.util import find_spec
for name in ("api", "runtime", "evaluation", "agent.monitor", "agent._append", "agent.snapshot", "scheduling", "core.publication"):
    assert find_spec(f"streampilot.{name}") is None
for name in ("index.html", "mark.svg", "playground.css", "playground.js"):
    assert (root / "demo" / "static" / name).read_bytes(), name
print("PASS · wheel 中的 SDK、终端入口与交互演示资源")
PY
"$python" -I - <<'PY'
import asyncio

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
echo "PASS · SDK 独立安装、交互演示、流式调用、轨迹回放"
