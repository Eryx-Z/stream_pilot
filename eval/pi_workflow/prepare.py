"""Freeze read-only Pi tasks from one commit, or run one fixed pytest selection."""

import argparse
import ast
import io
import json
import re
import subprocess
import tarfile
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SNAPSHOT = "e046d5fd52fe8bf8a71f27e46001a0e2313c29e6"

# Every selection exercises the actual Python sidecar in separate processes,
# checks module boundaries, then runs the feature's tests. Exclude the 50 ms
# expiry test. The recorded counts are a cross-check, never a tool response.
BASE = [
    "tests/test_pi_bridge.py::test_bridge_dispatches_before_seal_and_reuses_the_same_process",
    "tests/test_pi_bridge.py::test_cancel_drops_unfinished_tickets_and_resets_the_turn",
    "tests/test_pi_bridge.py::test_bad_control_or_eof_never_releases_an_unfinished_batch",
    "tests/test_pi_bridge.py::test_invalid_input_device_is_rejected_instead_of_waiting_forever",
    "tests/test_module_dependencies.py",
]
# Test module, expected passing count (including 18 base tests), three definitions.
TASKS = (
    (
        "agent_adapters",
        39,
        "agent/native:NativeProtocol agent/jsonl:JsonlProtocol sdk:ProposalProtocol",
    ),
    (
        "agent_completion",
        45,
        "agent/protocol:Finish agent/responses:decode_responses agent/_lifecycle:terminal_kind",
    ),
    (
        "agent_jsonl",
        24,
        "agent/jsonl:_BoundChat agent/context:receipt_line _json:load_object",
    ),
    (
        "agent_native_transport",
        44,
        "agent/local:response_events providers/transport:post_stream providers/streaming:events",
    ),
    (
        "agent_progress",
        40,
        "agent/progress:TaskProgress agent/protocol:Receipt agent/context:catalog",
    ),
    (
        "agent_replace",
        57,
        "execution/conditional:authorize_replace agent/writes:WriteTool core/actions:dispatch",
    ),
    (
        "agent_responses",
        135,
        "agent/responses:_proposal agent/protocol:ToolCall agent/native:_function",
    ),
    (
        "agent_timeline",
        20,
        "replay_view/agent:project_group agent/trace:dump_trace agent/_lifecycle:EventLog",
    ),
    (
        "append",
        23,
        "agent/context:AppendContext agent/_history:History agent/protocol:Turn",
    ),
    (
        "read_references",
        48,
        "reads/_references:References reads/__init__:guarded_agent reads/_schema:compile_check",
    ),
    (
        "write_contracts",
        27,
        "execution/contracts:Contract core/conflicts:resolve core/coordinator:Coordinator",
    ),
    (
        "write_core",
        30,
        "core/journal:Journal core/actions:claim_write execution/operations:LocalService",
    ),
    ("cli", 19, "cli:main _identity:code_identity demo/__init__:create_app"),
    (
        "prefill_vllm",
        37,
        "agent/vllm:VllmChat optimizations/_vllm:warm optimizations/prefill:AsyncPrefill",
    ),
    (
        "protocol_e1",
        25,
        "agent/local:chat_text agent/protocol:Clarification agent/trace:replay_trace",
    ),
    (
        "trace_attribution",
        22,
        "agent/runtime:AgentRuntime agent/session:Session pi_bridge:serve",
    ),
)


def snapshot():
    archive = subprocess.check_output(
        [
            "git",
            "archive",
            SNAPSHOT,
            "src",
            "packages/benchmarks/src",
            "tests",
            "eval",
            "pyproject.toml",
        ],
        cwd=REPO,
    )
    with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
        return {f.name: tar.extractfile(f).read() for f in tar if f.isfile()}


def definition(files, target):
    path, name = target.split(":")
    nodes = ast.parse(files["src/streampilot/" + path]).body
    (line,) = [
        node.lineno
        for node in nodes
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name == name
    ]
    return line


def jobs(files):
    for index, (module, passed, lookups) in enumerate(TASKS):
        tests = [*BASE, f"tests/test_{module}.py"]
        assert all(t.split("::")[0] in files for t in tests)
        targets = ["check", *(s.replace(":", ".py:") for s in lookups.split())]
        prompt = (
            f"Review test_{module}.py and source definitions. "
            "In one turn make exactly four inspect calls, one per target in the listed order. "
            "After their results, output only a JSON array of four integers in that order. "
            "Targets: " + ", ".join(targets)
        )
        yield {
            "id": index,
            "snapshot": SNAPSHOT,
            "tests": tests,
            "targets": targets,
            "values": [passed, *(definition(files, t) for t in targets[1:])],
            "prompt": prompt,
        }


def prepare(folder, create):
    files = snapshot()
    data = {"source/" + k: v for k, v in files.items()}
    data["jobs.json"] = (json.dumps(list(jobs(files)), indent=2) + "\n").encode()
    if create:
        folder.mkdir(mode=0o700)
        for name, body in data.items():
            path = folder / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(body)
            path.chmod(0o444)
    if folder.is_symlink() or any(p.is_symlink() for p in folder.rglob("*")):
        raise ValueError("unexpected symlink in workflow snapshot")
    actual = {
        p.relative_to(folder).as_posix(): p.read_bytes()
        for p in folder.rglob("*")
        if p.is_file()
    }
    if actual != data:
        raise ValueError("mismatched workflow snapshot")


def run(folder, index):
    # A model-supplied path, test selector or command never reaches pytest.
    tests = [*BASE, f"tests/test_{TASKS[index][0]}.py"]
    venv = REPO / ".venv"
    python_home = (venv / "bin/python").readlink().parent.parent
    if not python_home.is_absolute():
        raise ValueError("expected an absolute interpreter link from uv sync")
    command = [
        "/usr/bin/bwrap",
        "--unshare-all",
        "--unshare-user",
        "--disable-userns",
        "--die-with-parent",
        "--new-session",
        "--cap-drop",
        "ALL",
        "--ro-bind",
        "/usr/lib",
        "/usr/lib",
        "--ro-bind",
        "/usr/lib64",
        "/usr/lib64",
        "--symlink",
        "usr/lib",
        "/lib",
        "--symlink",
        "usr/lib64",
        "/lib64",
        "--ro-bind",
        python_home,
        python_home,
        "--ro-bind",
        venv,
        "/venv",
        "--ro-bind",
        folder / "source",
        "/work",
        "--dev",
        "/dev",
        "--proc",
        "/proc",
        "--size",
        "67108864",
        "--tmpfs",
        "/tmp",
        "--remount-ro",
        "/",
        "--chdir",
        "/work",
        "--clearenv",
        "--setenv",
        "HOME",
        "/tmp",
        "--setenv",
        "PYTHONHASHSEED",
        "10",
        "--setenv",
        "PYTHONPATH",
        "/work/src:/work/packages/benchmarks/src:/work",
        "--setenv",
        "PYTHONDONTWRITEBYTECODE",
        "1",
        "--setenv",
        "PYTEST_DISABLE_PLUGIN_AUTOLOAD",
        "1",
        "/venv/bin/python",
        "-B",
        "-m",
        "pytest",
        "-p",
        "pytest_asyncio.plugin",
        "-p",
        "no:cacheprovider",
        "-q",
        "--disable-warnings",
        "-x",
        *tests,
    ]
    proc = subprocess.run(
        command,
        check=False,
        env={},
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=12,
        text=True,
    )
    summary = re.search(r"^(\d+) passed in [0-9.]+s\s*\Z", proc.stdout, re.MULTILINE)
    if proc.returncode or not summary:
        raise RuntimeError(
            f"pytest selection {index} failed: {proc.stdout[-1200:]} {proc.stderr[-300:]}"
        )
    print(int(summary[1]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--out", type=Path)
    mode.add_argument("--verify", type=Path)
    mode.add_argument("--run", type=int, choices=range(len(TASKS)))
    parser.add_argument("--root", type=Path)
    args = parser.parse_args()
    if args.run is not None:
        if not args.root:
            parser.error("--run requires --root")
        run(args.root.resolve(), args.run)
    else:
        prepare(args.out or args.verify, args.out is not None)


if __name__ == "__main__":
    main()
