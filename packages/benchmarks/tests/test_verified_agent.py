"""Offline SDK/host integration tests. No Docker, model or private dataset."""

import json
from collections import Counter

import pytest

from streampilot_benchmarks import benchmarks
from streampilot_benchmarks.swe_verified import agent
from streampilot_benchmarks.swe_verified.__main__ import plan, run
from streampilot_benchmarks.swe_verified.metrics import metrics


class Tree:
    def __init__(self):
        self.edits = []
        self.probes = 0

    def test_environment(self):
        self.probes += 1
        return {
            "python": "3.10",
            "pytest": False,
            "pytest_cli": True,
            "runners": ["bin/test"],
            "configs": [],
        }

    def read(self, path):
        return "a = 1"

    files = search = test = read

    def replace(self, *args):
        self.edits.append(args)
        return "applied"

    def diff(self):
        return "delta" if self.edits else ""


class Script:
    model = "offline"

    def __init__(self, *steps):
        self.steps = iter(steps)
        self.messages = []

    async def __call__(self, messages, *, counts):
        self.messages.append(messages[-1]["content"])
        for chunk in next(self.steps):
            yield chunk
        counts.update(input_tokens=42, output_tokens=8, total_tokens=50)


def answer(text):
    return [json.dumps({"type": "TEXT", "text": text}) + "\n", '{"type":"FINISH"}']


EDIT = answer("EDIT demo.py\na = 1\n===\na = 2")
DONE = answer("DONE")


@pytest.mark.parametrize("mode", list(agent.MODES))
async def test_settled_session_can_edit_and_start_again(mode):
    tree = Tree()
    chat = Script(
        ['{"type":"TOOL_CALL","name":"read","arguments":{"path":"demo.py"}}'],
        EDIT,
        DONE,
    )
    result = await agent.solve(tree, "bug", mode, chat)
    assert tree.probes == 1
    assert result["test_environment"]["runners"] == ["bin/test"]
    assert 0 < result["discovery_ms"] < result["wall_ms"]
    assert tree.edits == [("demo.py", "a = 1", "a = 2")]
    assert "applied" in chat.messages[-1]
    assert result["reason"] == "DONE"
    assert result["model_patch"] == "delta"
    assert [s["status"] for s in result["sessions"]] == ["COMPLETED", "COMPLETED"]
    stats = metrics({"instance_id": "example", **result})
    assert stats["total_tokens"] == 150
    assert stats["missing_usage"] == 0


async def test_done_needs_neither_test_nor_edit():
    result = await agent.solve(Tree(), "bug", "C", Script(DONE))
    assert result["reason"] == "DONE"
    assert result["sessions"][0]["receipts"] == []


async def test_example_starts_both_tools_only_when_requested():
    observed = []
    tree = Tree()
    tree.test = lambda command: observed.append(command)
    tree.search = lambda query: observed.append(query)
    lines = [
        line + "\n"
        for line in agent.INSTRUCTIONS.splitlines()
        if line.startswith('{"type":"TOOL_CALL"')
    ]
    assert [json.loads(line)["name"] for line in lines] == ["test", "search"]
    result = await agent.solve(tree, "bug", "A", Script(lines, DONE))
    assert result["reason"] == "DONE"
    assert len(observed) == 2
    assert {r["call_id"] for r in result["sessions"][0]["receipts"]} == {
        "m1.t1",
        "m1.t2",
    }


@pytest.mark.parametrize("prefix", [None, "read", "test"])
async def test_rejected_tail_never_replayed_and_only_real_starts_reported(prefix):
    observed = []
    tree = Tree()
    tree.test = lambda command: observed.append(command)
    frames = []
    if prefix:
        args = {"path": "demo.py"} if prefix == "read" else {"command": "ok"}
        frames.append(
            json.dumps({"type": "TOOL_CALL", "name": prefix, "arguments": args}) + "\n"
        )
    frames.extend(
        [
            "prose\n",
            '{"type":"TOOL_CALL","name":"test","arguments":{"command":"untrusted"}}',
        ]
    )
    chat = Script(frames, DONE)
    result = await agent.solve(tree, "bug", "A", chat)
    feedback = result["sessions"][0]["retry_feedback"]
    assert feedback in chat.messages[1]
    assert "untrusted" not in chat.messages[1]
    assert ("No tool started" in feedback) == (prefix is None)
    assert ("test did not start" in feedback) == (prefix != "test")
    if prefix:
        assert f"started from that reply: {prefix}" in feedback
    assert "untrusted" not in observed
    assert result["reason"] == "DONE"


def test_python_runner_detection():
    env = Tree().test_environment()
    assert "pytest -q <path> on PATH" in agent.test_hint(env)
    env.update(pytest_cli=False)
    assert "pytest not detected" in agent.test_hint(env)
    assert "bin/test" in agent.test_hint(env)
    env.update(pytest=True)
    assert "python -m pytest" in agent.test_hint(env)


async def test_rejected_frame_drain_counts_tokens_but_never_applies_tail():
    tree = Tree()
    chat = Script(["plain text\n", *EDIT], DONE)
    result = await agent.solve(tree, "bug", "B", chat)
    assert tree.edits == []
    assert result["sessions"][0]["retry"]
    assert result["sessions"][0]["requests"][0]["counts"]["total_tokens"] == 50
    assert "rejected" in chat.messages[1]
    assert "a = 2" not in chat.messages[1]


async def test_recovery_has_a_limit_and_consumes_shared_request_budget(monkeypatch):
    chat = Script(*([["prose\n"]] * 3))
    result = await agent.solve(Tree(), "bug", "A", chat)
    assert result["reason"] == "INFERENCE_FAILED"
    assert len(chat.messages) == 3
    monkeypatch.setattr(agent, "MAX_REQUESTS", 2)
    chat = Script(["prose\n"], EDIT, DONE)
    result = await agent.solve(Tree(), "bug", "C", chat)
    assert result["reason"] == "INFERENCE_LIMIT"
    assert len(chat.messages) == 2
    assert result["model_patch"] == "delta"


async def test_edits_are_never_sdk_reads():
    assert set(agent.tools(Tree())) == {"files", "search", "read", "test"}
    tree = Tree()
    chat = Script(
        ['{"type":"TOOL_CALL","name":"replace","arguments":{"path":"demo.py"}}'], DONE
    )
    result = await agent.solve(tree, "bug", "C", chat)
    assert not tree.edits
    assert result["sessions"][0]["receipts"][0]["error"] == "DENIED"


def test_modes_and_order_are_balanced():
    jobs = list(plan(range(20)))
    assert len(set(jobs)) == len(jobs) == 60
    assert agent.MODES == {"A": (False, 0), "B": (True, 0), "C": (True, 20)}
    for position in range(3):
        counts = Counter(m for _, m in jobs[position::3])
        assert set(counts.values()) == {6, 7}


async def test_adaptive_comparison_only_changes_c_and_cannot_mix_runs(tmp_path):
    url = "http://127.0.0.1:18088/v1"
    await run([], tmp_path, url, None, adaptive_wake=True)
    arms = json.loads((tmp_path / "config.json").read_text())["arms"]
    for mode in "ABC":
        result = await agent.solve(
            Tree(), "bug", mode, Script(DONE), adaptive_wake=True
        )
        assert arms[mode] == {
            "partial_reads": mode != "A",
            "adaptive_wake": mode == "C",
            "coalesce_ms": 0,
        }
        assert all(result[k] == v for k, v in arms[mode].items())
    with pytest.raises(ValueError, match="configuration changed"):
        await run([], tmp_path, url, None)


def test_help_without_grading_or_dataset_dependencies(capsys):
    with pytest.raises(SystemExit) as exc:
        benchmarks.main(["swe-verified", "--help"])
    assert exc.value.code == 0
    assert "--sample" in capsys.readouterr().out
