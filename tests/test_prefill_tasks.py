"""Exercise the repository benchmark without a GPU or nested pytest."""

import json
from hashlib import sha256
from pathlib import Path

import pytest

from streampilot.agent import replay_trace


@pytest.fixture
def tasks(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import prefill_tasks

    return prefill_tasks


def call(name, **arguments):
    return (
        json.dumps({"type": "TOOL_CALL", "name": name, "arguments": arguments}) + "\n"
    )


@pytest.mark.parametrize("correct", [True, False])
async def test_source_receipt_scored_with_exact_answer(tasks, monkeypatch, correct):
    symbol = "AgentRuntime.listen"
    filename, line = tasks.repo.symbols()[symbol]
    source = (tasks.repo.SOURCE / filename).read_text()

    async def check(name):
        assert name == "tests"
        return tasks.repo.EXPECTED["tests"]

    monkeypatch.setattr(tasks.repo, "check_repo", check)

    async def model(messages):
        state = json.loads(messages[1]["content"])
        values = {r["call"]["name"]: r["value"] for r in state["receipts"]}
        if not values:
            yield call("run_check", check="tests")
            yield call("locate", symbol=symbol)
        elif "definition" not in values:
            yield call("definition", symbol=symbol, file=values["locate"])
        else:
            assert values["definition"] == {"line": line, "source": source}
            answer = f"PASS,{line}" if correct else "PASS,0"
            yield json.dumps({"type": "TEXT", "text": answer}) + '\n{"type":"FINISH"}'

    row = await tasks.execute(symbol, False, model, None)
    assert row["passed"] is correct
    assert row["answer"] == (f"PASS,{line}" if correct else None)
    assert row["start_ns"] < row["check_end_ns"] < row["end_ns"]
    assert row["elapsed_ms"] == (row["end_ns"] - row["start_ns"]) / 1e6
    assert replay_trace(json.dumps(row["trace"]))[-1].at_ns == (
        row["end_ns"] - row["start_ns"]
    )
    values = {c["name"]: c["value"] for c in row["calls"]}
    assert values["definition"] == {
        "line": line,
        "source_sha256": sha256(source.encode()).hexdigest(),
        "source_bytes": len(source.encode()),
    }


async def test_model_cannot_choose_path_or_command(tasks):
    async def model(messages):
        if not json.loads(messages[1]["content"])["receipts"]:
            yield call("run_check", check="lint")
            yield call("definition", file="../pyproject.toml", symbol="decode")
        else:
            yield '{"type":"TEXT","text":"PASS,0"}\n{"type":"FINISH"}'

    row = await tasks.execute("decode", True, model, None)
    assert not row["passed"]
    assert not row["calls"] and row["check_end_ns"] is None
    events = replay_trace(json.dumps(row["trace"]))
    assert sum(e.kind == "tool.denied" for e in events) == 2
