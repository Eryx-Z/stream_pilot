"""Test amendments with scripted JSONL, without a model or benchmark installation."""

import json
from pathlib import Path

import pytest


@pytest.fixture
def study(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import asynctool_revision

    monkeypatch.setattr(
        asynctool_revision, "calculate", lambda family, text, seed: text
    )
    return asynctool_revision


def problem(ids):
    from stream_benchmark import Problem

    doc = {"name": "a", "parameters": {}, "description": "Constant"}
    return Problem(ids, ids, dict.fromkeys(ids, "f"), [doc])


def tool(key):
    return (
        json.dumps(
            {
                "type": "TOOL_CALL",
                "name": "a",
                "arguments": {"task_id": key, "params": {}},
            }
        )
        + "\n"
    )


FINISH = '{"type":"TEXT","text":"ALL COMPLETED"}\n{"type":"FINISH"}'


def test_select_disjoint_pairs(study):
    cases = list(map(problem, ["AB", "CD", "BC", "AE", "EF", "EG"]))
    assert [(a.name, b.name) for a, b in study.pairs(cases)] == [
        ("AB", "BC"),
        ("EF", "EG"),
    ]


@pytest.mark.parametrize("reuse", [True, False])
async def test_late_read_and_scope_change(study, reuse):
    snapshots, calls = [], []

    async def model(messages):
        snapshots.append(json.loads(messages[-1]["content"]))
        if len(snapshots) == 1:
            yield tool("C") + tool("A") + tool("B")
        elif len(snapshots) == 2:
            yield tool("A") + ("" if reuse else tool("B")) + tool("C")
        else:
            yield FINISH

    result = await study.run(problem("AB"), problem("BC"), reuse, model, calls)
    assert result.reason == "VERIFIED"
    assert [c["task"] for c in calls] == list("ABC" if reuse else "ABBC")
    assert [c["task"] for c in calls if c.get("late")] == ["A"]
    assert sum(e.kind == "tool.denied" for e in result.events) == 2
    assert snapshots[1]["receipts"] == []
    retained = snapshots[1].get("retained", [])
    assert [x["receipt"]["call"]["arguments"]["task_id"] for x in retained] == (
        ["B"] if reuse else []
    )


async def test_no_interruption_does_not_count_as_completion(study):
    calls = []

    async def model(messages):
        yield FINISH if calls else tool("B")

    result = await study.run(problem("AB"), problem("BC"), True, model, calls)
    assert result.revision == 1
    assert result.reason == "FINISH_REJECTED"


@pytest.mark.parametrize("reuse", [True, False])
async def test_progress_and_dedup_only_use_authorized_receipts(study, reuse):
    from streampilot.agent import dump_trace, replay_trace

    views, calls = [], []

    async def model(messages):
        views.append(json.loads(messages[-1]["content"]))
        if len(views) == 1:
            yield tool("A") + tool("B")
        elif len(views) == 2:
            yield tool("B") + tool("C")
        else:
            yield FINISH

    result = await study.run(
        problem("AB"), problem("BC"), reuse, model, calls, progress=True, dedup=True
    )
    assert result.reason == "VERIFIED"
    assert "progress" not in views[0]
    assert views[1]["progress"] == {
        "revision": 2,
        "tasks": {
            "A": "cancelled",
            "B": "has_receipts" if reuse else "not_started",
            "C": "not_started",
        },
    }
    assert views[2]["progress"]["tasks"]["C"] == "has_receipts"
    assert [c["task"] for c in calls] == list("ABC" if reuse else "ABBC")
    assert sum(
        e.kind == "tool.duplicate" for e in replay_trace(dump_trace(result))
    ) == int(reuse)


async def test_completion_uses_distinct_successful_functions_per_active_task(study):
    from asynctool_completion import acceptance

    old, new = problem("AB"), problem("BC")
    new.docs.append({"name": "b", "parameters": {}, "description": "Second"})
    views, calls = [], []

    def second(key):
        return tool(key).replace('"a"', '"b"')

    async def model(messages):
        views.append(json.loads(messages[-1]["content"]))
        if len(views) == 1:
            yield tool("A") + tool("B")
        elif len(views) == 2:
            yield second("B") + tool("C") + second("A")
        elif len(views) == 4:
            yield second("C")
        else:
            yield FINISH

    result = await study.run(old, new, True, model, calls, acceptance=acceptance)
    assert result.reason == "VERIFIED"
    assert len(views) == 5
    assert views[3]["finish_feedback"]["missing"] == [
        "C requires two distinct successful functions"
    ]
    assert "finish_feedback" not in views[4]
    assert sum(e.kind == "tool.denied" for e in result.events) == 1


def test_repeating_a_function_does_not_satisfy_two_function_requirement(study):
    from archived_sdk.agent import Incomplete, ToolCall
    from asynctool_completion import acceptance

    reads = [ToolCall("lookup", {"task_id": "B", "key": i}) for i in range(2)]
    assert isinstance(acceptance(("B",), reads), Incomplete)
