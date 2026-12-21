"""Exercise the public replay example without any model service."""

import json
from copy import deepcopy
from pathlib import Path

import pytest


@pytest.fixture
def idle(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import idle_01

    return idle_01


async def test_idle_proof_and_supersession_by_real_async_tasks(idle):
    record = await idle.run_demo()
    assert record["provider"] == "fixture"
    idle.audit(json.loads(json.dumps(record)))
    overlap, revision, stall, deadline = record["cases"]
    assert [c["result"] for c in record["cases"]] == [
        "RETURN",
        "RETURN",
        "BLOCK",
        "BLOCK",
    ]
    assert {job["node"] for job in overlap["jobs"]} == {"M", "T", "J"}
    first, read, second, join = revision["jobs"]
    assert first["receipt"] is None
    assert join["inputs"] == [second["receipt"], read["receipt"]]
    assert first["generation"] == 1 and second["generation"] == 2
    assert any(i["wake"] == "revision" for i in revision["idle"])
    assert not stall["jobs"] and not stall["idle"]
    assert deadline["idle"][-1]["wake"] == "deadline"
    assert deadline["jobs"][0]["cancelled"]


async def test_replay_rejects_unfounded_idle_and_old_inputs(idle):
    original = await idle.run_demo()
    for tamper in ("source", "input", "time", "reply", "end", "identity"):
        record = deepcopy(original)
        case = record["cases"][1]
        if tamper == "source":
            case["idle"][0]["sources"] = []
        elif tamper == "input":
            case["jobs"][-1]["inputs"][0] = "old"
        elif tamper == "time":
            case["idle"][0]["end_ns"] = 0
        elif tamper == "reply":
            case["jobs"][2]["raw"] = '{"category":"shipping"}'
        elif tamper == "end":
            case["result"] = "BLOCK"
        else:
            case["jobs"][1]["id"] = "counterfeit"
        with pytest.raises(ValueError):
            idle.audit(record)
