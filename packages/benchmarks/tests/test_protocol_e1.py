"""Protocol comparisons on a toy calculation, with no provider or benchmark data."""

import json
from collections import Counter
from pathlib import Path

import pytest
from support.model_context import receipts
from support.model_responses import call, completed, message


@pytest.fixture
def pilot(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "eval"))
    import protocol_e1

    return protocol_e1


def test_rotation_covers_every_pair_once(pilot):
    blocks = [{"case": str(i)} for i in range(20)]
    jobs = pilot.rotation(blocks)
    assert len(jobs) == 60
    for wave in range(3):
        batch = [(name, arm) for w, name, arm in jobs if w == wave]
        assert [n for n, _ in batch] == [b["case"] for b in blocks]
        assert sorted(Counter(a for _, a in batch).values()) == [6, 7, 7]
    for block in blocks:
        assert {a for _, n, a in jobs if n == block["case"]} == set(pilot.ARMS)


def test_handoff_changes_only_the_instruction_and_reverses_pair_order(pilot):
    from protocol_handoff import HINT, assignment
    from stream_benchmark import Problem

    p = Problem("x", "Task", {"x": "synthetic"}, [])
    first, cases = assignment([p], [{"case": p.name}], 1)
    second, _ = assignment([p], [{"case": p.name}], 2)
    assert [key for _, key, _ in first] == [("x", "base"), ("x", "hint")]
    assert [key for _, key, _ in second] == [("x", "hint"), ("x", "base")]
    assert cases["x", "base"] is p
    assert cases["x", "hint"].goal == p.goal + "\n\n" + HINT
    assert cases["x", "hint"].docs is p.docs


def calculate(family, text, seed):
    assert (family, text, seed) == ("synthetic", "lookup()", 42)
    return "value"


async def compute(*args):
    return calculate(*args)


@pytest.mark.parametrize("arm", ["JSONL", "Message", "Finish"])
async def test_rebuilds_all_inputs_and_rechecks_denials(pilot, arm):
    from stream_benchmark import Problem

    case = Problem(
        "x",
        "Retrieve a value",
        {"x": "synthetic"},
        [{"name": "lookup", "parameters": {}, "description": "Read"}],
    )

    async def send(request, *, counts):
        raw = request[1] if arm == "JSONL" else request["input"][0]
        step = len(receipts(raw["content"]))
        counts.update(input_tokens=10, output_tokens=5, total_tokens=15)
        if step < 2:
            args = {"task_id": "x"}
            if step:
                args["params"] = {}
            if arm == "JSONL":
                yield json.dumps(
                    {"type": "TOOL_CALL", "name": "lookup", "arguments": args}
                )
            else:
                yield completed(call(arguments=json.dumps(args)))
        elif arm == "JSONL":
            yield '{"type":"TEXT","text":"ALL COMPLETED"}\n{"type":"FINISH"}'
        elif arm == "Finish":
            yield completed(call(name="finish", arguments='{"text":"ALL COMPLETED"}'))
        else:
            yield completed(message("ALL COMPLETED"))

    row = await pilot.trial(case, arm, send, compute)
    calls, denials = await pilot.inspect(case, row, calculate)
    assert calls == [("x", "lookup()")]
    assert denials == {"missing_params": 1}
    assert row["trace"]["events"][-1]["detail"] == "VERIFIED"
    row["turns"][1]["input"] = "changed"
    with pytest.raises(ValueError, match="input"):
        await pilot.inspect(case, row, calculate)


async def test_changed_denied_call_is_never_reexecuted(pilot):
    from stream_benchmark import Problem

    case = Problem(
        "x",
        "Retrieve a value",
        {"x": "synthetic"},
        [{"name": "lookup", "parameters": {}, "description": "Read"}],
    )

    async def send(request, *, counts):
        counts.update(input_tokens=10, output_tokens=5, total_tokens=15)
        yield '{"type":"TOOL_CALL","name":"lookup","arguments":{"task_id":"y","params":{}}}'

    row = await pilot.trial(case, "JSONL", send, compute)
    calls, denials = await pilot.inspect(case, row, None)
    assert not calls and denials == {"unknown_id": 8}
    row["denied"]["m1.t1"]["arguments"]["task_id"] = "x"
    with pytest.raises(ValueError, match="denial"):
        await pilot.inspect(case, row, None)


async def test_handoff_cli_replays_the_assigned_pairs(pilot, tmp_path, monkeypatch):
    import gzip
    import sys

    import protocol_handoff as handoff
    from stream_benchmark import Problem

    case = Problem("x", "Task", {"x": "synthetic"}, [])
    plan = {"blocks": [{"case": case.name}]}
    tasks = [{"id": "x"}]
    monkeypatch.setenv("PYTHONHASHSEED", "10")
    monkeypatch.setattr(handoff, "inputs", lambda _: ([case], tasks))
    monkeypatch.setattr(handoff, "cohort", lambda _: None)
    monkeypatch.setattr(handoff, "design", lambda *_: plan)
    monkeypatch.setattr(handoff, "selected", lambda *_: tasks)
    monkeypatch.setattr(handoff, "sources", dict)
    monkeypatch.setattr(handoff, "checksum", lambda _: "hash")
    monkeypatch.setattr(
        handoff,
        "upstream",
        lambda *_: {"tasks": [{"id": "x", "acc_final": 1, "subtasks_passed": 1}]},
    )
    monkeypatch.setattr(handoff, "upstream_miss", lambda *_: None)
    monkeypatch.setattr(handoff, "adjudicate", lambda *_: (True, 1))
    verified = {}

    async def inspect(c, row, _):
        assert c.goal == row["goal"]
        return [], Counter()

    monkeypatch.setattr(handoff, "inspect", inspect)
    monkeypatch.setattr(
        handoff, "seal", lambda path, data, **kw: verified.update({path.name: data})
    )
    monkeypatch.setattr(
        sys, "argv", ["handoff", "--verify", "--repeat", "2", "--root", str(tmp_path)]
    )
    with gzip.open(tmp_path / "sessions.jsonl.gz", "wt") as stream:
        for wave, goal in enumerate(("Task\n\n" + handoff.HINT, "Task")):
            row = {
                "wave": wave,
                "case": "x",
                "arm": "JSONL",
                "goal": goal,
                "turns": [],
                "trace": {"events": [{"detail": "VERIFIED"}]},
            }
            print(json.dumps(row), file=stream)

    await handoff.main()
    assert set(verified["scores.json"]["scores"]) == {"base", "hint"}
