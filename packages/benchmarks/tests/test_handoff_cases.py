"""Synthetic handoffs use the same live JSONL path and offline replay as E1."""

import json
from copy import deepcopy
from dataclasses import asdict
from itertools import batched
from pathlib import Path

import pytest
from support.model_context import receipts


@pytest.fixture
def cases(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "eval"))
    from handoff_cases import suite

    return suite()


def test_design_is_balanced_and_withholds_receipts(cases):
    assert len(cases) == len({c.problem.name for c in cases}) == 48
    assert len({doc["name"] for c in cases for doc in c.problem.docs}) == 16
    assert len({c.kind for c in cases}) == 8
    for family in batched(cases, 6):
        assert len({case.kind for case in family}) == 1
        assert [c.transform for c in family] == [False] * 4 + [True] * 2
        for group in (family[:4], family[4:]):
            assert sum("。" in c.problem.goal for c in group) == len(group) // 2
    for case in cases:
        assert case.transform == (case.receipt != case.expected)
        assert case.problem.domains == {case.problem.name: case.kind}
        public = json.dumps(asdict(case.problem))
        assert case.key in public and case.problem.name in case.problem.goal
        assert json.dumps(case.receipt) not in public


async def record(case, *, guess=False, copy_receipt=False):
    from protocol_e1 import inspect, trial

    async def compute(*args):
        return case.calculate(*args)

    async def send(request, *, counts):
        counts.update(input_tokens=21, output_tokens=7, total_tokens=28)
        step = len(receipts(request[1]["content"]))
        if step == 2:
            yield '{"type":"TEXT","text":"ALL COMPLETED"}\n{"type":"FINISH"}'
            return
        for i in range(2) if guess else [step]:
            doc = case.problem.docs[i]
            (field,) = doc["parameters"]
            value = case.receipt if copy_receipt else case.expected
            yield (
                json.dumps(
                    {
                        "type": "TOOL_CALL",
                        "name": doc["name"],
                        "arguments": {
                            "task_id": case.problem.name,
                            "params": {field: case.key if i == 0 else value},
                        },
                    }
                )
                + "\n"
            )

    row = await trial(case.problem, "JSONL", send, compute)
    await inspect(case.problem, row, case.calculate)
    assert row["trace"]["events"][-1]["detail"] == "VERIFIED"
    return row


async def test_reference_transfers_and_negative_controls(cases):
    for case in cases:
        assert case.correct(await record(case))
        if case.transform:
            assert not case.correct(await record(case, copy_receipt=True))


async def test_same_turn_guess_does_not_count(cases):
    case = cases[0]
    guessed = await record(case, guess=True)
    assert guessed["calls"] == (await record(case))["calls"]
    assert not case.correct(guessed)


async def test_types_order_and_whitespace_are_significant(cases):
    changes = {
        "flags": lambda v: [1, *v[1:]],  # Python compares 1 == True.
        "codes": lambda v: list(map(int, v)),
        "route": lambda v: list(dict.fromkeys(v)),
        "matrix": lambda v: v[::-1],
        "precision": lambda v: [round(x, 5) for x in v],
        "text": lambda v: v.strip(),
    }
    for kind, change in changes.items():
        case = next(c for c in cases if c.kind == kind)
        row = await record(case)
        params = row["calls"][1]["call"]["arguments"]["params"]
        (key,) = params
        params[key] = change(params[key])
        assert not case.correct(row)


async def test_object_key_order_does_not_change_the_score(cases):
    case = next(c for c in cases if c.kind == "nested")
    row = await record(case)
    shipments = row["calls"][1]["call"]["arguments"]["params"]["shipments"]
    shipments[0] = dict(reversed(shipments[0].items()))
    assert case.correct(row)


async def test_rejects_missing_extra_and_modified_reads(cases):
    case = cases[0]
    row = await record(case)
    first, second = row["calls"]
    for calls in ([first], [first, second, second], [second, first]):
        assert not case.correct({**row, "calls": calls})
    for index in (0, 1):
        modified = deepcopy(row)
        modified["calls"][index]["value"] = None
        assert not case.correct(modified)
    event = next(e for e in row["trace"]["events"] if e["kind"] == "tool.completed")
    event["kind"] = "tool.failed"
    assert not case.correct(row)
