from pathlib import Path

import pytest


@pytest.fixture
def choose(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import prefill_length
    import prefill_policy

    monkeypatch.setattr(prefill_length, "BLOCK", 4)
    monkeypatch.setattr(prefill_policy, "BLOCK", 4)
    return prefill_length.choose


HISTORY = [[{"content": "rules"}, {"content": "snapshot"}]]
READS = [{"call_id": "m2.t1", "value": "source"}]


@pytest.mark.parametrize(
    "budget,blocks",
    [
        (0, 0),
        (449.9, 0),
        (450, 1),
        (799.9, 1),
        (800, 2),
        (1149.9, 2),
        (1150, 3),
        (1499.9, 3),
        (1500, 4),
        (4800, 4),
    ],
)
def test_budget_limits_stable_length(choose, budget, blocks):
    def encode(messages):
        return list(range(3 if messages == HISTORY[0] else 19))

    result, reason = choose("E", HISTORY, READS, encode, budget_ms=budget)
    baseline = choose("D", HISTORY, READS, encode, budget_ms=budget)
    if blocks in {0, 4}:
        assert (result, reason) == baseline
    else:
        assert reason == "reduced" and baseline == (None, "time")
    assert result == (list(range(4 * blocks + 1)) if blocks else None)


def test_no_duplicate_reduced_block(choose):
    def encode(messages):
        return list(range(8 if messages == HISTORY[0] else 19))

    assert choose("E", HISTORY, READS, encode, budget_ms=800) == (None, "cached")


def test_never_submit_unstable_tail_or_empty_read(choose):
    def encode(messages):
        if messages == HISTORY[0]:
            return [1]
        return [9 if "{}" in messages[1]["content"] else 0] * 18

    assert choose("E", HISTORY, READS, encode, budget_ms=450) == (None, "tail")
    assert choose("E", HISTORY, [], encode, budget_ms=450) == (None, "empty")
    assert choose("E", HISTORY, READS, lambda _: [1, 2], budget_ms=450) == (
        None,
        "short",
    )


def test_pairs_reverse_without_changing_inputs(monkeypatch):
    from collections import defaultdict
    from itertools import batched

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    from prefill_length_fixed import jobs

    groups = defaultdict(list)
    for first, second in batched(jobs(), 2):
        assert {first["arm"], second["arm"]} == {"D", "E"}
        assert first | {"arm": second["arm"]} == second
        groups[first["index"], first["budget"], first["gap"]].append(first["arm"])
    assert len(groups) == 16 and all(sorted(v) == ["D", "E"] for v in groups.values())


async def test_late_preview_cannot_hold_the_formal_request(monkeypatch):
    import asyncio

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import prefill_length_fixed as replay

    started = asyncio.Event()
    released = asyncio.Event()

    async def warm(prompt, salt, record):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            record["cancelled"] = True
            await released.wait()

    async def stream(prompt, salt, record):
        assert started.is_set()
        released.set()
        yield "formal"

    monkeypatch.setattr(replay, "prepare", lambda *_: ([1, 2], "reduced"))
    monkeypatch.setattr(replay, "dispatch", warm)
    monkeypatch.setattr(replay, "stream", stream)
    row = await asyncio.wait_for(
        replay.trial({"case": "test", "final": []}, {"gap": 20}, None), 1
    )
    assert row["attempt"]["cancelled"]
    assert row["cleanup"] >= row["stop"]


def test_check_fixed_prompt_and_due_time(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import prefill_length_report as report

    expected = {"case": "test", "final": [1, 2, 3], "line": 9}
    job = {"arm": "E", "gap": 1, "round": 0}
    warm = {
        "request": 1,
        "stop": 2,
        "decision": "reduced",
        "size": 3,
        "prompt": report.fingerprint([1, 2, 4]),
        "usage": {"prompt_tokens": 3},
    }
    turn = {
        "start": 1000000,
        "first": 1000010,
        "stop": 1000020,
        "prompt": report.fingerprint(expected["final"]),
        "usage": {"input_tokens": 3},
        "output": '{"type":"TEXT","text":"PASS,9"}\n{"type":"FINISH"}',
    }
    row = {
        **job,
        "case": "test",
        "start": 0,
        "stop": 1000030,
        "cleanup": 1000040,
        "attempt": warm,
        "turn": turn,
    }
    monkeypatch.setattr(report, "prepare", lambda *_: ([1, 2, 4], "reduced"))

    def check():
        return report.verify_fixed(row, job, expected, [1, 2, 3], list)

    assert check()["passed"]
    turn["start"] -= 1
    with pytest.raises(ValueError, match="timing"):
        check()
    turn["start"] += 1
    warm["size"] = 2
    with pytest.raises(ValueError, match="prefill"):
        check()
