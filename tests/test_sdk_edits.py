"""Regression checks for the edit timing and scoring harness without a model."""

import asyncio
import json
from pathlib import Path

import pytest


@pytest.fixture
def bench(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import sdk_edits

    async def empty(_):
        return {}

    monkeypatch.setattr(sdk_edits, "empty_slot", empty)
    return sdk_edits


async def exercise(bench, monkeypatch, scenario, arm, delay=0, stale=False):
    data = {name: {"definition_line": n + 1} for n, name in enumerate(bench.NAMES)}
    a, b, c = bench.targets(0)

    def lookup(symbol):
        return json.dumps(
            {"type": "TOOL_CALL", "name": "lookup", "arguments": {"symbol": symbol}}
        )

    first = lookup(a)
    second = lookup(b)
    third = lookup(c)
    if scenario in ("extend", "double") and arm == "old":
        second = first + "\n" + second
        third = first + "\n" + third
    # The harness interrupts the first chunk after each selected read.
    sequence = {
        "cancel": ["partial", second],
        "pending": [first, second],
        "extend": [first, "partial", second],
        "double": [first, "partial", second, "partial", third],
        "switch": [first, "partial", second],
    }[scenario]
    answer = {"extend": "1,2", "double": "1,3"}.get(scenario, "2")
    if stale:
        answer = "1"
    sequence.append(
        json.dumps({"type": "TEXT", "text": answer}) + '\n{"type":"FINISH"}'
    )

    async def model(messages, rec):
        await asyncio.sleep(0)
        yield sequence.pop(0)

    monkeypatch.setattr(bench, "stream", model)
    async with asyncio.timeout(3):
        result = await bench.run(None, data, scenario, 0, arm, delay)
    assert not sequence
    return result


@pytest.mark.parametrize(
    "scenario", ["extend", "double", "switch", "pending", "cancel"]
)
async def test_edits_are_injected_at_the_same_boundary(bench, monkeypatch, scenario):
    old, new = [await exercise(bench, monkeypatch, scenario, arm) for arm in bench.ARMS]
    for row in (old, new):
        assert row["ok"] and len(row["edits"]) == row["attempted"]
        assert 0 <= row["dispatch"] <= row["ttft"] <= row["proposal"] <= row["post"]
        if scenario == "pending":
            assert "cancelled" in row["calls"][0]
        else:
            assert (
                sum(bool(t.get("interrupted")) for t in row["turns"])
                == row["attempted"]
            )
    assert old["turns"][0]["prompt"] == new["turns"][0]["prompt"]
    assert old["repeated"] == {"extend": 1, "double": 2}.get(scenario, 0)
    assert new["repeated"] == 0


async def test_delayed_cleanup_is_visible_to_the_experiment(bench, monkeypatch):
    old, new = [
        await exercise(bench, monkeypatch, "cancel", arm, 20) for arm in bench.ARMS
    ]
    assert [t["prompt"] for t in old["turns"]] == [t["prompt"] for t in new["turns"]]
    assert old["turns"][0]["exit"] <= old["turns"][1]["start"]
    assert new["turns"][0]["exit"] > new["turns"][1]["start"]


async def test_stale_answer_is_scored_as_failure(bench, monkeypatch):
    row = await exercise(bench, monkeypatch, "switch", "new", stale=True)
    assert not row["ok"] and row["drafts"] == ["1"] and row["answer"] is None


def test_vllm_counters_require_activity_and_allow_zero_acceptance(bench):
    metrics = "\n".join(
        f'vllm:{key}{{model_name="q"}} 0.0' for key in bench.COUNTERS | bench.BUSY
    )
    values = bench.counters(metrics)
    rows = [{"metrics": values}]
    with pytest.raises(ValueError, match="No valid speculative"):
        bench.check_dflash(rows)
    values.update(spec_decode_num_drafts_total=2, spec_decode_num_draft_tokens_total=14)
    assert bench.check_dflash(rows)["spec_decode_num_accepted_tokens_total"] == 0
    with pytest.raises(ValueError, match="Missing vLLM metrics"):
        bench.counters(metrics.replace("vllm:spec_decode", "other:spec_decode"))


async def test_cache_salt_is_per_session(bench, monkeypatch):
    first, second = [
        await exercise(bench, monkeypatch, "extend", arm) for arm in bench.ARMS
    ]
    assert len({t["salt"] for t in first["turns"]}) == 1
    assert first["turns"][0]["salt"] != second["turns"][0]["salt"]
