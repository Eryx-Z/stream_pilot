import copy
import json
from pathlib import Path

import pytest


@pytest.fixture
def probe(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import recovery_01

    return recovery_01


def script(case, reuse, *, wrong=False, skip=False):
    def calls(*keys):
        return "\n".join(
            json.dumps(
                {"type": "TOOL_CALL", "name": case.tool, "arguments": {"id": key}}
            )
            for key in keys
        )

    plan = iter(
        (
            calls("A", "B"),
            calls("C") if (reuse and not case.change) or skip else calls("A", "C"),
            json.dumps({"type": "TEXT", "text": "19,73" if wrong else case.answer})
            + '\n{"type":"FINISH"}',
        )
    )

    async def model(messages, counts=None, **kwargs):
        counts.update(
            input_tokens=100,
            output_tokens=20,
            total_tokens=120,
            cached_tokens=0,
            reasoning_tokens=0,
        )
        yield next(plan)

    return model


@pytest.mark.parametrize("reuse", [True, False])
async def test_validated_reads_and_changing_source_version(probe, reuse):
    for case in (probe.CASES[0], probe.CASES[-1]):
        row = await probe.capture(case, reuse, script(case, reuse), fast=True)
        assert row["answer"] == case.answer
        assert await probe.verify(case, reuse, row)
        observed = probe.metrics(row)
        assert observed["retained"] == int(reuse and not case.change)
        assert observed["new_reads"] == 2 - observed["retained"]
        assert observed["requests"] == 3


@pytest.mark.parametrize("fault", ["skip", "old_answer"])
async def test_metrics_do_not_count_guess_or_previous_version(probe, fault):
    case = probe.CASES[-1]
    assert case.change
    row = await probe.capture(
        case,
        True,
        script(case, True, wrong=fault == "old_answer", skip=fault == "skip"),
        fast=True,
    )
    assert row["answer"] is None
    assert not await probe.verify(case, True, row)


@pytest.mark.parametrize(
    "fault", ["assignment", "fingerprint", "read", "reuse", "early_eos"]
)
async def test_offline_check_requires_matching_arms_and_receipts(probe, fault):
    case = probe.CASES[0]
    row = copy.deepcopy(await probe.capture(case, True, script(case, True), fast=True))
    if fault == "assignment":
        row["names"]["reuse"] = 1
    elif fault == "fingerprint":
        row["turns"][0]["input"] = "wrong"
    elif fault == "early_eos":
        row["turns"][0].update(eos=False, usage={})
    else:
        kind = "tool.completed" if fault == "read" else "evidence.reused"
        next(e for e in row["trace"]["events"] if e["kind"] == kind)["source"] = "m9.t9"
    with pytest.raises(ValueError):
        await probe.verify(case, True, row)


@pytest.mark.parametrize("first", ["split", "extra", "serial_block", "bad_wire"])
async def test_failure_to_establish_original_batch_is_a_failed_trial(probe, first):
    case = (
        next(c for c in probe.CASES if c.slots == 1)
        if first == "serial_block"
        else probe.CASES[0]
    )

    def batch(keys):
        return "\n".join(
            json.dumps(
                {"type": "TOOL_CALL", "name": case.tool, "arguments": {"id": key}}
            )
            for key in keys
        )

    inputs = {
        "split": [batch("A"), batch("B")],
        "extra": [batch("ABX")],
        "bad_wire": ['{"type":"WAIT"}\n'],
        "serial_block": [batch("BA")],
    }
    outputs = iter(
        [
            *inputs[first],
            batch("C"),
            '{"type":"TEXT","text":"19,73"}\n{"type":"FINISH"}',
        ]
    )

    async def transport(messages, *, counts, **kwargs):
        yield next(outputs)
        counts.update(input_tokens=100, output_tokens=20, total_tokens=120)

    row = await probe.capture(case, True, transport, fast=True)
    assert row["answer"] is None
    assert not await probe.verify(case, True, row)
    assert not any(e["kind"] == "user.amendment" for e in row["trace"]["events"])


@pytest.mark.parametrize("explicit", [False, True])
async def test_saved_recovery_pairs_match_the_model_and_server(probe, explicit):
    from collections import Counter

    from verify_paired import check_timings

    root = Path(__file__).resolve().parents[1] / "reports" / "m3"
    dataset = "explicit" if explicit else "recovery"
    rows = [
        probe.load_object(line)
        for line in (root / f"{dataset}.jsonl").read_bytes().splitlines()
    ]
    requests = [t["usage"] for row in rows for t in row["turns"]]
    check_timings(root / f"{dataset}-timing.log.gz", requests)
    assert len(requests) == (108 if explicit else 90)
    for a, b in zip(rows[::2], rows[1::2], strict=True):
        assert a["turns"][0] == b["turns"][0]
    passed = Counter()
    totals = {False: Counter(), True: Counter()}
    pairs = probe.assignments(3, explicit_ids=explicit)
    for (case, reuse), row in zip(pairs, rows, strict=True):
        if await probe.verify(case, reuse, row):
            passed[reuse] += 1
        else:
            assert (
                not explicit and row["trace"]["events"][-1]["kind"] == "run.cancelled"
            )
            assert any(e["kind"] == "question" for e in row["trace"]["events"])
        stats = probe.metrics(row)
        assert stats["retained"] == int(reuse and not case.change)
        totals[reuse].update(stats)
    assert (passed[False], passed[True]) == ((18, 18) if explicit else (3, 15))
    if explicit:
        assert [t["new_reads"] for t in totals.values()] == [36, 21]
        assert [t["requests"] for t in totals.values()] == [54, 54]
        assert [t["input_tokens"] for t in totals.values()] == [26796, 28002]
        assert [t["output_tokens"] for t in totals.values()] == [1722, 1446]


@pytest.mark.parametrize("keys", ["XAB", "ABX"])
async def test_denied_call_in_stream_does_not_break_offline_replay(probe, keys):
    import asyncio

    case = probe.CASES[0]

    async def transport(messages, *, counts, **kwargs):
        for key in keys:
            yield (
                json.dumps(
                    {"type": "TOOL_CALL", "name": case.tool, "arguments": {"id": key}}
                )
                + "\n"
            )
            await asyncio.sleep(0.035)
        counts.update(input_tokens=100, output_tokens=20, total_tokens=120)

    row = await probe.capture(case, True, transport)
    assert row["answer"] is None
    assert not await probe.verify(case, True, row)


@pytest.mark.parametrize("keys", ["AA", "BB", "ABA"])
@pytest.mark.parametrize("eos", [True, False])
async def test_stream_interrupted_by_duplicate_is_recorded_as_failure(probe, keys, eos):
    import asyncio

    case = probe.CASES[0]

    async def transport(messages, *, counts, **kwargs):
        for i, key in enumerate(keys):
            yield json.dumps(
                {"type": "TOOL_CALL", "name": case.tool, "arguments": {"id": key}}
            ) + ("" if eos and i == len(keys) - 1 else "\n")
            await asyncio.sleep(0.035)
        counts.update(input_tokens=100, output_tokens=20, total_tokens=120)

    row = await probe.capture(case, True, transport)
    assert (
        row["answer"] is None
        and row["trace"]["events"][-1]["detail"] == "DUPLICATE_CALL"
    )
    assert not await probe.verify(case, True, row)


@pytest.mark.parametrize("keys", ["CX", "XC"])
async def test_replay_restores_mixed_denied_and_successful_receipt_order(probe, keys):
    import asyncio

    case = probe.CASES[0]
    batches = iter(("AB", keys, ""))

    async def model(messages, *, counts, **kwargs):
        batch = next(batches)
        for key in batch:
            yield (
                json.dumps(
                    {"type": "TOOL_CALL", "name": case.tool, "arguments": {"id": key}}
                )
                + "\n"
            )
            await asyncio.sleep(0.04)
        if not batch:
            yield '{"type":"TEXT","text":"19,73"}\n{"type":"FINISH"}'
        counts.update(input_tokens=100, output_tokens=20, total_tokens=120)

    row = await probe.capture(case, True, model)
    assert row["answer"] is None
    assert row["trace"]["events"][-1]["detail"] == "FINISH_REJECTED"
    assert not await probe.verify(case, True, row)
    row["turns"][-1]["input"] = "wrong"
    with pytest.raises(ValueError, match="model input mismatch"):
        await probe.verify(case, True, row)


async def test_replay_detects_a_changed_serialization_of_multiple_receipts(
    probe, monkeypatch
):
    from archived_sdk.agent import jsonl

    case = probe.CASES[0]
    row = await probe.capture(case, False, script(case, False), fast=True)
    assert await probe.verify(case, False, row)
    freeze = jsonl.freeze

    def changed(value, **kwargs):
        raw = freeze(value, **kwargs)
        if isinstance(value, dict) and len(value.get("receipts", ())) == 2:
            return raw + " "
        return raw

    monkeypatch.setattr(jsonl, "freeze", changed)
    with pytest.raises(ValueError, match="model input mismatch"):
        await probe.verify(case, False, row)


def test_recovery_timing_distinguishes_logical_cancel_and_worker_cleanup(probe):
    from m3_report import timing

    path = Path(__file__).resolve().parents[1] / "reports/m3/explicit.jsonl"
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    samples = [timing(row) for row in rows]
    for row, sample in zip(rows, samples, strict=True):
        assert 0 < sample["discard"] < sample["resume"] < sample["retire"]
        assert sample["first"] > sample["overlap"] > 0
        assert sample["first_after_edit"] > sample["resume"]
        if row["case"] == "serial" or (
            row["names"]["reuse"] and not row["names"]["change"]
        ):
            assert sample["parallel"] == 0
        if row["case"] == "parallel" and not row["names"]["reuse"]:
            assert 800 < sample["parallel"] < 1000
    assert round(samples[0]["overlap"], 3) == 25.428
