"""The live workload must exercise actual revisions, without requiring a GPU here."""

import json
from collections import Counter
from itertools import batched, permutations
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def bench(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "eval"))
    import sdk_long

    return sdk_long


def test_long_balances_each_edit_type(bench):
    schedule = list(bench.jobs())
    assert len(schedule) == 54
    for scenario in bench.SCENARIOS:
        rows = [j for j in schedule if j["scenario"] == scenario]
        assert Counter(j["target"] for j in rows) == {s: 3 for s in bench.CASES}
        orders = [tuple(j["arm"] for j in group) for group in batched(rows, 3)]
        assert set(orders) == set(permutations("SAF"))
        for row in rows[::3]:
            old, new = (bench.index(row[key]) for key in ("initial", "target"))
            if scenario != "steady":
                assert old["open_symbol"]["module"] != new["open_symbol"]["module"]
                assert all(
                    old[k]["line"] != new[k]["line"]
                    for k in ("open_symbol", "read_test")
                )


@pytest.mark.parametrize("scenario", ["revise", "amend"])
@pytest.mark.parametrize("stale", [True, False])
async def test_edit_while_prefill_and_tests_are_active(
    bench, monkeypatch, scenario, stale
):
    import asyncio

    job = next(j for j in bench.jobs() if j["scenario"] == scenario and j["arm"] == "F")
    plan, inputs = [], []
    old, new = job["initial"], job["target"]
    for symbol in (old, new):
        args = bench.expected_calls(symbol, bench.index(symbol))
        frames = [
            json.dumps({"type": "TOOL_CALL", "name": n, "arguments": args[n]})
            for n in ("open_symbol", "find_tests", "run_check", "read_test")
        ]
        plan.extend([frames[0], frames[1], frames[2] + "\n" + frames[3]])
    text = bench.answer(bench.index(old if stale else new))
    plan.append(json.dumps({"type": "TEXT", "text": text}) + '\n{"type":"FINISH"}')

    async def stream(self, messages):
        inputs.append(messages[1]["content"])
        record = {
            "start": bench.monotonic_ns(),
            "prompt": bench.fingerprint(messages),
            "output": plan.pop(0),
        }
        self.turns.append(record)
        yield record["output"]
        record["stop"] = bench.monotonic_ns()

    async def warm(self, messages, extension):
        await asyncio.Event().wait()

    checks = 0

    async def check(_):
        nonlocal checks
        checks += 1
        if checks == 1:
            await asyncio.Event().wait()
        return bench.repo.EXPECTED["tests"]

    monkeypatch.setattr(bench, "DELAY", 0.02)
    monkeypatch.setattr(bench.Measured, "__call__", stream)
    monkeypatch.setattr(bench.Measured, "prefill", warm)
    monkeypatch.setattr(bench.repo, "check_repo", check)
    async with asyncio.timeout(4):
        row = await bench.session(job, None)
    import sdk_long_report as report

    data = {symbol: bench.index(symbol) for symbol in (old, new)}
    await report.audit(row, data, report.replay_trace(json.dumps(row["trace"])))
    assert not plan and checks == 2
    assert row["passed"] is not stale
    assert row["answer"] == (None if stale else text)
    assert row["prefill"]["cancelled"] >= 1
    assert len(row["calls"]) == 8 and row["calls"][2]["cancelled"]
    if scenario == "revise":
        first = json.loads(inputs[3])
        assert not first["receipts"] and not first["pending"]
        assert first["goal"] == bench.goal(new) and not first["amendments"]
    else:
        assert inputs[3].startswith(inputs[2] + "\n")
        update = json.loads(inputs[3].split("\n")[-1])["append"]
        assert update["amendments"] == [bench.edit(job)]
        assert set(update["previous_call_ids"]) == {"m1.t1", "m2.t1", "m3.t2"}
        assert [r["call_id"] for r in update["receipts"]] == ["m3.t2"]


def test_reordering_progress_preserves_all_fields(bench):
    from sdk_long_prefix import available, progress_last

    state = {"goal": "check", "progress": {"task": "done"}, "receipts": [{"line": 42}]}
    wire = [
        {"role": "system", "content": "rules"},
        {"role": "user", "content": json.dumps(state)},
    ]
    changed = progress_last(wire)
    assert changed[0] == wire[0] and changed[1] != wire[1]
    result = json.loads(changed[1]["content"])
    assert result == state and list(result)[-1] == "progress"
    block = [1] * bench.BLOCK
    assert available(block, [block]) == 0
    assert available(block + [2], [block + [1]]) == bench.BLOCK


@pytest.fixture
def archive(bench, tmp_path, monkeypatch):
    import sdk_long_report as report
    from archived_sdk import restore

    # The original prompts contain the source of the modules under test.
    restore(tmp_path)
    monkeypatch.chdir(tmp_path)

    header, rows = report.read(ROOT / "reports/sdk-long/live.jsonl.gz")
    return report, header, rows


async def test_detect_stale_input_after_revision(archive):
    report, _, rows = archive
    row = next(r for r in rows if r["job"]["scenario"] == "amend" and r["passed"])
    data = {
        symbol: report.bench.index(symbol)
        for symbol in (row["job"]["initial"], row["job"]["target"])
    }
    events = report.replay_trace(json.dumps(row["trace"]))
    row["turns"][-1]["prompt"] = row["turns"][0]["prompt"]
    with pytest.raises(ValueError, match="formal prompt"):
        await report.audit(row, data, events)


def test_detect_duplicate_salt(archive):
    report, _, rows = archive
    rows[1]["namespaces"] = [rows[0]["namespaces"][0]] * len(rows[1]["turns"])
    with pytest.raises(ValueError, match="namespace"):
        report.check_namespaces(rows)


def test_cancelled_accounting_does_not_erase_discrepancy(archive):
    report, header, rows = archive
    before = header["first"]
    for row in rows:
        stats = report.accounting(row, before)
        if stats["counter_gap"]:
            assert row["prefill"]["cancelled"] > 0
            assert (
                stats["counter_gap"]
                == stats["computed"] + stats["hit"] - stats["queried"]
            )
            return
        before = row["after"]
    pytest.fail("expected a cancelled request in the recorded experiment")
