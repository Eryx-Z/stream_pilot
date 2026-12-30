import json
from pathlib import Path

import pytest
from support.model_context import records


@pytest.fixture
def probe(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "eval"))
    import write_01

    return write_01


def script(case):
    async def chat(messages, counts, **kwargs):
        counts.update(input_tokens=154, output_tokens=31, total_tokens=185)
        if any("write" in line for line in records(messages[1]["content"])):
            yield '{"type":"TEXT","text":"OK"}\n{"type":"FINISH"}'
        else:
            yield json.dumps({"type": "TOOL_CALL", "name": case.tool, "arguments": {}})

    return chat


@pytest.mark.parametrize("replace", [False, True])
async def test_offline_rebuild_checks_actual_delivery_and_primary_effect(
    probe, replace
):
    for case in probe.CASES:
        row = await probe.capture(case, script(case), replace=replace)
        assert await probe.verify(case, row, replace=replace), case
        with pytest.raises(ValueError, match="assignment"):
            await probe.verify(case, row, replace=not replace)
        if replace and case.state == "APPLIED":
            assert row["ledger"]["stored"] == {
                "error": True,
                "sent_status": False,
                "note": ["WAIT", 0, None],
            }
            assert not row["ledger"]["secondary"]
        row["ledger"]["commits"] += 1
        with pytest.raises(ValueError, match="journal"):
            await probe.verify(case, row, replace=replace)


async def test_early_success_is_not_a_valid_write_trial(probe):
    async def early(messages, counts, **kwargs):
        counts.update(input_tokens=100, output_tokens=10, total_tokens=110)
        yield '{"type":"TEXT","text":"OK"}\n{"type":"FINISH"}'

    for case in probe.CASES:
        row = await probe.capture(case, early)
        assert not await probe.verify(case, row)
        assert not row["ledger"]["commits"] and not row["answer"]


async def test_replay_checks_the_resolution_against_the_journal(probe):
    for case in probe.CASES:
        if case.state not in ("ABSENT", "UNKNOWN", "CONFLICT"):
            continue
        row = await probe.capture(case, script(case))
        resolution = next(
            e for e in row["trace"]["events"] if e["kind"] == "write.resolved"
        )
        resolution["detail"] = "APPLIED"
        with pytest.raises(ValueError):
            await probe.verify(case, row)
