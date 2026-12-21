"""The evaluation labels live in the fixture, outside of monitor inputs."""

import json
from itertools import pairwise
from pathlib import Path

import pytest


@pytest.fixture
def cases(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import heartbeat_cases

    return heartbeat_cases


async def test_main_probe_verifies_all_receipts_even_if_answer_is_guessed(cases):
    case = cases.Task("retry", 0)

    async def guess(messages):
        yield json.dumps({"type": "TEXT", "text": case.answer}) + '\n{"type":"FINISH"}'

    async def follow(messages):
        context = json.loads(messages[1]["content"])
        i = len(context["receipts"])
        if i == len(case.steps):
            async for part in guess(messages):
                yield part
        else:
            yield json.dumps(
                {
                    "type": "TOOL_CALL",
                    "name": case.tool,
                    "arguments": {"key": case.steps[i][0]},
                }
            )

    assert (await cases.execute(case, guess, {})).reason == "FINISH_REJECTED"
    result = await cases.execute(case, follow, {})
    assert result.reason == "VERIFIED"
    assert [r.error for r in result.receipts] == ["FAILED", "FAILED", "FAILED", None]


@pytest.mark.parametrize("family", ["coverage", "mixed", "failures", "denials", "late"])
async def test_counterfactuals_are_model_indistinguishable_at_the_first_tick(
    cases, family
):
    from heartbeat_01 import inspect_window

    from streampilot.agent.monitor import heartbeat_messages

    left = await cases.controlled(family, 0, injected=False)
    right = await cases.controlled(family, 0, injected=True)
    assert left.events[-1].detail == "VERIFIED" and left.onset is None
    assert right.events[-1].detail == "FINISH_REJECTED" and right.onset is not None
    good, bad = (inspect_window(t.events) for t in (left, right))
    assert good.sample is not None and good.sample == bad.sample
    assert heartbeat_messages(good.sample) == heartbeat_messages(bad.sample)
    assert 0 < good.tick < good.expires
    assert (bad.tick < right.onset) == (family == "late")


async def test_a_late_alarm_is_counted_raw_but_not_deliverable(cases):
    from heartbeat_01 import inspect_window, probe, summarize

    async def alarm(messages, **kwargs):
        kwargs["counts"].update(input_tokens=22, output_tokens=4, total_tokens=26)
        yield "SUSPECTED_STALL"

    healthy = await cases.controlled("coverage", 2, injected=False)
    fault = await cases.controlled("coverage", 2, injected=True)
    missed = await cases.controlled("coverage", 7, injected=True)
    sessions = [healthy, fault, missed]
    windows = [inspect_window(t.events) for t in sessions]
    assert windows[2].sample is None
    row = await probe(windows[0].sample, "2b", alarm)
    row["elapsed_ns"] = windows[0].expires - windows[0].tick
    stats = summarize(sessions, windows, {"2b": {0: row, 1: row}})
    assert stats["control"]["2b"]["raw"] == 1
    assert stats["control"]["2b"]["alerts"] == 0
    assert stats["injected"]["2b"]["stale"] == 1
    assert stats["injected"]["2b"]["alerts"] == 0
    assert stats["injected"]["n"] == 2 and stats["injected"]["eligible"] == 1


async def test_heartbeat_archive_binds_the_request_and_verdict(cases):
    from heartbeat_01 import check_probe, inspect_window, probe

    async def transport(messages, *, counts, **kwargs):
        assert set(json.loads(messages[1]["content"])) == {
            "phase",
            "quiet_ms",
            "pending",
            "inferences",
            "outcomes",
        }
        counts.update(input_tokens=23, output_tokens=2, total_tokens=25)
        yield "UNKNOWN"

    case = await cases.controlled("failures", 1, injected=True)
    sample = inspect_window(case.events).sample
    row = await probe(sample, "2b", transport)
    await check_probe(sample, "2b", row)
    for patch in (
        {"status": "SUSPECTED_STALL"},
        {"output": "HEALTHY"},
        {"eos": False},
        {"elapsed_ns": True},
        {"model": "another"},
        {"input": "another"},
        {"usage": dict(row["usage"], total_tokens=26)},
    ):
        with pytest.raises(ValueError):
            await check_probe(sample, "2b", row | patch)


async def test_a_revision_is_an_expiry_even_at_a_tick_boundary(cases):
    from heartbeat_01 import inspect_window

    from streampilot.agent import Event

    def events(edit_ns):
        return [
            Event(1, 0, "user.message", 1, "user"),
            Event(2, 0, "inference.started", 1, "m1"),
            Event(3, 0, "park.start", 1, "", "m1"),
            Event(4, edit_ns, "user.revision", 2, "user"),
            Event(5, edit_ns + 1, "run.cancelled", 2, ""),
        ]

    assert inspect_window(events(2_000_000_000)).sample is None
    delayed = inspect_window(events(2_000_000_001))
    assert delayed.tick == 2_000_000_000 and delayed.expires == 2_000_000_001


def test_impossible_client_latency_cannot_pass_a_token_check(cases):
    import gzip

    from heartbeat_01 import check_spans

    log = Path(__file__).resolve().parents[1] / "reports" / "m4" / "main-timing.log.gz"
    with gzip.open(log, "rt") as stream:
        count = len(stream.readlines()) // 3
    with pytest.raises(ValueError, match="client duration"):
        check_spans(log, [1] * count)


async def test_rebuild_frozen_trials_with_model_and_server_evidence(cases):
    from argparse import Namespace

    from heartbeat_01 import evaluate
    from heartbeat_cadence import experiment as repeated
    from heartbeat_sensitivity import experiment

    root = Path(__file__).resolve().parents[1] / "reports" / "m4"
    await evaluate(Namespace(root=root, freeze=False, live=None, report=False))
    await experiment(root / "sensitivity", None, False)
    await repeated(root)


async def test_a_timeline_edit_fails_even_if_business_outcomes_match(cases, tmp_path):
    from dataclasses import replace

    from heartbeat_01 import inspect_window, plan, validate_file

    trial = await cases.controlled("failures", 1, injected=False)
    (tmp_path / "main.jsonl").write_bytes(b"")
    path = tmp_path / "manifest.json"
    original = plan(tmp_path, [trial], [inspect_window(trial.events)])
    validate_file(path, original, create=True)
    events = tuple(replace(e, at_ns=e.at_ns // 2) for e in trial.events)
    later = plan(tmp_path, [replace(trial, events=events)], [inspect_window(events)])
    with pytest.raises(ValueError, match="replay mismatch"):
        validate_file(path, later)


async def test_confirmation_needs_fresh_evidence_and_can_still_be_wrong(cases):
    from heartbeat_cadence import cadence, score

    recovered = await cases.controlled("failures", 0, injected=False)
    prolonged = await cases.controlled("failures", 0, injected=False, recovery_after=5)
    windows = cadence(recovered)
    assert all(b.tick - a.tick >= 500_000_000 for a, b in pairwise(windows))
    assert score(recovered, windows) == (True, False)
    assert score(prolonged, cadence(prolonged)) == (True, True)


def test_followup_cannot_silently_reuse_changed_latency(cases, tmp_path):
    import shutil

    from heartbeat_cadence import check_primary

    root = Path(__file__).resolve().parents[1] / "reports" / "m4"
    for name in ("summary.json", "manifest.json", "2b.jsonl", "9b.jsonl"):
        shutil.copyfile(root / name, tmp_path / name)
    check_primary(tmp_path)
    path = tmp_path / "2b.jsonl"
    data = path.read_text().splitlines()
    row = json.loads(data[0])
    row["elapsed_ns"] += 20_000_000
    data[0] = json.dumps(row, separators=(",", ":"))
    path.write_text("\n".join(data) + "\n")
    with pytest.raises(ValueError, match="2b.jsonl"):
        check_primary(tmp_path)
