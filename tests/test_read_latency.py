from copy import deepcopy

import pytest

from streampilot.evaluation import read_latency as study


async def test_injection_starts_after_prefix_and_only_for_reads():
    waits = []

    async def wait(delay):
        waits.append(delay)

    hook = study.DelayedReads("tail", 2, sleep=wait)
    for event, rev, resource in [
        ("tool.sent", 2, "NVDA-25"),
        ("read.ready", 3, "NVDA-25"),
        ("tool.sent", 3, "INTC-24"),
        ("tool.sent", 3, "NVDA-25"),
    ]:
        await hook(event, {"through_rev": rev, "resource": resource})
    assert waits == [0.02, 0.25]


async def test_matching_graph_pair_and_missing_publication_stays_in_denominator(
    tmp_path,
):
    data = await study.measure(tmp_path / "study", 1, keys=["add-01.A"])
    assert len(data["pairs"]) == 3
    for pair in data["pairs"]:
        assert study.matched(pair)
        assert {r["policy"] for r in pair["runs"]} == set(study.POLICIES)
        assert all(r["publication_ns"] is not None for r in pair["runs"])
    broken = deepcopy(data["pairs"][0])
    broken["runs"][0]["publication_ns"] = None
    broken["runs"][0]["strict"] = False
    stats = study.summary([data["pairs"][0], broken])
    assert stats["planned_pairs"] == 2 and stats["publication"]["paired"] == 1
    assert stats["recovery"]["paired"] == 2
    broken["runs"][1]["graphs"] = []
    assert not study.matched(broken)
    assert study.summary([broken])["recovery"]["paired"] == 0
    with pytest.raises(FileExistsError):
        await study.measure(tmp_path / "study", 1, keys=["add-01.A"])


async def test_withdrawal_recovery_and_actual_delay_exposure(tmp_path):
    data = await study.measure(
        tmp_path / "study", 1, keys=["edit-01.A", "report-switch-01.B"]
    )
    for name, stats in data["summary"].items():
        assert stats["matched_pairs"] == stats["publication"]["paired"] == 2
        assert stats["withdrawal"]["paired"] == stats["recovery"]["paired"] == 1
        assert stats["with_new_reads"] == stats["with_multiple_reads"] == 2
        assert stats["with_tail"] == (2 if name == "tail" else 0)
