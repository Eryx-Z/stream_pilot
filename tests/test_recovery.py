"""The write ledger must survive an actual process exit on either side of delivery."""

from pathlib import Path

import pytest

from streampilot.core import Coordinator
from streampilot.execution.conditional import authorize_replace
from streampilot.execution.operations import LocalService


@pytest.mark.parametrize("backend", ["inbox", "replace"])
@pytest.mark.parametrize("cut", ["crash_before_handoff", "crash_after_handoff"])
def test_crash_does_not_reissue_writes(tmp_path, monkeypatch, backend, cut):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    from write_faults import recover

    proof = recover(tmp_path, backend, cut)
    assert proof["commits"] == int(cut == "crash_after_handoff")
    assert proof["readbacks"] == 1


def test_failed_recovery_releases_single_writer_and_rolls_back(tmp_path):
    with Coordinator(tmp_path) as c, LocalService(tmp_path / "db") as store:
        with pytest.raises(BlockingIOError):
            Coordinator(tmp_path)
        store.seed("key", 0)
        run = authorize_replace(c, store.snapshot("key"), 1, "approval")

    def broken_clock():
        raise OSError("clock unavailable")

    with pytest.raises(OSError, match="clock unavailable"):
        Coordinator(tmp_path, clock=broken_clock)
    with Coordinator(tmp_path) as reopened:
        assert reopened.snapshot(run)["epoch"] == 2
        assert [e["type"] for e in reopened.events(run)] == [
            "control.accepted",
            "run.recovered",
        ]
