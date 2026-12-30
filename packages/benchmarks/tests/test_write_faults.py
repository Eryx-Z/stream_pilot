"""Crash checks for each service exercised by the evaluation harness."""

from pathlib import Path

import pytest


@pytest.mark.parametrize("backend", ["inbox", "replace"])
@pytest.mark.parametrize(
    "cut", ["crash_before_handoff", "crash_after_handoff", "crash_during_recheck"]
)
def test_crash_does_not_reissue_writes(tmp_path, monkeypatch, backend, cut):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "eval"))
    from write_faults import recover

    proof = recover(tmp_path, backend, cut)
    assert proof["commits"] == int(cut != "crash_before_handoff")
    assert proof["readbacks"] == (2 if cut == "crash_during_recheck" else 1)
