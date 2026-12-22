"""Recompute SDK counters from the archived experiment without using a GPU."""

import json
from pathlib import Path

import pytest


def test_count_cancelled_work_and_detect_missing_blocks(monkeypatch):
    root = Path(__file__).resolve().parents[1]
    monkeypatch.syspath_prepend(str(root / "eval"))
    from sdk_kv_report import read, verify

    header, rows = read(root / "reports/sdk-kv/live.jsonl.gz")
    before = header["first"]
    aborted = []
    for row in rows:
        verify(row, header["sources"], before)
        if row["stats"]["queried"] > row["stats"]["prompt"]:
            assert row["prefill"]["cancelled"] and row["stats"]["hit"] > 0
            aborted.append((row, before))
        before = row["after"]
    assert aborted
    row, before = aborted[0]
    row["after"]["request_prefill_kv_computed_tokens_sum"] -= 1
    with pytest.raises(ValueError, match="counters"):
        verify(row, header["sources"], before)


def test_sdk_input_mismatch_is_rejected(monkeypatch, tmp_path):
    import asyncio
    import gzip

    root = Path(__file__).resolve().parents[1]
    monkeypatch.syspath_prepend(str(root / "eval"))
    from prefill_audit import audit_sdk, repo

    monkeypatch.setattr(repo, "SOURCE", tmp_path)
    (tmp_path / "runtime.py").write_text("class AgentRuntime:\n    pass\n")
    with gzip.open(root / "reports/sdk-kv/live.jsonl.gz") as data:
        next(data)
        row = json.loads(next(data))
    row["turns"][0]["prompt"] = "different"
    with pytest.raises(ValueError, match="formal input mismatch"):
        asyncio.run(audit_sdk([row]))
