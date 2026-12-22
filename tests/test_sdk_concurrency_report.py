"""Offline checks using the recorded three-arm workload."""

import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
ARCHIVE = ROOT / "reports" / "sdk-concurrency" / "live.jsonl.gz"


@pytest.fixture
def report(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "eval"))
    import sdk_concurrency_report

    return sdk_concurrency_report


def test_recompute_all_sessions(report):
    result = report.report(ARCHIVE)
    assert result == json.loads(ARCHIVE.with_name("summary.json").read_bytes())
    for width, level in result["levels"].items():
        for arm in "APF":
            group = level[arm]
            assert group["sessions"] == int(width) * group["batches"]
            assert group["sessions"] == sum(
                bucket[arm]["n"] for bucket in level["length"].values()
            )


def test_detect_reused_namespace(report):
    header, batches = report.read(ARCHIVE)
    first, second = [batch["rows"][0] for batch in batches[:2]]
    second["namespaces"] = [first["namespaces"][0]] * len(second["turns"])
    with pytest.raises(ValueError, match="isolation"):
        report.verify(header, batches, False)


def test_detect_wrong_tokenizer_count(report):
    header, batches = report.read(ARCHIVE)
    row = next(
        r
        for b in batches
        for r in b["rows"]
        if r["local"] and r["remote"] and "tokens" in r["remote"][0]
    )
    row["local"][0]["tokens"] += 1
    with pytest.raises(ValueError, match="tokenizer disagreement"):
        report.verify(header, batches, False)


def test_detect_unaccounted_prefill_work(report):
    header, batches = report.read(ARCHIVE)
    batches[0]["after"]["request_prefill_kv_computed_tokens_sum"] += 1
    with pytest.raises(ValueError, match="batch counters"):
        report.verify(header, batches, False)
