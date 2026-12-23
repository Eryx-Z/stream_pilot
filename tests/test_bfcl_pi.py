"""Offline checks for paired timing, cache accounting and the optional BFCL dependency."""

import ast
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def report(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "eval"))
    import bfcl_pi_report

    return bfcl_pi_report


def test_paired_metrics_include_unsuccessful_sessions_and_discarded_preview(
    report, tmp_path
):
    common = {
        "id": "x",
        "done": True,
        "calls": 2,
        "early": 0,
        "scheduled": 0,
        "passed": True,
        "ms": 200,
        "trajectory": "trace",
        "warm": [],
        "requests": [{"input": 3000, "cached": 0, "output": 21, "step": 0}],
    }
    baseline = {**common, "arm": "B"}
    enhanced = {
        **common,
        "arm": "C",
        "ms": 100,
        "early": 1,
        "scheduled": 2,
        "passed": False,
        "error": "state",
        "warm": [{"input": 4000, "cached": 2176, "output": 1, "stop": "length"}],
    }
    totals = {
        "requests": 3,
        "prompt_tokens_total": 10000,
        "generation_tokens_total": 43,
        "prefix_cache_hits_total": 2176,
        "request_prefill_kv_computed_tokens_sum": 7824,
        "num_preemptions_total": 0,
        "t": 2,
    }
    before = {"clients": 1, "boundary": dict.fromkeys(totals, 0)}
    (tmp_path / "before.json").write_text(json.dumps(before))
    (tmp_path / "after.json").write_text(json.dumps(totals))
    log = tmp_path / "pairs.jsonl"
    log.write_text(json.dumps([enhanced, baseline]))
    pairs, audit = report.load(tmp_path)
    assert not any(audit["server_minus_pi"].values())
    result = report.analyze(pairs)
    assert result["B_only"] == 1 and result["both_pass"] == 0
    assert "both_pass_paired" not in result
    assert result["C"]["computed_including_warm"] == 4824
    assert result["all_paired"]["C_minus_B_ms"] == [-100] * 3
    with pytest.raises(ValueError, match="Repeated task"):
        report.analyze(pairs + pairs)
    log.write_text(json.dumps([enhanced, enhanced]))
    with pytest.raises(ValueError, match="Incomplete pair"):
        report.load(tmp_path)


def test_public_checker_and_call_format(monkeypatch):
    pytest.importorskip("bfcl_eval")
    monkeypatch.syspath_prepend(str(ROOT / "eval"))
    import bfcl_pi as bench

    methods = {"lookup": lambda text: text}
    value = "a') + unexpected() + ('"
    call, text = bench.invoke(methods, "lookup", {"text": value})
    node = ast.parse(call, mode="eval").body
    assert ast.literal_eval(node.keywords[0].value) == text == value
    with pytest.raises(ValueError):
        bench.invoke(methods, "lookup", {"bad argument": 1})
    tasks = bench.dataset()
    assert len(tasks) == 200
    assert sum(len(t["question"]) for t, _ in tasks[:24]) == 93
    for task, truth in tasks:
        assert set(bench.catalog(task)) & bench.READS
        for valid, trace in [
            (True, [[g] for g in truth]),
            (False, [[] for _ in truth]),
        ]:
            result = bench.multi_turn_checker(
                trace, truth, task, "multi_turn_long_context", f"check{valid}"
            )
            assert result["valid"] == valid
