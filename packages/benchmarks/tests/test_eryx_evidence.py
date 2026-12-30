import json
from pathlib import Path

import pytest


@pytest.fixture
def evidence(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "eval"))
    import eryx_evidence

    return eryx_evidence


def test_sampler_sums_request_outcomes_and_requires_one_engine(evidence):
    from vllm_sample import parse_metrics

    metrics = """
# HELP vllm:requests All requests
vllm:request_success_total{finished_reason="stop"} 5
vllm:request_success_total{finished_reason="abort"} 1.0
vllm:num_requests_running{engine="0"} 3.0
vllm:requests_created{engine="0"} 9
unrelated:metric 100
"""
    assert parse_metrics(metrics) == {"requests": 6, "num_requests_running": 3.0}
    with pytest.raises(ValueError, match="series"):
        parse_metrics(metrics + 'vllm:num_requests_running{engine="1"} 0')


def test_server_delta_includes_only_this_run_and_discloses_missing_usage(evidence):
    before = {
        "t": 5,
        "num_requests_running": 0,
        "num_requests_waiting": 0,
        "num_preemptions_total": 1,
        "requests": 43,
        "generation_tokens_total": 300,
        "prompt_tokens_total": 450,
        "prefix_cache_hits_total": 0,
        "kv_cache_usage_perc": 0,
    }
    after = dict(
        before, t=10, requests=45, generation_tokens_total=390, prompt_tokens_total=470
    )
    samples = [before, dict(before, t=7, num_requests_running=2), after]
    result = evidence.counters(
        samples, {"requests": 2, "input": 15, "output": 80, "incomplete": 1}
    )
    assert result["output_tok_s"] == 18
    assert result["preemptions"] == 0
    assert result["peak"] == 2
    assert result["requests"] == 2
    assert result["unaccounted_output"] == 10
    assert result["unaccounted_input"] == 5
    assert json.dumps(result)
    with pytest.raises(ValueError):
        evidence.counters(
            samples, {"requests": 3, "input": 20, "output": 90, "incomplete": 0}
        )
    with pytest.raises(ValueError):
        evidence.counters(
            samples, {"requests": 2, "input": 20, "output": 89, "incomplete": 0}
        )
    for broken in (
        [dict(before, num_requests_running=1), after],
        [before, dict(after, num_requests_waiting=1)],
        [before, dict(after, t=7, requests=46), after],
        [before, dict(after, t=12), after],
    ):
        with pytest.raises(ValueError):
            evidence.counters(
                broken, {"requests": 2, "input": 20, "output": 90, "incomplete": 0}
            )
