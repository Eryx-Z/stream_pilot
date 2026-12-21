import gzip
import json
from hashlib import sha256
from pathlib import Path

import pytest


@pytest.fixture
def evidence(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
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


def test_interrupted_load_accounts_for_requests_without_replacing_failures(
    evidence, tmp_path
):
    def trial(i, interrupted):
        row = {
            "index": i,
            "load_ns": [i * 10, i * 10 + 5],
            "trace": {
                "events": [
                    {
                        "kind": "run.blocked" if interrupted else "run.completed",
                        "detail": "DEADLINE" if interrupted else "VERIFIED",
                    }
                ]
            },
            "turns": [
                {
                    "eos": not interrupted,
                    "output": "" if interrupted else "ok",
                    "usage": {},
                }
            ],
        }
        return (json.dumps(row) + "\n").encode()

    before, after = trial(0, True), trial(1, False)
    with gzip.open(tmp_path / "journal.jsonl.gz", "wb") as f:
        f.write(before + after)
    point = {
        "num_requests_running": 0,
        "num_requests_waiting": 0,
        "prompt_tokens_total": 0,
        "generation_tokens_total": 0,
    }
    first = dict(point, t=1, requests=2)
    idle = dict(point, t=3, requests=5)
    second = dict(point, t=4, requests=5)
    segments = [[first, dict(idle, t=2)], [second, dict(point, t=5, requests=6)]]
    pause = {
        "reason": "deadline",
        "committed_sessions": 1,
        "prefix_sha256": sha256(before).hexdigest(),
        "idle_after": idle,
    }
    last = {
        "reason": "user_pause",
        "committed_sessions": 2,
        "prefix_sha256": sha256(before + after).hexdigest(),
        "idle_after": dict(point, t=6, requests=6),
    }
    result, totals = evidence.interruptions(tmp_path, segments, [pause, last])
    assert result[0]["unaccounted_requests"] == 2
    assert result[0]["trigger_index"] == 0
    assert result[0]["committed_requests"] == 1
    assert result[1]["trigger_index"] is None
    assert totals["requests"] == 2 and totals["incomplete"] == 1
    with pytest.raises(ValueError):
        evidence.interruptions(
            tmp_path, segments, [dict(pause, prefix_sha256="changed"), last]
        )
    with pytest.raises(ValueError):
        evidence.interruptions(
            tmp_path, segments, [dict(pause, committed_sessions=2), last]
        )
    with pytest.raises(ValueError):
        evidence.interruptions(tmp_path, segments, [pause])
    with pytest.raises(ValueError):
        evidence.interruptions(
            tmp_path, segments, [dict(pause, idle_after=dict(idle, requests=4)), last]
        )
    with pytest.raises(ValueError):
        evidence.interruptions(
            tmp_path, segments, [pause, dict(last, reason="deadline")]
        )
