"""Offline checks for cache isolation, parity and engine accounting."""

import gzip
import json
from itertools import batched, groupby
from pathlib import Path

import pytest


@pytest.fixture
def study(monkeypatch):
    root = Path(__file__).resolve().parents[1]
    monkeypatch.chdir(root)
    monkeypatch.syspath_prepend(str(root / "eval"))
    import append_cache_report as module

    return module


def test_cache_plan_isolates_repeats_and_alternates_layout(study):
    from append_ablation import REPORT as BASE
    from append_cache import schedule

    plan = study.read(BASE / "manifest.json")
    jobs = list(schedule(plan["jobs"], plan["clients"]))
    assert len(jobs) == 102
    assert jobs == study.read(study.REPORT / "off/manifest.json")["jobs"]
    assert jobs == study.read(study.REPORT / "on/manifest.json")["jobs"]
    seen = set()
    for i, batch in groupby(jobs, lambda j: j["batch"]):
        order = study.ARMS if i % 2 == 0 else study.ARMS[::-1]
        groups = {k: list(g) for k, g in groupby(batch, lambda j: j["arm"])}
        assert tuple(groups) == order
        a, b = groups.values()
        assert 1 <= len(a) <= 4
        for x, y in zip(a, b, strict=True):
            assert dict(x, arm=y["arm"]) == y
            assert x["session"] not in seen
            seen.add(x["session"])
    assert len(seen) == 51


def test_cache_visibility_at_first_prompt(study):
    from append_ablation import reconstruct

    messages = [
        {"role": "system", "content": "Common."},
        {"role": "user", "content": '{"pending": []}'},
    ]

    def client(arm, session):
        return study.TaggedContext({"arm": arm, "session": session})

    a, b = (client(arm, 100) for arm in study.ARMS)
    first = a.render(messages)
    assert first == b.render(messages)
    assert first != client("snapshot", 101).render(messages)
    messages[1]["content"] = '{"pending": [{"call_id": "A"}]}'
    assert reconstruct(b.render(messages)[1]["content"]) == json.loads(
        a.render(messages)[1]["content"]
    )


@pytest.mark.parametrize("n", [0, 333, 666])
def test_fixed_lengths_preserve_trajectory(study, n):
    from append_ablation import REPORT as BASE
    from append_ablation import reconstruct

    with gzip.open(BASE / "sessions.jsonl.gz") as fp:
        sources = {
            r["names"]["after"]: r["turns"][:4]
            for r in map(json.loads, fp)
            if r["names"]["repeat"] == 1 and r["names"]["arm"] == "snapshot"
        }
    for pair in batched(study.sized_jobs(n), 2):
        views = {arm: prompts for case, arm, prompts in pair}
        assert pair[0][0] == pair[1][0]
        for i, (a, b) in enumerate(
            zip(views["snapshot"], views["append"], strict=True)
        ):
            assert a[0] == b[0]
            state = reconstruct(b[1]["content"])
            assert state == json.loads(a[1]["content"])
            if n:
                receipts = []
                if i >= 1:
                    receipts.append(state["retained"][0]["receipt"])
                if i >= 2:
                    receipts.append(state["receipts"][0])
                for receipt in receipts:
                    receipt["value"], samples = receipt["value"].split(
                        "\nsynthetic_samples="
                    )
                    assert len(json.loads(samples)) == n
            assert state == json.loads(sources[pair[0][0]][i]["messages"][1]["content"])


def test_counter_reconciliation(study):
    data = study.read(study.REPORT / "off/long.json")
    a, b = data["first"], data["rows"][0]["after"]
    assert (
        study.window(a, b, 1, False)["computed"]
        == data["rows"][0]["usage"]["prompt_tokens"]
    )
    for field in (
        "requests",
        "num_requests_running",
        "prefix_cache_hits_total",
        "request_prefill_kv_computed_tokens_sum",
        "time_to_first_token_seconds_count",
    ):
        with pytest.raises(ValueError):
            study.window(a, {**b, field: b[field] + 1}, 1, False)
    with pytest.raises(ValueError):
        study.window(a, b, 1, True)


def test_frozen_replay_rejects_prompt_or_order_change(study):
    data = study.read(study.REPORT / "off/long.json")
    first = data["rows"][0]
    for changes in [{"wire_input": "broken"}, {"turn": 2}, {"arm": "append"}]:
        data["rows"][0] = dict(first, **changes)
        with pytest.raises(ValueError, match="one-token replay mismatch"):
            study.fixed(data, study.jobs(), False)


def test_post_amendment_proposals_distinguish_revoked_and_unparseable(study):
    stale = json.dumps({"type": "TOOL_CALL", "arguments": {"task_id": "AMD"}})
    valid = json.dumps({"type": "TOOL_CALL", "arguments": {"task_id": "NVDA"}})

    def turn(changes, text):
        return {
            "messages": [{}, {"content": json.dumps({"amendments": changes})}],
            "output": text,
        }

    record = {
        "names": {"before": "NVDA#AMD", "after": "NVDA#INTC", "arm": "append"},
        "turns": [
            turn([], stale),
            turn(["cancel AMD"], f"{stale}\n{valid}\n{{"),
        ],
    }
    assert study.tool_proposals([record])["append"] == {
        "calls": 2,
        "revoked": 1,
        "unparsed_lines": 1,
    }
