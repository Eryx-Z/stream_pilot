"""Offline checks for the fixed 48-request prefill comparison."""

import gzip
import json
from itertools import batched
from pathlib import Path


def test_long_prefill_replays_equal_states(monkeypatch):
    root = Path(__file__).resolve().parents[1]
    monkeypatch.chdir(root)
    monkeypatch.syspath_prepend(str(root / "eval"))
    from append_ablation import ARMS, REPORT, RULE, reconstruct
    from append_long import jobs

    with gzip.open(REPORT / "sessions.jsonl.gz") as tape:
        sources = {
            row["names"]["after"]: row["turns"]
            for row in map(json.loads, tape)
            if row["names"]["repeat"] == 1 and row["names"]["arm"] == "snapshot"
        }
    assert len(sources) == 17
    cases = [case for case, turns in sources.items() if len(turns) >= 4][:6]
    pairs = list(batched(jobs(), 2))
    assert len(pairs) == 6
    for i, (case, pair) in enumerate(zip(cases, pairs, strict=True)):
        arms = ARMS if i % 2 == 0 else ARMS[::-1]
        assert [(name, arm) for name, arm, _ in pair] == [(case, a) for a in arms]
        views = {arm: messages for _, arm, messages in pair}
        previous = ""
        for j, (original, snap, log) in enumerate(
            zip(sources[case][:4], views["snapshot"], views["append"], strict=True)
        ):
            system, user = original["messages"]
            assert snap[0] == log[0] == dict(system, content=system["content"] + RULE)
            text = log[1]["content"]
            assert text.startswith(previous)
            previous = text + "\n"
            state = json.loads(snap[1]["content"])
            assert reconstruct(text) == state
            receipts = []
            if j >= 1:
                receipts.append(state["retained"][0]["receipt"])
            if j >= 2:
                receipts.append(state["receipts"][0])
            for receipt in receipts:
                assert receipt["error"] is None
                receipt["value"], samples = receipt["value"].split(
                    "\nsynthetic_samples="
                )
                assert len(json.loads(samples)) == 1000
            assert state == json.loads(user["content"])
