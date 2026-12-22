"""Paired prefill-only replay with synthetic, persistent tool result payloads."""

import gzip
import json
from random import Random

from append_ablation import ARMS, REPORT, Context
from stream_trial import checksum


def _expand(case, turns):
    """Keep all four original states, extending only two successful string values."""
    messages = [turn["messages"] for turn in turns[:4]]
    states = [json.loads(user["content"]) for _, user in messages]
    retained = [s["retained"][0]["receipt"] for s in states[1:]]
    current = [s["receipts"][0] for s in states[2:]]
    for copies in (retained, current):
        first = copies[0]
        if first["error"] is not None or any(r != first for r in copies):
            raise ValueError(f"{case}: expected a persistent successful receipt")
        rng = Random(f"{case}/{first['call_id']}")
        samples = [rng.randrange(10) for _ in range(1000)]
        for receipt in copies:
            receipt["value"] += f"\nsynthetic_samples={samples}"
    for (_, user), state in zip(messages, states, strict=True):
        user["content"] = json.dumps(state, sort_keys=True, ensure_ascii=False)
    return messages


def jobs():
    """First six eligible first-repeat snapshots, in archive order, AB/BA."""
    archive = REPORT / "sessions.jsonl.gz"
    if (
        checksum(archive)
        != json.loads((REPORT / "summary.json").read_bytes())["sessions_sha256"]
    ):
        raise ValueError("unexpected session archive")
    cases = {}
    with gzip.open(archive) as tape:
        for row in map(json.loads, tape):
            job = row["names"]
            if (
                job["repeat"] == 1
                and job["arm"] == "snapshot"
                and len(row["turns"]) >= 4
            ):
                cases[job["after"]] = _expand(job["after"], row["turns"])
                if len(cases) == 6:
                    break
    if len(cases) != 6:
        raise ValueError("expected six independent cases")
    for i, (case, messages) in enumerate(cases.items()):
        for arm in ARMS if i % 2 == 0 else ARMS[::-1]:
            context = Context(arm)
            yield case, arm, [context.render(pair) for pair in messages]
