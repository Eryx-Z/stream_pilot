"""Audit opportunities to defer the *next* partial turn. No model or SDK changes."""

import json
import sys
from pathlib import Path
from statistics import median
from typing import NamedTuple

ROOT = Path(__file__).resolve().parent
EARLIER = ROOT.parent / "partial-reads-live"
sys.path.insert(0, str(EARLIER))
from summarize import frames, measure


class Observation(NamedTuple):
    # Only the first two fields are visible when selecting a window.
    old_gap: float  # from start of the partial inference to old read completion
    age: float  # time since the new read actually started
    duration: float  # hindsight, used only for scoring
    wait_tail: float  # observed in the zero-window run


def choices(old_gap, age):
    # Measured from the new read's start. These are one-shot caps, not sleeps.
    step = next((w for w in (5, 10, 20) if old_gap <= w), 0)
    return {
        "5": max(0, 5 - age),
        "10": max(0, 10 - age),
        "20": max(0, 20 - age),
        "20 if previous gap <= 20": max(0, 20 - age) if old_gap <= 20 else 0,
        "step": max(0, step - age),
    }


def score(observations, durations=None):
    # Stress test: keep the observed prefix and substitute only the unfinished
    # read's duration. No new model response or wall-clock time is predicted.
    for policy in choices(0, 0):
        hits = misses = 0
        missed_ms = 0.0
        tails = []
        for obs in observations:
            window = choices(obs.old_gap, obs.age)[policy]
            if not window:
                continue
            for duration in durations or [obs.duration]:
                assert duration > obs.age
                if duration - obs.age <= window:
                    hits += 1
                    if not durations:
                        tails.append(obs.wait_tail)
                else:
                    misses += 1
                    missed_ms += window
        print(
            f"{policy:26} covered {hits:3}  expired {misses:3}  "
            f"expired ms {missed_ms:7.1f}",
            f"median observed WAIT tail {median(tails):.1f} ms" if tails else "",
        )


def audit(root):
    print(root.name)
    rows = (root / "sessions.jsonl").read_text().splitlines()
    ages, durations, observations, second_gaps = [], [], [], []
    initial_waits = second_waits = 0
    for raw in rows:
        run = json.loads(raw)
        measured = measure(run)  # includes trace replay and answer checks
        events = run["trace"]["events"]
        t = {(e["kind"], e["source"]): e["at_ns"] / 1e6 for e in events}
        a, b = "m1.t1", "m1.t2"
        if root == ROOT:
            ready = max(t["tool.completed", a], t["inference.completed", "m1"])
            assert t["tool.started", b] <= ready < t["tool.completed", b]
            ages.append(ready - t["tool.started", b])
        if not run["partial_reads"] or run.get("coalesce_ms", 0):
            continue
        pending = {
            e["source"]: e["detail"] for e in events if e["kind"] == "reads.pending"
        }
        assert pending["m2"] == b and measured["waits"] == 1
        if frames(run["requests"][1]) == [{"type": "WAIT"}]:
            assert not run["need_line"]
            initial_waits += 1
            continue
        # All remaining zero-window sessions emitted C on the partial inference.
        c = "m2.t1"
        assert measured["used_pending"] and pending["m3"] in (b, c)
        assert frames(run["requests"][2]) == [{"type": "WAIT"}]
        second_waits += 1
        start, end = t["inference.started", "m2"], t["inference.completed", "m2"]
        old_end = t["tool.completed", b]
        new_start, new_end = t["tool.started", c], t["tool.completed", c]
        assert start < new_start <= end
        durations.append(new_end - new_start)
        # Retrospective gap for all second decisions, including ineligible ones.
        at = max(end, min(old_end, new_end))
        second_gaps.append(max(old_end, new_end) - at)
        # Eligibility uses only events through the end of m2, when the old
        # read must already have finished and the new read must be running.
        if old_end <= end < new_end:
            assert pending["m3"] == c
            observations.append(
                Observation(
                    old_end - start,
                    end - new_start,
                    new_end - new_start,
                    measured["wait_tail_ms"],
                )
            )
    print(f"{len(rows)} runs verified")
    if ages:
        print(f"first decision B age {min(ages):.3f}–{max(ages):.3f} ms")
    print(f"first partial: {second_waits} calls, {initial_waits} WAIT")
    print(f"next partial: {second_waits} WAIT, {len(observations)} eligible")
    short = [g for g in second_gaps if g <= 20]
    print(f"{len(short)} within 20 ms, range {min(short):.2f}–{max(short):.2f} ms")
    print(f"next longer gap {min(g for g in second_gaps if g > 20):.2f} ms")
    score(observations)
    if root == ROOT:
        print(f"timing stress only: {len(observations)} × {len(durations)}")
        score(observations, durations)


if __name__ == "__main__":
    audit(ROOT)
    audit(EARLIER)
