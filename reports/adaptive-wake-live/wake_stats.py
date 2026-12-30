"""Offline summaries shared by the SDK and coding runs. No task or tool names."""

import csv
import json
from collections import defaultdict, deque
from random import Random
from statistics import median, quantiles

END = {
    "tool." + k
    for k in ("completed", "failed", "timeout", "duplicate", "denied", "coalesced")
}


def write(folder, name, rows):
    with (folder / f"{name}.csv").open("w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def records(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def ms(nanoseconds):
    return round(nanoseconds / 1e6, 3)


def pure_wait(output):
    try:
        return json.loads(output) == {"type": "WAIT"}
    except json.JSONDecodeError:
        return False


def decisions(session, adaptive):
    """Audit the age gate, and rescore observed immediate windows locally.

    Only eligibility-time information sets the threshold. In instant mode the
    later finishes are used solely to score a hypothetical wait on this one
    unchanged turn. They are never used in the live scheduler.
    """
    events = session["trace"]["events"]
    ends = {e["source"]: e["at_ns"] for e in events if e["kind"] in END}
    starts = {e["source"]: e["at_ns"] for e in events if e["kind"] == "tool.started"}
    recent = deque(maxlen=8)
    open_calls = set()
    gate = None
    pending = ()
    for e in events:
        k, src, ns = e["kind"], e["source"], e["at_ns"]
        if k == "tool.proposed":
            open_calls.add(src)
        if k in END:
            open_calls.remove(src)
            if k == "tool.completed":
                recent.append(ns - starts[src])
        collecting = k == "idle.start" and "coalesce" in e["detail"].split(",")
        if collecting:
            assert adaptive
        if gate is None and (collecting or k == "reads.pending"):
            threshold = 1.5 * median(recent) if recent else 0
            gate = ns, threshold, len(recent), collecting
        if k == "reads.pending":
            pending = e["detail"].split(",")
            assert set(pending) == open_calls
        if k != "inference.started" or gate is None:
            continue
        first, threshold, samples, waited = gate
        old = [c for c in pending if c in starts and starts[c] <= ns]
        age = max((ns - starts[c] for c in old), default=0)
        if adaptive and pending and threshold:
            # EventLog time and loop.time() bracket the two bookkeeping steps.
            assert old and age + 1_000_000 >= threshold, (src, age, threshold)
        projected = None
        if pending and all(c in ends for c in pending) and not adaptive:
            possible = [
                max(ns, starts[c] + threshold)
                for c in pending
                if c in starts and max(ns, starts[c] + threshold) < ends[c]
            ]
            if not threshold:
                possible = [ns]
            projected = ms(min(possible) - ns) if possible else "drain"
        yield {
            "turn": src,
            "samples": samples,
            "threshold_ms": ms(threshold),
            "waited": waited,
            "wait_ms": ms(ns - first) if waited else 0,
            "partial": bool(pending),
            "age_ms": ms(age) if pending else None,
            "remaining_ms": ms(max(ends[c] for c in pending) - ns)
            if pending and all(c in ends for c in pending)
            else None,
            "projected_delay_ms": projected,
        }
        pending = ()
        gate = None
    assert gate is None, "Gate interrupted before next inference"


def paired(rows, baseline, target, key, *, draws=10000):
    """Ratio of paired totals with a percentile interval, clustered by input."""
    groups = defaultdict(lambda: [0, 0])
    diffs = []
    for cluster, pair in rows:
        a, b = pair[baseline][key], pair[target][key]
        groups[cluster][0] += a
        groups[cluster][1] += b
        diffs.append(a - b)
    sums = list(groups.values())
    rng = Random(20261230)

    def gain(sample):
        a, b = map(sum, zip(*sample, strict=True))
        return 100 * (1 - b / a)

    estimates = [gain(rng.choices(sums, k=len(sums))) for _ in range(draws)]
    q = quantiles(estimates, n=40, method="inclusive")
    return {
        "n": len(diffs),
        "clusters": len(sums),
        "baseline": baseline,
        "target": target,
        "metric": key,
        "saved": round(sum(diffs), 3),
        "median_saved": round(median(diffs), 3),
        "wins": sum(d > 0 for d in diffs),
        "save_pct": round(gain(sums), 3),
        "low_pct": round(q[0], 3),
        "high_pct": round(q[-1], 3),
    }
