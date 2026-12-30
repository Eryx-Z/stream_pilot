"""Local replay of partial-read wakeups. No execution of recorded commands."""

import argparse
import csv
import json
from collections import Counter, deque
from dataclasses import dataclass, field
from pathlib import Path
from statistics import median

from streampilot.agent import replay_trace


@dataclass(frozen=True)
class Prefix:
    """Signals available at a decision. No tool identities or future information."""

    ages: tuple[float, ...]
    recent: tuple[float, ...]
    proposal_ms: float
    floor_ms: float = 0
    adaptive_eligible: bool = False


def timers(prefix, kind, value):
    """Return one relative timer per running read. No timer for settled turns."""
    if kind == "off":
        return ()
    if kind == "delay":
        return (value,) * len(prefix.ages)
    if kind == "fixed":
        return (max(0, value - prefix.floor_ms),) * len(prefix.ages)
    if kind == "age":
        threshold = value
    elif kind == "existing_adaptive":
        threshold = value if prefix.adaptive_eligible else 0
    elif kind == "recent":
        threshold = value * median(prefix.recent) if prefix.recent else 0
    elif kind == "proposal":
        threshold = value * prefix.proposal_ms
    else:
        raise ValueError(kind)
    return tuple(max(0, threshold - age) for age in prefix.ages)


def fire(deadlines, completions):
    """Resolve the timer/receipt race. A completion cancels only its own timer."""
    if not deadlines:
        return None
    return min(
        (d for d, end in zip(deadlines, completions, strict=True) if d < end),
        default=None,
    )


def is_wait(text):
    try:
        return json.loads(text) == {"type": "WAIT"}
    except ValueError:
        return False


@dataclass
class Window:
    run: str
    mode: str
    session: int
    issuer: str
    ready: float
    status: str
    cross_batch: bool
    adaptive_eligible: bool
    turn: str = ""
    at: float = field(init=False)
    pending: tuple[str, ...] = field(init=False)
    prefix: Prefix = field(init=False)

    def snapshot(self, at, running, recent, proposal):
        assert running and all(t is not None for t in running.values())
        self.at = at
        self.pending = tuple(running)
        self.prefix = Prefix(
            tuple(at - t for t in running.values()),
            tuple(recent),
            proposal,
            at - self.ready,
            self.adaptive_eligible,
        )


def extract(run, config):
    """Identify candidate instants from the prefix of each replayed event stream.

    These traces have no approval, revision or write activity. Reject unexpected
    cases rather than silently treating other kinds of waits as read windows.
    """
    budget_used = calls = 0
    for j, session in enumerate(run["sessions"], 1):
        events = replay_trace(json.dumps(session["trace"]))
        observed = {r["call_id"]: r for r in session["receipts"]}
        requests = {f"m{i}": r for i, r in enumerate(session["requests"], 1)}
        pending = {}
        durations = deque(maxlen=8)
        fresh, windows, ready = set(), [], None
        started, ends, done, calls_by_turn = {}, {}, {}, {}
        active = False
        proposal = None
        adaptive_eligible = False
        for e in events:
            t, kind, src = e.at_ns / 1e6, e.kind, e.source
            if kind == "inference.started":
                if ready and pending:
                    assert ready.turn == src and set(ready.pending) == set(pending)
                    assert proposal is not None
                    ready.snapshot(t, pending, durations, proposal)
                else:
                    assert not pending
                budget_used += 1
                issuer, begin, proposal = src, t, None
                old, reads_ok = set(pending), True
                fresh.clear()
                active, ready = True, None
            elif kind == "inference.completed":
                done[src] = t
                active = False
                # The existing adaptive option checks only at EOF, and only
                # after a partial turn left exactly one new running read.
                adaptive_eligible = (
                    bool(old)
                    and reads_ok
                    and len(pending) == 1
                    and not old.intersection(pending)
                    and next(iter(pending.values())) is not None
                )
            elif kind == "tool.proposed":
                calls += 1
                pending[src] = None
                if proposal is None:
                    proposal = t - begin
            elif kind == "tool.started":
                pending[src] = started[src] = t
                calls_by_turn.setdefault(src.split(".")[0], []).append(src)
            elif kind in {"tool.completed", "tool.denied", "tool.discarded"}:
                start = pending.pop(src)
                ends[src] = t
                if active and kind != "tool.completed":
                    reads_ok = False
                if kind == "tool.completed":
                    durations.append(t - start)
                    fresh.add(src)
                elif kind == "tool.denied":
                    fresh.add(src)
                if not pending:
                    ready = None
            elif kind == "reads.pending":
                assert ready and ready.status == "unfired"
                assert set(e.detail.split(",")) == set(pending)
                ready.status, ready.turn = "actual", src
            elif kind.startswith(("tool.", "write.", "question", "user.revision")):
                raise ValueError(f"unsupported event {kind}")

            if not active and fresh and pending and not ready:
                assert proposal is not None
                status = "shadow" if not run["partial_reads"] else "unfired"
                if budget_used + 1 >= config["requests"] or calls >= config["tools"]:
                    status = "budget"
                same = any(s.startswith(issuer + ".") for s in fresh)
                ready = Window(
                    run["instance_id"],
                    run["mode"],
                    j,
                    issuer,
                    t,
                    status,
                    not same,
                    adaptive_eligible,
                )
                ready.snapshot(t, pending, durations, proposal)
                windows.append(ready)

        # Only evaluation below this line can inspect later outcomes.
        for w in windows:
            assert all(i in observed for i in w.pending)
            left = tuple(ends[i] - w.at for i in w.pending)
            assert all(dt > 0 for dt in left)
            result = {
                "instance_id": w.run,
                "mode": w.mode,
                "session": j,
                "issuer": w.issuer,
                "turn": w.turn,
                "status": w.status,
                "cross_batch": w.cross_batch,
                "adaptive_eligible": w.adaptive_eligible,
                "floor_ms": w.at - w.ready,
                "pending": " ".join(w.pending),
                "ages_ms": " ".join(f"{a:.3f}" for a in w.prefix.ages),
                "remaining_by_call_ms": " ".join(f"{d:.3f}" for d in left),
                "recent_n": len(w.prefix.recent),
                "recent_median_ms": median(w.prefix.recent)
                if w.prefix.recent
                else None,
                "previous_proposal_ms": w.prefix.proposal_ms,
                "remaining_ms": max(left),
                "ttft_ms": None,
                "outcome": "",
                "tokens": None,
                "input_tokens": None,
                "output_tokens": None,
                "wait_end_ms": None,
                "wait_tail_ms": None,
                "starts": None,
                "early": None,
                "novel": None,
                "earliest_call_ms": None,
                "earliest_novel_ms": None,
                "novel_overlap_ms": None,
            }
            if w.status == "actual":
                req = requests[w.turn]
                wait = w.turn in done and is_wait(req["output"])
                new = calls_by_turn.get(w.turn, [])
                seen = set()
                novel = []
                for i in started:
                    if i not in observed:
                        continue
                    receipt = observed[i]
                    key = json.dumps(receipt["call"], sort_keys=True)
                    value = receipt["value"]
                    if (
                        i in new
                        and key not in seen
                        and not receipt["error"]
                        and not (isinstance(value, dict) and "error" in value)
                    ):
                        novel.append(i)
                    seen.add(key)
                first = req["first_ms"] - req["start_ms"]
                result.update(
                    ttft_ms=first,
                    outcome="WAIT" if wait else "calls" if new else "invalid",
                    tokens=req["counts"]["total_tokens"],
                    input_tokens=req["counts"]["input_tokens"],
                    output_tokens=req["counts"]["output_tokens"],
                    wait_end_ms=done[w.turn] - w.at if wait else None,
                    wait_tail_ms=max(0, done[w.turn] - w.at - max(left)) if wait else 0,
                    starts=len(new),
                    early=sum(started[i] - w.at < max(left) for i in new),
                    novel=len(novel),
                    earliest_call_ms=min(
                        (started[i] - w.at for i in new), default=None
                    ),
                    earliest_novel_ms=min(
                        (started[i] - w.at for i in novel), default=None
                    ),
                    novel_overlap_ms=min(max(left), req["end_ms"] - req["start_ms"])
                    if novel
                    else 0,
                )
            yield w.prefix, left, result


def summarize(rows, kind, value):
    decisions = []
    first = set()
    for prefix, left, r in rows:
        if r["status"] not in {"actual", "shadow"}:
            continue
        delay = fire(timers(prefix, kind, value), left)
        if r["status"] == "shadow":
            decisions.append({"shadow": 1, "shadow_fire": delay is not None})
            continue
        key = (r["instance_id"], r["mode"])
        skip = delay is None
        wait = r["outcome"] == "WAIT"
        gap = max(left)
        overlap = r["novel_overlap_ms"]
        seconds = r["wait_tail_ms"] / 1000
        decisions.append(
            {
                "wake": not skip,
                "immediate": delay == 0,
                "skipped": skip,
                "wait_skipped": wait and skip,
                "wait_tokens_removed": r["tokens"] if wait and skip else 0,
                "wait_tail_removed_s": seconds if wait and skip else 0,
                "wait_tail_added_s": (
                    max(0, r["wait_end_ms"] + delay - gap) - r["wait_tail_ms"]
                )
                / 1000
                if wait and not skip
                else 0,
                "gross_tokens_removed": r["tokens"] if skip else 0,
                "first": key not in first,
                "first_skip": skip and key not in first,
                "first_wait_tokens": r["tokens"]
                if skip and wait and key not in first
                else 0,
                "first_wait_tail_s": seconds
                if skip and wait and key not in first
                else 0,
                "missed_early_turns": bool(r["early"])
                and (skip or delay + r["earliest_call_ms"] >= gap),
                "ttft_fit": not skip and gap - delay > r["ttft_ms"],
                "long_500ms_kept": not skip and gap >= 500,
                "novel_turns_skipped": skip and bool(r["novel"]),
                "novel_headstart_lost_ms": min(overlap, gap if skip else delay),
                "delay_kept_ms": delay or 0,
            }
        )
        first.add(key)
    counts = Counter()
    for d in decisions:
        counts.update(d)
    return dict(policy=kind, value=value, **counts)


def stress(rows, kind, value):
    """Conditional loss if the old read ended N ms after the first novel start.

    All novel turns in this sample have a single pending read. Keep the original
    prefix and model latency. Only the scoring horizon changes.
    """
    results = {"policy": kind, "value": value, "turns": 0}
    for prefix, left, r in rows:
        if not r["novel"]:
            continue
        assert len(left) == 1
        results["turns"] += 1
        deadlines = timers(prefix, kind, value)
        for lead in (50, 100, 150, 200, 250, 300, 500):
            field = f"missed_if_lead_{lead}ms"
            horizon = r["earliest_novel_ms"] + lead
            delay = fire(deadlines, (horizon,))
            missed = delay is None or delay >= lead
            results[field] = results.get(field, 0) + missed
            time_field = f"kept_lead_{lead}ms"
            results[time_field] = results.get(time_field, 0) + (
                0 if missed else lead - delay
            )
    return results


def save(path, records):
    fields = list(dict.fromkeys(k for row in records for k in row))
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        for row in records:
            writer.writerow(
                {k: round(v, 6) if isinstance(v, float) else v for k, v in row.items()}
            )


def main(root, out):
    config = json.loads((root / "live/config.json").read_text())
    files = sorted((root / "live/attempts").glob("*.[ABC].json"))
    if len(files) != 60 or len({f.name.rsplit(".", 2)[0] for f in files}) != 20:
        raise ValueError("Expected the complete 20 × 3 run")
    rows = []
    for f in files:
        rows.extend(extract(json.loads(f.read_text()), config))
    print(len(files), Counter((r["mode"], r["status"]) for _, _, r in rows))
    for prefix, left, r in rows:
        if r["status"] in {"actual", "shadow"}:
            for k, v in [
                ("age", 200),
                ("existing_adaptive", 200),
                ("delay", 200),
                ("recent", 1.5),
                ("recent", 2),
                ("proposal", 0.25),
            ]:
                d = fire(timers(prefix, k, v), left)
                r[f"{k}_{v}_ms"] = "skip" if d is None else d
    out.mkdir(exist_ok=True, parents=True)
    save(out / "windows.csv", [r for _, _, r in rows])
    policies = [
        (kind, v)
        for kind in ("delay", "age")
        for v in (0, 5, 20, 50, 100, 150, 200, 250, 300, 350, 400, 500, 750, 1000)
    ]
    policies.extend(("existing_adaptive", v) for v in (5, 20, 100, 200))
    policies.extend(("fixed", v) for v in (20, 50, 100, 150, 200))
    policies.extend(("recent", v) for v in (1, 1.5, 2, 2.5, 3))
    policies.extend(("proposal", v) for v in (0.125, 0.25, 0.5, 1))
    policies.append(("off", 0))
    save(out / "policies.csv", [summarize(rows, k, v) for k, v in policies])
    save(out / "stress.csv", [stress(rows, k, v) for k, v in policies])
    save(
        out / "by-arm.csv",
        [
            dict(mode=m, **summarize([o for o in rows if o[2]["mode"] == m], k, v))
            for m in "BC"
            for k, v in policies
        ],
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    main(args.root, args.out)
