"""Recompute the Verified pilot from the private run directory. Publish no code or prompts."""

import argparse
import csv
import json
from collections import defaultdict
from hashlib import sha256
from pathlib import Path
from statistics import median

from streampilot_benchmarks._json import digest
from streampilot_benchmarks.swe_verified.dataset import load, load_sample, sample
from streampilot_benchmarks.swe_verified.metrics import _SETTLED, _is_wait, attempts


def records(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def write(folder, name, rows):
    with (folder / f"{name}.csv").open("w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def collection(run):
    """Consecutive parks in the same fixed window count as a single collection."""
    windows = ns = drained = 0
    for session in run["sessions"]:
        collecting = False
        start = None
        partial = False
        for e in session["trace"]["events"]:
            if e["kind"] == "idle.start" and "coalesce" in e["detail"].split(","):
                windows += not collecting
                collecting = True
                start = e["at_ns"]
            elif e["kind"] == "idle.end" and start is not None:
                ns += e["at_ns"] - start
                start = None
            elif e["kind"] == "reads.pending":
                partial = True
            elif e["kind"] == "inference.started":
                drained += collecting and not partial
                collecting = partial = False
    return {
        "windows": windows,
        "drained_in_window": drained,
        "collection_ms": round(ns / 1e6, 3),
    }


def requests(run):
    for number, session in enumerate(run["sessions"], 1):
        events = session["trace"]["events"]
        pending, starts, ends, completed, tools = {}, {}, {}, {}, {}
        for event in events:
            kind, source, ns = event["kind"], event["source"], event["at_ns"]
            if kind == "reads.pending":
                pending[source] = event["detail"].split(",")
            elif kind in {"inference.started", "tool.started"}:
                starts[source] = ns
            elif kind == "inference.completed":
                completed[source] = ns
            elif kind in _SETTLED:
                ends[source] = ns
        for receipt in session["receipts"]:
            tools[receipt["call_id"]] = receipt["call"]["name"]
        for i, req in enumerate(session["requests"], 1):
            turn = f"m{i}"
            detail = None
            if turn in pending:
                ids = pending[turn]
                last = max(ends[c] for c in ids) if ends.keys() >= set(ids) else None
                calls = [c for c in starts if c.startswith(turn + ".")]
                ttft = (
                    round(req["first_ms"] - req["start_ms"], 3)
                    if "first_ms" in req
                    else None
                )
                wait = turn in completed and _is_wait(req["output"])
                detail = {
                    "instance_id": run["instance_id"],
                    "mode": run["mode"],
                    "session": number,
                    "turn": turn,
                    "pending": " ".join(tools.get(c, "?") for c in ids),
                    "remaining_ms": round((last - starts[turn]) / 1e6, 3)
                    if last
                    else None,
                    "ttft_ms": ttft,
                    "request_ms": round(req["end_ms"] - req["start_ms"], 3),
                    "wait": wait,
                    "wait_after_drain_ms": round(
                        max(0, completed[turn] - last) / 1e6, 3
                    )
                    if wait and last
                    else None,
                    "rejected_wait": turn not in completed and _is_wait(req["output"]),
                    "started": " ".join(tools.get(c, "?") for c in calls),
                    "starts_before_drain": sum(starts[c] < last for c in calls)
                    if last
                    else None,
                    "tokens": req["counts"].get("total_tokens"),
                }
            yield req, detail


def opportunities(run):
    """Expose the time available to the next model turn without sharing arguments."""
    offset = 0
    for number, session in enumerate(run["sessions"], 1):
        batches = defaultdict(list)
        first, end, eos = {}, {}, {}
        tools = {r["call_id"]: r["call"]["name"] for r in session["receipts"]}
        for e in session["trace"]["events"]:
            kind, src, ns = e["kind"], e["source"], e["at_ns"]
            if kind == "tool.proposed":
                batches[src.split(".")[0]].append(src)
            if kind == "inference.completed":
                eos[src] = ns
            if kind == "tool.completed":
                first[src] = ns
            if kind in _SETTLED:
                end[src] = ns
        for turn, ids in batches.items():
            good = [first[c] for c in ids if c in first]
            if turn not in eos or not good or not end.keys() >= set(ids):
                continue
            start = max(min(good), eos[turn])
            last = max(end[c] for c in ids)
            if last > start:
                yield {
                    "instance_id": run["instance_id"],
                    "mode": run["mode"],
                    "session": number,
                    "turn": turn,
                    "request": offset + int(turn[1:]),
                    "batch": " ".join(tools.get(c, "?") for c in ids),
                    "pending_at_start": " ".join(
                        tools.get(c, "?") for c in ids if end[c] > start
                    ),
                    "gap_ms": round((last - start) / 1e6, 6),
                }
        offset += len(session["requests"])


def action(text):
    try:
        return [json.loads(line) for line in text.splitlines() if line.strip()]
    except json.JSONDecodeError:
        return text.strip()


def compare(a, b):
    # Stop at the first mismatch. A tool observation can change a later prompt
    # even with identical model outputs, e.g. elapsed time in a test log.
    for i, ((x, px), (y, py)) in enumerate(zip(a, b), 1):
        if px or py:
            return i, "partial"
        if x["prompt_sha256"] != y["prompt_sha256"]:
            return i, "different_prompt"
        if action(x["output"]) != action(y["output"]):
            return i, "different_action"
    return min(len(a), len(b)) + 1, "same" if len(a) == len(b) else "different_length"


def summarize(rows, base):
    walls = [r["wall_ms"] for r in rows]
    prev = [base[r["instance_id"]] for r in rows]
    total = sum(walls)
    tokens = sum(r["total_tokens"] for r in rows)
    return {
        "n": len(rows),
        "resolved": sum(r["resolved"] for r in rows),
        "with_fixture": sum(r["assessed"] for r in rows),
        "mean_seconds": round(total / len(rows) / 1000, 3),
        "median_seconds": round(median(walls) / 1000, 3),
        "wall_change_pct": round(
            100 * (total / sum(r["wall_ms"] for r in prev) - 1), 2
        ),
        "median_paired_delta_s": round(
            median((x - p["wall_ms"]) / 1000 for x, p in zip(walls, prev)), 3
        ),
        "faster": sum(x < p["wall_ms"] for x, p in zip(walls, prev)),
        "requests": sum(r["requests"] for r in rows),
        "input_tokens": sum(r["input_tokens"] for r in rows),
        "output_tokens": sum(r["output_tokens"] for r in rows),
        "total_tokens": tokens,
        "token_change_pct": None
        if any(r["missing_usage"] for r in rows + prev)
        else round(100 * (tokens / sum(r["total_tokens"] for r in prev) - 1), 2),
        "missing_usage": sum(r["missing_usage"] for r in rows),
    }


def analyze(root, out, *, partial=False):
    live = root / "live"
    config = json.loads((live / "config.json").read_text())
    tasks = load(root / "data.jsonl")
    manifest = load_sample(root / "sample.jsonl")
    assert manifest == sample(tasks) and config["manifest"] == digest(manifest)
    assert config["arms"] == {"A": [False, 0], "B": [True, 0], "C": [True, 20]}
    ids = [row["instance_id"] for row in manifest]
    tasks = {r["instance_id"]: r for r in tasks}
    control = {
        r["instance_id"]: r for r in records(root / "controls/gold/grades.jsonl")
    }
    grades = live / "grades/grades.jsonl"
    verdicts = {(r["instance_id"], r["mode"]): r for r in records(grades)}
    checks = root / "httpbin/check.json"
    local = json.loads(checks.read_text()) if checks.exists() else {}
    data = {
        (r["instance_id"], r["mode"]): (r, s)
        for r, s in attempts(live / "attempts", grades)
    }
    if partial:
        ids = [
            k for k in ids if k in control and all((k, m) in verdicts for m in "ABC")
        ]
    else:
        expected = {(k, m) for k in ids for m in "ABC"}
        assert set(data) == set(verdicts) == expected
        assert set(control) == set(ids)
    flat, turns, pairs, gaps = [], [], [], []
    for k in ids:
        ref, task = control[k], tasks[k]
        assert ref["task_sha256"] == digest(task)
        assert ref["patch_sha256"] == sha256(task["patch"].encode()).hexdigest()
        supplement = local.get(k)
        if supplement:
            assert k == "psf__requests-1766" and ref["resolved"] is False
            assert supplement["base"]["resolved"] is False
            assert supplement["reference"]["resolved"] is True
            assert supplement["reference"]["patch_sha256"] == ref["patch_sha256"]
            assert all(c["image_id"] == ref["image_id"] for c in supplement.values())
        else:
            assert ref["resolved"] is True, k
        order = config["orders"][
            next(i for i, t in enumerate(manifest) if t["instance_id"] == k) % 6
        ]
        assert sorted("ABC", key=lambda m: data[k, m][0]["started"]) == list(order)
        seq = {}
        for m in "ABC":
            r, s = data[k, m]
            assert (
                r["image_id"] == ref["image_id"]
                and r["base_commit"] == task["base_commit"]
            )
            assert r["model"] == config["model"]
            assert [r["partial_reads"], r["coalesce_ms"]] == config["arms"][m]
            assert verdicts[k, m]["task_sha256"] == ref["task_sha256"]
            assert (
                s["resolved"] in (True, False) and s["requests"] <= config["requests"]
            )
            assert s["input_tokens"] + s["output_tokens"] == s["total_tokens"]
            seq[m] = list(requests(r))
            assert seq[m][0][0]["prompt_sha256"] == seq["A"][0][0]["prompt_sha256"]
            available = list(opportunities(r))
            assert len(available) == s["opportunities"]
            assert round(sum(g["gap_ms"] for g in available), 6) == s["gap_ms"]
            gaps.extend(available)
            snapshots = [d for _, d in seq[m] if d]
            assert len(snapshots) == s["partial_requests"]
            assert sum(p["wait"] for p in snapshots) == s["waits"]
            turns.extend(snapshots)
            failed = [
                session["requests"][-1]
                for session in r["sessions"]
                if session["reason"] == "INFERENCE_FAILED" and session["requests"]
            ]
            repeated = [
                cur["requests"][-1]
                for prev, cur in zip(r["sessions"], r["sessions"][1:])
                if prev.get("applied") is False
                and cur.get("applied") is False
                and prev["requests"][-1]["output"] == cur["requests"][-1]["output"]
            ]
            if supplement:
                assert supplement[m]["patch_sha256"] == verdicts[k, m]["patch_sha256"]
                assert type(supplement[m]["resolved"]) is bool
            s.update(
                **collection(r),
                reference_resolved=ref["resolved"],
                assessed=supplement[m]["resolved"] if supplement else s["resolved"],
                order=order,
                failed_requests=len(failed),
                failed_tokens=sum(q["counts"].get("total_tokens", 0) for q in failed),
                retries=sum(bool(c.get("retry")) for c in r["sessions"]),
                edits=sum(c.get("applied") is True for c in r["sessions"]),
                rejected_edits=sum(c.get("applied") is False for c in r["sessions"]),
                repeated_rejections=len(repeated),
                repeated_tokens=sum(q["counts"]["total_tokens"] for q in repeated),
                image_id=r["image_id"],
                patch_sha256=verdicts[k, m]["patch_sha256"],
            )
            flat.append(s)
        a = data[k, "A"][1]
        for m in "BC":
            b = data[k, m][1]
            first, reason = compare(seq["A"], seq[m])
            pairs.append(
                {
                    "instance_id": k,
                    "mode": m,
                    "A_pass": a["resolved"],
                    "pass": b["resolved"],
                    "reference_resolved": ref["resolved"],
                    "first_difference_or_end": first,
                    "comparison": reason,
                    "same_patch": a["patch_sha256"] == b["patch_sha256"],
                    "delta_seconds": round((b["wall_ms"] - a["wall_ms"]) / 1000, 3),
                    "delta_requests": b["requests"] - a["requests"],
                    "delta_tokens": None
                    if a["missing_usage"] or b["missing_usage"]
                    else b["total_tokens"] - a["total_tokens"],
                }
            )
    base = {k: data[k, "A"][1] for k in ids}
    supported = [k for k in ids if control[k]["resolved"]]
    metered = [k for k in ids if not any(data[k, m][1]["missing_usage"] for m in "ABC")]
    common = [k for k in supported if all(data[k, m][1]["resolved"] for m in "ABC")]
    augmented = [k for k in ids if all(data[k, m][1]["assessed"] for m in "ABC")]
    summary = []
    for m in "ABC":
        both = [
            k for k in supported if base[k]["resolved"] and data[k, m][1]["resolved"]
        ]
        for label, keys in [
            ("all", ids),
            ("complete_usage", metered),
            ("reference_pass", supported),
            ("all_pass", common),
            ("pair_pass", both),
            ("all_pass_with_fixture", augmented),
        ]:
            if keys:
                summary.append(
                    {
                        "mode": m,
                        "subset": label,
                        **summarize([data[k, m][1] for k in keys], base),
                    }
                )
    out.mkdir(exist_ok=True, parents=True)
    for name, rows in [
        ("attempts", flat),
        ("opportunities", gaps),
        ("partials", turns),
        ("pairs", pairs),
        ("summary", summary),
    ]:
        if rows:
            write(out, name, rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument(
        "--partial",
        action="store_true",
        help="Use only complete triples while collecting",
    )
    args = parser.parse_args()
    analyze(args.root, args.out, partial=args.partial)
