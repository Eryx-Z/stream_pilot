"""Rebuild GB10 results offline from event traces and idle service boundaries."""

import argparse
import asyncio
import gzip
import json
from collections import Counter, defaultdict
from itertools import batched
from math import ceil
from pathlib import Path
from random import Random
from statistics import fmean, median

from agent_02 import fingerprint
from prefill_audit import audit_live
from prefill_cases import cases, encoder
from prefill_live import source_hashes
from prefill_probe import BLOCK
from prefill_replay import batches, proposal
from stream_trial import checksum, seal

ROOT = Path("reports/incremental-prefill/gb10")
ARMS = "ABCD"


def read(path):
    with gzip.open(path) as data:
        header, *rows = map(json.loads, data)
    return header, rows


def counters(before, after):
    delta = {key: after[key] - value for key, value in before.items()}
    if (
        any(
            p[k] != 0
            for p in (before, after)
            for k in ("num_requests_running", "num_requests_waiting")
        )
        or any(v < 0 for k, v in delta.items() if k != "kv_cache_usage_perc")
        or delta["prefix_cache_hits_total"] % BLOCK
    ):
        raise ValueError("bad service boundaries")
    return Counter(
        {
            "requests": int(delta["requests"]),
            "prompt": int(delta["prompt_tokens_total"]),
            "generated": int(delta["generation_tokens_total"]),
            "hit": int(delta["prefix_cache_hits_total"]),
            "computed": int(delta["request_prefill_kv_computed_tokens_sum"]),
            "prefill_count": int(delta["request_prefill_kv_computed_tokens_count"]),
            "preemptions": int(delta["num_preemptions_total"]),
            "prefill_us": round(delta["request_prefill_time_seconds_sum"] * 1e6),
        }
    )


def check_counts(stats, turns, attempts):
    # A cancelled client may have already submitted a request. Never infer
    # that it did zero work or assign a whole batch's hit to a single call.
    issued = [a for a in attempts if "request" in a]
    complete = [a["usage"] for a in issued if "usage" in a]
    cancelled = sum(bool(a.get("cancelled")) for a in issued)
    minimum = len(turns) + len(complete)
    prompt = sum(t["usage"]["input_tokens"] for t in turns) + sum(
        w["prompt_tokens"] for w in complete
    )
    generated = sum(t["usage"]["output_tokens"] for t in turns) + len(complete)
    if (
        len(issued) != len(complete) + cancelled
        or any(u["completion_tokens"] != 1 for u in complete)
        or not minimum <= stats["requests"] <= minimum + cancelled
        or stats["prompt"] < prompt
        or stats["generated"] < generated
    ):
        raise ValueError("inconsistent client and server counts")
    if not cancelled and (
        stats["prompt"] != prompt
        or stats["generated"] != generated
        or stats["prefill_count"] != minimum
        or stats["computed"] + stats["hit"] != prompt
    ):
        raise ValueError("inconsistent prefill or token counts")
    stats.update(
        {
            "formal": len(turns),
            "warm": len(issued),
            "cancelled": cancelled,
            "warm_completed_tokens": sum(w["prompt_tokens"] for w in complete),
        }
    )
    return stats


def control(data, example, encode, mode):
    sweep = mode == "sweep"
    if f'enable_prefix_caching="{mode != "off"}"' not in data["config"]:
        raise ValueError("wrong cache mode")
    lengths = (
        [b * BLOCK + d for b in (1, 3) for d in (-1, 0, 1)]
        if sweep
        else [BLOCK, BLOCK + 1, 3 * BLOCK + 1, None]
    )
    prev = data["first"]
    result = []
    salts = set()
    for n, (a, b) in zip(lengths, batched(data["rows"], 2), strict=True):
        if a["salt"] != b["salt"] or a["salt"] in salts:
            raise ValueError("cache namespaces not isolated")
        salts.add(a["salt"])
        warm = (
            encode(example["probe" if sweep else "final"])[:n]
            if n
            else example["probe"]
        )
        for obj, record in [(warm, a), (example["final"], b)]:
            tokens = obj if isinstance(obj[0], int) else encode(obj)
            key = "prompt" if sweep else "ids"
            if (
                fingerprint(obj if sweep else tokens) != record[key]
                or len(tokens) != record["usage"]["prompt_tokens"]
            ):
                raise ValueError("probe token mismatch")
            stats = check_counts(
                counters(prev, record["after"]),
                [],
                [{"request": 0, "usage": record["usage"]}],
            )
            if (record is a or mode == "off") and stats["hit"]:
                raise ValueError("probe cross-contamination")
            prev = record["after"]
        result.append(
            {
                "input": a["usage"]["prompt_tokens"],
                "formal_hit": stats["hit"],
                "formal_computed": stats["computed"],
            }
        )
    return result, salts


def p95(values):
    return round(sorted(values)[ceil(0.95 * len(values)) - 1], 2)


def mean(values):
    return round(fmean(values), 2)


def paired(rows, a, b, key):
    """Positive = arm b was faster. Keep all repeats of one symbol together."""
    by_case = defaultdict(lambda: defaultdict(list))
    for row in rows:
        by_case[row["case"]][row["arm"]].append(row[key])
    gains = [fmean(r[a]) - fmean(r[b]) for r in by_case.values()]
    rng = Random(20261222)
    draws = sorted(fmean(rng.choices(gains, k=len(gains))) for _ in range(20000))
    return {
        "saved_ms": mean(gains),
        "faster": sum(v > 0 for v in gains),
        "n": len(gains),
        "ci95_ms": [round(draws[i], 2) for i in (500, 19499)],
    }


def live_rows(header, rows, encode, **audit_options):
    audit_live(header, rows, encode, **audit_options)
    prev = header["first"]
    for row in rows:
        turns = row["turns"]
        stats = check_counts(counters(prev, row["after"]), turns, row["attempts"])
        if any(t["tokens"] != t["usage"]["input_tokens"] for t in turns):
            raise ValueError("unexpected formal prompt length")
        if row["arm"] in "AB" and stats["hit"]:
            raise ValueError("unexpected prior block")
        last = max(c["stop"] for c in row["calls"])
        texts = [t["first"] for t in turns if t["start"] >= last and "first" in t]
        if not texts:
            raise ValueError("no post-tool text")
        row["post_ms"] = (min(texts) - last) / 1e6
        row["stats"] = stats
        prev = row["after"]
    return rows


def summarize(rows, *, arms=ARMS, pairs=("AD", "AC", "CD")):
    summary = {}
    for arm in arms:
        group = [r for r in rows if r["arm"] == arm]
        elapsed = [r["elapsed_ms"] for r in group]
        total = Counter()
        for r in group:
            total.update(r["stats"])
        summary[arm] = {
            "n": len(group),
            "passed": sum(r["passed"] for r in group),
            "mean_ms": mean(elapsed),
            "median_ms": round(median(elapsed), 2),
            "p95_ms": p95(elapsed),
            "post_ms": mean([r["post_ms"] for r in group]),
            "hit_sessions": sum(r["stats"]["hit"] > 0 for r in group),
            "totals": total,
            "decisions": Counter(w["decision"] for r in group for w in r["attempts"]),
        }
        lengths = [
            w["usage"]["prompt_tokens"]
            for r in group
            for w in r["attempts"]
            if "usage" in w
        ]
        summary[arm]["below_block"] = {
            "requests": sum(n < BLOCK for n in lengths),
            "tokens": sum(n for n in lengths if n < BLOCK),
        }
    summary["paired"] = {
        b + "_vs_" + a: {
            key: paired(rows, a, b, key) for key in ("elapsed_ms", "post_ms")
        }
        for a, b in pairs
    }
    summary["equal_formal_inputs"] = sum(
        len({tuple(t["ids"] for t in row["turns"]) for row in group}) == 1
        for group in batched(rows, len(arms))
    )
    return summary


def check_sample(row, ex, header, index, batch, encode):
    job = batch["job"]
    turn, warm = row["turn"], row["attempt"]
    ids = encode(ex["final"])
    due = batch["start"] + job["gap"] * 1_000_000
    if (
        (row["case"], row["variant"]) != (ex["case"], ex["variant"])
        or turn["prompt"] != fingerprint(ex["final"])
        or header["token_ids"][str(index)] != fingerprint(ids)
        or len(ids) != turn["usage"]["input_tokens"]
        or not due <= turn["start"] <= turn["first"] <= turn["stop"] <= batch["stop"]
    ):
        raise ValueError("wrong replay input or timing")
    prompt, reason = proposal(ex, job, encode)
    if warm["decision"] != reason or "error" in warm:
        raise ValueError("wrong replay policy")
    if prompt is None:
        if warm != {"decision": reason}:
            raise ValueError("unexpected warm request")
    else:
        size = len(prompt) if isinstance(prompt[0], int) else len(encode(prompt))
        if (
            warm["prompt"] != fingerprint(prompt)
            or not batch["start"] <= warm["request"] <= turn["start"]
            or not warm["request"] <= warm["stop"] <= batch["stop"]
            or (warm.get("cancelled") is True) == ("usage" in warm)
            or (
                "usage" in warm
                and (
                    warm["usage"]["prompt_tokens"] != size
                    or warm["stop"] > turn["start"]
                )
            )
        ):
            raise ValueError("wrong replay prefill or timing")
    frames = [json.loads(line) for line in turn["output"].splitlines()]
    return {
        "after_gap_ms": (turn["first"] - due) / 1e6,
        "short": len(ids) < BLOCK,
        "dispatch_ms": (turn["start"] - due) / 1e6,
        "matched": frames
        == [
            {"type": "TEXT", "text": f"PASS,{ex['line']}"},
            {"type": "FINISH"},
        ],
    }


def fixed(header, records, fixtures, encode):
    sources = source_hashes()
    for src in (Path("eval/prefill_replay.py"), ROOT / "replay-plan.md"):
        sources[str(src)] = checksum(src)
    if header["sources"] != sources:
        raise ValueError("replay sources changed")
    prev = header["first"]
    out = []
    last = 0
    for batch, job in zip(records, batches(), strict=True):
        if batch["job"] != job or batch["start"] < last:
            raise ValueError("unexpected replay schedule")
        last = batch["stop"]
        rows = batch["rows"]
        timings = [
            check_sample(row, fixtures[i], header, i, batch, encode)
            for row, i in zip(rows, job["samples"], strict=True)
        ]
        stats = check_counts(
            counters(prev, batch["after"]),
            [r["turn"] for r in rows],
            [r["attempt"] for r in rows],
        )
        if job["arm"] in "AB" and stats["hit"]:
            raise ValueError("unexpected history hit")
        out.append(
            {
                **job,
                "elapsed_ms": (last - batch["start"]) / 1e6,
                "stats": stats,
                "timings": timings,
            }
        )
        prev = batch["after"]
    result = {"batches": out}
    for key, gap in [("mixed", 1500), ("early", 500)]:
        result[key] = {}
        for arm in ARMS:
            group = [
                b
                for b in out
                if b["phase"] == "mixed" and b["arm"] == arm and b["gap"] == gap
            ]
            total = Counter()
            for b in group:
                total.update(b["stats"])
            times = [b["elapsed_ms"] for b in group]
            all_times = [t for b in group for t in b["timings"]]
            short = [t["after_gap_ms"] for t in all_times if t["short"]]
            result[key][arm] = {
                "totals": total,
                "batch_ms": mean(times),
                "per_second": round(1000 * len(all_times) / sum(times), 3),
                "first_ms": mean([t["after_gap_ms"] for t in all_times]),
                "short_n": len(short),
                "short_ms": mean(short),
                "short_p95": p95(short),
            }
    timing = [t for b in out for t in b["timings"]]
    result["matched"] = sum(t["matched"] for t in timing)
    result["n"] = len(timing)
    result["max_dispatch_ms"] = max(t["dispatch_ms"] for t in timing)
    return result


def breakdown(rows):
    """Describe length subgroups only when the complete formal inputs agree."""
    out = {}
    for name, long in (("long", True), ("short", False)):
        group = [r for r in rows if (r["turns"][-1]["tokens"] >= BLOCK) == long]
        out[name] = {
            arm: mean([r["elapsed_ms"] for r in group if r["arm"] == arm])
            for arm in ARMS
        }
        out[name]["pairs"] = len(group) // 4
    return out


def paired_windows(rows):
    """Expose each paired outcome, including skips and slower cache hits."""
    for group in batched(rows, 4):
        by_arm = {row["arm"]: row for row in group}
        d = by_arm["D"]
        item = {
            "case": d["case"],
            "tokens": d["turns"][-1]["tokens"],
            "elapsed_ms": {k: round(r["elapsed_ms"], 2) for k, r in by_arm.items()},
            "hit": {k: r["stats"]["hit"] for k, r in by_arm.items()},
        }
        for w in d["attempts"]:
            if w["pending"] == ["run_check"] and d["check_end_ns"] is not None:
                item["window_D"] = {
                    "budget_ms": round(w["budget_ms"], 2),
                    "observed_ms": round((d["check_end_ns"] - w["idle"]) / 1e6, 2),
                    "decision": w["decision"],
                }
        yield item


def report(root, folder):
    fixtures = asyncio.run(cases())
    encode = encoder(folder)
    result = {"archives": {}}
    seen, live = set(), []
    previous = None
    for name in ("off", "on", "smoke", "live", "sweep", "replay", "repeat"):
        probe = name in {"on", "off", "sweep"}
        file = root / (name + (".json" if probe else ".jsonl.gz"))
        result["archives"][file.name] = checksum(file)
        if probe:
            h = json.loads(file.read_bytes())
            rows = h["rows"]
            result[name], salts = control(h, fixtures[0], encode, name)
        else:
            h, rows = read(file)
            if name == "replay":
                result[name] = fixed(h, rows, fixtures, encode)
                entries = [r for b in rows for r in b["rows"]]
            else:
                entries = rows
                if name != "smoke":
                    live.extend(live_rows(h, rows, encode))
                    result[name] = summarize(rows)
                    result[name]["cases"] = list(paired_windows(rows))
            salts = {r["salt"] for r in entries}
            if len(salts) != len(entries):
                raise ValueError("session cache salt reused")
        if salts & seen:
            raise ValueError("cache salt reused between phases")
        seen.update(salts)
        if name == "off":
            result["server"] = h["server"]
        if name == "on":
            config = h["config"]
        if h["server"] != result["server"] or (name != "off" and h["config"] != config):
            raise ValueError("different servers")
        if previous is not None and any(
            previous[k] != h["first"][k]
            for k in previous
            if k not in ("t", "kv_cache_usage_perc")
        ):
            raise ValueError("unaccounted engine activity between phases")
        if name != "off":
            previous = rows[-1]["after"]
    combined = result["combined"] = summarize(live)
    by_case = defaultdict(set)
    for row in live:
        by_case[row["case"]].add(tuple(t["ids"] for t in row["turns"]))
    combined["same_across_rounds"] = sum(len(v) == 1 for v in by_case.values())
    if all(len(v) == 1 for v in by_case.values()):
        combined["by_final_length_ms"] = breakdown(live)
    result["namespaces"] = len(seen)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--create", action="store_true")
    args = parser.parse_args()
    result = report(args.root, args.folder)
    seal(args.root / "summary.json", result, create=args.create)
    print(json.dumps(result["combined"], ensure_ascii=False, indent=2))
