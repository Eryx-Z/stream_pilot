"""Offline cross-check of vLLM aggregate counters, Pi request order and client data."""

import argparse
import gzip
import itertools
import json
from collections import defaultdict
from hashlib import sha256
from pathlib import Path
from statistics import fmean

from architecture_load import CLIENTS, transport_failed
from stream_benchmark import LIMITS
from stream_trial import checksum, seal


def counters(samples, client, *, unaccounted=0):
    if len(samples) < 2:
        raise ValueError("incomplete sampling window")
    first, last = samples[0], samples[-1]
    if any(
        s["num_requests_running"] or s["num_requests_waiting"] for s in (first, last)
    ):
        raise ValueError("sampling window starts or ends busy")
    cumulative = (
        "requests",
        "generation_tokens_total",
        "prompt_tokens_total",
        "num_preemptions_total",
        "prefix_cache_hits_total",
    )
    for prev, curr in itertools.pairwise(samples):
        if prev["t"] >= curr["t"] or any(curr[k] < prev[k] for k in cumulative):
            raise ValueError("clock or counter reset during sampling")

    def delta(name):
        return int(last[name] - first[name])

    duration = last["t"] - first["t"]
    requests = delta("requests")
    generated = delta("generation_tokens_total")
    unknown_in = delta("prompt_tokens_total") - client["input"]
    unknown_out = generated - client["output"]
    if (
        requests != client["requests"] + unaccounted
        or min(unknown_in, unknown_out) < 0
        or (not client["incomplete"] and (unknown_in or unknown_out))
    ):
        raise ValueError("service counters disagree with client")
    return {
        "seconds": duration,
        "requests": requests,
        "committed_requests": client["requests"],
        "unaccounted_requests": unaccounted,
        "output_tok_s": generated / duration,
        "generated": generated,
        "prompt": delta("prompt_tokens_total"),
        "unaccounted_input": unknown_in,
        "unaccounted_output": unknown_out,
        "incomplete": client["incomplete"],
        "peak": max(s["num_requests_running"] for s in samples),
        "peak_waiting": max(s["num_requests_waiting"] for s in samples),
        "peak_kv_fraction": max(s["kv_cache_usage_perc"] for s in samples),
        "preemptions": delta("num_preemptions_total"),
        "prefix_hits": delta("prefix_cache_hits_total"),
    }


def interruptions(path, segments, pauses):
    """Check each stop in completion order, including the final manual pause."""
    with gzip.open(path / "journal.jsonl.gz") as f:
        lines = list(f)
    seen = set()
    totals = defaultdict(int)
    prefix = sha256()
    previous_end = 0
    result = []
    for i, (segment, pause) in enumerate(zip(segments, pauses, strict=True)):
        final = i == len(segments) - 1
        idle = pause["idle_after"]
        end = pause["committed_sessions"]
        if (
            pause["reason"] != ("user_pause" if final else "deadline")
            or not len(seen) < end <= len(lines)
            or segment[0]["num_requests_running"]
            or segment[0]["num_requests_waiting"]
            or idle["num_requests_running"]
            or idle["num_requests_waiting"]
            or not segment[-1]["t"] < idle["t"]
            or idle["requests"] < segment[-1]["requests"]
        ):
            raise ValueError("invalid interruption boundary")
        if not final:
            following = segments[i + 1][0]
            if idle["t"] >= following["t"] or any(
                idle[k] != following[k]
                for k in ("requests", "prompt_tokens_total", "generation_tokens_total")
            ):
                raise ValueError("unverified service boundary at restart")
        turns = 0
        for line in lines[len(seen) : end]:
            row = json.loads(line)
            index = row["index"]
            if index in seen or (index % 8 and index - 1 not in seen):
                raise ValueError("not a case prefix")
            if row["load_ns"][0] < previous_end:
                raise ValueError("session crosses restart")
            prefix.update(line)
            seen.add(index)
            turns += len(row["turns"])
            for turn in row["turns"]:
                totals["input"] += turn["usage"].get("input_tokens", 0)
                totals["output"] += turn["usage"].get("output_tokens", 0)
                totals["incomplete"] += int(not turn["eos"])
        totals["requests"] += turns
        previous_end = row["load_ns"][1]
        excess = idle["requests"] - segment[0]["requests"] - turns
        if (
            prefix.hexdigest() != pause["prefix_sha256"]
            or not 0
            <= excess
            <= (CLIENTS if final else CLIENTS - 1) * LIMITS.max_requests
        ):
            raise ValueError("invalid interruption evidence")
        if not final and (
            row["trace"]["events"][-1]["detail"] != "DEADLINE"
            or row["turns"][-1]["output"]
            or row["turns"][-1]["eos"]
            or transport_failed(row)
        ):
            raise ValueError("unexplained automatic stop")
        result.append(
            {
                "reason": pause["reason"],
                "trigger_index": None if final else index,
                "committed_sessions": end,
                "committed_requests": turns,
                "unaccounted_requests": excess,
            }
        )
    if not result or len(seen) != len(lines):
        raise ValueError("unverified journal suffix")
    return result, totals


def server_info(header):
    (model,) = header["model"]["data"]
    return {
        "model": model["id"],
        "root": model["root"],
        "context": model["max_model_len"],
        "version": header["version"],
    }


def report(root):
    data = {}
    payload = {}
    for label in ("pi", "stagger", "e1", "e2-paused"):
        path = root / label
        service = path / "service.jsonl.gz"
        segments = []
        missing = 0
        with gzip.open(service, "rt") as f:
            for sample in map(json.loads, f):
                if "model" in sample:
                    info = server_info(sample)
                    if data.setdefault("server", info) != info:
                        raise ValueError("server changed")
                    segments.append([])
                elif "requests" in sample:
                    segments[-1].append(sample)
                else:
                    missing += 1
        extra = {}
        unaccounted = 0
        if label in ("pi", "stagger"):
            manifest = json.loads((path / "manifest.json").read_bytes())
            if (
                len(segments) != 1
                or manifest["model"]["id"] != info["model"]
                or manifest["model"]["contextWindow"] != info["context"]
                or manifest.get("spacingMs", 0) != (20 if label == "stagger" else 0)
            ):
                raise ValueError("Pi manifest and service differ")
            ranks = defaultdict(list)
            setup = defaultdict(list)
            totals = defaultdict(int)
            with (path / "trials.jsonl").open() as f:
                for wave, line in enumerate(f):
                    rows = json.loads(line)
                    for rank, r in enumerate(
                        sorted(rows, key=lambda r: r["requests"][0]["at"]), 1
                    ):
                        first = r["requests"][0]
                        key = (wave, r["id"])
                        if payload.setdefault(key, first["hash"]) != first["hash"]:
                            raise ValueError("changed first Pi payload across runs")
                        ranks[r["policy"]].append(rank)
                        setup[r["policy"]].append((first["at"] - r["start"]) / 1000)
                        totals["requests"] += len(r["requests"])
                        for t in r["turns"]:
                            totals["input"] += t["input"] + t["cached"]
                            totals["output"] += t["output"]
            extra = {
                "first_payload_rank": {k: fmean(v) for k, v in ranks.items()},
                "setup_ms": {k: fmean(v) for k, v in setup.items()},
            }
        elif label == "e1":
            if len(segments) != 1:
                raise ValueError("unexpected E1 interruption")
            summary = json.loads((path / "summary.json").read_bytes())
            totals = defaultdict(int)
            for profile in summary["profiles"].values():
                for arm in profile["policies"].values():
                    totals["requests"] += arm["requests"]
                    totals["input"] += arm["input_tokens"]
                    totals["output"] += arm["output_tokens"]
                    totals["incomplete"] += arm["incomplete"]
        else:
            pauses = path / "interruptions.json"
            records = json.loads(pauses.read_bytes())
            stops, totals = interruptions(path, segments, records)
            unaccounted = sum(s["unaccounted_requests"] for s in stops)
            extra = {
                "complete": False,
                "interruptions": stops,
                "interruptions_sha256": checksum(pauses),
                "manifest_sha256": checksum(path / "manifest.json"),
                "journal_sha256": records[-1]["prefix_sha256"],
            }
            for segment, record in zip(segments, records, strict=True):
                segment.append(record["idle_after"])
        if label != "e2-paused":
            extra["report_sha256"] = checksum(path / "summary.json")
        valid = list(itertools.chain.from_iterable(segments))
        data[label] = {
            **counters(valid, totals, unaccounted=unaccounted),
            **extra,
            "missing_samples": missing,
            "samples_sha256": checksum(service),
        }
    return data


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("reports/eryx-32"))
    parser.add_argument("--create", action="store_true")
    args = parser.parse_args()
    results = report(args.root)
    seal(args.root / "service.json", results, create=args.create)
    print(json.dumps(results, indent=2))
