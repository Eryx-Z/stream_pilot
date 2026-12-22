"""Offline, fixed paths only. No model calls or changes to the agent.

Measure when an accepted receipt could be prefetched during a recorded wait.
Match the *additional* prefix against the ordinary Append baseline, including
the effects of BPE, chat delimiters, historical hits and sparse checkpoints.
"""

import argparse
import asyncio
import gzip
import json
import os
import runpy
import sys
import tarfile
from collections import defaultdict
from contextlib import redirect_stdout
from copy import deepcopy
from functools import cache
from itertools import pairwise
from pathlib import Path
from random import Random
from statistics import median
from unittest.mock import patch

import architecture_audit as e2
import architecture_repo_report as repo
from agent_02 import fingerprint
from append_ablation import Context
from stream_trial import ROOT, calculate, checksum, inputs

REPORTS = Path("reports")
E2 = REPORTS / "m6-full/e2"
TRIALS = E2 / "trials.jsonl.gz"
ADAPTIVE = REPORTS / "adaptive/sessions.jsonl.gz"
AMEND = REPORTS / "append-cache/on/sessions.jsonl.gz"
SOURCE = REPORTS / "asynctool-revision/replay-v1.tar.gz"
ARCHIVES = {
    TRIALS: "1d1afca4fa60b8a96315757c7ae9359678ac0468a5e75b280f23ace5df9c7240",
    ADAPTIVE: "4428b39f0d6ecb550ebde6cdb855a0058f6c7edf040914a3210cf331260574e7",
    AMEND: "25a7181d247c138f3cab9fd12d7e3a57e74922dcef62dcec965b9ee0f2c2bd19",
    SOURCE: "9a8ee916c9c6a3edfc44afcc1e8604f4d17859e357648e832b7ab4da29dab1d2",
}
BLOCK = 2176
TIMINGS = {
    "long": "7dadb65002dca4db8ca14af693840c9100a29d98ee6b482b7ea6600d1d032090",
    "size-0": "ce317e6dc55b800e5f09ddbbeede2f408830e714532b55590908e01b6de7e79c",
    "size-333": "35636e702243cef199e08d54adfab61de5cfc770d25e2a177f4aa7c61247a89d",
    "size-666": "34a95afc9b0b9260242aa212fb899842b0421342059c0c0b6da30c3e984dfc6f",
}
TERMINALS = {
    "tool.completed",
    "tool.failed",
    "tool.denied",
    "tool.timeout",
    "tool.discarded",
}


def rows(path):
    if checksum(path) != ARCHIVES[path]:
        raise ValueError(f"archive mismatch: {path}")
    with gzip.open(path) as tape:
        yield from map(json.loads, tape)


def windows(row):
    """Distinct growing receipts at idle points, grouped by next inference.

    Require at least one successfully completed new call and another started
    tool still in flight. Never span a revision. End at the next inference
    or the last active tool's terminal event, whichever occurs first.
    """
    events = row["trace"]["events"]
    starts = [i for i, e in enumerate(events) if e["kind"] == "inference.started"]
    if len(starts) != len(row["turns"]):
        raise ValueError("turn count")
    active = set()
    for a, b in pairwise(starts):
        done = False
        fresh = []
        observations = []
        end = events[b]["at_ns"]
        rev = events[a]["revision"]
        for e in events[a:b]:
            k, source = e["kind"], e["source"]
            if e["revision"] != rev:
                continue
            if k == "tool.started":
                active.add(source)
            if k in TERMINALS:
                active.discard(source)
                if k == "tool.completed":
                    fresh.append(source)
                if observations and not active:
                    end = min(end, e["at_ns"])
            if k == "inference.completed" and source == events[a]["source"]:
                done = True
            if (
                k == "idle.start"
                and done
                and active
                and fresh
                and (not observations or observations[-1][1] != tuple(fresh))
            ):
                observations.append((e["at_ns"], tuple(fresh)))
        if events[b]["revision"] != rev:
            active.clear()
            observations.clear()
        yield [(end - t, ids) for t, ids in observations if end > t]


def match(history, request, block):
    """Earlier prompts contribute only their last complete checkpoint."""
    best = 0
    for old in history:
        end = (len(old) - 1) // block * block
        if best < end < len(request) and old[:end] == request[:end]:
            best = end
    return best


def probe(previous, receipts):
    # Append to a private copy. Discard the speculative output and never publish
    # this intermediate state. No future removals or pending calls are used.
    system, user = previous
    delta = {"append": {"receipts": receipts}}
    extra = json.dumps(delta, ensure_ascii=False, sort_keys=True)
    return [system, dict(user, content=user["content"] + "\n" + extra)]


def metrics(history, warm, final, extension):
    baseline = match(history, final, BLOCK)
    warm_hit = match(history, warm, BLOCK)
    gain = match([*history, warm], final, BLOCK) - baseline
    # Hypothetical raw-ID request: one token beyond the last checkpoint.
    # Choose its length using only the probe, never the next input.
    end = (len(warm) - 1) // BLOCK * BLOCK
    clipped = warm[: end + 1]
    # Test that the proposed slice survives one more JSON item. The dummy
    # item is only tokenized locally and never included in any request.
    stable = end > warm_hit and extension[: end + 1] == clipped
    if match([*history, clipped], final, BLOCK) - baseline != gain:
        raise ValueError("clipping changed the expected hit")
    shared = len(os.path.commonprefix([warm, final]))
    # Idealized continuous extension, compared with a continuous baseline.
    prior = max(len(os.path.commonprefix([old, final])) for old in history)
    return {
        "next_tokens": len(final),
        "normal_hit": baseline,
        "probe_input": len(warm),
        "probe_computed": len(warm) - warm_hit,
        "shared": shared,
        "extra_hit": gain,
        "extra_ideal": max(0, min(shared, len(final) - 1) - prior),
        "crosses_block": end > warm_hit,
        "passes_tail_check": stable,
        "clipped_computed": len(clipped) - match(history, clipped, BLOCK)
        if end > warm_hit
        else 0,
    }


@cache
def source_files():
    """Read the historical source as text, without extracting or executing it."""
    if checksum(SOURCE) != ARCHIVES[SOURCE]:
        raise ValueError("wrong source archive")
    with tarfile.open(SOURCE) as archive:
        return {
            Path(entry.name).name: archive.extractfile(entry).read().decode()
            for entry in archive
            if entry.isfile() and entry.name.startswith("src/streampilot/agent/")
        }


def analyze(row, prompts, encode, sample_count=0):
    if len(prompts) != len(row["turns"]):
        raise ValueError("missing prompt")
    history = []
    renderer = Context("append")
    previous = None
    windows_by_turn = [[], *windows(row)]
    for i, (pair, turn, opportunities) in enumerate(
        zip(prompts, row["turns"], windows_by_turn, strict=True)
    ):
        original = len(encode(pair))
        if turn["usage"].get("input_tokens", original) != original:
            raise ValueError("different input length")
        system, user = pair
        state = json.loads(user["content"])
        if sample_count and i == 2:
            # Only expand the line-number receipt of the last adaptive turn.
            line, check = state["receipts"][-2:]
            if (
                line["call"]["name"] != "definition"
                or check["call"]["name"] != "run_check"
                or len(opportunities) != 1
                or opportunities[0][1] != (line["call_id"],)
            ):
                raise ValueError("unexpected adaptive timeline")
            if sample_count == "file":
                name = next(c["value"] for c in row["calls"] if c["name"] == "locate")
                code = source_files()[name]
                if (
                    row["case"].split(".")[-1]
                    not in code.splitlines()[line["value"] - 1]
                ):
                    raise ValueError("wrong historical definition")
                line["value"] = {"line": line["value"], "source": code}
            else:
                rng = Random(row["case"])
                line["value"] = {
                    "line": line["value"],
                    "samples": [rng.randrange(10) for _ in range(sample_count)],
                }
            pair = [
                system,
                dict(
                    user, content=json.dumps(state, ensure_ascii=False, sort_keys=True)
                ),
            ]
        prompt = renderer.render(pair)
        final = encode(prompt)
        if i:
            result = {
                "case": row["case"],
                "turn": i + 1,
                "gap_ns": 0,
                "next_tokens": len(final),
                "later": [],
            }
            for gap, ids in opportunities:
                # Bind to accepted call IDs, in observed order. A receipt is
                # immutable in these audited single-revision read-only traces.
                received = [r for r in state["receipts"] if r["call_id"] in ids]
                if tuple(r["call_id"] for r in received) != ids:
                    raise ValueError("receipt order mismatch")
                warm = encode(probe(previous, received))
                extension = encode(probe(previous, [*received, {}]))
                event = {
                    "gap_ns": gap,
                    "receipts": len(ids),
                    **metrics(history, warm, final, extension),
                }
                if result["gap_ns"]:
                    result["later"].append(event)
                else:
                    result.update(event)
            yield result
        history.append(final)
        previous = prompt


def stats(items):
    gaps = [r for r in items if r["gap_ns"] > 0]
    substantial = [r for r in gaps if r["gap_ns"] >= 200_000_000]

    def summary(events):
        stable = [r for r in events if r["passes_tail_check"]]
        return {
            "n": len(events),
            "median_gap_ms": round(median(r["gap_ns"] for r in events) / 1e6, 3)
            if events
            else None,
            "max_gap_ms": round(max((r["gap_ns"] for r in events), default=0) / 1e6, 3),
            "next_over_block": sum(r["next_tokens"] > BLOCK for r in events),
            "prior_hit": sum(r["normal_hit"] > 0 for r in events),
            "new_block_candidates": sum(r["crosses_block"] for r in events),
            "extra_hits": sum(r["extra_hit"] > 0 for r in events),
            "extra_hit_tokens": sum(r["extra_hit"] for r in events),
            "all_probe_computed": sum(r["probe_computed"] for r in events),
            "gated_probe_computed": sum(
                r["probe_computed"] for r in events if r["crosses_block"]
            ),
            "clipped_probe_computed": sum(r["clipped_computed"] for r in events),
            "tail_check": {
                "sent": len(stable),
                "extra_hits": sum(r["extra_hit"] > 0 for r in stable),
                "extra_hit_tokens": sum(r["extra_hit"] for r in stable),
                "clipped_probe_computed": sum(r["clipped_computed"] for r in stable),
            },
            "median_ideal_new_tokens": median(r["extra_ideal"] for r in events)
            if events
            else None,
        }

    def best_per_turn(ms):
        # Hindsight only. A later prefix can displace the earlier one, but
        # each next request contributes at most one gain.
        choices = [
            [w for w in (r, *r["later"]) if w["gap_ns"] >= max(1, ms * 1_000_000)]
            for r in gaps
        ]
        gains = [max(w["extra_hit"] for w in group) for group in choices if group]
        return {
            "min_ms": ms,
            "turns": len(gains),
            "later_observations": sum(max(0, len(group) - 1) for group in choices),
            "extra_hits": sum(g > 0 for g in gains),
            "extra_hit_tokens": sum(gains),
        }

    return {
        "turns_after_first": len(items),
        "positive": summary(gaps),
        "at_least_200ms": summary(substantial),
        "best_per_turn": [best_per_turn(ms) for ms in (0, 50, 100, 200, 400, 800)],
        "candidates": [
            r
            for r in gaps
            if any(w["crosses_block"] or w["extra_hit"] for w in (r, *r["later"]))
        ],
    }


def capturing(prompts):
    def capture(messages):
        prompts.append(deepcopy(messages))
        return fingerprint(messages)

    return capture


def historical_ttft():
    """Scale reference only. Use serial, one-token, zero-hit requests."""
    samples = defaultdict(list)
    for name, digest in TIMINGS.items():
        path = AMEND.parent / f"{name}.json"
        if checksum(path) != digest:
            raise ValueError(f"timing archive mismatch: {name}")
        batch = json.loads(path.read_bytes())
        prev = batch["first"]
        for record in batch["rows"]:
            cur = record["after"]
            if (
                cur["requests"] - prev["requests"] != 1
                or record["usage"]["completion_tokens"] != 1
            ):
                raise ValueError("expected one isolated request")
            if cur["prefix_cache_hits_total"] == prev["prefix_cache_hits_total"]:
                key = "time_to_first_token_seconds_sum"
                ms = 1000 * (cur[key] - prev[key])
                for blocks in (1, 2, 3):
                    target = blocks * BLOCK + 1
                    if abs(record["usage"]["prompt_tokens"] - target) <= target / 10:
                        samples[target].append(ms)
            prev = cur
    return {
        n: {
            "n": len(s),
            "median_ms": round(median(s), 2),
            "min_ms": round(min(s), 2),
            "max_ms": round(max(s), 2),
        }
        for n, s in samples.items()
    }


async def run(encode):
    groups = defaultdict(list)
    checked = defaultdict(int)
    public, _ = inputs(ROOT / "asynctool")
    cases = {case.name: case for case in public}
    manifest = E2 / "manifest.json"
    plan = json.loads(manifest.read_bytes())
    stamp = checksum(manifest)
    local = cache(calculate)
    for row in rows(TRIALS):
        job = row["names"]
        if job["policy"] != "C":
            continue
        group = "e2_" + job["profile"]
        i = row["index"]
        prompts = []

        with patch.object(e2, "fingerprint", capturing(prompts)):
            await e2.inspect(cases[row["case"]], row, plan["jobs"][i], i, stamp, local)
        groups[group].extend(analyze(row, prompts, encode))
        checked[group] += len(prompts)
    for row in rows(ADAPTIVE):
        job = row["names"]
        if job["schedule"] != "adaptive" or job["check"] != "tests":
            continue
        prompts = []
        values = {call["name"]: call["value"] for call in row["calls"]}
        with patch.object(repo, "fingerprint", capturing(prompts)):
            await repo.audit(job, row, (values["locate"], values["definition"]))
        checked["adaptive_tests"] += len(prompts)
        for n in (0, 333, 666, 1000, "file"):
            for r in analyze(row, prompts, encode, n):
                if r["turn"] == 3:
                    groups[f"definition_{n}"].append(r)
                elif not n:
                    groups["locate"].append(r)
    elapsed = [
        options[0][0] if options else 0
        for row in rows(AMEND)
        if row["names"]["arm"] == "append"
        for options in windows(row)
    ]
    return {
        "checked_prompts": checked,
        "block": BLOCK,
        "historical_ttft_within_10pct": historical_ttft(),
        "append_on_timing_only": {
            "turns_after_first": len(elapsed),
            "positive": sum(t > 0 for t in elapsed),
            "median_positive_ms": median(t for t in elapsed if t > 0) / 1e6,
            "max_ms": max(elapsed) / 1e6,
        },
        "groups": {k: stats(v) for k, v in groups.items()},
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tokenizer", type=Path)
    args = parser.parse_args()
    with redirect_stdout(sys.stderr):
        replay = runpy.run_path(str(REPORTS / "kv-cache/replay.py"))
        chat = replay["encoder"](args.tokenizer.resolve())
        result = asyncio.run(run(lambda pair: replay["render"](chat, pair)))
    print(json.dumps(result, sort_keys=True, indent=2))
