"""Verify archived wire inputs and count first-block overlap, offline only."""

import argparse
import gzip
import json
import os
import runpy
import sys
from collections import Counter, defaultdict
from contextlib import redirect_stdout
from itertools import pairwise
from pathlib import Path

from agent_02 import fingerprint
from append_ablation import ARMS
from append_cache import TaggedContext
from append_long import jobs
from append_sizes import SIZES, sized_jobs

from streampilot.providers.streaming import valid_usage

BLOCK = 2176


def archived(path, tokenize):
    seen = set()
    boundaries = json.loads((path / "boundaries.json").read_bytes())
    measured = [
        b["prompt_tokens_total"] - a["prompt_tokens_total"]
        for a, b in pairwise(boundaries)
    ]
    totals = []
    previous = None
    with gzip.open(path / "sessions.jsonl.gz") as tape:
        for row in map(json.loads, tape):
            job = row["names"]
            batch = (job["batch"], job["arm"])
            if batch != previous:
                totals.append(0)
                previous = batch
            key = json.dumps(job, sort_keys=True)
            if key in seen:
                raise ValueError(f"duplicate session: {key}")
            seen.add(key)
            context = TaggedContext(job)
            prompts, usage = [], []
            for turn in row["turns"]:
                messages = turn["messages"]
                if fingerprint(messages) != turn["input"]:
                    raise ValueError(f"snapshot mismatch: {key}")
                prompt = context.render(messages)
                if fingerprint(prompt) != turn["wire_input"]:
                    raise ValueError(f"wire mismatch: {key}")
                counts = turn["usage"]
                if counts != {} and not valid_usage(counts):
                    raise ValueError(f"invalid usage: {key}")
                prompts.append(prompt)
                totals[-1] += len(tokenize(prompt))
                usage.append(counts.get("input_tokens"))
            yield job["arm"], prompts, usage
    if totals != measured:
        raise ValueError("tokenization differs from batch counters")


def frozen(root, name, cases):
    captures = [
        iter(json.loads((root / mode / f"{name}.json").read_bytes())["rows"])
        for mode in ("off", "on")
    ]
    for case, arm, prompts in cases:
        usage = []
        for i, prompt in enumerate(prompts, 1):
            rows = [next(capture) for capture in captures]
            if any(
                (r["case"], r["arm"], r["turn"], r["wire_input"])
                != (case, arm, i, fingerprint(prompt))
                for r in rows
            ):
                raise ValueError("different fixed inputs")
            a, b = (row["usage"]["prompt_tokens"] for row in rows)
            if a != b:
                raise ValueError("different fixed lengths")
            usage.append(a)
        yield arm, prompts, usage
    if any(next(capture, None) is not None for capture in captures):
        raise ValueError("extra fixed request")


def checkpoints(path, sessions, tokenize):
    """Post-hoc check of a sparse replay-boundary model, without fitting."""
    data = json.loads(path.read_bytes())
    rows = iter(data["rows"])
    prev = data["first"]["prefix_cache_hits_total"]
    result = {a: Counter() for a in ARMS}
    for arm, prompts, _ in sessions:
        history = []
        for prompt in prompts:
            ids = tokenize(prompt)
            full = tail = 0
            for old in history:
                shared = min(len(ids) - 1, len(os.path.commonprefix([old, ids])))
                full = max(full, shared // BLOCK * BLOCK)
                end = (len(old) - 1) // BLOCK * BLOCK
                if end <= shared:
                    tail = max(tail, end)
            row = next(rows)
            current = row["after"]["prefix_cache_hits_total"]
            actual = int(current - prev)
            result[arm].update(
                requests=1,
                dense=full,
                replay_tail=tail,
                actual=actual,
                dense_errors=int(actual != full),
                tail_errors=int(actual != tail),
            )
            prev = current
            history.append(ids)
    return result


def analyze(sessions, tokenize, measure):
    """Each session has a cold start. Audit block sharing independently of order."""
    arms = {arm: Counter() for arm in ARMS}
    owners = defaultdict(set)
    for index, (arm, prompts, usage) in enumerate(sessions):
        sequences = [tokenize(prompt) for prompt in prompts]
        stats = arms[arm]
        # measure verifies every available length and reserves the last token.
        stats.update(measure(sequences, usage))
        if usage is not None:
            stats["verified_fingerprints"] += len(prompts)
            stats["missing_usage"] += usage.count(None)
            stats["missing_usage_input_tokens"] += sum(
                len(ids) for ids, n in zip(sequences, usage, strict=True) if n is None
            )
        for ids in sequences:
            if len(ids) >= BLOCK:
                owners[tuple(ids[:BLOCK])].add((index, arm))
    for arm, stats in arms.items():
        if not stats["requests"]:
            raise ValueError(f"no requests for {arm}")
        stats["unmatched_2176"] = stats["input"] - stats["matched_2176"]
    return {
        "arms": arms,
        "distinct_first_blocks": len(owners),
        "cross_session_first_blocks": sum(len(s) > 1 for s in owners.values()),
        "cross_arm_first_blocks": sum(
            len({arm for _, arm in s}) > 1 for s in owners.values()
        ),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tokenizer", type=Path)
    parser.add_argument("--root", type=Path, default=Path(__file__).parent)
    args = parser.parse_args()
    with redirect_stdout(sys.stderr):
        replay = runpy.run_path(str(Path(__file__).parents[1] / "kv-cache/replay.py"))
        chat = replay["encoder"](args.tokenizer.resolve())

        def tokenize(messages):
            return replay["render"](chat, messages)

        report = {}
        fixed = []
        for name, cases in [
            ("long", jobs()),
            *((f"size-{n}", sized_jobs(n)) for n in SIZES),
        ]:
            sessions = list(frozen(args.root, name, cases))
            report[name] = analyze(sessions, tokenize, replay["measure"])
            report[name]["checkpoints"] = checkpoints(
                args.root / "on" / f"{name}.json", sessions, tokenize
            )
            fixed.extend(sessions)
        report["all_fixed"] = analyze(fixed, tokenize, replay["measure"])
        for mode in ("off", "on"):
            live = list(archived(args.root / mode, tokenize))
            report[mode] = analyze(live, tokenize, replay["measure"])
            combined = analyze(live + fixed, tokenize, replay["measure"])
            if combined["cross_session_first_blocks"]:
                raise ValueError("cross-session or cross-layout first-block reuse")
            report[mode]["distinct_first_blocks_including_fixed"] = combined[
                "distinct_first_blocks"
            ]
    print(json.dumps(report, sort_keys=True, indent=2))
