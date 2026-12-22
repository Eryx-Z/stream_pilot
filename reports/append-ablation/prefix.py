"""Compare two input layouts on each fixed trace. Prefix matches are estimates."""

import argparse
import gzip
import json
import os
import runpy
import sys
from collections import Counter
from contextlib import redirect_stdout
from copy import deepcopy
from pathlib import Path

from agent_02 import fingerprint
from append_ablation import Context

from streampilot.providers.streaming import valid_usage

ARMS = ("snapshot", "append")


def count(stats, length, prefix):
    stats["requests"] += 1
    stats["input"] += length
    for step in (1, 128, 2176):
        matched = prefix // step * step
        stats[f"candidates_{step}"] += int(matched > 0)
        stats[f"matched_{step}"] += matched
        stats[f"unmatched_{step}"] += length - matched


def verify_wire(turn, prompt, length, actual, key):
    if fingerprint(prompt) != turn["wire_input"]:
        raise ValueError(f"wire fingerprint mismatch: {key}")
    actual["verified_fingerprints"] += 1
    usage = turn["usage"]
    if not usage:
        actual["missing_usage"] += 1
        return
    if not valid_usage(usage) or usage["input_tokens"] != length:
        raise ValueError(f"usage mismatch: {key}")
    actual.update(usage)
    actual["verified_lengths"] += 1
    actual["cached_tokens_reported"] += int("cached_tokens" in usage)


def analyze(root, tokenize):
    wire = {arm: Counter(missing_usage=0, verified_lengths=0) for arm in ARMS}
    estimates = {
        source: {
            layout: {"all": Counter(), "first_amendment": Counter()} for layout in ARMS
        }
        for source in ARMS
    }
    seen = set()
    with gzip.open(root / "sessions.jsonl.gz") as tape:
        for row in map(json.loads, tape):
            job = row["names"]
            source = job["arm"]
            key = (source, job["before"], job["after"], job["repeat"])
            if key in seen:
                raise ValueError(f"duplicate session: {key}")
            seen.add(key)
            wire[source]["sessions"] += 1
            contexts = {layout: Context(layout) for layout in ARMS}
            history = {layout: [] for layout in ARMS}
            amended = False
            for turn in row["turns"]:
                messages = turn["messages"]
                if fingerprint(messages) != turn["input"]:
                    raise ValueError(f"snapshot fingerprint mismatch: {key}")
                state = json.loads(messages[1]["content"])
                first = not amended and bool(state["amendments"])
                amended |= first
                for layout, ctx in contexts.items():
                    prompt = ctx.render(deepcopy(messages))
                    ids = tokenize(prompt)
                    if layout == source:
                        verify_wire(turn, prompt, len(ids), wire[source], key)

                    # Only earlier inputs from this session. Reserve the final token.
                    previous = history[layout]
                    matched = max(
                        (len(os.path.commonprefix([old, ids])) for old in previous),
                        default=0,
                    )
                    prefix = min(matched, len(ids) - 1)
                    stats = estimates[source][layout]
                    count(stats["all"], len(ids), prefix)
                    if first:
                        count(stats["first_amendment"], len(ids), prefix)
                    previous.append(ids)
    return {"wire": wire, "prefix_estimates": estimates}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tokenizer", type=Path)
    parser.add_argument("--root", type=Path, default=Path(__file__).parent)
    args = parser.parse_args()
    with redirect_stdout(sys.stderr):
        replay = runpy.run_path(str(Path(__file__).parents[1] / "kv-cache/replay.py"))
        chat = replay["encoder"](args.tokenizer.resolve())
        report = analyze(args.root, lambda messages: replay["render"](chat, messages))
    print(json.dumps(report, sort_keys=True, indent=2))
