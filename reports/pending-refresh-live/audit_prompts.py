"""Rebuild client messages offline. No model or proposed tool is called."""

import argparse
import asyncio
import json
import sys
from collections import Counter
from dataclasses import asdict
from pathlib import Path

from streampilot import ToolCall, Wait

ROOT = Path(__file__).resolve().parent
BASE = ROOT.parent / "adaptive-live"
sys.path[:0] = [str(ROOT), str(BASE / "wait")]
from probe import RULE, variant
from reconstruct import digest, rebuild
from rerun import collect, prepare

OLD_RULE = 'If no useful read is ready, emit only {"type":"WAIT"}.'


def load(path, partial=False):
    with path.open() as f:
        return [json.loads(s) for s in f if not partial or s.endswith("\n")]


def references(old):
    inputs = {}
    for row in old:
        for req in row["requests"]:
            count = req["counts"]["input_tokens"]
            assert inputs.setdefault(req["prompt_sha256"], count) == count
    probes = {}
    for item in load(BASE / "wait/inputs.jsonl"):
        key = item["state"], item["symbol"]
        sha = digest(item["messages"])
        assert sha == item["prompt_sha256"]
        for line in item["sources"]:
            assert old[line - 1]["requests"][2]["prompt_sha256"] == sha
        probes[key] = variant(item, "rule_append")
    return inputs, probes


def check_probe(run, turn, messages, out, tools, probes, counts):
    if run["branch"] != "C" or turn.inference_id != "m3" or not turn.pending:
        return
    ready = {r.call.name: r.value for r in turn.receipts if not r.error}
    pending = [p.call.name for p in turn.pending]
    if pending == ["package_check"] and "class_line" in ready:
        state = "ready"
        action = ToolCall("class_end", {"ticket": ready["class_line"]["ticket"]})
        assert tools["class_end"].authorize(turn, action)
    elif pending == ["class_line"] and "class_line" not in ready:
        state, action = "blocked", Wait()
    else:
        counts["other_chain_m3"] += 1
        return
    counts[state] += 1
    if messages == probes[state, run["symbol"]]:
        counts[state + "_probe_match"] += 1
        counts[state + "_exact_action"] += out == [action]


async def audit(run, inputs, probes, counts, costs):
    prefix, previous, old_lines = "", (), []
    seen = 0
    # rebuild decodes the recorded output, replays the trace with Agent.adapter
    # and checks each prompt_sha256 before yielding the corresponding messages.
    async for turn, messages, out, tools in rebuild(run):
        req = run["requests"][int(turn.inference_id[1:]) - 1]
        system, text = (m["content"] for m in messages)
        assert text.startswith(prefix)
        added = text[len(prefix) :].splitlines()
        prefix = text + "\n"
        pending = turn.pending
        records = list(map(json.loads, added))
        receipts = [row["receipt"] for row in records if "receipt" in row]
        assert receipts == [asdict(r) for r in turn.receipts[seen:]]
        seen += len(receipts)
        snapshots = [row for row in records if "pending" in row]
        if pending or previous:
            expected = {"pending": [asdict(p) for p in pending]}
            assert snapshots == [expected] and records[-1] == expected
        else:
            assert not snapshots
        assert system.count(RULE) == bool(pending)
        same = bool(pending) and pending == previous
        counts["requests"] += 1
        counts["partial"] += bool(pending)
        counts["refreshed_unchanged"] += same
        counts["cleared"] += bool(previous) and not pending
        check_probe(run, turn, messages, out, tools, probes, counts)

        # Reverse just the two protocol changes for this exact history. Compare
        # input counts only when the old server actually saw that message hash.
        old_lines.extend(added[:-1] if same else added)
        previous = pending
        old_sha = digest(
            [
                {"role": "system", "content": system.replace(RULE, OLD_RULE)},
                {"role": "user", "content": "\n".join(old_lines)},
            ]
        )
        if old_sha in inputs:
            delta = req["counts"]["input_tokens"] - inputs[old_sha]
            costs["partial" if pending else "settled", delta] += 1
        else:
            counts["no_old_equivalent"] += 1


async def main():
    if not __debug__:
        raise RuntimeError("Run with Python assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument("--old", type=Path, default=BASE / "sessions.jsonl")
    parser.add_argument("--new", type=Path, default=ROOT / "sessions.jsonl")
    parser.add_argument("--partial", action="store_true", help="audit a new run prefix")
    args = parser.parse_args()
    metadata = prepare(args.snapshot)
    assert metadata == json.loads(args.new.with_name("environment.json").read_text())
    old, new = load(args.old), load(args.new, args.partial)
    assert len(old) == len(list(collect.plan()))
    assert len(new) <= len(old) if args.partial else len(new) == len(old)
    inputs, probes = references(old)
    counts, costs = Counter(), Counter()
    for i, run in enumerate(new):
        prior = old[i]
        assert all(run[k] == prior[k] for k in ("symbol", "scenario", "mode", "goal"))
        assert (
            run["requests"][0]["prompt_sha256"] == prior["requests"][0]["prompt_sha256"]
        )
        await audit(run, inputs, probes, counts, costs)
    print("Matching initial prompts", len(new), "of", len(old))
    print("Verified", dict(counts))
    print("Input token deltas for matching old histories", dict(sorted(costs.items())))


if __name__ == "__main__":
    asyncio.run(main())
