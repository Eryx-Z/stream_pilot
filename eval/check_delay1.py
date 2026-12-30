"""Read the local delay-1 archives. Run from the project root with PYTHONPATH=src.

This audits submissions and replies in the recorded interaction. It does not
re-execute tools, query a model, inspect service effects or invoke the scorer.
"""

import json
from collections import Counter
from pathlib import Path

from streampilot_benchmarks._json import digest
from streampilot_benchmarks.asynctool.guard import _EVENTS, failed
from streampilot_benchmarks.asynctool.merge import _turns
from streampilot_benchmarks.asynctool.policy import _invocation, verify_policy

ROOT = Path("runs/benchmarks")


def read(path):
    return json.loads(path.read_bytes())


def items(folder):
    (path,) = folder.glob("*/result_simple.json")
    return read(path)["items"]


def decode(raw):
    try:
        return json.loads(raw)
    except ValueError:
        return raw


def measure(archive, *, replay=False):
    folder = ROOT / archive / "final/async-1"
    records = {x["id"]: x for x in items(folder)}
    rows = read(folder / "summary.json")["tasks"]
    scores = {
        s["id"]: s["sub_task"]
        for group in read(folder / "process_list.json")
        for s in group
    }
    assert len(rows) == len(records) == 712
    assert list(records) == [r["id"] for r in rows]
    assert records.keys() == scores.keys()
    shards = set()
    for part in read(folder / "shards.json")["shards"]:
        path = ROOT / archive / "async" / Path(part["path"]).name
        for item in items(path):
            key = item["id"]
            assert key not in shards and item == records[key], key
            shards.add(key)
    assert shards == records.keys()

    frozen = {}
    if replay:
        path = Path(__file__).parent / "fixtures/v3-delay1.json"
        frozen = {case["id"]: case for case in read(path)}
        assert frozen.keys() <= records.keys()
    counts, tail = Counter(), Counter()
    details = {}
    for row in rows:
        task = row["id"]
        item = records[task]
        log = item["interaction_log"]
        if replay:
            verify_policy(item, "streampilot", version=3)
            if task in frozen:
                case = frozen[task]
                assert case["original_requests_sha256"] == digest(
                    [entry["messages_sha256"] for entry in log["streampilot"]]
                )
                assert (case["calls"], case["stop"], case["passed"]) == (
                    row["calls"],
                    row["stop"],
                    row["acc_final"],
                )
        actions = [decode(turn["response"]) for turn in _turns(item, raw=True)]
        entries = log.get("streampilot", [{} for _ in actions])
        submissions = [json.loads(x) for x in item["result"][: row["calls"]]]
        # In these single-pending archives, feedback follows each valid
        # submission. Guards add model decisions but no new feedback.
        feedback = [
            json.loads("[" + msg["content"] + "]")
            for msg in log["inference_data"][2:]
            if msg["role"] == "user"
        ]
        assert len(feedback) == len(submissions) == row["calls"], task
        sent, replies, repeats = [], [], []
        for action, entry in zip(actions, entries, strict=True):
            blocked = "guard" in entry
            duplicate = False
            if isinstance(action, dict) and action.get("func_name") in _EVENTS:
                duplicate = any(
                    old == action and (i >= len(replies) or not failed(replies[i]))
                    for i, old in enumerate(sent)
                )
                if duplicate:
                    counts["proposed_repeat"] += 1
                    if blocked:
                        counts["blocked_repeat"] += 1
            if blocked or len(sent) == len(submissions):
                continue
            index = len(sent)
            assert submissions[index] == action, task
            if duplicate:
                repeats.append(index)
            sent.append(action)
            for reply in feedback[index]:
                if "id" not in reply:
                    continue
                original = sent[len(replies)]
                assert original["id"] == reply["id"], task
                assert _invocation(original) == reply["function name"], task
                replies.append(reply["response"])
        assert sent == submissions and len(replies) == row["returned"], task
        counts.update(
            submitted=len(sent),
            returned=len(replies),
            submitted_repeat=len(repeats),
            returned_repeat=sum(i < len(replies) for i in repeats),
        )
        for i in repeats:
            if i >= len(replies):
                assert i == len(sent) - 1
                tail[row["stop"]] += 1
        missed = [
            s["id"]
            for s in scores[task]
            if not (
                s["check_execute_result"]["valid"]
                and s["check_class_instance"]["valid"]
            )
        ]
        assert bool(row["acc_final"]) == (not missed)
        details[task] = (actions, row["stop"], missed)
    print(archive, dict(counts), "unreturned repeats by stop", dict(tail))
    return details


def main():
    if not __debug__:
        raise RuntimeError("run without -O to enable archive checks")
    base = measure("all-20261218")
    v3 = measure("sp-v3-online-20261219", replay=True)
    tasks = list(base)
    assert tasks == list(v3)
    seen = {part for t in tasks[:112] for part in t.split("#")}
    subset = [t for t in tasks[112:] if seen.isdisjoint(t.split("#"))]
    assert len(subset) == 108
    print("task | first differing proposal | v3 stop | failed subtasks")
    for key in subset:
        a, _, before = base[key]
        b, stop, after = v3[key]
        if before or not after:
            continue
        first = next(
            (i for i, (x, y) in enumerate(zip(a, b), 1) if x != y),
            min(len(a), len(b)) + 1 if len(a) != len(b) else None,
        )
        print(key, first, stop, ", ".join(after), sep=" | ")


if __name__ == "__main__":
    main()
