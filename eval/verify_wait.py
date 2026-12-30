"""Reconstruct wait experiments and export aggregate metrics without raw tool data."""

import argparse
import csv
import json
import os
from pathlib import Path

from asynctool_wait import ARMS, OPTIONS, QWEN4, SOURCE, load_tasks, run, upstream
from guard_outcomes import _EVENTS, failed
from streampilot_benchmarks._json import digest
from streampilot_benchmarks.asynctool.agent import OutputLimit


def counters(item):
    """Walk decisions independently. A wait consumes a receipt, never a call."""
    issued = []
    responses = []
    repeats = retries = overlaps = switches = 0
    waited_before_unstarted = waits_before_done = 0
    waits_after_veto = waits_after_receipt = waits_after_pending_only = 0
    pending_decisions = switches_after_started = 0
    remaining = set(item["row"]["id"].split("#"))
    trace = item["trace"]
    for i, turn in enumerate(trace):
        pending = len(issued) > len(responses)
        pending_decisions += pending
        if "call" in turn or "blocked" in turn:
            action = json.loads(turn["response"])
            prior = [j for j, a in enumerate(issued) if a == action]
            repeated = action["func_name"] in _EVENTS and bool(prior)
            if repeated and all(
                j < len(responses) and failed(responses[j]) for j in prior
            ):
                retries += int("call" in turn)
                repeated = False
            if repeated != turn.get("event", False) or (repeated and "call" in turn):
                raise ValueError("repeat classification or guard mismatch")
            repeats += repeated
        if "wait" in turn:
            if not pending or "call" in turn:
                raise ValueError("wait without pending work or with dispatch")
            if turn["wait"] == "recovered" and (
                action != issued[-1] or turn["blocked"] != "pending_write"
            ):
                raise ValueError("automatic wait did not match the outstanding write")
            waited_before_unstarted += bool(remaining)
            previous = trace[i - 1]
            if "blocked" in previous:
                waits_after_veto += 1
            elif any(
                "response" in e for e in json.loads("[" + previous["feedback"] + "]")
            ):
                waits_after_receipt += 1
            else:
                waits_after_pending_only += 1
            waits_before_done += (
                i == len(trace) - 2 and item["row"]["stop"] == "all_completed"
            )
        elif "call" in turn:
            overlaps += pending
            switched = pending and issued[-1]["id"] != action["id"]
            switches += switched
            switches_after_started += switched and not remaining
            remaining.discard(action["id"])
            issued.append(action)
        else:
            if "feedback" in turn:
                raise ValueError("blocked or terminal proposal advanced time")
            continue
        feedback = json.loads("[" + turn["feedback"] + "]")
        returned = [e for e in feedback if "response" in e]
        if len(returned) != int(pending):
            raise ValueError("missing or additional receipt")
        for e in returned:
            index = len(responses)
            if (
                e["id"] != issued[index]["id"]
                or e.get("call_id", index + 1) != index + 1
            ):
                raise ValueError("receipt assigned to wrong call")
            responses.append(e["response"])
    if repeats != item["row"]["repeat_events"] or len(issued) != item["row"]["calls"]:
        raise ValueError("trace totals disagree")
    return {
        "retries": retries,
        "overlaps": overlaps,
        "switches": switches,
        "waits_before_unstarted": waited_before_unstarted,
        "waits_before_done": waits_before_done,
        "pending_decisions": pending_decisions,
        "switches_after_started": switches_after_started,
        "waits_after_veto": waits_after_veto,
        "waits_after_receipt": waits_after_receipt,
        "waits_after_pending_only": waits_after_pending_only,
    }


def verify(task, arm, item, checks):
    def replay(n, messages):
        t = item["trace"][n]
        if digest(messages) != t["request"]:
            raise ValueError(f"request drift {task['id']} turn {n + 1}")
        result = {k: t[k] for k in ("response", "input_tokens", "output_tokens")}
        if n == len(item["trace"]) - 1 and item["row"]["stop"] == "output_limit":
            result["response"] = OutputLimit(result["response"])
        return result

    fresh = run(task, arm, replay, checks)
    original = [{k: v for k, v in t.items() if k != "latency"} for t in item["trace"]]
    if fresh != {"trace": original, "row": item["row"]}:
        raise ValueError(f"replay drift {task['id']}")
    return {"arm": arm, **item["row"], **counters(item), "replayed": item["replayed"]}


def check_prefix(item, facts):
    """A prefix can end only at the first pending write veto or end of task."""
    trace = facts["trace"] if facts else []
    count = next(
        (i + 1 for i, t in enumerate(trace) if t.get("blocked") == "pending_write"),
        len(trace),
    )
    if (
        item["replayed"] != count
        or len(item["trace"]) < count
        or any(("latency" in t) != (i >= count) for i, t in enumerate(item["trace"]))
    ):
        raise ValueError("wrong number of reused decisions")
    for i, t in enumerate(trace[:count]):
        if any(
            t[k] != item["trace"][i][k]
            for k in ("request", "response", "input_tokens", "output_tokens")
        ):
            raise ValueError("reused decision differs from facts")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("folders", type=Path, nargs="+")
    args = p.parse_args()
    os.environ["PYTHON_DOTENV_DISABLED"] = "1"
    checks = upstream()
    tasks = load_tasks(SOURCE, args.input.read_bytes(), None)
    rows = []
    folders = {}
    for folder in args.folders:
        config = json.loads((folder / "config.json").read_bytes())
        arm = config["arm"]
        if arm in folders:
            raise ValueError("duplicate arm")
        folders[arm] = folder
        if arm not in ARMS or config != {
            "protocol": "asynctool-wait-experiment",
            "arm": arm,
            "input": digest(tasks),
            "model": QWEN4,
            "generation": OPTIONS,
            "delay": 1,
            "max_turns": 26,
        }:
            raise ValueError("incompatible settings")
    for arm, folder in folders.items():
        for i, q in enumerate(tasks):
            item = json.loads((folder / f"{i:03}.json").read_bytes())
            facts = None
            if item["replayed"] and arm == "recover":
                if "facts" not in folders:
                    raise ValueError("include facts to verify the reused prefix")
                facts = json.loads((folders["facts"] / f"{i:03}.json").read_bytes())
            check_prefix(item, facts)
            rows.append(verify(q, arm, item, checks))
        print(arm, len(tasks), "verified")
    with args.out.open("x", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()
