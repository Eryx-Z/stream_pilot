"""Replay frozen proposals offline against the pinned AsyncTool runner and scorer."""

import argparse
import json
import os
import sys
from collections import Counter
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory

from streampilot_benchmarks._json import digest
from streampilot_benchmarks.asynctool.__main__ import load_tasks, write
from streampilot_benchmarks.asynctool.compare import _load
from streampilot_benchmarks.asynctool.merge import _turns
from streampilot_benchmarks.asynctool.policy import (
    POLICY_VERSION,
    StreamPilot,
    verify_policy,
)
from streampilot_benchmarks.asynctool.runner import execute
from streampilot_benchmarks.benchmarks import verify_source

ROOT = Path("runs/benchmarks")
SOURCE = ROOT / "asynctool"
DATA = SOURCE / "AsyncTool/data/bench/712/bench.json"
PILOT = ROOT / "sp-20261219"
BASE = ROOT / "all-20261218"


def read(path):
    return json.loads(path.read_bytes())


def history(folder):
    return read(next(folder.glob("*/result_simple.json")))["items"]


def sources(label, delay):
    if label == "baseline":
        return [BASE / "final" / f"async-{delay}"]
    shards = read(PILOT / "verified.json")[delay]
    return [PILOT / "async" / path for _, path in sorted(shards.items())]


class Frozen:
    """Index by public request, never consume another task's turns after a stop."""

    def __init__(self, records):
        self.records = iter(records)
        self.turns = iter(())
        self.count = 0

    def inference(self, messages):
        if len(messages) == 2:
            item = next(self.records)
            first = item["interaction_log"]["inference_data"][:2]
            if (
                messages[0] != first[0]
                or messages[1]["content"].split("\n\n[StreamPilot]")[0]
                != first[1]["content"]
            ):
                raise ValueError(f"replay prompt drift {item['id']}")
            self.turns = _turns(item, raw=True)
            self.count += 1
        return next(self.turns)


def shadow(item, count, version):
    """Score each veto against the unchanged original visible history."""
    pilot = StreamPilot(None, version=version)
    messages = item["interaction_log"]["inference_data"]
    events = []
    for index, reply in enumerate(item["result"][:count], 1):
        pilot.request(messages[: 2 * index])
        action = json.loads(reply)
        reason = pilot.block_reason(action)
        if reason:
            events.append(
                {
                    "turn": index,
                    "task": action["id"],
                    "tool": action["func_name"],
                    "reason": reason,
                }
            )
    return events


def run(label, delay, out, *, version=POLICY_VERSION, audit=None):
    folders = sources(label, delay)
    original, records, inputs = {}, [], []
    for folder in folders:
        settings, rows, totals = _load(folder, delay, require_trace=True)
        if settings["policy"] != label or "policy_version" in settings:
            raise ValueError("expected baseline or prompt-only pilot")
        original.update(rows)
        records.extend(history(folder))
        inputs.append(totals["summary_canonical_sha256"])
    tasks = load_tasks(SOURCE, DATA.read_bytes(), len(records))
    ids = [q["id"] for q in tasks]
    if ids != list(original) or ids != [r["id"] for r in records]:
        raise ValueError("task order drift")
    config = read(folders[0] / "config.json")
    # Deliberately offline. Mode selects the model-facing adapter, whose sole
    # input is Frozen. No model or network client is created by this script.
    config.update(
        offline=True, task_ids=ids, policy="streampilot", policy_version=version
    )
    frozen = Frozen(records)
    with TemporaryDirectory() as tmp:
        folder = Path(tmp)
        config["runner"].update(
            input_path=str(DATA.resolve()), save_path_dir=tmp, task_nums=len(tasks)
        )
        write(folder / "config.json", config)
        with (
            (folder / "upstream.log").open("x") as log,
            redirect_stdout(log),
            redirect_stderr(log),
        ):
            try:
                report = execute(SOURCE, folder, tasks, "model", frozen)
            except Exception:
                print(
                    (folder / "upstream.log").read_text()[-1200:], file=sys.__stderr__
                )
                raise
        effective = history(folder)
        # Inspect scored prefixes before the temporary raw histories disappear.
        observations = audit(folder, report["tasks"]) if audit else None
    if frozen.count != len(records):
        raise ValueError("missing task")
    interventions, reasons, decisions = [], Counter(), Counter()
    gained, lost = [], []
    shadow_reasons, post_completion = Counter(), []
    for item, after, row in zip(records, effective, report["tasks"], strict=True):
        verify_policy(after, "streampilot", version=version)
        key = item["id"]
        before = original[key]
        original_events = shadow(item, before["calls"], version)
        for event in original_events:
            shadow_reasons[event["reason"]] += 1
            if event["reason"] in ("completed_task", "final_pending"):
                post_completion.append({"id": key, **event})
        if original_events and original_events[0]["turn"] > row["turns"]:
            raise ValueError("missing original proposal")
        if row["turns"] > before["turns"] or any(
            row[k] > before[k] for k in ("input_tokens", "output_tokens", "calls")
        ):
            raise ValueError("proposal budget exceeded")
        if before["acc_final"] < row["acc_final"]:
            gained.append(key)
        elif before["acc_final"] > row["acc_final"]:
            lost.append(key)
        events = []
        if [t["response"] for t in _turns(after, raw=True)] != item["result"][
            : row["turns"]
        ] or row["turns"] > before["turns"]:
            raise ValueError("unrecorded model proposal or budget overrun")
        for index, turn in enumerate(after["interaction_log"]["streampilot"], 1):
            guard = turn.get("guard")
            proposal = item["result"][index - 1]
            if guard:
                if guard["proposal"] != proposal:
                    raise ValueError("vetoed text differs from frozen proposal")
                reasons[guard["reason"]] += 1
                decisions[guard["decision"]] += 1
                action = json.loads(proposal)
                events.append(
                    {
                        "turn": index,
                        "task": action["id"],
                        "tool": action["func_name"],
                        "reason": guard["reason"],
                        "decision": guard["decision"],
                    }
                )

        if bool(events) != bool(original_events) or (
            events and events[0]["turn"] != original_events[0]["turn"]
        ):
            raise ValueError(f"first veto drift {key}")
        if events:
            interventions.append(
                {
                    "id": key,
                    "before": before["acc_final"],
                    "after": row["acc_final"],
                    "turns_before": before["turns"],
                    "turns_after": row["turns"],
                    "calls_before": before["calls"],
                    "calls_after": row["calls"],
                    "subtasks_before": before["subtasks_passed"],
                    "subtasks_after": row["subtasks_passed"],
                    "events": events,
                }
            )
        elif any(
            row[k] != before[k]
            for k in ("acc_final", "subtasks_passed", "calls", "stop")
        ):
            raise ValueError(f"unchanged trajectory produced a different outcome {key}")
    result = {
        "offline": True,
        "source": config["source"],
        "policy_version": version,
        "recorded_policy": label,
        "delay": delay,
        "tasks": len(records),
        "input_summaries_sha256": digest(inputs),
        "original_replies_sha256": digest([item["result"] for item in records]),
        "passed_before": sum(r["acc_final"] for r in original.values()),
        "passed_after": report["passed"],
        "subtasks_before": sum(r["subtasks_passed"] for r in original.values()),
        "subtasks_after": report["subtasks_passed"],
        "calls_before": sum(r["calls"] for r in original.values()),
        "calls_after": sum(r["calls"] for r in report["tasks"]),
        "turns_before": sum(r["turns"] for r in original.values()),
        "turns_after": sum(r["turns"] for r in report["tasks"]),
        "shadow_reasons": dict(shadow_reasons),
        "shadow_other_actions_after_completion": post_completion,
        "intervened": len(interventions),
        "reasons": dict(reasons),
        "decisions": dict(decisions),
        "gained": gained,
        "lost": lost,
        "changes": interventions,
    }
    print(
        label,
        delay,
        {
            k: v
            for k, v in result.items()
            if k
            in (
                "tasks",
                "passed_before",
                "passed_after",
                "subtasks_before",
                "subtasks_after",
                "intervened",
                "reasons",
                "decisions",
                "lost",
            )
        },
        flush=True,
    )
    write(out / f"{label}-{delay}.json", result)
    return observations


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument(
        "--version", type=int, choices=(2, POLICY_VERSION), default=POLICY_VERSION
    )
    args = parser.parse_args()
    verify_source("asynctool", SOURCE)
    args.out.mkdir(mode=0o700, parents=True, exist_ok=False)
    for label in ("streampilot", "baseline"):
        for delay in (1, 0):
            run(label, delay, args.out, version=args.version)


if __name__ == "__main__":
    os.umask(0o077)
    main()
