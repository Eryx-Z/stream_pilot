"""Offline-only reference and empty-trace checks through both native serialization and scoring."""

import argparse
import json
import multiprocessing
from itertools import zip_longest
from pathlib import Path
from unittest.mock import patch

import asynctool_native_run as run

from streampilot.asynctool.agent import DONE, reference_steps


def check(i, delay, positive):
    steps = [reference_steps(s) for s in run.TASKS[i]["raw_data"]]
    actions = (
        [s for group in zip_longest(*steps) for s in group if s] if positive else []
    )
    actions.append(DONE)
    pos = 0

    def fake(payload):
        nonlocal pos
        msg = json.loads(payload)
        action = actions[pos]
        pos += 1
        if action == DONE:
            fn = "finish"
            args = DONE
        else:
            fn = action["func_name"]
            args = dict(task_id=action["id"], **action["params"])
        if fn not in {t["function"]["name"] for t in msg["tools"]}:
            raise ValueError("unavailable tool")
        call = {
            "type": "function",
            "id": f"offline-{pos}",
            "function": {"name": fn, "arguments": json.dumps(args, ensure_ascii=False)},
        }
        return {
            "model": run.native.QWEN4,
            "choices": [
                {
                    "message": {
                        "role": "assistant",
                        "content": None,
                        "tool_calls": [call],
                    },
                    "finish_reason": "tool_calls",
                }
            ],
            "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
        }

    with patch.object(run.native, "request", fake):
        row = run.evaluate(i, "baseline", delay)["row"]
    if pos != len(actions) or not row["finish"] or row["calls"] != pos - 1:
        raise ValueError(row)
    return row


def control(job):
    i, delay, positive = job
    return check(i, delay, positive)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheel", type=Path, required=True)
    args = parser.parse_args()
    run.initialize(args.wheel)
    report = []
    with multiprocessing.get_context("fork").Pool(6) as pool:
        for delay in (1, 0):
            for positive in (True, False):
                rows = pool.map(
                    control,
                    [(i, delay, positive) for i in range(len(run.TASKS))],
                    chunksize=2,
                )
                result = {
                    "delay": delay,
                    "positive": positive,
                    "n": len(rows),
                    "passed": sum(r["acc_final"] for r in rows),
                    "subtasks_passed": sum(r["subtasks_passed"] for r in rows),
                    "unexpected": [
                        r["id"] for r in rows if bool(r["acc_final"]) != positive
                    ],
                }
                print(result, flush=True)
                report.append(result)
    if run.read(Path(__file__).with_name("controls.json")) != {
        "offline": True,
        "runs": report,
    }:
        raise ValueError("offline controls differ from published counts")


if __name__ == "__main__":
    main()
