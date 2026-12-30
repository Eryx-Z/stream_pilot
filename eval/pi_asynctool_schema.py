"""Check AsyncTool reference calls or recorded Pi decisions with Pi's native validator.

Run from the repository root with the prepared AsyncTool environment:

    npm --prefix integrations/pi ci --ignore-scripts
    npm --prefix eval/pi run setup
    PYTHONPATH=src:packages/benchmarks/src runs/benchmarks/asynctool/.venv/bin/python \
        -B eval/pi_asynctool_schema.py > /tmp/pi-asynctool-schema.json

Add --turns turns.jsonl.gz to compare Pi-decoded calls with recorded dispatches.
Dispatch includes finish and calls later blocked by the guard. Rejection counts
cover single, known, untruncated calls that fail schema validation. The tape
does not contain raw model bytes, parser errors or call IDs.

Only task IDs and counts are published. A rejected reference says nothing
about whether a different call sequence could solve the same task.
"""

import argparse
import gzip
import json
import os
import subprocess
import sys
from collections import Counter
from pathlib import Path

from asynctool_native import functions
from streampilot_benchmarks.asynctool.__main__ import load_tasks
from streampilot_benchmarks.asynctool.agent import reference_steps
from streampilot_benchmarks.benchmarks import ROOT, SOURCES, verify_source

PI = Path(__file__).resolve().parent / "pi"


def fixture(task, get_func_content):
    parts = task["raw_data"]
    docs = [
        doc
        for part in parts
        for cls in part["involved_classes"]
        for doc in get_func_content(part["ground_truth"], cls, func_filter=True)
    ]
    tools = functions(docs, [part["id"] for part in parts])
    actions = [step for part in parts for step in reference_steps(part)]
    if {t["function"]["name"] for t in tools[:-1]} != {
        step["func_name"] for step in actions
    }:
        raise ValueError("Reference tools differ from the filtered catalog")
    return {
        "tools": [tool["function"] for tool in tools],
        "calls": [
            {
                "type": "toolCall",
                "id": str(i),
                "name": step["func_name"],
                "arguments": {"task_id": step["id"], **step["params"]},
            }
            for i, step in enumerate(actions)
        ],
    }


def validate(cases):
    # Keep all arguments in the local pipe. Pi never executes the tools.
    return json.loads(
        subprocess.check_output(
            ["node", "asynctool-schema.ts"],
            cwd=PI,
            input=json.dumps(cases, allow_nan=False).encode(),
        )
    )


def audit_turns(cases, path):
    jobs, groups = [], []
    with gzip.open(path) as tape:
        for line, ((index, arm, delay), turns) in enumerate(map(json.loads, tape), 1):
            if (
                type(index) is not int
                or not 0 <= index < len(cases)
                or arm not in ("baseline", "streampilot")
                or type(delay) is not int
                or delay not in (0, 1)
                or not isinstance(turns, list)
                or not turns
            ):
                raise ValueError(f"Invalid Pi session on line {line}")
            groups.append((str(delay), arm))
            jobs.append({**cases[index], "turns": turns})
    if not jobs:
        raise ValueError("Empty Pi tape")
    summary = {}
    for (delay, arm), counts in zip(groups, validate(jobs), strict=True):
        summary.setdefault(delay, {}).setdefault(arm, Counter()).update(counts)
    return summary


def audit(turns=None):
    source = (ROOT / "asynctool").resolve()
    revision = verify_source("asynctool", source)
    _, _, artifact, checksum = SOURCES["asynctool"]
    tasks = load_tasks(source, (source / artifact).read_bytes(), None)
    if len(tasks) != 712:
        raise ValueError("Expected the complete 712-task population")

    os.environ["PYTHON_DOTENV_DISABLED"] = "1"
    sys.path.insert(0, str(source / "AsyncTool"))
    from runner import get_func_content

    cases = [fixture(task, get_func_content) for task in tasks]
    if turns is not None:
        return audit_turns(cases, turns)
    counts = validate(cases)
    rows = []
    for i, (task, case, count) in enumerate(zip(tasks, cases, counts, strict=True)):
        calls = len(case["calls"])
        rejected, coerced = count["rejected"], count["coerced"]
        if (
            count["calls"] != calls
            or any(type(n) is not int or n < 0 for n in (rejected, coerced))
            or rejected + coerced > calls
        ):
            raise ValueError(f"Invalid Pi validation counts at index {i}")
        rows.append(
            {
                "index": i,
                "id": task["id"],
                "calls": calls,
                "rejected": rejected,
                "coerced": coerced,
            }
        )

    package = PI / "node_modules/@earendil-works/pi-ai/package.json"
    return {
        "source": revision,
        "data_sha256": checksum,
        "pi_ai_version": json.loads(package.read_bytes())["version"],
        "tasks": len(rows),
        "calls": sum(r["calls"] for r in rows),
        "rejected": sum(r["rejected"] for r in rows),
        "coerced": sum(r["coerced"] for r in rows),
        "tasks_with_rejections": sum(r["rejected"] > 0 for r in rows),
        "tasks_with_coercions": sum(r["coerced"] > 0 for r in rows),
        "tasks_unchanged": sum(r["rejected"] == r["coerced"] == 0 for r in rows),
        "rows": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--turns", type=Path, help="audit a gzip JSONL Pi decision tape"
    )
    print(json.dumps(audit(parser.parse_args().turns), indent=2))
