"""Post-hoc check of the remaining JSONL handoff misses. No change to scoring."""

import argparse
import gzip
import json
from collections import defaultdict
from pathlib import Path

from stream_benchmark import TOOL_SEED, action, inputs
from stream_trial import ROOT, calculate, seal

from streampilot.agent import ToolCall
from streampilot.asynctool.agent import reference_steps
from streampilot.asynctool.policy import _invocation

HERE = Path(__file__).parent


def misses(row, task, conflicts):
    # Use the pinned scorer's parser and subsequence test. Top-level keyword
    # order is immaterial, but a tuple, an array and a string are different.
    from eval.utils import transform_func_to_json
    from eval.utils_check import check_execute_result

    events = row["trace"]["events"]
    order = {(e["source"], e["kind"]): e["seq"] for e in events}
    starts = (e["source"] for e in events if e["kind"] == "tool.started")
    reads = defaultdict(list)
    for key, entry in zip(starts, row["calls"], strict=True):
        call = action(ToolCall(**entry["call"]))
        reads[call["id"]].append((_invocation(call), entry["value"], key))

    for sub in task["raw_data"]:
        calls = reads[sub["id"]]
        ref = transform_func_to_json(sub["ground_truth"])
        got = transform_func_to_json([text for text, _, _ in calls])
        check = check_execute_result(ref, got)
        if check["valid"]:
            continue
        i = check["matched_count"]
        if (
            not 0 < i == len(ref) - 1
            or len(got) != len(calls)
            or [r["func_name"] for r in ref] != [r["func_name"] for r in got]
            or ref[:i] != got[:i]
        ):
            raise ValueError("not a single final-step argument difference")
        expected, actual = ref[i]["params"], got[i]["params"]
        (field,) = (
            k
            for k in expected.keys() | actual.keys()
            if k not in actual or k not in expected or actual[k] != expected[k]
        )
        _, prior, source = calls[i - 1]
        _, observed, last = calls[i]
        inference = last.partition(".")[0]
        value = expected[field]
        reference = _invocation(reference_steps(sub)[i])
        reply = calculate(sub["involved_classes"][0], reference, TOOL_SEED)
        location = (task["id"], sub["id"], i + 1, field)
        yield {
            "case": task["id"],
            "task": sub["id"],
            "step": i + 1,
            "field": field,
            "prior": source,
            "current": last,
            "prior_visible": order[source, "tool.completed"]
            < order[inference, "inference.started"],
            "type_conflict": location in conflicts,
            "matches_prior": prior
            in (str(value), json.dumps(value, ensure_ascii=False)),
            "same_reply": observed == reply,
        }


def audit(folder, tasks, conflicts):
    jobs = json.loads((folder / "manifest.json").read_bytes())["jobs"]
    scores = json.loads((folder / "scores.json").read_bytes())["scores"]["hint"]
    result = []
    with gzip.open(folder / "sessions.jsonl.gz") as stream:
        for row, (wave, (case, condition), arm) in zip(
            map(json.loads, stream), jobs, strict=True
        ):
            if (row["case"], row["wave"], row["arm"]) != (case, wave, arm):
                raise ValueError("wrong handoff assignment")
            if condition == "hint":
                task = tasks[case]
                differences = list(misses(row, task, conflicts))
                if scores[case]["subtasks"] + len(differences) != len(task["raw_data"]):
                    raise ValueError("subtask mismatch")
                result.extend(differences)
    return sorted(result, key=lambda r: (r["case"], r["task"]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--create", action="store_true")
    args = parser.parse_args()
    _, tasks = inputs(ROOT / "asynctool")
    indexed = {t["id"]: t for t in tasks}
    issues = json.loads((HERE / "contracts.json").read_bytes())["e1"]["issues"]
    conflicts = {
        (item["case"], item["task"], item["step"], field)
        for item in issues
        for field, _, _ in item["conflicts"]
    }
    data = {name: audit(HERE / name, indexed, conflicts) for name in ("hint1", "hint2")}
    seal(HERE / "misses.json", data, create=args.create)
    print("Verified JSONL subtask differences", {k: len(v) for k, v in data.items()})
