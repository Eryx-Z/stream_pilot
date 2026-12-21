"""Post-hoc E1 check for fixed reference arguments after random tool responses.

No live inference, case removal, changes to the scheduler or revised grades.
"""

import argparse
import gzip
import json
from collections import defaultdict
from pathlib import Path

from architecture_plan import DEFAULT, selected
from stream_audit import legacy_read_seed, seed_exposure
from stream_benchmark import inputs
from stream_score import upstream
from stream_trial import ROOT, checksum, seal, single_draw

from streampilot.asynctool.agent import reference_steps
from streampilot.asynctool.policy import _invocation


def forwarded(row, key, index, first, value, following):
    """Require the matching receipt to be visible before the next call's turn."""
    events = row["trace"]["events"]
    starts = [e["source"] for e in events if e["kind"] == "tool.started"]
    calls = [
        (source, r)
        for source, r in zip(starts, row["calls"], strict=True)
        if r["task"] == key
    ]
    if len(calls) <= index + 1:
        return False
    source, initial = calls[index]
    after, second = calls[index + 1]
    if (
        initial["text"] != first
        or initial.get("value") != value
        or second["text"] != following
    ):
        return False
    seq = {(e["kind"], e["source"]): e["seq"] for e in events}
    return (
        seq["tool.completed", source]
        < seq["inference.started", after.partition(".")[0]]
    )


def calls(steps):
    return [(k, _invocation(s)) for k, items in steps.items() for s in items]


def probe(root):
    public, tasks = inputs(ROOT / "asynctool")
    tasks = selected(json.loads((DEFAULT / "e1.json").read_bytes()), tasks)
    cases = {p.name: p for p in public}
    exposed = seed_exposure([cases[t["id"]] for t in tasks], tasks, legacy=True)
    rows = defaultdict(list)
    for label in ("g0", "g200"):
        with gzip.open(root / label / "trials.jsonl.gz") as traces:
            for row in map(json.loads, traces):
                rows[row["case"]].append((label, row))
    if set(rows) != {t["id"] for t in tasks} or any(
        len(v) != 16 for v in rows.values()
    ):
        raise ValueError("incomplete E1 rounds")

    reference, changed = [], []
    checks = []
    for task in tasks:
        name = task["id"]
        case = cases[name]
        steps = {s["id"]: reference_steps(s) for s in task["raw_data"]}
        reference.append(calls(steps))
        if len(exposed.get(name, [])) > 1:
            raise ValueError("single-step E1 probe cannot combine substitutions")
        for event in exposed.get(name, []):
            key, i = event["task"], event["step"] - 1
            first = _invocation(steps[key][i])
            following = steps[key][i + 1]
            seed = legacy_read_seed(case.name, key, i)
            value = single_draw(case.domains[key], first, seed)
            control = single_draw(case.domains[key], first, 42)
            params = following["params"]
            fields = [k for k, v in params.items() if str(v) == control != value]
            record = {
                **event,
                "case": name,
                "trial_seed": seed,
                "trial_value": value,
                "seed42_value": control,
                "next_reference_params": params,
                "matching_reference_fields": fields,
            }
            checks.append(record)
            # Leave non-string values alone. No guessing how to parse tool text.
            if len(fields) != 1 or not isinstance(params[fields[0]], str):
                continue
            alternative = {**following, "params": {**params, fields[0]: value}}
            steps[key][i + 1] = alternative
            indices = {"g0": [], "g200": []}
            for label, row in rows[name]:
                if forwarded(row, key, i, first, value, _invocation(alternative)):
                    indices[label].append(row["index"])
            record["forwarded_indices"] = indices
            record["forwarded_sessions"] = sum(map(len, indices.values()))
        changed.append(calls(steps))

    def misses(items):
        scores = upstream(tasks, items)["tasks"]
        return [s["id"] for s in scores if not s["acc_final"]]

    return {
        "comparison_sha256": checksum(root / "comparison.json"),
        "sensitive_steps": checks,
        "original_reference_misses": misses(reference),
        "single_string_substitution_misses": misses(changed),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("reports/eryx-mini"))
    parser.add_argument("--create", action="store_true")
    args = parser.parse_args()
    result = probe(args.root)
    seal(args.root / "seed-check.json", result, create=args.create)
    print(json.dumps(result, indent=2))
