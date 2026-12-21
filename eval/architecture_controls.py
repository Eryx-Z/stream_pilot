"""Offline positive control through the production JSONL boundary and stock scorer."""

import ast
import json
from functools import cache

from stream_benchmark import TOOL_SEED, action
from stream_score import upstream
from stream_trial import calculate, single_draw, tool_rng

from streampilot.agent.protocol import _parse
from streampilot.asynctool.agent import reference_steps
from streampilot.asynctool.policy import _invocation


def forward_receipt(step, field, text):
    """Offline fixture only. The upstream handlers serialize scalars and lists with str."""
    params = step["params"]
    expected = params[field]
    value = text if isinstance(expected, str) else ast.literal_eval(text)
    if type(value) is not type(expected) or str(value) != text:
        raise ValueError("receipt type or representation changed")
    return {**step, "params": {**params, field: value}}


def reference_line(step):
    line = json.dumps(
        {
            "type": "TOOL_CALL",
            "name": step["func_name"],
            "arguments": {"task_id": step["id"], "params": step["params"]},
        },
        ensure_ascii=False,
        allow_nan=False,
    )
    if len(line) > 8192:
        raise ValueError("oversized reference line")
    return line + "\n"


def receipt_control(
    public, tasks, *, run=calculate, probe=single_draw, scorer=upstream
):
    """Check direct handoffs independently of model outputs or live collection."""
    from stream_audit import legacy_read_seed, seed_exposure

    cases = {p.name: p for p in public}
    raw = cache(probe)
    exposed = seed_exposure([cases[t["id"]] for t in tasks], tasks, raw)
    links, unlinked, calls, wire, ordered = [], [], [], [], []
    for task in tasks:
        name = task["id"]
        chains = {s["id"]: reference_steps(s) for s in task["raw_data"]}
        for event in exposed.get(name, []):
            key, pos = event["task"], event["step"] - 1
            steps = chains[key]
            following = steps[pos + 1]
            family = cases[name].domains[key]
            args = family, _invocation(steps[pos])
            # Select the field from independent, single-draw upstream probes.
            # A broken collection policy must never make a check disappear.
            samples = (raw(*args, seed) for seed in range(42, 50))
            sample = next((v for v in samples if v != "None"), None)
            params = following["params"]
            fields = [k for k, v in params.items() if str(v) == sample]
            location = {"case": name, **event}
            if len(fields) != 1:
                unlinked.append(location)
                continue
            (field,) = fields
            invocation = _invocation(action(_parse(reference_line(steps[pos]))))
            value = run(family, invocation, TOOL_SEED)
            if value != str(params[field]):
                raise ValueError(f"receipt mismatch at {location}, field {field}")
            steps[pos + 1] = forward_receipt(following, field, value)
            links.append(
                {
                    **location,
                    "field": field,
                    "type": type(params[field]).__name__,
                    "redrawn": raw(*args, TOOL_SEED) != value,
                    "legacy_match": raw(*args, legacy_read_seed(name, key, pos))
                    == value,
                }
            )
        steps = [s for chain in chains.values() for s in chain]
        calls.append([(s["id"], _invocation(s)) for s in steps])
        proposals = [_parse(reference_line(s)) for s in steps]
        wire.append(_invocations(proposals, legacy=True))
        ordered.append(_invocations(proposals, legacy=False))
    return {
        "tool_rng": tool_rng(),
        "sensitive_cases": len(exposed),
        "links": links,
        "unlinked": unlinked,
        "reference": _counts(scorer(tasks, calls)),
        "wire": _counts(scorer(tasks, wire)),
        "without_nested_sort": _counts(scorer(tasks, ordered)),
    }


def _invocations(proposals, *, legacy):
    items = (action(p, legacy=legacy) for p in proposals)
    return [(item["id"], _invocation(item)) for item in items]


def checked_receipts(public, tasks, wire):
    """Verify both profiles before comparing the original frozen receipt file."""
    data = receipt_control(public, tasks)
    ordered = data.pop("without_nested_sort")
    if (
        data["reference"]["passed"] != len(tasks)
        or any(wire[k] != v for k, v in data["wire"].items())
        or ordered != wire["without_nested_sort"]
    ):
        raise ValueError("forwarding receipts changed reference scores")
    return data


def wire_control(tasks, *, scorer=upstream):
    """Reproduce the archived sorted arm and the current payload-preserving arm."""
    calls, unsorted, changed, nested_order = [], [], [], []
    for task in tasks:
        items, baseline = [], []
        for sub in task["raw_data"]:
            for i, step in enumerate(reference_steps(sub), 1):
                proposal = _parse(reference_line(step))
                restored = action(proposal, legacy=True)
                position = {"case": task["id"], "task": sub["id"], "step": i}
                if restored != step:
                    changed.append(position)
                current = action(proposal)
                if _invocation(restored) != _invocation(current):
                    nested_order.append(position)
                items.append((restored["id"], _invocation(restored)))
                baseline.append((current["id"], _invocation(current)))
        calls.append(items)
        unsorted.append(baseline)
    return {
        **_counts(scorer(tasks, calls)),
        "without_nested_sort": _counts(scorer(tasks, unsorted)),
        "changed": changed,
        "nested_order": nested_order,
    }


def _counts(result):
    return {
        **{
            k: result[k]
            for k in ("passed", "task_count", "subtasks_passed", "subtask_count")
        },
        "missed": [r["id"] for r in result["tasks"] if not r["acc_final"]],
    }
