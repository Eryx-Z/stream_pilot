"""Offline comparison of executor capabilities, public schemas, and wire reference inputs."""

import gzip
import inspect
import json
from collections import Counter
from itertools import product
from pathlib import Path

from architecture_controls import reference_line
from architecture_plan import DEFAULT
from jsonschema import Draft202012Validator as Schema
from stream_benchmark import catalog, inputs
from stream_trial import ROOT, checksum

from streampilot.agent import ToolCall
from streampilot.agent.protocol import _parse
from streampilot.asynctool.agent import reference_steps


def normalize(node):
    """Use JSON Schema for diagnostics only. Normalize two catalog conventions."""
    if not isinstance(node, dict):
        return node
    node = {k: normalize(v) for k, v in node.items()}
    if node.get("type") == "int":
        node["type"] = "integer"
    if node.get("nullable") and "type" in node:
        v = node["type"]
        node["type"] = (v if isinstance(v, list) else [v]) + ["null"]
    return node


def check(public, tasks):
    from constants.executer_config import EXECUTER_CONFIG_MAPPING

    families = {family for p in public for family in p.domains.values()}
    classes = {
        family: EXECUTER_CONFIG_MAPPING[family].executer_handler([], {}).class_instance
        for family in sorted(families)
    }
    available = {
        family: dict(inspect.getmembers(instance, inspect.ismethod))
        for family, instance in classes.items()
    }
    pairs = Counter()
    issues = []
    total = 0
    for p, t in zip(public, tasks, strict=True):
        tools = catalog(p, None)
        assert p.name == t["id"]
        for name, tool in tools.items():
            schema = tool.parameters["properties"]
            for key, family in p.domains.items():
                known = name in available[family]
                assert (key in schema["task_id"]["enum"]) == known
                assert (
                    tool.authorize(None, ToolCall(name, {"task_id": key, "params": {}}))
                    == known
                )
                pairs["allowed" if known else "unsupported"] += 1
                if known and not schema["params"]["properties"]:
                    assert not inspect.signature(available[family][name]).parameters
                    assert not tool.authorize(None, ToolCall(name, {"task_id": key}))
                    pairs["no_parameters"] += 1
        for item in t["raw_data"]:
            for i, ref in enumerate(reference_steps(item), 1):
                total += 1
                call = _parse(reference_line(ref))
                tool = tools[call.name]
                assert tool.authorize(None, call)
                declared = normalize(tool.parameters["properties"]["params"])
                Schema.check_schema(declared)
                errors = list(Schema(declared).iter_errors(call.arguments["params"]))
                if errors:
                    issues.append(
                        {
                            "case": p.name,
                            "task": item["id"],
                            "step": i,
                            "tool": call.name,
                            "conflicts": sorted(
                                {
                                    (
                                        err.path[0],
                                        str(err.validator_value),
                                        type(err.instance).__name__,
                                    )
                                    for err in errors
                                }
                            ),
                        }
                    )
    return {
        "cases": len(tasks),
        "calls": total,
        "pairs": pairs,
        "conflicting_calls": len(issues),
        "conflicting_cases": len({r["case"] for r in issues}),
        "conflicting_subtasks": len({(r["case"], r["task"]) for r in issues}),
        "issues": issues,
    }


def probe(public, names):
    """Cross-check public zero-argument proposals without executing them."""
    path = Path(__file__).with_name("schema.jsonl.gz")
    cases = {
        p.name: p
        for p in public
        if p.name in names and any(not d["parameters"] for d in p.docs)
    }
    expected = set(product(cases, ("Message", "Finish"), range(6), ("base", "schema")))
    result = {key: Counter() for key in ("base", "schema")}
    with gzip.open(path) as stream:
        for row in map(json.loads, stream):
            expected.remove((row["name"], row["arm"], row["index"], row["kind"]))
            assert "error" not in row
            stats = result[row["kind"]]
            stats["replies"] += 1
            tools = catalog(cases[row["name"]], None)
            proposals = [p for p in row["proposals"] if p["zero"]]
            for wire, p in zip(row["wire"], proposals, strict=True):
                assert wire["name"] == p["name"]
                tool = tools[wire["name"]]
                assert not tool.parameters["properties"]["params"]["properties"]
                call = ToolCall(wire["name"], wire["args"])
                assert tool.authorize(None, call) is p["ok"]
                stats["calls"] += 1
                if not p["ok"]:
                    assert "params" not in call.arguments
                    assert tool.authorize(
                        None, ToolCall(call.name, {**call.arguments, "params": {}})
                    )
                    stats["missing_params"] += 1
    assert not expected
    return {"sha256": checksum(path), **result}


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("run without -O")
    public, tasks = inputs(ROOT / "asynctool")
    names = json.loads((DEFAULT / "e1.json").read_bytes())["cases"]
    dev = check(
        [p for p in public if p.name in names], [q for q in tasks if q["id"] in names]
    )
    full = check(public, tasks)
    print(
        json.dumps(
            {"e1": dev, "all": full, "zero_argument_probe": probe(public, names)},
            ensure_ascii=False,
            indent=2,
        )
    )
