"""Run archived proposals through explicit two-read contracts. No model or regrading."""

import asyncio
import gzip
import json
from collections import Counter, defaultdict
from dataclasses import asdict, replace
from pathlib import Path

from handoff_cases import suite
from protocol_e1 import INSTRUCTIONS
from stream_benchmark import LIMITS, TOOL_SEED, action, catalog
from stream_trial import checksum
from streampilot_benchmarks.asynctool.policy import _invocation

from streampilot.agent import dump_trace, replay_trace
from streampilot.agent.protocol import freeze
from streampilot.providers.streaming import valid_usage
from streampilot.reads import Step, guarded_agent, json_result

ROOT = Path(__file__).resolve().parents[1] / "reports/handoff/novel"


def build_agent(problem, model, read, *, direct, references=False, encoded_array=False):
    """The fixture declares both reads, their single required fields and the dependency."""
    tools = {}
    for name, tool in catalog(problem, read).items():
        params = tool.parameters["properties"]["params"]
        params.update(required=list(params["properties"]), additionalProperties=False)
        tools[name] = replace(
            tool, parameters={**tool.parameters, "additionalProperties": False}
        )

    lookup, preview = problem.docs
    if encoded_array:
        tools[lookup["name"]] = json_result(tools[lookup["name"]], expected="array")
    (field,) = preview["parameters"]
    scope = {"task_id": problem.name}
    return guarded_agent(
        model,
        tools,
        references=references,
        steps={
            "lookup": Step(lookup["name"], scope),
            "preview": Step(
                preview["name"],
                scope,
                after="lookup",
                into=("params", field) if direct else None,
            ),
        },
        verify=lambda turn, text: text == "ALL COMPLETED",
        instructions=INSTRUCTIONS,
        limits=LIMITS,
    )


async def replay(case, row):
    """Preserve proposals by inference, including refusals. Do not synthesize repairs."""
    events = replay_trace(json.dumps(row["trace"]))
    started = (e.source for e in events if e.kind == "tool.started")
    calls = {k: v["call"] for k, v in zip(started, row["calls"], strict=True)}
    calls.update(row["denied"])
    proposals = defaultdict(list)
    for e in events:
        if e.kind == "tool.proposed":
            proposals[e.source.partition(".")[0]].append(calls.pop(e.source))
    if calls:
        raise ValueError("unmatched read")
    remaining = iter(e.source for e in events if e.kind == "inference.started")
    feedback = {}

    async def model(messages):
        for entry in map(json.loads, messages[1]["content"].split("\n")):
            if "receipt" in entry and "argument_error" in entry["receipt"]:
                receipt = entry["receipt"]
                feedback[receipt["call_id"]] = receipt["argument_error"]
        source = next(remaining)
        if proposals[source]:
            for call in proposals[source]:
                yield json.dumps({"type": "TOOL_CALL", **call}) + "\n"
        elif events[-1].detail == "INFERENCE_FAILED":
            raise RuntimeError("recorded inference failure")
        elif row["exact"] is True:
            yield '{"type":"TEXT","text":"ALL COMPLETED"}\n{"type":"FINISH"}'

    async def read(call):
        value = case.calculate(case.kind, _invocation(action(call)), TOOL_SEED)
        # The archived model saw read results with recursively sorted object keys.
        return json.loads(freeze(value, sort_keys=True))

    agent = build_agent(case.problem, model, read, direct=not case.transform)
    result = await agent.start(case.problem.goal).result()
    replay_trace(dump_trace(result))
    if next(remaining, None) is not None or feedback.keys() != row["denied"].keys():
        raise ValueError("unexpected retry or missing feedback")
    return result, feedback


def check_recovery(case, original, feedback, record):
    """Check the separate live continuation, including the unchanged failed prefix."""
    receipts = record["receipts"]
    last = receipts[-1]
    preview = case.problem.docs[1]
    (field,) = preview["parameters"]
    expected = {
        "name": preview["name"],
        "arguments": {"task_id": case.problem.name, "params": {field: case.expected}},
    }
    if (
        freeze(receipts[:2]) != freeze(original[:2])
        or len(receipts) < 3
        or any(r["error"] != "DENIED" for r in receipts[1:-1])
        or last["error"] is not None
        or freeze(last["call"]) != freeze(expected)
        or last["value"] != "processed"
        or record["reason"] != "VERIFIED"
        or len(record["requests"]) != len(receipts) - 1
        or not all(valid_usage(u) for u in record["requests"])
        or record["initial_error_by_request"]
        != [feedback["m2.t1"]] * len(record["requests"])
        or record["first_retry_correct"] is not (len(receipts) == 3)
    ):
        raise ValueError("inconsistent recovery record")
    return len(receipts) - 2


async def audit():
    cases = {c.problem.name: c for c in suite()}
    manifest = json.loads((ROOT / "manifest.json").read_bytes())
    repairs = iter(
        map(json.loads, (ROOT.parent / "recovery.jsonl").read_bytes().splitlines())
    )
    counts = Counter()
    for repeat in (1, 2):
        path = ROOT / f"rep{repeat}.jsonl.gz"
        grades = json.loads((ROOT / f"rep{repeat}.json").read_bytes())
        if checksum(path) != grades["sessions_sha256"]:
            raise ValueError("changed archive")
        with gzip.open(path) as stream:
            jobs = manifest["rotations"][str(repeat)]
            for row, (wave, (name, arm), _) in zip(
                map(json.loads, stream), jobs, strict=True
            ):
                if (row["case"], row["wave"]) != (name, wave):
                    raise ValueError("wrong assignment")
                case = cases[name]
                result, feedback = await replay(case, row)
                counts[result.reason] += 1
                counts["field_errors"] += len(feedback)
                if feedback:
                    counts["original_recoveries"] += result.reason == "VERIFIED"
                    record = next(repairs)
                    if (record["repeat"], record["case"], record["arm"]) != (
                        repeat,
                        name,
                        arm,
                    ):
                        raise ValueError("wrong recovery assignment")
                    attempts = check_recovery(
                        case, [asdict(r) for r in result.receipts], feedback, record
                    )
                    counts[f"live_recovery_attempt_{attempts}"] += 1
                if result.reason == "FINISH_REJECTED":
                    print("Missing required step", repeat, row["wave"], row["case"])
                if len(row["calls"]) == 2 and result.reason != "VERIFIED":
                    raise ValueError("unexpected rejection of a complete chain")
    if next(repairs, None) is not None:
        raise ValueError("unexpected recovery record")
    return counts


if __name__ == "__main__":
    print(json.dumps(asyncio.run(audit()), sort_keys=True))
