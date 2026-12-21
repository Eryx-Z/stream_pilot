"""E1 integration check with reference responses only. Discard all synthetic records."""

import argparse
import asyncio
import json
import os
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory

from architecture import SLOTS
from architecture_controls import forward_receipt, reference_line
from architecture_plan import DEFAULT
from architecture_report import audit
from architecture_trial import collect, manifest
from stream_benchmark import LIMITS, action
from stream_trial import ROOT, calculate, inputs, seal

from streampilot.agent.protocol import _parse
from streampilot.asynctool.agent import reference_steps
from streampilot.asynctool.policy import _invocation


def reference_stream(steps, links=None):
    """Oracle for exercising the evaluation pipeline. Never used in live collection."""

    async def scripted(messages, *, counts, **kwargs):
        state = json.loads(messages[1]["content"])
        todo = steps[state["goal"]]
        done = defaultdict(list)
        for receipt in state["receipts"]:
            done[receipt["call"]["arguments"]["task_id"]].append(receipt)
        pending = {r["call"]["arguments"]["task_id"] for r in state["pending"]}
        ready = []
        for key, sequence in todo.items():
            n = len(done[key])
            if key in pending or n >= len(sequence):
                continue
            step = sequence[n]
            field = (links or {}).get((state["goal"], key, n))
            if field is not None:
                step = forward_receipt(step, field, done[key][-1]["value"])
            ready.append(step)
        # Protocol fixture counters have no relation to model usage.
        counts.update(input_tokens=100, output_tokens=50, total_tokens=150)
        for step in ready:
            yield reference_line(step)
            await asyncio.sleep(0)
        if not ready:
            yield (
                "\n"
                if pending
                else '{"type":"TEXT","text":"ALL COMPLETED"}\n{"type":"FINISH"}'
            )

    return scripted


def verify_scripted(row, grade, sequences):
    """After audit, check each reference chain and distinguish coverage from delivery."""
    expected = {
        key: [_invocation(action(_parse(reference_line(s)))) for s in chain]
        for key, chain in sequences.items()
    }
    observed = defaultdict(list)
    for call in row["calls"]:
        observed[call["task"]].append(call["text"])
    events = row["trace"]["events"]
    counts = Counter(e["kind"] for e in events)
    if (
        observed != expected
        or counts["tool.completed"] != len(row["calls"])
        or counts["tool.proposed"] != len(row["calls"])
    ):
        raise ValueError(f"{row['case']}: incomplete or changed reference calls")
    end = events[-1]
    if end["kind"] == "run.completed" and end["detail"] == "VERIFIED":
        return True
    # A nearly instant script can spend a request on each individual receipt.
    # Report this as a strict failure even when the scorer saw every call.
    if (
        row["names"]["policy"] == "D"
        and grade["pending_turns"] > 0
        and len(row["turns"]) == LIMITS.max_requests
        and end["kind"] == "run.blocked"
        and end["detail"] == "INFERENCE_LIMIT"
        and row["answer"] is None
    ):
        return False
    raise ValueError(f"{row['case']}: unexpected terminal {end['detail']}")


async def check(dest):
    public, tasks = inputs(ROOT / "asynctool")
    plan = manifest(public, "e1", "OFFLINE-REFERENCE-ONLY")
    cases = {job["case"] for job in plan["jobs"]}
    chains = {
        t["id"]: {s["id"]: reference_steps(s) for s in t["raw_data"]}
        for t in tasks
        if t["id"] in cases
    }
    steps = {t["question"]: chains[t["id"]] for t in tasks if t["id"] in cases}
    if len(steps) != len(cases):
        raise ValueError("ambiguous test input")
    control = json.loads((DEFAULT / "e1-receipts.json").read_bytes())
    goals = {p.name: p.goal for p in public}
    links = {
        (goals[item["case"]], item["task"], item["step"]): item["field"]
        for item in control["links"]
    }
    seal(dest / "manifest.json", plan, create=True)
    with ProcessPoolExecutor(max_workers=SLOTS) as pool:
        list(pool.map(abs, range(SLOTS)))

        async def compute(*args):
            return await asyncio.get_running_loop().run_in_executor(
                pool, calculate, *args
            )

        await collect(dest, plan, public, compute, reference_stream(steps, links))
    result = await audit(dest, create=True)
    reference = result["wire_control"]
    grades = json.loads((dest / "grades.json").read_bytes())
    strict = Counter()
    with (dest / "trials.jsonl").open("rb") as trials:
        for line, grade in zip(trials, grades, strict=True):
            row = json.loads(line)
            job = row["names"]
            case = job["case"]
            if bool(grade["acc_final"]) != (case not in reference["missed"]):
                raise ValueError(
                    f"{case}: unexpected difference from the JSONL reference"
                )
            if verify_scripted(row, grade, chains[case]):
                strict[job["profile"], job["policy"]] += int(grade["acc_final"])
            else:
                print(
                    job["profile"],
                    job["policy"],
                    case,
                    "strict failure: INFERENCE_LIMIT",
                )
    for profile, data in result["profiles"].items():
        for policy, group in data["policies"].items():
            if (
                group["cases"] != len(cases)
                or group["upstream"] != reference["passed"]
                or group["strict"] != strict[profile, policy]
            ):
                raise ValueError(f"{profile}/{policy}: reference score mismatch")
            print(
                profile,
                policy,
                "strict",
                group["strict"],
                "/",
                len(cases),
                group["terminal_counts"],
            )
    print(
        len(plan["jobs"]),
        "scripted sessions checked. Each group's upstream score matches the JSONL control",
        reference["passed"],
        "/",
        len(cases),
        f"with {len(links)} random receipts forwarded per group. No model or performance scores.",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    if os.getenv("PYTHONHASHSEED") != "10":
        parser.error("set PYTHONHASHSEED=10")
    with TemporaryDirectory(prefix="m6-reference-") as root:
        asyncio.run(check(Path(root)))


if __name__ == "__main__":
    main()
