"""Controlled Pi replay with real repository reads, searches, regression checks and edits."""

import argparse
import ast
import json
import random
import subprocess
from itertools import permutations
from pathlib import Path
from time import sleep

ROOT = Path("reports/pi-adaptive")
TARGETS = {
    "runtime": "test_t07_empty_eos_never_polls",
    "session": "test_session_scope_joins_stream_when_consumer_exits_early",
    "adapters": "test_native_read_preface_is_private_and_does_not_delay_dispatch",
    "responses": "test_replayed_call_id_dispatches_once_and_distinct_calls_remain_distinct",
    "monitor": "test_model_failure_never_promotes_a_rule_alarm",
    "progress": "test_suppression_still_consumes_budget",
}
SCENARIOS = ("search", "brief", "file", "bundle", "revise")


def schedule():
    rng = random.Random(20261224)
    plans = []
    subjects = [{"module": k, "target": v} for k, v in TARGETS.items()]
    for scenario in SCENARIOS:
        orders = list(permutations("ABC"))
        rng.shuffle(orders)
        for i, subject in enumerate(subjects):
            job = {"scenario": scenario, "subject": subject}
            if scenario == "revise":
                job["previous"] = subjects[i - 1]
            plans.append((job, orders[i]))
    rng.shuffle(plans)
    for job, arms in plans:
        for arm in arms:
            yield {**job, "arm": arm}


def expected(job):
    subject = job["subject"]
    path = Path("tests") / f"test_agent_{subject['module']}.py"
    (line,) = [
        n.lineno
        for n in ast.parse(path.read_bytes()).body
        if getattr(n, "name", "") == subject["target"]
    ]
    status = "FOUND" if job["scenario"] == "search" else "PASS"
    return f"{status},{line}"


def exchange(child, job):
    print(json.dumps(job), file=child.stdin, flush=True)
    reply = child.stdout.readline()
    if not reply:
        raise RuntimeError(f"Pi exited during {job}")
    return json.loads(reply)


def collect(root, smoke):
    from prefill_probe import boundary, config

    server = config(True)
    root.mkdir(parents=True, exist_ok=False)
    (root / "server.json").write_text(json.dumps(server, indent=2) + "\n")
    with subprocess.Popen(
        ["node", "integrations/pi/bench/adaptive.mjs"],
        text=True,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
    ) as child:
        try:
            first = next(schedule())
            samples = [
                exchange(child, {"calibrate": True, "subject": first["subject"]})
                for _ in range(3)
            ]
            (root / "calibration.json").write_text(json.dumps(samples, indent=2) + "\n")
            print(samples)
            plan = list(schedule())
            if smoke:
                plan = [
                    next(
                        j
                        for j in plan
                        if j["arm"] == a
                        and j["scenario"] == s
                        and j["subject"]["module"] == "runtime"
                    )
                    for s, a in [("revise", "B"), ("bundle", "C"), ("search", "A")]
                ]
            with (root / "trials.jsonl").open("x") as f:
                for i, job in enumerate(plan, 1):
                    before = boundary()
                    result = exchange(child, job)
                    sleep(0.05)
                    after = boundary()
                    delta = {
                        k: round(after[k] - before[k], 6)
                        for k in after
                        if k not in ("t", "kv_cache_usage_perc")
                    }
                    row = {
                        **job,
                        **result,
                        "requests_before": before["requests"],
                        "delta": delta,
                        "expected": expected(job),
                    }
                    print(json.dumps(row), file=f, flush=True)
                    final = row["final"]
                    print(
                        i,
                        job["scenario"],
                        job["subject"]["module"],
                        job["arm"],
                        round(row["ms"]),
                        final["formal"],
                        "warm" in final,
                        delta["requests"],
                    )
        finally:
            child.stdin.close()
        if child.wait():
            raise RuntimeError("Pi exited with an error")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true", required=True)
    parser.add_argument("--out", type=Path, default=ROOT)
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    collect(args.out, args.smoke)
