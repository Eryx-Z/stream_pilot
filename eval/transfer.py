"""Small supplemental revision study, separate from the frozen §9 task bank."""

import argparse
import asyncio
import json
import random
from pathlib import Path

from streampilot.evaluation import cases, driver, manifest, oracle
from streampilot.evaluation._files import checksum, put
from streampilot.evaluation._intervention import Intervention
from streampilot.providers.live import local_provider

BANK = Path(__file__).with_name("transfer-v1.json")
SHA256 = "166baae50baa47df63152e465db9ce8522a9051c6b1478f2636782fd3b6e8cf5"
SEED = 20261218
POLICIES = ("patch_async", "full_async")
FIXTURE = "global-01.B"


def tasks():
    if checksum(BANK) != SHA256:
        raise ValueError("新指令集或断言的摘要不符")
    return json.loads(BANK.read_text(encoding="utf-8"))


async def run_one(folder, task, policy, planner):
    data = cases.fixture(FIXTURE)
    script = {
        "resource": task["resource"],
        "position": "B",
        "steps": [{"text": text} for text in task["messages"]],
    }
    # Neither a scripted proposal nor the evaluator's rows are sent to the planner.
    run = await driver.run_case(folder, data, script, policy=policy, planner=planner)
    run.update(policy=policy, timeout_s=180, repeat=1, seed=SEED)
    truth = {"revisions": task["revisions"]}
    case = cases.describe(FIXTURE)
    case["trigger"]["resource"] = task["resource"]
    score = oracle.evaluate(
        data, truth, run["observations"], run["artifacts"], controlled=True
    )
    run["score"] = score = Intervention(data, truth, case, script, run).supplement(
        score
    )
    run["artifacts"] = str(run["artifacts"].relative_to(folder))
    put(folder / "evidence.json", run)
    return {
        "status": run["state"]["status"],
        "first_failure": (score["first_failure"] or {}).get("code"),
        **{
            k: score[k]
            for k in (
                "triggered",
                "final_success",
                "strict_success",
                "invalid_publications",
                "wrong_reuse",
                "duplicate_effects",
            )
        },
    }


async def study(out: Path, provider):
    bank = tasks()
    rng = random.Random(SEED)
    assignments = [
        {"task": name, "policy": policy}
        for name in rng.sample(list(bank), len(bank))
        for policy in rng.sample(POLICIES, 2)
    ]
    out.mkdir(parents=True, exist_ok=False)
    put(
        out / "manifest.json",
        {
            "study": "transfer-v1",
            "fixture": FIXTURE,
            "data": cases.hashes(),
            "protocol_sha256": checksum(Path(__file__)),
            "tasks_sha256": SHA256,
            "provider": provider.profile,
            "seed": SEED,
            "code": manifest.code_identity(),
            "assignments": assignments,
        },
    )
    rows = []
    for entry in assignments:
        name, policy = entry["task"], entry["policy"]
        result = await run_one(
            out / name / policy, bank[name], policy, provider.factory()
        )
        rows.append({**entry, **result})
        print(
            name, policy, result["strict_success"], result["first_failure"], flush=True
        )
    put(out / "summary.json", rows)
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--local-qwen4", required=True, metavar="LOOPBACK_URL")
    args = parser.parse_args()
    provider = local_provider(qwen4=True, base_url=args.local_qwen4, parallel=6)
    asyncio.run(study(args.out, provider))
