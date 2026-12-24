"""H2 development sensitivity check. Same-state scripted plans, no model inference."""

import argparse
import asyncio
import json
import random
from fractions import Fraction
from pathlib import Path

from . import _files, cases, driver, manifest, trial
from ._measurements import Trace
from ._statistics import SEED, percentile

POLICIES = ("patch_async", "patch_batch")
# Delays are assigned to resources, never to the first or last task to finish.
LOADS = {
    "control": {"default": 0},
    "slow": {"default": 100},
    "tail": {"default": 20, "NVDA-25": 250, "INTC-25": 250},
}


class DelayedReads(driver.Barriers):
    def __init__(self, load, boundary, *, sleep=asyncio.sleep):
        super().__init__()
        self.delays = LOADS[load]
        self.boundary = boundary
        self.sleep = sleep
        self.reads = []

    async def __call__(self, event, fields):
        await super().__call__(event, fields)
        if event == "tool.sent" and fields["through_rev"] > self.boundary:
            resource = fields["resource"]
            delay = self.delays.get(resource, self.delays["default"])
            self.reads.append((resource, delay))
            if delay:
                await self.sleep(delay / 1000)


def matched(pair):
    a, b = pair["runs"]
    return bool(a["graphs"]) and all(a[k] == b[k] for k in ("graphs", "reads", "kind"))


def _stats(values):
    if not values:
        return None
    ordered = sorted(values)
    return {
        label: round(float(percentile(ordered, q)) / 1e6, 3)
        for label, q in (("p50_ms", Fraction(1, 2)), ("p95_ms", Fraction(19, 20)))
    }


def summary(pairs):
    comparable = [p for p in pairs if matched(p)]
    reads = [p["runs"][0]["reads"] for p in comparable]
    result = {
        "planned_pairs": len(pairs),
        "matched_pairs": len(comparable),
        "with_new_reads": sum(bool(r) for r in reads),
        "with_multiple_reads": sum(len(r) >= 2 for r in reads),
        "with_tail": sum(any(delay == 250 for _, delay in r) for r in reads),
        "strict_success": {
            policy: sum(
                r["strict"] for p in pairs for r in p["runs"] if r["policy"] == policy
            )
            for policy in POLICIES
        },
    }
    for name, metric, kind in (
        ("recovery", "recovery", "change"),
        ("withdrawal", "recovery", "withdrawal"),
        ("publication", "publication", None),
    ):
        key = metric + "_ns"
        group = [p for p in comparable if kind is None or p["runs"][0]["kind"] == kind]
        # Trace independently certifies the first action and the first correct
        # publication. A later failure must not erase an earlier observation.
        rows = [
            {r["policy"]: r[key] for r in p["runs"]}
            for p in group
            if all(r[key] is not None for r in p["runs"])
        ]
        result[name] = {
            "eligible": len(group),
            "paired": len(rows),
            **{pol: _stats([r[pol] for r in rows]) for pol in POLICIES},
            "async_minus_batch": _stats(
                [r["patch_async"] - r["patch_batch"] for r in rows]
            ),
        }
    return result


async def measure(root: Path, repeats: int, *, keys=None):
    if repeats < 1:
        raise ValueError("重复次数须为正整数")
    if keys is None:
        keys = [row["case_id"] for row in cases.cases("dev")]
    rng = random.Random(SEED)
    schedule = [
        (key, rep, load)
        for key in keys
        for rep in range(1, repeats + 1)
        for load in LOADS
    ]
    rng.shuffle(schedule)
    assignments = [
        {"case_id": k, "repeat": r, "load": load, "order": rng.sample(POLICIES, 2)}
        for k, r, load in schedule
    ]
    root.mkdir(parents=True)
    _files.put(
        root / "manifest.json",
        {
            "mode": "same_state",
            "provider": "fixture-replay",
            "seed": SEED,
            "delays_ms": LOADS,
            "data": cases.hashes(),
            "code": manifest.code_identity(),
            "assignments": assignments,
        },
    )
    pairs = []
    for row in assignments:
        key, rep = row["case_id"], row["repeat"]
        folder = root / row["load"] / key / str(rep)
        prefix = await trial.prepare(folder / "prefix", key, repeat=rep)
        runs = []
        for policy in row["order"]:
            hook = DelayedReads(
                row["load"], cases.describe(key)["trigger"]["through_rev"]
            )
            result = await trial.run(
                folder / policy,
                key,
                policy=policy,
                repeat=rep,
                mode="same_state",
                prefix=prefix,
                barriers=hook,
            )
            last = Trace(key, result, "same_state").interventions()[-1]
            runs.append(
                {
                    "policy": policy,
                    "strict": result["score"]["strict_success"],
                    "graphs": [
                        e["graph_hash"]
                        for e in result["events"]
                        if e["type"] == "plan.installed"
                    ],
                    "reads": sorted(hook.reads),
                    "kind": last["kind"],
                    "status": last["status"],
                    "recovery_ns": last["recovery_ns"],
                    "publication_ns": last["publication_ns"],
                    "first_failure": result["score"]["first_failure"],
                }
            )
        pair = {**row, "prefix": prefix["digest"], "runs": runs}
        _files.put(folder / "pair.json", pair)
        pairs.append(pair)
    report = {load: summary([p for p in pairs if p["load"] == load]) for load in LOADS}
    _files.put(root / "summary.json", report)
    return {"pairs": pairs, "summary": report}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    try:
        result = asyncio.run(measure(args.out, args.repeats))
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(result["summary"], indent=2))


if __name__ == "__main__":
    main()
