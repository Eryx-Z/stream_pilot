"""Freeze or verify the four-policy assignment without opening a model connection."""

import argparse
import json
from collections import defaultdict
from dataclasses import asdict
from hashlib import sha256
from pathlib import Path
from random import Random

from architecture import POLICIES, SLOTS
from stream_benchmark import LIMITS, SEED, TIMEOUT, inputs
from stream_score import controls
from stream_trial import ROOT, checksum, seal

from streampilot.agent.local import options
from streampilot.benchmarks import SOURCES
from streampilot.providers.streaming import QWEN4

DEFAULT = Path("reports/m6")
STAGES = ("e1", "e2")
PROFILES = ("native", "skew")
# One copy of each policy in each position and each possible ordered neighbor pair.
ORDERS = ("ABDC", "BCAD", "CDBA", "DACB")
STRATA = {(2, False): 50, (2, True): 20, (3, False): 100, (3, True): 10}
PILOT = {(2, False): 6, (2, True): 2, (3, False): 11, (3, True): 1}


def cohort(public):
    return {
        p.name: {
            "tasks": sorted(p.domains),
            "mixed": len(set(p.domains.values())) > 1,
            "public_sha256": sha256(
                json.dumps(asdict(p), ensure_ascii=False, sort_keys=True).encode()
            ).hexdigest(),
        }
        for p in public
    }


def design(population, stage):
    if stage not in STAGES:
        raise ValueError("unknown stage")
    strata = defaultdict(list)
    for name, info in sorted(population.items()):
        tasks = info["tasks"]
        if not tasks or tasks != sorted(set(tasks)):
            raise ValueError("invalid task IDs")
        strata[len(tasks), info["mixed"]].append(name)
    if {k: len(v) for k, v in strata.items()} != STRATA:
        raise ValueError("unexpected calculation cohort")
    rng = Random(f"architecture/{SEED}/{stage}")
    blocks = []
    for key, names in sorted(strata.items()):
        rng.shuffle(names)
        if stage == "e1":
            names = names[: PILOT[key]]
        # Carry the offset across strata to keep global balance exact.
        indices = list(range(len(blocks), len(blocks) + len(names)))
        order = {}
        for label in (*PROFILES, "profile"):
            order[label] = rng.sample(indices, len(indices))
        for i, name in enumerate(names):
            first = order["profile"][i] % 2
            slow = Random(f"slow/{SEED}/{name}").choice(population[name]["tasks"])
            blocks.append(
                {
                    "case": name,
                    "slow": slow,
                    "first": PROFILES[first],
                    **{p: ORDERS[order[p][i] % 4] for p in PROFILES},
                }
            )
    rng.shuffle(blocks)
    _, revision, _, digest = SOURCES["asynctool"]
    return {
        "version": 1,
        "track": "asynctool-calculation-architecture",
        "official": False,
        "stage": stage,
        "source": revision,
        "input_sha256": digest,
        "filter_func": True,
        "model": QWEN4,
        "generation": options(),
        "python_hash_seed": 10,
        "limits": asdict(LIMITS),
        "deadline_s": TIMEOUT,
        "slots": {p: 1 if p == "A" else SLOTS for p in POLICIES},
        "seed": SEED,
        "skew_ms": {"slow": 1200, "other": 100},
        "primary": {"profile": "skew", "baseline": "B", "policy": "D"},
        "cases": {b["case"]: population[b["case"]] for b in blocks},
        "blocks": blocks,
    }


def assignments(plan):
    jobs = []
    for block in plan["blocks"]:
        name = block["case"]
        for profile in PROFILES if block["first"] == PROFILES[0] else PROFILES[::-1]:
            delays = {
                k: plan["skew_ms"]["slow" if k == block["slow"] else "other"]
                if profile == "skew"
                else 0
                for k in plan["cases"][name]["tasks"]
            }
            for policy in block[profile]:
                jobs.append(
                    {
                        "case": name,
                        "profile": profile,
                        "policy": policy,
                        "arm": "buffered" if policy in ("A", "B") else "stream",
                        "delay_ms": delays,
                    }
                )
    return jobs


def selected(plan, items):
    """Retain upstream input order for grading, independent of assignment order."""
    return [t for t in items if t["id"] in plan["cases"]]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--freeze", type=Path, help="create plans and score controls")
    mode.add_argument("--verify", type=Path, help="regenerate schedules offline")
    parser.add_argument(
        "--full", action="store_true", help="recheck the pinned upstream"
    )
    args = parser.parse_args(argv)
    root = args.freeze or args.verify or DEFAULT
    if args.freeze:
        root.mkdir(parents=True, exist_ok=True)
    if args.freeze or args.full:
        public, tasks = inputs(ROOT / "asynctool")
        population = cohort(public)
    else:
        population = json.loads((root / "e2.json").read_bytes())["cases"]
    for stage in STAGES:
        path = root / f"{stage}.json"
        plan = design(population, stage)
        seal(path, plan, create=bool(args.freeze))
        print(
            stage,
            len(plan["cases"]),
            "cases",
            len(assignments(plan)),
            "sessions",
            checksum(path),
            flush=True,
        )
        if args.freeze or args.full:
            from architecture_controls import checked_receipts, wire_control

            items = selected(plan, tasks)
            seal(
                root / f"{stage}-controls.json",
                controls(items),
                create=bool(args.freeze),
            )
            wire = wire_control(items)
            seal(root / f"{stage}-wire.json", wire, create=bool(args.freeze))
            receipts = checked_receipts(public, items, wire)
            seal(root / f"{stage}-receipts.json", receipts, create=bool(args.freeze))
            print(
                stage,
                len(receipts["links"]),
                "direct random receipts verified,",
                len(receipts["unlinked"]),
                "without a unique next field",
                flush=True,
            )


if __name__ == "__main__":
    main()
