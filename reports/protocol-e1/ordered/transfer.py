"""Apply the same handoff comparison to the two native protocol variants."""

import argparse
import asyncio
import os
from pathlib import Path

from architecture_plan import DEFAULT, cohort, design, selected
from protocol_handoff import HINT, assignment, collect, grade
from stream_benchmark import inputs
from stream_trial import ROOT, checksum, seal, sources, tool_rng

from streampilot.providers.streaming import loopback

ARMS = ("Message", "Finish")


def pairs(public, plan, arm):
    jobs, cases = assignment(public, plan["blocks"], ARMS.index(arm) + 1)
    return [(w, k, arm) for w, k, _ in jobs], cases


async def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--live", metavar="LOOPBACK_URL")
    mode.add_argument("--verify", action="store_true")
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--arm", choices=ARMS, required=True)
    args = parser.parse_args()
    if os.getenv("PYTHONHASHSEED") != "10":
        parser.error("set PYTHONHASHSEED=10")
    public, tasks = inputs(ROOT / "asynctool")
    plan = design(cohort(public), "e1")
    seal(DEFAULT / "e1.json", plan)
    jobs, cases = pairs(public, plan, args.arm)
    files = [
        Path("eval") / f"{name}.py"
        for name in (
            "protocol_handoff",
            "protocol_e1",
            "architecture",
            "architecture_plan",
            "architecture_trial",
            "stream_audit",
        )
    ]
    manifest = {
        "plan_sha256": checksum(DEFAULT / "e1.json"),
        "tool_rng": tool_rng(),
        "jobs": jobs,
        "hint": HINT,
        "arm": args.arm,
        "sources": sources() | {str(p): checksum(p) for p in files},
        "transfer_sha256": checksum(Path(__file__)),
    }
    live = args.live is not None
    path = args.root / "sessions.jsonl.gz"
    if live:
        url = loopback(args.live)
        args.root.mkdir(parents=True, exist_ok=False)
    seal(args.root / "manifest.json", manifest, create=live)
    if live:
        await collect(path, jobs, cases, url)
    scores = await grade(path, cases, jobs, selected(plan, tasks))
    seal(args.root / "scores.json", scores, create=live)


if __name__ == "__main__":
    asyncio.run(main())
