"""Run the unchanged M6-load E1 with one active case on an existing server."""

import argparse
import asyncio
import os
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from architecture import SLOTS
from architecture_load import collect, tag, transport
from architecture_trial import manifest, measure
from stream_benchmark import inputs
from stream_trial import ROOT, calculate, checksum, seal


def main():
    cli = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    cli.add_argument("--live", action="store_true", required=True)
    cli.add_argument("--root", type=Path, required=True)
    cli.add_argument("--backend", required=True)
    cli.add_argument("--resume", action="store_true")
    args = cli.parse_args()
    if os.getenv("PYTHONHASHSEED") != "10" or not args.backend.strip():
        cli.error("set PYTHONHASHSEED=10 and supply a service description")
    backend = {
        "description": args.backend,
        "clients": 1,
        "partial_grace_ms": 200,
        "single_plan_sha256": checksum(Path(__file__).with_name("single-plan.md")),
        "single_runner_sha256": checksum(Path(__file__)),
    }
    public, _ = inputs(ROOT / "asynctool")
    cases = {case.name: case for case in public}
    plan = manifest(public, "e1", tag(backend))
    if not args.resume:
        args.root.mkdir(parents=True, exist_ok=False)
    path = args.root / "manifest.json"
    seal(args.root / "backend.json", backend, create=not args.resume)
    seal(path, plan, create=not args.resume)
    with ProcessPoolExecutor(max_workers=SLOTS) as pool:
        list(pool.map(abs, range(SLOTS)))

        async def compute(*values):
            return await asyncio.get_running_loop().run_in_executor(
                pool, calculate, *values
            )

        async def run(job):
            return await measure(
                cases[job["case"]],
                job,
                compute,
                transport,
                partial_grace_s=backend["partial_grace_ms"] / 1000,
            )

        asyncio.run(
            collect(
                args.root,
                plan["jobs"],
                checksum(path),
                run,
                clients=backend["clients"],
                resume=args.resume,
            )
        )


if __name__ == "__main__":
    main()
