"""Run both receipt schedules on all 712 questions, preserving the original Pi collector."""

import argparse
import os
from pathlib import Path

import pi_asynctool as live


def initialize():
    plan = live.initialize(False)
    tasks, strata = live.draw(live.run.TASKS, len(live.run.TASKS), live.SEED)
    by_id = {name: i for i, name in enumerate(plan["task_ids"])}
    indices = [by_id[task["id"]] for task in tasks]
    if sorted(indices) != list(range(712)):
        raise ValueError("the full study requires each question exactly once")
    plan["sources"][Path(__file__).name] = live.run.checksum(Path(__file__))
    plan["strata"] = strata
    plan["assignments"] = [
        [i, live.run.ARMS[(j + 1 - d) % 2], d]
        for d in (1, 0)
        for j, i in enumerate(indices)
    ]
    return plan


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--live", action="store_true")
    mode.add_argument("--replay", action="store_true")
    args = parser.parse_args()
    folder = args.folder.resolve()
    plan = initialize()
    manifest = folder / "plan.json"
    if args.replay or manifest.exists():
        if live.run.read(manifest) != plan:
            raise ValueError("plan changed")
    else:
        (folder / "sessions").mkdir(parents=True)
        live.run.write(manifest, plan)
    rows = live.schedule(folder, plan, args.replay)
    dest = folder / "outcomes.jsonl"
    content = b"".join(live.native.encode(row) + b"\n" for row in rows)
    if args.replay:
        if dest.read_bytes() != content:
            raise ValueError("replay changed outcomes")
    else:
        dest.write_bytes(content)


if __name__ == "__main__":
    main()
