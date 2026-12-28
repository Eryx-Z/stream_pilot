"""Pack only Pi decisions, or rescore them in a clean AsyncTool process per session."""

import argparse
import gzip
import json
import multiprocessing
from pathlib import Path

import pi_asynctool as live
from pi_asynctool_report import parse


def replay(job):
    row, turns = job
    model = live.Pi(None, {"row": row, "turns": turns}, row["arm"])
    data = live.evaluate(row["index"], row["arm"], row["delay"], model)
    if data["row"] != row or data["turns"] != turns:
        raise ValueError(f"replay changed {row['id']} / {row['arm']} / {row['delay']}")


def key(row):
    return [row["index"], row["arm"], row["delay"]]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument(
        "--pack-from", type=Path, help="directory with the original session files"
    )
    args = parser.parse_args()
    folder = args.folder
    if live.initialize(False) != live.run.read(folder / "plan.json"):
        raise ValueError("sample, source code or model settings changed")
    parse(folder)  # Check coverage, pair order and arm labels first.
    rows = list(map(json.loads, (folder / "outcomes.jsonl").read_bytes().splitlines()))
    path = folder / "turns.jsonl.gz"
    if args.pack_from:
        with path.open("xb") as f, gzip.GzipFile(fileobj=f, mode="wb", mtime=0) as tape:
            for row in rows:
                data = live.run.load(
                    args.pack_from / "sessions" / live.run.filename(*key(row))
                )
                if data["row"] != row:
                    raise ValueError("checkpoint and published result differ")
                tape.write(live.native.encode([key(row), data["turns"]]) + b"\n")

    jobs = []
    with gzip.open(path) as tape:
        for row, (labels, turns) in zip(rows, map(json.loads, tape), strict=True):
            if key(row) != labels:
                raise ValueError("misaligned tape")
            jobs.append((row, turns))

    with multiprocessing.get_context("fork").Pool(8, maxtasksperchild=1) as pool:
        pool.map(replay, jobs, chunksize=1)
    print(
        f"Replayed {len(jobs)} sessions and {sum(r['turns'] for r in rows)} decisions"
    )


if __name__ == "__main__":
    main()
