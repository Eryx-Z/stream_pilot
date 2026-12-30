"""Run three interleaved arms on a public SWE-bench Verified manifest."""

import argparse
import asyncio
import json
import os
import subprocess
from datetime import UTC, datetime
from pathlib import Path

from streampilot import VllmChat

from streampilot_benchmarks._json import digest, encode

from .agent import (
    INSTRUCTIONS,
    MAX_REPAIRS,
    MAX_REQUESTS,
    MAX_TOOLS,
    MODES,
    REMINDER,
    TIMEOUT,
    read_options,
    solve,
)
from .dataset import load_sample
from .workspace import Workspace

ORDERS = ("ABC", "BCA", "CAB", "CBA", "BAC", "ACB")


def plan(rows):
    for i, row in enumerate(rows):
        for mode in ORDERS[i % len(ORDERS)]:
            yield row, mode


def save(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(data)
    tmp.replace(path)


def export(rows, directory):
    predictions = []
    for row, mode in plan(rows):
        path = directory / f"{row['instance_id']}.{mode}.json"
        if path.exists():
            result = json.loads(path.read_text())
            if (result["instance_id"], result["mode"]) != (row["instance_id"], mode):
                raise ValueError(f"attempt does not match {path}")
            predictions.append(
                encode(
                    {
                        "instance_id": row["instance_id"],
                        "model_name_or_path": mode,
                        "model_patch": result["model_patch"],
                    }
                )
            )
    save(directory.parent / "predictions.jsonl", "".join(p + "\n" for p in predictions))


async def run(rows, out, url, only, *, adaptive_wake=False):
    attempts = out / "attempts"
    attempts.mkdir(parents=True, exist_ok=True)
    spec = encode(
        {
            "manifest": digest(rows),
            "model": VllmChat(url).model,
            "orders": ORDERS,
            "instructions": INSTRUCTIONS,
            "reminder": REMINDER,
            "repairs": MAX_REPAIRS,
            "sources": {
                name: digest(Path(__file__).with_name(name).read_text())
                for name in ("agent.py", "workspace.py")
            },
            "arms": {m: read_options(m, adaptive_wake) for m in MODES}
            if adaptive_wake
            else MODES,
            "requests": MAX_REQUESTS,
            "tools": MAX_TOOLS,
            "timeout": TIMEOUT,
        }
    )
    manifest = out / "config.json"
    if manifest.exists():
        if manifest.read_text() != spec:
            raise ValueError("configuration changed, use a fresh output directory")
    else:
        with manifest.open("x") as f:
            f.write(spec)
    export(rows, attempts)
    for row, mode in plan(rows):
        key = row["instance_id"]
        if only and key not in only:
            continue
        file = attempts / f"{key}.{mode}.json"
        if file.exists():
            continue
        print(datetime.now(UTC).isoformat(), key, mode, "starting", flush=True)
        with Workspace(row["image"]) as workspace:
            for prev in attempts.glob(f"{key}.*.json"):
                if json.loads(prev.read_text())["image_id"] != workspace.image_id:
                    raise ValueError(f"image changed for {key}")
            chat = VllmChat(url)
            started = datetime.now(UTC).isoformat()
            result = await solve(
                workspace,
                row["problem_statement"],
                mode,
                chat,
                adaptive_wake=adaptive_wake,
            )
            result.update(
                instance_id=key,
                base_commit=row["base_commit"],
                image_id=workspace.image_id,
                started=started,
            )
        save(file, encode(result) + "\n")
        export(rows, attempts)
        requests = [r for s in result["sessions"] for r in s["requests"]]
        print(
            key,
            mode,
            result["reason"],
            result["wall_ms"],
            len(requests),
            "requests",
            len(result["model_patch"]),
            "patch chars",
            flush=True,
        )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sample", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--url", default="http://127.0.0.1:18088/v1")
    parser.add_argument(
        "--adaptive-wake",
        action="store_true",
        help="Use adaptive_wake for C instead of its fixed 20 ms window",
    )
    parser.add_argument(
        "--pull",
        action="store_true",
        help="Pull the official container images before inference",
    )
    parser.add_argument(
        "--only", nargs="+", help="Run just these instances without changing arm order"
    )
    args = parser.parse_args(argv)
    os.umask(0o077)
    rows = load_sample(args.sample)
    if args.only and set(args.only) - {r["instance_id"] for r in rows}:
        parser.error("unknown instance")
    if args.pull:
        for row in rows:
            if not args.only or row["instance_id"] in args.only:
                subprocess.run(["docker", "pull", row["image"]], check=True)
    asyncio.run(
        run(rows, args.out, args.url, args.only, adaptive_wake=args.adaptive_wake)
    )


if __name__ == "__main__":
    main()
