"""Freeze and collect paired handoff trials. Only --live contacts a model."""

import argparse
import asyncio
import gzip
import json
import os
from concurrent.futures import ProcessPoolExecutor
from contextlib import nullcontext
from dataclasses import asdict
from functools import partial
from itertools import batched
from pathlib import Path

from architecture import SLOTS
from architecture_plan import DEFAULT, cohort, design, selected
from eryx_evidence import server_info
from protocol_e1 import trial
from protocol_handoff import HINT, assignment
from stream_benchmark import LIMITS, TIMEOUT, inputs
from stream_trial import ROOT, calculate, checksum, seal, sources, tool_rng
from vllm_sample import get, sample

from streampilot.agent.local import chat_text, options
from streampilot.providers.streaming import QWEN4

REPORT = Path("reports/handoff")
CONTRACTS = Path("reports/protocol-e1/ordered/contracts.json")
WIDTH = 16
REPEATS = (1, 2)


def disjoint(pilot, population):
    used = {t for c in pilot["cases"].values() for t in c["tasks"]}
    return [
        b["case"]
        for b in population["blocks"]
        if used.isdisjoint(population["cases"][b["case"]]["tasks"])
    ]


def prepare(suite):
    files = [
        Path("eval") / f"{name}.py"
        for name in (
            "handoff_study",
            "protocol_handoff",
            "protocol_e1",
            "architecture",
            "architecture_plan",
            "architecture_trial",
            "stream_audit",
            "vllm_sample",
            "eryx_evidence",
        )
    ]
    files.append(REPORT / "plan.md")
    if suite == "transfer":
        problems, tasks = inputs(ROOT / "asynctool")
        population = cohort(problems)
        e1, e2 = (design(population, stage) for stage in ("e1", "e2"))
        for plan in (e1, e2):
            path = DEFAULT / (plan["stage"] + ".json")
            seal(path, plan)
            files.append(path)
        files.append(CONTRACTS)
        names = disjoint(e1, e2)
        if len(set(names)) != 74:
            raise ValueError("unexpected transfer cohort")
        definitions = {k: population[k] for k in names}
        tasks = selected({"cases": definitions}, tasks)
        problems = [p for p in problems if p.name in definitions]
        synthetic = {}
    else:
        from handoff_cases import suite as new_cases

        files.append(Path("eval/handoff_cases.py"))
        synthetic = {case.problem.name: case for case in new_cases()}
        names = list(synthetic)
        if len(names) != 48:
            raise ValueError("unexpected synthetic cohort")
        problems = [case.problem for case in synthetic.values()]
        definitions = {key: asdict(c) for key, c in synthetic.items()}
        tasks = []
    blocks = [{"case": n} for n in names]
    rotations = {}
    for repeat in REPEATS:
        jobs, cases = assignment(problems, blocks, repeat)
        rotations[str(repeat)] = jobs
    manifest = {
        "suite": suite,
        "model": QWEN4,
        "protocol": "JSONL",
        "policy": "C",
        "hint": HINT,
        "limits": asdict(LIMITS),
        "deadline_s": TIMEOUT,
        "generation": options(),
        "width": WIDTH,
        "tool_rng": tool_rng(),
        "definitions": definitions,
        "rotations": rotations,
        "sources": sources() | {str(p): checksum(p) for p in files},
    }
    return manifest, cases, tasks, synthetic


def idle_server():
    header = {
        "model": json.loads(get("/v1/models")),
        "version": json.loads(get("/version")),
    }
    info = server_info(header)
    point = sample()
    if info["model"] != QWEN4 or info["context"] != 65536:
        raise ValueError("unexpected model or context")
    if point["num_requests_running"] or point["num_requests_waiting"]:
        raise ValueError("service in use")
    return info


async def record(root, manifest, cases, synthetic):
    server = idle_server()
    seal(root / "server.json", server, create=True)
    send = partial(
        chat_text, base_url="http://127.0.0.1:18086/v1", context_tokens=65536
    )
    with nullcontext() if synthetic else ProcessPoolExecutor(SLOTS) as pool:
        if pool:
            list(pool.map(abs, range(SLOTS)))

        async def run(wave, key, arm):
            async def compute(*args):
                if synthetic:
                    return synthetic[key[0]].calculate(*args)
                return await asyncio.get_running_loop().run_in_executor(
                    pool, calculate, *args
                )

            row = await trial(cases[key], arm, send, compute)
            return {"wave": wave, **row}

        for repeat, jobs in manifest["rotations"].items():
            with gzip.open(
                root / f"rep{repeat}.jsonl.gz", "xt", encoding="utf8"
            ) as out:
                for wave in (0, 1):
                    for batch in batched((j for j in jobs if j[0] == wave), WIDTH):
                        rows = await asyncio.gather(*(run(*job) for job in batch))
                        for row in rows:
                            print(
                                json.dumps(row, ensure_ascii=False, allow_nan=False),
                                file=out,
                            )
                        out.flush()
                        print(
                            f"rep {repeat} wave {wave} recorded {len(rows)}", flush=True
                        )
    if idle_server() != server:
        raise ValueError("changed service")


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--freeze", action="store_true")
    mode.add_argument("--live", action="store_true", help="use local vLLM port 18086")
    parser.add_argument("--suite", choices=("transfer", "novel"), required=True)
    parser.add_argument("--root", type=Path, required=True)
    args = parser.parse_args()
    if os.getenv("PYTHONHASHSEED") != "10":
        parser.error("set PYTHONHASHSEED=10")
    manifest, cases, _, synthetic = prepare(args.suite)
    if args.freeze:
        args.root.mkdir(parents=True, exist_ok=False)
    seal(args.root / "manifest.json", manifest, create=args.freeze)
    if args.live:
        asyncio.run(record(args.root, manifest, cases, synthetic))


if __name__ == "__main__":
    main()
