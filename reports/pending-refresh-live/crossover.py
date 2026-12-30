"""Secondary, interleaved timing check. Kept out of both 320-session runs."""

import argparse
import asyncio
import json
import subprocess
import sys
from importlib.util import find_spec
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parent
BASE = ROOT.parent / "adaptive-live"
sys.path[:0] = [str(ROOT), str(BASE)]
from design import CASES, SYMBOLS


def order():
    for index, symbol in enumerate(SYMBOLS):
        for arm in ("new", "old") if index % 2 else ("old", "new"):
            yield arm, symbol


async def one(arm, symbol, url):
    import rerun

    if arm == "new":
        rerun.prepare(Path("snapshot"))
    else:
        meta = json.loads((BASE / "environment.json").read_text())
        assert all(find_spec(name) is None for name in meta["absent"])
        assert rerun.app.check_package() == "OK"
        assert rerun.digests(rerun.app.FILES) == meta["sources_sha256"]
    case = next(c for c in CASES if c.scenario == "chain-early")
    run = await rerun.collect.run(url, symbol, case, "immediate")
    print(
        json.dumps({"protocol": arm, **run}, ensure_ascii=False, separators=(",", ":"))
    )


def record(path, url):
    # prepare.sh creates two independent source trees. Start a fresh interpreter
    # per session, before timing begins, to prevent sharing modules or bindings.
    with path.open("x") as f:
        for arm, symbol in order():
            python = sys.executable if arm == "new" else "old/.venv/bin/python"
            command = [python, "-I", __file__, "--one", arm, symbol, "--url", url]
            line = subprocess.check_output(command, text=True)
            run = json.loads(line)
            print(line, end="", file=f, flush=True)
            print(arm, symbol, run["reason"], run["wall_ms"], flush=True)


def report(path):
    from analyze import measure

    rows = {}
    prompts = {}
    samples = list(map(json.loads, path.read_text().splitlines()))
    for (arm, symbol), run in zip(order(), samples, strict=True):
        assert (run["protocol"], run["symbol"]) == (arm, symbol)
        assert run["scenario"] == "chain-early" and run["mode"] == "immediate"
        assert run["partial_reads"] and run["coalesce_ms"] == 0
        row = measure(run)
        prompts_key = (
            run["model"],
            run["requests"][0]["prompt_sha256"],
            row.get("ref"),
            row.get("ticket"),
        )
        assert prompts.setdefault(symbol, prompts_key) == prompts_key
        rows[arm, symbol] = row
    for arm in ("old", "new"):
        group = [rows[arm, symbol] for symbol in SYMBOLS]
        print(
            arm,
            {
                k: sum(r.get(k, 0) for r in group)
                for k in (
                    "ok",
                    "chain_ready",
                    "chain_call",
                    "chain_wait",
                    "chain_failed",
                    "d_before_b",
                    "requests",
                    "tokens",
                    "waits",
                )
            },
        )
    pairs = [(rows["old", s], rows["new", s]) for s in SYMBOLS]
    valid = [(a, b) for a, b in pairs if a["ok"] and b["ok"]]
    if valid:
        savings = [a["wall_ms"] - b["wall_ms"] for a, b in valid]
        print(
            "Both passed",
            len(valid),
            "faster",
            sum(t > 0 for t in savings),
            "median ms saved",
            round(median(savings), 3),
            "extra tokens",
            sum(b["tokens"] - a["tokens"] for a, b in valid),
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", help="record new sessions instead of offline analysis")
    parser.add_argument("--one", nargs=2, help=argparse.SUPPRESS)
    args = parser.parse_args()
    path = ROOT / "crossover.jsonl"
    if args.one and args.url:
        asyncio.run(one(*args.one, args.url))
    elif args.url:
        record(path, args.url)
    else:
        report(path)
