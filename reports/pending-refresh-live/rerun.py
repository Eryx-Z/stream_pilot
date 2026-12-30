"""Use the new installed SDK to inspect the *same* wheel data as the old run."""

import argparse
import asyncio
import hashlib
import inspect
import json
import platform
import sys
from importlib.metadata import Distribution
from importlib.util import find_spec
from pathlib import Path

import streampilot

ROOT = Path(__file__).resolve().parent
BASE = ROOT.parent / "adaptive-live"
sys.path.insert(0, str(BASE))
import collect
import run as app


def digests(files):
    return {str(p): hashlib.sha256(p.read_binary()).hexdigest() for p in files}


def prepare(snapshot):
    """Only the tool implementations read snapshot files. Never import from them."""
    old = json.loads((BASE / "environment.json").read_text())
    absent = old["absent"]
    assert all(find_spec(name) is None for name in absent)
    assert app.check_package() == "OK"
    active = app.DIST
    sources = digests(app.FILES)
    scripts = {
        p.name: hashlib.sha256(p.read_bytes()).hexdigest()
        for p in (BASE / "collect.py", BASE / "design.py", Path(app.__file__))
    }
    assert scripts == old["scripts_sha256"]
    (data,) = Distribution.discover(name="streampilot", path=[str(snapshot.resolve())])
    assert active.locate_file("") != data.locate_file("")
    assert active.version == data.version == old["sdk"]
    files = [
        f
        for f in data.files
        if str(f).startswith("streampilot/") and f.suffix == ".py" and f.hash
    ]
    inspected = digests(files)
    assert inspected == old["sources_sha256"]
    assert sources.keys() == inspected.keys()
    assert {k for k in sources if sources[k] != inspected[k]} == {
        "streampilot/agent/context.py",
        "streampilot/agent/jsonl.py",
        "streampilot/agent/native.py",
    }

    def source(symbol):
        path = Path(inspect.getsourcefile(getattr(streampilot, symbol)))
        rel = str(path.relative_to(active.locate_file("")))
        ident = hashlib.sha256(data.locate_file(rel).read_bytes() + symbol.encode())
        return {"path": rel, "ref": ident.hexdigest()[:8]}

    # The two original application modules share the same inspection target.
    # No changes to the SDK, model, tools' permissions, plan or scoring.
    app.DIST = collect.DIST = data
    app.FILES = collect.FILES = files
    app.source = collect.source = source
    assert app.check_package() == "OK"
    scripts["rerun.py"] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    return {
        "python": platform.python_version(),
        "sdk": active.version,
        "absent": absent,
        "scripts_sha256": scripts,
        "sources_sha256": sources,
        "inspection_sources_sha256": inspected,
    }


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:18088/v1")
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    metadata = prepare(args.snapshot)
    env = ROOT / "environment.json"
    if args.resume:
        assert json.loads(env.read_text()) == metadata
    else:
        with env.open("x") as f:
            print(json.dumps(metadata, indent=2), file=f)
    warmup = [("Agent", collect.CASES[0], "adaptive")]
    for name, jobs in (("warmup", warmup), ("sessions", list(collect.plan()))):
        path = ROOT / f"{name}.jsonl"
        done = []
        if args.resume and path.exists():
            done = list(map(json.loads, path.read_text().splitlines()))
            assert len(done) <= len(jobs)
            for row, (symbol, case, mode) in zip(done, jobs):
                assert row["symbol"] == symbol and row["mode"] == mode
                assert all(row[k] == v for k, v in case._asdict().items())
        with path.open("a" if args.resume else "x") as f:
            for n, job in enumerate(jobs[len(done) :], len(done) + 1):
                r = await collect.run(args.url, *job)
                print(
                    json.dumps(r, ensure_ascii=False, separators=(",", ":")),
                    file=f,
                    flush=True,
                )
                print(
                    name,
                    n,
                    r["symbol"],
                    r["scenario"],
                    r["mode"],
                    r["reason"],
                    r["wall_ms"],
                    len(r["requests"]),
                    flush=True,
                )


if __name__ == "__main__":
    asyncio.run(main())
