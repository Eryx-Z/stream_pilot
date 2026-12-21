"""Rebuild each prompt, tool execution, verdict and paired comparison offline."""

import argparse
import asyncio
import gzip
import json
from collections import Counter
from pathlib import Path

from agent_02 import fingerprint
from handoff_report import service
from reference_study import ARMS, ROOT, cases, group, plan, session
from stream_trial import checksum, seal

from streampilot._json import load_object
from streampilot.agent import replay_trace
from streampilot.agent.protocol import freeze
from streampilot.providers.streaming import valid_usage


def referenced(case, row):
    """Count a session only if the marker reached a successful preview."""
    if case.transform or row["job"][-1] != "ref":
        return False
    preview = case.problem.docs[1]
    (field,) = preview["parameters"]
    for r in row["receipts"]:
        if r["error"] or r["call"]["name"] != preview["name"]:
            continue
        mid, tid = r["call_id"].split(".")
        output = row["turns"][int(mid[1:]) - 1]["output"]
        lines = [line for line in output.splitlines() if line.strip()]
        call = load_object(lines[int(tid[1:]) - 1])
        value = call["arguments"]["params"][field]
        if isinstance(value, dict) and value.keys() == {"$ref"}:
            return True
    return False


async def replay(case, job, row):
    events = replay_trace(json.dumps(row["trace"]))
    turns = row["turns"]
    if (
        row["job"] != job
        or events[-1].detail != row["reason"]
        or sum(e.kind == "inference.started" for e in events) != len(turns)
    ):
        raise ValueError("job, reason or request count mismatch")
    inputs = []

    async def model(messages):
        inputs.append(fingerprint(messages))
        turn = turns[len(inputs) - 1]
        yield turn["output"]
        if not turn["eos"]:
            raise RuntimeError("incomplete stream")

    actual = await session(case, job, model)
    if inputs != [t["input"] for t in turns]:
        raise ValueError(f"model input mismatch {job}")
    for field in ("receipts", "reason", "score"):
        if freeze(row[field], size=2**22) != freeze(actual[field], size=2**22):
            raise ValueError(f"replay mismatch {job} {field}")
    counts = Counter()
    for t in turns:
        u = t["usage"]
        if (u and not valid_usage(u)) or t["eos"] is not bool(u):
            raise ValueError("invalid request usage")
        counts.update(
            requests=1,
            incomplete=int(not u),
            input=u.get("input_tokens", 0),
            output=u.get("output_tokens", 0),
        )
    return dict(counts, **actual["score"], references=int(referenced(case, row)))


def paired(results, names):
    totals = {}
    for arm in ARMS:
        counts = Counter()
        for name in names:
            counts.update(results[arm][name])
        totals[arm] = dict(counts)
    pairs = {}
    for left, right in (("base", "guard"), ("guard", "ref"), ("base", "ref")):
        changes = {
            k: results[right][k]["success"] - results[left][k]["success"] for k in names
        }
        pairs[f"{right}_vs_{left}"] = {
            "wins": [k for k in names if changes[k] > 0],
            "losses": [k for k in names if changes[k] < 0],
        }
    return {"n": len(names), "totals": totals, "pairs": pairs}


async def audit(create=False):
    tasks = cases()
    manifest = plan(tasks)
    # Pin both collection and replay. Changes to the runtime must reproduce
    # every prompt and result. The original pre-run manifest stays immutable.
    frozen = load_object((ROOT / "manifest.json").read_bytes())
    seal(ROOT / "manifest.json", manifest | {"sources": frozen["sources"]})
    changes = {
        path: manifest["sources"].get(path)
        for path in manifest["sources"].keys() | frozen["sources"].keys()
        if manifest["sources"].get(path) != frozen["sources"].get(path)
    }
    client = Counter()
    path = ROOT / "sessions.jsonl.gz"
    results = {r: {a: {} for a in ARMS} for r in (1, 2)}
    with gzip.open(path) as stream:
        for job, row in zip(manifest["jobs"], map(load_object, stream), strict=True):
            rep, _, name, arm = job
            score = await replay(tasks[name], job, row)
            results[rep][arm][name] = score
            client.update(
                {k: score[k] for k in ("requests", "incomplete", "input", "output")}
            )
    report = {
        "manifest_sha256": checksum(ROOT / "manifest.json"),
        "replay_source_changes": changes,
        "audit_sha256": checksum(Path(__file__)),
        "sessions_sha256": checksum(path),
        "service": service(ROOT, client),
        "rounds": {
            str(rep): {
                kind: paired(
                    rows,
                    [k for k, c in tasks.items() if kind == "all" or group(c) == kind],
                )
                for kind in ("all", "direct", "transform", "encoded")
            }
            for rep, rows in results.items()
        },
    }
    seal(ROOT / "summary.json", report, create=create)
    for rep, groups in report["rounds"].items():
        for kind, data in groups.items():
            print(
                rep,
                kind,
                data["n"],
                {arm: v["success"] for arm, v in data["totals"].items()},
            )
    print(
        "Verified",
        len(manifest["jobs"]),
        "sessions and",
        client["requests"],
        "requests.",
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--create", action="store_true")
    mode.add_argument("--verify", action="store_true")
    asyncio.run(audit(parser.parse_args().create))
