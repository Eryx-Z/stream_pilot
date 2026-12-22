"""Recreate the four runtime.py windows from the GB10 baseline, offline."""

import gzip
import json
from dataclasses import asdict
from hashlib import sha256
from pathlib import Path

import architecture_repo as repo
from agent_02 import fingerprint
from append_ablation import Context

from streampilot.agent import Pending, Receipt, ToolCall, Turn, replay_trace
from streampilot.agent.jsonl import _PROTOCOL
from streampilot.agent.protocol import freeze
from streampilot.agent.snapshot import catalog, snapshot

LIVE = Path("reports/incremental-prefill/gb10/live.jsonl.gz")


def _window(row, line, code):
    job = {"symbol": row["case"], "check_first": row["check_first"], "check": "tests"}
    tools = repo.tools(job, None)
    system = _PROTOCOL + "\nTools\n" + freeze(catalog(tools))
    expected = {
        "definition": {
            "line": line,
            "source_bytes": len(code),
            "source_sha256": sha256(code).hexdigest(),
        },
        "run_check": repo.EXPECTED["tests"],
        "locate": "runtime.py",
    }
    context = Context("append")
    calls = iter(row["calls"])
    prompts, receipts, early = [], [], []
    pending = {}
    for event in replay_trace(json.dumps(row["trace"])):
        src = event.source
        if event.kind == "inference.started":
            turn = Turn(
                1,
                src,
                int(event.detail),
                (repo.goal(job),),
                tuple(receipts),
                tuple(pending.values()),
                (),
            )
            messages = context.render(
                [
                    {"role": "system", "content": system},
                    {
                        "role": "user",
                        "content": freeze(snapshot(turn), size=4 * 1024 * 1024),
                    },
                ]
            )
            if fingerprint(messages) != row["turns"][len(prompts)]["prompt"]:
                raise ValueError("changed formal prompt")
            prompts.append(messages)
        elif event.kind == "tool.started":
            item = next(calls)
            call = ToolCall(item["name"], item["arguments"])
            if item["value"] != expected[call.name] or not tools[call.name].authorize(
                turn, call
            ):
                raise ValueError("unexpected tool or receipt")
            pending[src] = Pending(src, call)
        elif event.kind == "tool.completed":
            call = pending.pop(src).call
            value = expected[call.name]
            if call.name == "definition":
                value = {"line": line, "source": code.decode()}
            receipts.append(Receipt(src, call, value))
        elif (
            event.kind == "idle.start"
            and len(prompts) == 2
            and [p.call.name for p in pending.values()] == ["run_check"]
        ):
            early = [asdict(r) for r in receipts[len(turn.receipts) :]]
    if (
        [r["call"]["name"] for r in early] != ["definition"]
        or pending
        or next(calls, None) is not None
        or len(prompts) != 3
        or not row["passed"]
        or row["answer"] != f"PASS,{line}"
    ):
        raise ValueError("missing verified early definition")
    return {
        "case": row["case"],
        "line": line,
        "history": prompts[:2],
        "receipts": early,
        "final": prompts[2],
    }


def windows() -> list[dict]:
    """Keep the original case order and expose only the early read to prefill."""
    data = gzip.decompress(LIVE.read_bytes())
    if (
        sha256(data).hexdigest()
        != "45517dfe7f0e9afac67937ef1b1e81ec1e7f1eade2a1cbae4fcecc5a8bbe4851"
    ):
        raise ValueError("changed GB10 live archive")
    locations = repo.symbols()
    code = (repo.SOURCE / "runtime.py").read_bytes()
    result = []
    for row in map(json.loads, data.splitlines()[1:]):
        if row["arm"] == "A":
            filename, line = locations[row["case"]]
            if filename == "runtime.py":
                result.append(_window(row, line, code))
    if len(result) != 4:
        raise ValueError("expected four runtime.py windows")
    return result
