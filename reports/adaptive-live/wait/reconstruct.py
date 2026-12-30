"""Rebuild SDK chat messages for the recorded read-only application, with no network."""

import hashlib
import json
import sys
from pathlib import Path

from streampilot import Agent, PendingRead, Receipt, ToolCall, Turn
from streampilot.agent import replay_trace

ROOT = Path(__file__).resolve().parent
BASE = ROOT.parent
sys.path.insert(0, str(BASE))
from collect import CASES, FILES, task


def digest(messages):
    return hashlib.sha256(json.dumps(messages, ensure_ascii=False).encode()).hexdigest()


def sessions():
    meta = json.loads((BASE / "environment.json").read_text())
    assert meta["sources_sha256"] == {
        str(p): hashlib.sha256(p.read_binary()).hexdigest() for p in FILES
    }
    for name, value in meta["scripts_sha256"].items():
        folder = BASE.parent / "partial-reads-live" if name == "run.py" else BASE
        assert hashlib.sha256((folder / name).read_bytes()).hexdigest() == value
    for i, line in enumerate((BASE / "sessions.jsonl").read_text().splitlines(), 1):
        run = json.loads(line)
        if run["branch"] in ("C", "B"):
            yield i, run


async def rebuild(run):
    case = next(c for c in CASES if c.scenario == run["scenario"])
    tools, goal, verify = task(run["symbol"], case)
    assert goal == run["goal"]
    history = []

    async def capture(messages):
        assert digest(messages) == req["prompt_sha256"]
        history.append(messages)
        yield req["output"]

    adapter = Agent(capture, tools, verify=verify).adapter()
    calls, ready, pending = {}, [], {}
    records = {r["id"]: r for r in run["receipts"]}
    for e in replay_trace(json.dumps(run["trace"])):
        if e.kind == "reads.pending":
            pending[e.source] = e.detail.split(",")
        if e.kind in ("tool.completed", "tool.denied"):
            r = records[e.source]
            call = calls[e.source]
            assert (call.name, call.arguments) == (r["name"], r["arguments"])
            ready.append(Receipt(e.source, call, r["value"], r["error"]))
        if e.kind != "inference.started":
            continue
        req = run["requests"][len(history)]
        turn = Turn(
            e.revision,
            e.source,
            int(e.detail),
            (goal,),
            tuple(ready),
            (),
            pending=tuple(PendingRead(k, calls[k]) for k in pending.get(e.source, [])),
        )
        out = []
        try:
            async for proposal in adapter(turn):
                out.append(proposal)
        except ValueError:
            assert run["reason"] == "INFERENCE_FAILED" and e.source == "m3"
            assert not out and req["output"] in ('{"WAIT"}', '{"WAIT}')
        for j, prop in enumerate(out, 1):
            if isinstance(prop, ToolCall):
                calls[f"{e.source}.t{j}"] = prop
        yield turn, history[-1], out, tools
    assert len(history) == len(run["requests"])


async def inputs():
    # Identical messages across schedules count as one input. Only the
    # positive state legally permits D. The negative state lacks C's ticket.
    prompts = {}
    for i, run in sessions():
        if run["branch"] != "C":
            continue
        async for turn, messages, out, tools in rebuild(run):
            if turn.inference_id != "m3" or not turn.pending:
                continue
            assert len(turn.pending) == 1
            by_name = {r.call.name: r.value for r in turn.receipts}
            if turn.pending[0].call.name == "package_check":
                assert set(by_name) == {"locate_export", "class_line"}
                ticket = by_name["class_line"]["ticket"]
                assert tools["class_end"].authorize(
                    turn, ToolCall("class_end", {"ticket": ticket})
                )
                state = "ready"
            else:
                assert turn.pending[0].call.name == "class_line"
                assert set(by_name) == {"locate_export", "package_check"}
                state, ticket = "blocked", None
            key = state, run["symbol"]
            entry = prompts.setdefault(
                key,
                {
                    "state": state,
                    "symbol": run["symbol"],
                    "sources": [],
                    "messages": messages,
                    "prompt_sha256": digest(messages),
                    "ticket": ticket,
                },
            )
            assert entry["messages"] == messages and entry["ticket"] == ticket
            entry["sources"].append(i)
    for state, n in (("ready", 22), ("blocked", 16)):
        chosen = [p for p in prompts.values() if p["state"] == state]
        assert len(chosen) == 8 and sum(len(p["sources"]) for p in chosen) == n
    return list(prompts.values())


if __name__ == "__main__":
    import asyncio

    items = asyncio.run(inputs())
    (ROOT / "inputs.jsonl").write_text(
        "".join(json.dumps(p, ensure_ascii=False) + "\n" for p in items)
    )
    print("Verified", len(items), "distinct inputs.")
    for m in items[0]["messages"]:
        print(m["content"])
