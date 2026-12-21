"""E0/E3 deterministic boundary fixtures. Only this file knows the scripted steps."""

import argparse
import asyncio
import json
from dataclasses import asdict, dataclass
from itertools import pairwise
from pathlib import Path
from selectors import SelectSelector

from agent_02 import fingerprint
from architecture import POLICIES, run_policy
from stream_trial import seal

from streampilot.agent import (
    JsonlProtocol,
    NativeProtocol,
    ReadTool,
    dump_trace,
    replay_trace,
)

TURN_MS = 2000


class _VirtualSelector(SelectSelector):
    """Advance timers only when the real asyncio loop has no ready callbacks."""

    now = 0.0

    def select(self, timeout=None):
        if timeout is None:
            raise RuntimeError("fixture stalled without a timer")
        self.now += max(timeout, 0)
        return super().select(0)


def _loop():
    selector = _VirtualSelector()
    loop = asyncio.SelectorEventLoop(selector)
    loop.time = lambda: selector.now
    return loop


def _ms():
    return round(asyncio.get_running_loop().time() * 1000)


@dataclass(frozen=True)
class Script:
    # Fixed chains are part of the test double, never passed to the scheduler.
    chains: tuple[str, ...]
    delays: dict[str, int]
    spacing: int = 0


E0 = {
    "serial": Script(("abc",), {"a": 1000, "b": 1000, "c": 1000}),
    "parallel": Script(("a", "b", "c"), {"a": 2000, "b": 3000, "c": 4000}),
    "slow_first": Script(("a", "b", "c"), {"a": 4000, "b": 100, "c": 100}, 500),
    "slow_last": Script(("a", "b", "c"), {"a": 100, "b": 100, "c": 4000}, 500),
    "fork": Script(("a", "bc"), {"a": 8000, "b": 1000, "c": 3000}),
    "two_chains": Script(
        ("ac", "bde"), {"a": 6000, "b": 1000, "c": 5000, "d": 1000, "e": 500}
    ),
    "fast": Script(("a", "b", "c"), {"a": 1, "b": 1, "c": 1}),
    "unnecessary": Script(("a", "b"), {"a": 1000, "b": 1100}),
}
E3 = {
    "revise": Script(("a",), {"a": 1000}),
    "failure": Script(("ab",), {"a": 1000, "b": 500}),
    "timeout": Script(("ab",), {"a": 1000, "b": 500}),
}


def _key(item):
    return item["call"]["arguments"]["key"]


async def _exercise(name, policy, turn_ms, partial_grace_s, protocol):
    script = (E0 | E3)[name]
    spacing = round(script.spacing * turn_ms / TURN_MS)
    parent = {b: a for chain in script.chains for a, b in pairwise(chain)}
    turns, reads = [], []
    revised = name == "revise"
    native = isinstance(protocol, NativeProtocol)

    async def script_wire(messages):
        content = messages["input"][0]["content"] if native else messages[1]["content"]
        state = json.loads(content)
        available = {_key(r): r["value"] for r in state["receipts"] if not r["error"]}
        pending = [_key(r) for r in state["pending"]]
        ready = [
            k
            for k in script.delays
            if k not in available
            and k not in pending
            and (k not in parent or parent[k] in available)
        ]
        if state["goal"] == "old":
            ready = ["old"]
        turn = {
            "start_ms": _ms(),
            # The original archive binds the entire JSONL prompt. The paired
            # check compares only the common, serialized user snapshot.
            "input": fingerprint(messages if protocol is None else content),
            "pending": pending,
            "receipts": list(available),
            "proposals": ready,
        }
        turns.append(turn)
        await asyncio.sleep((turn_ms - max(0, len(ready) - 1) * spacing) / 1000)
        output = []
        for i, key in enumerate(ready):
            if i:
                await asyncio.sleep(spacing / 1000)
            args = {
                "key": key,
                "value": available[parent[key]] if key in parent else "",
            }
            if native:
                item = {
                    "type": "function_call",
                    "name": "read",
                    "arguments": json.dumps(args),
                    "call_id": f"external_{i}",
                }
                output.append(item)
                yield {
                    "type": "response.output_item.done",
                    "output_index": i,
                    "item": item,
                }
            else:
                yield (
                    json.dumps({"type": "TOOL_CALL", "name": "read", "arguments": args})
                    + "\n"
                )
        if native:
            if not ready and not pending:
                output.append(
                    {
                        "type": "message",
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": "done"}],
                    }
                )
            yield {
                "type": "response.completed",
                "response": {"status": "completed", "output": output},
            }
        elif not ready:
            if pending:
                # No work can be proposed on this snapshot. Charge the full turn.
                yield "\n"
            else:
                yield '{"type":"TEXT","text":"done"}\n{"type":"FINISH"}'
        turn["end_ms"] = _ms()

    async def read(call):
        key = call.arguments["key"]
        entry = {"key": key, "start_ms": _ms()}
        reads.append(entry)
        try:
            if len(reads) == 1 and name == "timeout":
                await asyncio.Event().wait()  # exercise the real read timer
            await asyncio.sleep(8 if key == "old" else script.delays[key] / 1000)
            if len(reads) == 1 and name == "failure":
                raise OSError("fixture fault")
        finally:
            entry["end_ms"] = _ms()
        return call.arguments["value"] + key

    def verify(turn, text):
        expected = {
            k: chain[: i + 1] for chain in script.chains for i, k in enumerate(chain)
        }
        got = {r.call.arguments["key"]: r.value for r in turn.receipts if not r.error}
        return text == "done" and got == expected and not turn.pending

    result = await run_policy(
        policy,
        "old" if revised else name,
        script_wire,
        {"read": ReadTool(read, lambda *_: True)},
        verify=verify,
        protocol=protocol,
        revision=(3, "revised") if revised else None,
        partial_grace_s=partial_grace_s,
    )
    events = replay_trace(dump_trace(result))
    faults = [r.error for r in result.receipts if r.error]
    injected = name in ("failure", "timeout")
    interrupted_at = 3000 if revised else reads[0]["end_ms"] if injected else None
    row = {
        "case": name,
        "policy": policy,
        "correct": result.reason == "VERIFIED"
        and len(reads) == len(script.delays) + int(injected or revised),
        "revision": result.revision,
        "discarded": sum(e.kind == "tool.discarded" for e in events),
        "faults": faults,
        "recovery_ms": _ms() - interrupted_at if interrupted_at is not None else None,
        "terminal": events[-1].detail,
        "elapsed_ms": _ms(),
        "turns": turns,
        "reads": reads,
    }
    if protocol is not None:
        row["events"] = [(e.revision, e.kind, e.source, e.detail) for e in events]
        row["receipts"] = [asdict(r) for r in result.receipts]
    return row


def exercise(name, policy, *, turn_ms=TURN_MS, partial_grace_s=0, protocol=None):
    if turn_ms <= 0 or (name in E3 and turn_ms != TURN_MS):
        raise ValueError("only E0 supports varying the scripted turn duration")
    with asyncio.Runner(loop_factory=_loop) as runner:
        return runner.run(_exercise(name, policy, turn_ms, partial_grace_s, protocol))


def suite(cases):
    rows = []
    for name in cases:
        group = [exercise(name, p) for p in POLICIES]
        if len({r["turns"][0]["input"] for r in group}) != 1 or not all(
            r["correct"] for r in group
        ):
            raise ValueError(f"failed fixture {name}")
        rows.extend(group)
    return {
        "clock": "virtual",
        "transport": "scripted",
        "turn_ms": TURN_MS,
        "cases": {name: asdict(s) for name, s in cases.items()},
        "rows": rows,
    }


def compare_protocols():
    """Compare snapshots, reads, timing, errors and recovery under one virtual clock."""
    sessions = turns = empty = 0
    for name in E0 | E3:
        for policy in POLICIES:
            reference = exercise(name, policy, protocol=JsonlProtocol())
            native = exercise(name, policy, protocol=NativeProtocol())
            if not reference["correct"] or native != reference:
                changed = [k for k in reference if reference[k] != native[k]]
                raise ValueError(f"failed {name}/{policy}, changed fields {changed}")
            sessions += 1
            turns += len(native["turns"])
            empty += sum(
                bool(t["pending"]) and not t["proposals"] for t in native["turns"]
            )
    print(
        f"JSONL / Responses matched in {sessions} paired sessions, {turns} turns per protocol"
    )
    print(f"{empty} empty turns with pending reads per protocol. Virtual time only.")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--save", type=Path)
    mode.add_argument("--verify", type=Path)
    mode.add_argument(
        "--compare-protocols",
        action="store_true",
        help="pair JSONL and Responses on E0/E3",
    )
    mode.add_argument(
        "--sweep", action="store_true", help="vary only scripted turn time"
    )
    args = parser.parse_args(argv)
    if args.compare_protocols:
        compare_protocols()
        return
    if args.sweep:
        print("turn_ms case B_ms D_ms saved_ms")
        for duration in (100, 250, 500, 1000, 2000, 4000):
            for name in ("serial", "fork", "two_chains", "unnecessary"):
                b, d = (exercise(name, p, turn_ms=duration) for p in ("B", "D"))
                if not b["correct"] or not d["correct"]:
                    raise ValueError(f"failed sweep {name}")
                x, y = b["elapsed_ms"], d["elapsed_ms"]
                print(duration, name, x, y, x - y)
        return
    dest = args.save or args.verify
    if args.save:
        dest.mkdir(parents=True, exist_ok=True)
    print("virtual ms / scripted turns", *POLICIES)
    for stage, cases in (("e0", E0), ("e3", E3)):
        report = suite(cases)
        if dest:
            seal(dest / f"{stage}.json", report, create=bool(args.save))
        for name in cases:
            cells = [
                f"{r['elapsed_ms']}/{len(r['turns'])}"
                for r in report["rows"]
                if r["case"] == name
            ]
            print(stage, name, *cells)


if __name__ == "__main__":
    main()
